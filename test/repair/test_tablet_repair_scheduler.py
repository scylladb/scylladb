#
# Copyright (C) 2024-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

from test.pylib.internal_types import ServerInfo
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import wait_for_cql_and_get_hosts, wait_for, Host
from test.pylib.repair import load_tablet_repair_time, create_table_for_repair, create_table_insert_data_for_repair, create_table_insert_data_for_repair_multiple_rows, get_tablet_task_id, load_tablet_repair_task_infos, load_tablet_pending_repair_requests, load_tablet_sstables_repaired_at
from test.pylib.rest_client import inject_error_one_shot, read_barrier
from test.pylib.scylla_cluster import ScyllaCluster
from test.cluster.cluster_specs import EmptyCluster, RepairNodes, use_cluster
from test.cluster.util import create_new_test_keyspace
from test.tasks.task_manager_client import TaskManagerClient

from cassandra.cluster import Session as CassandraSession
from cassandra.query import SimpleStatement, ConsistencyLevel

import pytest
import asyncio
import logging
import re
import requests
import time
import datetime

pytestmark = use_cluster(EmptyCluster)

logger = logging.getLogger(__name__)

# Large enough that the time-based trigger cannot fire: a tablet that was never repaired
# carries repair_time == epoch, so the time since the last repair is the current unix time,
# somewhat over 1.7e9 seconds. The option is an int32, so this is close to the largest value
# that can be set.
AUTO_REPAIR_THRESHOLD_NEVER_IN_SECONDS = 2000000000

# The defaults of the servers.
AUTO_REPAIR_ENABLED_DEFAULT = False
AUTO_REPAIR_THRESHOLD_DEFAULT_IN_SECONDS = 24 * 3600


# The nodes that tests of this module share, by their options.

class DefaultNodes(RepairNodes):
    config_options = EmptyCluster.config_options


class NoFlushCacheNodes(RepairNodes):
    config_options = EmptyCluster.config_options | {"repair_hints_batchlog_flush_cache_time_in_ms": 0}


class NoFlushCacheRefreshNodes(RepairNodes):
    config_options = RepairNodes.config_options | {"repair_hints_batchlog_flush_cache_time_in_ms": 0}


class AutoRepairNodes(NoFlushCacheRefreshNodes):
    """Auto repair is disabled by default, with a threshold of a second for a table that enables it."""
    cmdline_options = ["--auto-repair-enabled-default", "0", "--auto-repair-threshold-default-in-seconds", "1"]


class AutoRepairNeverNodes(NoFlushCacheRefreshNodes):
    """Auto repair is disabled by default, and its time-based trigger never fires unless a table sets its own threshold."""
    cmdline_options = ["--auto-repair-enabled-default", "0",
                       "--auto-repair-threshold-default-in-seconds", str(AUTO_REPAIR_THRESHOLD_NEVER_IN_SECONDS)]


class TwoDCRepairNodes(RepairNodes):
    """Two nodes in DC1 and one in DC2.

    They refresh the load stats every second, like RepairNodes. A refresh wakes the topology
    coordinator, which a test needs after it turns off an injection holding a repair, or the
    repair waits for the next refresh, 60 seconds by default.
    """

    async def setup(self, cluster: ScyllaCluster) -> None:
        for property_file in {'dc': 'DC1', 'rack': 'R1'}, {'dc': 'DC1', 'rack': 'R2'}, {'dc': 'DC2', 'rack': 'R3'}:
            await cluster.server_add(property_file=property_file)



async def inject_error_one_shot_on(manager, error_name, servers):
    errs = [inject_error_one_shot(manager.api, s.ip_addr, error_name) for s in servers]
    await asyncio.gather(*errs)

async def inject_error_on(manager, error_name, servers, params = {}):
    errs = [manager.api.enable_injection(s.ip_addr, error_name, False, params) for s in servers]
    await asyncio.gather(*errs)

async def inject_error_off(manager, error_name, servers):
    errs = [manager.api.disable_injection(s.ip_addr, error_name) for s in servers]
    await asyncio.gather(*errs)

async def guarantee_repair_time_next_second():
    # The repair time granularity is seconds. This ensures the repair time is
    # different than the previous one.
    await asyncio.sleep(1)

async def do_test_tablet_repair_progress_split_merge(manager: ScyllaClusterManager, do_split=False, do_merge=False):
    nr_tablets = 16
    servers, cql, hosts, ks, table_id = await create_table_for_repair(manager, tablets=nr_tablets)
    token = 'all'
    logs = []
    for s in servers:
        logs.append(await manager.server_open_log(s.server_id))

    # Skip repair for the listed tablet id
    nr_tablets_skipped = 4
    nr_tablets_repaired = nr_tablets - nr_tablets_skipped
    await inject_error_on(manager, "tablet_repair_skip_sched", servers, params={'value':"0,1,5,8"})

    # Request to repair all tablets
    repair_res = await manager.api.tablet_repair(servers[0].ip_addr, ks, "test", token, await_completion=False)
    logging.info(f'{repair_res=}')
    tablet_task_id = repair_res['tablet_task_id']

    async def get_task_status(desc):
        task_status = await manager.api.get_task_status(servers[0].ip_addr, tablet_task_id)
        completed = int(task_status['progress_completed'])
        total = int(task_status['progress_total'])
        logging.info(f'{desc=} {completed=} {total=} {task_status=}')
        return completed, total

    async def wait_task_progress(wanted_complete, wanted_total):
        while True:
            completed, total = await get_task_status("wait_task_progress")
            if completed == wanted_complete and total == wanted_total:
                break
            await asyncio.sleep(1)

    async def get_task_status_and_check(desc):
        completed, total = await get_task_status(desc)
        assert completed == nr_tablets_repaired
        assert total == nr_tablets

    # 12 out of 16 tablets should finish
    await wait_task_progress(nr_tablets_repaired, nr_tablets)

    async def resize_and_check(op, resize_injection):
        # Hold back repair scheduling until the progress is checked. A resize
        # renumbers the tablets, so tablet_repair_skip_sched keeps a different
        # set of tablets unrepaired afterwards, and repairing one of the new
        # tablets covers the token range of a tablet that was skipped before
        # the resize, which moves the progress counter.
        await inject_error_on(manager, "tablet_skip_repair_plan", servers)

        s1_mark = await logs[0].mark()
        await inject_error_on(manager, resize_injection, servers)
        await logs[0].wait_for(f'Detected tablet {op} for table', from_mark=s1_mark)
        await inject_error_off(manager, resize_injection, servers)

        await get_task_status_and_check(f"after_{op}")

        await inject_error_off(manager, "tablet_skip_repair_plan", servers)

    if do_split:
        await get_task_status_and_check("before_split")
        await resize_and_check("split", "tablet_force_tablet_count_increase")

    if do_merge:
        await get_task_status_and_check("before_merge")
        await resize_and_check("merge", "tablet_force_tablet_count_decrease")

    # Wait for all repair to finish after all tablets can be scheduled to run repair
    await inject_error_off(manager, "tablet_repair_skip_sched", servers)
    await wait_task_progress(nr_tablets, nr_tablets)
    await cql.run_async(f"DROP KEYSPACE {ks}")

@use_cluster(RepairNodes)
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_repair_progress(manager: ScyllaClusterManager):
    await do_test_tablet_repair_progress_split_merge(manager, do_split=False, do_merge=False)

@use_cluster(RepairNodes)
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_repair_progress_split(manager: ScyllaClusterManager):
    await do_test_tablet_repair_progress_split_merge(manager, do_split=True)

@use_cluster(RepairNodes)
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_repair_progress_merge(manager: ScyllaClusterManager):
    await do_test_tablet_repair_progress_split_merge(manager, do_merge=True)

@use_cluster(NoFlushCacheNodes)
async def test_tablet_manual_repair(manager: ScyllaClusterManager):
    servers, cql, hosts, ks, table_id = await create_table_for_repair(manager)
    token = -1

    start = time.time()
    await manager.api.tablet_repair(servers[0].ip_addr, ks, "test", token)
    duration = time.time() - start
    map1 = await load_tablet_repair_time(cql, hosts[0:1], table_id)
    logging.info(f'map1={map1} duration={duration}')

    await guarantee_repair_time_next_second()

    start = time.time()
    await manager.api.tablet_repair(servers[0].ip_addr, ks, "test", token)
    duration = time.time() - start
    map2 = await load_tablet_repair_time(cql, hosts[0:1], table_id)
    logging.info(f'map2={map2} duration={duration}')

    t1 = map1[str(token)]
    t2 = map2[str(token)]
    logging.info(f't1={t1} t2={t2}')

    assert t2 > t1
    await cql.run_async(f"DROP KEYSPACE {ks}")

@use_cluster(NoFlushCacheNodes)
async def test_tombstone_gc_insert_flush(manager: ScyllaClusterManager):
    servers, cql, hosts, ks, table_id = await create_table_for_repair(manager)
    token = "all"
    logs = []
    for s in servers:
        await manager.api.set_logger_level(s.ip_addr, "database", "debug")
        await manager.api.set_logger_level(s.ip_addr, "tablets", "debug")
        logs.append(await manager.server_open_log(s.server_id))

    await manager.api.tablet_repair(servers[0].ip_addr, ks, "test", token)

    timeout = 600
    deadline = time.time() + timeout
    while True:
        done = True
        for s in servers:
                await read_barrier(manager.api, s.ip_addr)
        for log in logs:
            inserts = await log.grep(rf'.*Insert pending repair time for tombstone gc: table={table_id}.*')
            flushes = await log.grep(rf'.*Flush pending repair time for tombstone gc: table={table_id}.*')
            logging.info(f'{inserts=} {flushes=}');
            logging.info(f'{len(inserts)=} {len(flushes)=}');
            # A tablet row is loaded, and its repair time inserted, more than once,
            # but a repair time is flushed only when it is new to the shard. So
            # the range of each insert must be flushed, not each insert.
            def ranges(lines):
                return {re.search(r'range=(.*) repair_time=', line).group(1) for line, _ in lines}
            ok = ranges(inserts) == ranges(flushes) and len(inserts) > 0
            if not ok:
                done = False
        if done:
            break
        else:
            assert time.time() < deadline
    for s in servers:
        await manager.api.set_logger_level(s.ip_addr, "database", "info")
        await manager.api.set_logger_level(s.ip_addr, "tablets", "info")
    await cql.run_async(f"DROP KEYSPACE {ks}")

@use_cluster(NoFlushCacheNodes)
async def test_tablet_manual_repair_all_tokens(manager: ScyllaClusterManager):
    servers, cql, hosts, ks, table_id = await create_table_for_repair(manager)
    token = "all"
    now = datetime.datetime.now(datetime.UTC).replace(tzinfo=None)
    map1 = await load_tablet_repair_time(cql, hosts[0:1], table_id)

    await guarantee_repair_time_next_second()

    await manager.api.tablet_repair(servers[0].ip_addr, ks, "test", token)
    map2 = await load_tablet_repair_time(cql, hosts[0:1], table_id)
    logging.info(f'{map1=} {map2=}')
    assert len(map1) == len(map2)
    for k, v in map1.items():
        assert v == None
    for k, v in map2.items():
        assert v != None
        assert v > now
    await cql.run_async(f"DROP KEYSPACE {ks}")

@use_cluster(DefaultNodes)
async def test_tablet_manual_repair_async(manager: ScyllaClusterManager):
    servers, cql, hosts, ks, table_id = await create_table_for_repair(manager)
    token = "-1"
    log = await manager.server_open_log(servers[0].server_id)
    res = await manager.api.tablet_repair(servers[0].ip_addr, ks, "test", token, await_completion=False)
    tablet_task_id = res['tablet_task_id']
    logging.info(f"{tablet_task_id=}")
    res = await log.grep(rf'.*Issued tablet repair by API request table_id={table_id}.*tablet_task_id={tablet_task_id}.*')
    logging.info(f"{res=}")
    assert len(res) == 1
    await cql.run_async(f"DROP KEYSPACE {ks}")

@use_cluster(DefaultNodes)
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_manual_repair_reject_parallel_requests(manager: ScyllaClusterManager):
    servers, cql, hosts, ks, table_id = await create_table_for_repair(manager)
    token = -1

    await inject_error_on(manager, "tablet_repair_add_delay_in_ms", servers, params={'value':'3000'})

    class asyncState:
        error = 0
        ok = 0

    state = asyncState()

    async def run_repair(state):
        try:
            await manager.api.tablet_repair(servers[0].ip_addr, ks, "test", token)
            state.ok = state.ok + 1
        except Exception as e:
            logging.info(f"Got exception as expected: {e}")
            state.error = state.error + 1

    await asyncio.gather(*[run_repair(state) for i in range(3)])

    # A new tablet repair request can only be issued after the first one is
    # finished.
    assert state.ok == 1
    assert state.error == 2
    await inject_error_off(manager, "tablet_repair_add_delay_in_ms", servers)
    await cql.run_async(f"DROP KEYSPACE {ks}")

@use_cluster(RepairNodes)
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_repair_error_and_retry(manager: ScyllaClusterManager):
    servers, cql, hosts, ks, table_id = await create_table_for_repair(manager)

    # Repair should finish with one time error injection
    token = -1
    await inject_error_one_shot_on(manager, "repair_tablet_fail_on_rpc_call", servers)
    await manager.api.tablet_repair(servers[0].ip_addr, ks, "test", token)
    await inject_error_off(manager, "repair_tablet_fail_on_rpc_call", servers)
    await cql.run_async(f"DROP KEYSPACE {ks}")

@use_cluster(RepairNodes)
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_repair_error_not_finish(manager: ScyllaClusterManager):
    servers, cql, hosts, ks, table_id = await create_table_for_repair(manager)

    token = -1
    # Repair should not finish with error
    await inject_error_on(manager, "repair_tablet_fail_on_rpc_call", servers)
    try:
        await manager.api.tablet_repair(servers[0].ip_addr, ks, "test", token, timeout=10)
        assert False # Check the tablet repair is not supposed to finish
    except TimeoutError:
        logger.info("Repair timeout as expected")
    await inject_error_off(manager, "repair_tablet_fail_on_rpc_call", servers)
    await cql.run_async(f"DROP KEYSPACE {ks}")

@use_cluster(RepairNodes)
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_repair_error_delete(manager: ScyllaClusterManager):
    servers, cql, hosts, ks, table_id = await create_table_for_repair(manager)

    token = -1
    async def repair_task():
        await inject_error_on(manager, "repair_tablet_fail_on_rpc_call", servers)
        # Check failed repair request can be deleted
        await manager.api.tablet_repair(servers[0].ip_addr, ks, "test", token, timeout=900)

    async def del_repair_task():
        tablet_task_id = None
        while tablet_task_id == None:
            tablet_task_id = await get_tablet_task_id(cql, hosts[0], table_id, token)
        status = None
        while status == None:
            try:
                status = await manager.api.get_task_status(servers[0].ip_addr, tablet_task_id)
            except:
                status == None
        await manager.api.abort_task(servers[0].ip_addr, tablet_task_id)

    await asyncio.gather(repair_task(), del_repair_task());
    await inject_error_off(manager, "repair_tablet_fail_on_rpc_call", servers)
    await cql.run_async(f"DROP KEYSPACE {ks}")

def get_repair_row_from_disk(server):
    row_num = 0
    metrics = requests.get(f"http://{server.ip_addr}:9180/metrics").text
    pattern = re.compile("^scylla_repair_row_from_disk_nr")
    for metric in metrics.split('\n'):
        if pattern.match(metric) is not None:
            row_num += int(metric.split()[1])

    return row_num

def check_repairs(row_num_before: list[int], row_num_after: list[int], expected_repairs: list[int]):
    assert len(row_num_before) == len(row_num_after)
    for i, val_before in enumerate(row_num_before):
        if i in expected_repairs:
            assert val_before < row_num_after[i]
        else:
            assert val_before == row_num_after[i]

@use_cluster(RepairNodes)
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize("included_host_count", [2, 1, 0])
async def test_tablet_repair_hosts_filter(manager: ScyllaClusterManager, included_host_count):
    injection = "handle_tablet_migration_repair_fail"
    servers, cql, hosts, ks, table_id = await create_table_for_repair(manager)
    hosts_filter = "00000000-0000-0000-0000-000000000000"
    if included_host_count == 1:
        hosts_filter = f"{hosts[0].host_id}"
    elif included_host_count == 2:
        hosts_filter = f"{hosts[0].host_id},{hosts[1].host_id}"

    row_num_before = [get_repair_row_from_disk(server) for server in servers]

    token = -1
    async def repair_task():
        await inject_error_on(manager, injection, servers)
        await manager.api.tablet_repair(servers[0].ip_addr, ks, "test", token, hosts_filter=hosts_filter)

    async def check_filter():
        tablet_task_id = None
        while tablet_task_id == None:
            tablet_task_id = await get_tablet_task_id(cql, hosts[0], table_id, token)

        res = await load_tablet_repair_task_infos(cql, hosts[0], table_id)
        assert len(res) == 1
        assert sorted(res[str(token)].repair_hosts_filter.split(",")) == sorted(hosts_filter.split(","))

        await inject_error_off(manager, injection, servers)

    await asyncio.gather(repair_task(), check_filter())

    row_num_after = [get_repair_row_from_disk(server) for server in servers]
    check_repairs(row_num_before, row_num_after, [0, 1] if included_host_count == 2 else [])
    await cql.run_async(f"DROP KEYSPACE {ks}")

async def prepare_multi_dc_repair(manager) -> tuple[list[ServerInfo], CassandraSession, list[Host], str, str]:
    servers = sorted(await manager.running_servers(), key=lambda server: server.rack)
    cql = manager.get_cql()
    ks = await create_new_test_keyspace(cql, "WITH replication = {'class': 'NetworkTopologyStrategy', "
                  "'DC1': 2, 'DC2': 1} AND tablets = {'initial': 8};")
    await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int) WITH tombstone_gc = {{'mode':'repair'}};")
    keys = range(256)
    await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});") for k in keys])
    table_id = await manager.get_table_id(ks, "test")
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    return (servers, cql, hosts, ks, table_id)

@use_cluster(TwoDCRepairNodes)
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize("dcs_filter_and_res", [("DC1", [0, 1]), ("DC2", []), ("DC3", [])])
async def test_tablet_repair_dcs_filter(manager: ScyllaClusterManager, dcs_filter_and_res):
    dcs_filter, expected_repairs = dcs_filter_and_res
    servers, cql, hosts, ks, table_id = await prepare_multi_dc_repair(manager)

    row_num_before = [get_repair_row_from_disk(server) for server in servers]

    token = -1
    async def repair_task():
        # Keep the repair from ending - which removes its repair_task_info - until check_filter()
        # has read it. Failing the repair RPC with repair_tablet_fail_on_rpc_call, as the other
        # tests do, doesn't hold a repair whose filter selects no replica (DC3), since such a
        # repair sends no RPC.
        await inject_error_on(manager, "delay_end_repair_update", servers)
        await manager.api.tablet_repair(servers[0].ip_addr, ks, "test", token, dcs_filter=dcs_filter)

    async def check_filter():
        tablet_task_id = None
        while tablet_task_id == None:
            tablet_task_id = await get_tablet_task_id(cql, hosts[0], table_id, token)

        res = await load_tablet_repair_task_infos(cql, hosts[0], table_id)
        assert len(res) == 1
        assert sorted(res[str(token)].repair_dcs_filter.split(",")) == sorted(dcs_filter.split(","))

        await inject_error_off(manager, "delay_end_repair_update", servers)

    await asyncio.gather(repair_task(), check_filter())

    row_num_after = [get_repair_row_from_disk(server) for server in servers]
    check_repairs(row_num_before, row_num_after, expected_repairs)
    await cql.run_async(f"DROP KEYSPACE {ks}")

@use_cluster(TwoDCRepairNodes)
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_repair_hosts_and_dcs_filter(manager: ScyllaClusterManager):
    servers, cql, hosts, ks, table_id = await prepare_multi_dc_repair(manager)
    dcs_filter = "DC1,DC2"
    hosts_filter = f"{hosts[0].host_id},{hosts[2].host_id}"

    row_num_before = [get_repair_row_from_disk(server) for server in servers]

    token = -1
    async def repair_task():
        await inject_error_on(manager, "repair_tablet_fail_on_rpc_call", servers)
        await manager.api.tablet_repair(servers[0].ip_addr, ks, "test", token, hosts_filter=hosts_filter, dcs_filter=dcs_filter)

    async def check_filter():
        tablet_task_id = None
        while tablet_task_id == None:
            tablet_task_id = await get_tablet_task_id(cql, hosts[0], table_id, token)

        res = await load_tablet_repair_task_infos(cql, hosts[0], table_id)
        assert len(res) == 1
        assert sorted(res[str(token)].repair_dcs_filter.split(",")) == sorted(dcs_filter.split(","))

        await inject_error_off(manager, "repair_tablet_fail_on_rpc_call", servers)

    await asyncio.gather(repair_task(), check_filter())

    row_num_after = [get_repair_row_from_disk(server) for server in servers]
    check_repairs(row_num_before, row_num_after, [0, 2])
    await cql.run_async(f"DROP KEYSPACE {ks}")

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_repair_multiple_rows(manager: ScyllaClusterManager):
    cmdline = ["--hinted-handoff-enabled", "0"]
    servers, cql, hosts, ks, table_id = await create_table_insert_data_for_repair_multiple_rows(manager, cmdline=cmdline)
    token = 'all'
    nr_keys = 100
    nr_cluster_keys = 100
    rows = [(pk, ck, pk) for pk in range(nr_keys) for ck in range(nr_cluster_keys)]

    await manager.server_stop_gracefully(servers[1].server_id)
    await asyncio.gather(
        *[
            cql.run_async(
                f"INSERT INTO {ks}.test (pk, ck, data) VALUES ({pk}, {ck}, {pk});"
            )
            for pk in range(nr_keys)
            for ck in range(nr_cluster_keys)
        ]
    )
    await manager.server_start(servers[1].server_id)
    await inject_error_on(manager, "row_level_repair_max_fragments_nr", servers, params={'value':'9'})
    await inject_error_on(manager, "row_level_repair_max_fragments_size", servers, params={'value':'1000'})
    await manager.api.tablet_repair(servers[0].ip_addr, ks, "test", token)
    await manager.server_stop_gracefully(servers[0].server_id)
    await manager.server_stop_gracefully(servers[2].server_id)

    hosts = await wait_for_cql_and_get_hosts(cql, [servers[1]], time.time() + 60)
    results = await cql.run_async(SimpleStatement(f"SELECT * from {ks}.test", consistency_level=ConsistencyLevel.ONE), host=hosts[0])
    rows_query = [(r.pk, r.ck, r.data) for r in results]
    assert sorted(rows) == sorted(rows_query)

async def run_tablet_repair_multiple_rows_merge(manager: ScyllaClusterManager, inject_error_name: str, inject_value: str):
    cmdline = ["--hinted-handoff-enabled", "0"]
    servers, cql, hosts, ks, table_id = await create_table_insert_data_for_repair_multiple_rows(manager, cmdline=cmdline)
    token = 'all'
    nr_keys = 100
    nr_cluster_keys = 100
    rows = [(pk, ck, 3) for pk in range(nr_keys) for ck in range(nr_cluster_keys)]

    async def insert_rows(value, cl = ConsistencyLevel.ONE):
        await asyncio.gather(*[
            cql.run_async(
                SimpleStatement(
                    f"INSERT INTO {ks}.test (pk, ck, data) VALUES ({pk}, {ck}, {value});",
                    consistency_level=cl
                )
            )
            for pk in range(nr_keys) for ck in range(nr_cluster_keys)
        ])

    await insert_rows(1, ConsistencyLevel.THREE)
    await manager.server_stop_gracefully(servers[1].server_id)
    await insert_rows(2, ConsistencyLevel.TWO)
    await manager.server_stop_gracefully(servers[2].server_id)
    await insert_rows(3, ConsistencyLevel.ONE)
    await manager.server_start(servers[2].server_id)
    await manager.server_start(servers[1].server_id)
    await inject_error_on(manager, inject_error_name, servers, params={'value': inject_value})
    await manager.api.tablet_repair(servers[0].ip_addr, ks, "test", token)
    await manager.server_stop_gracefully(servers[0].server_id)
    await manager.server_stop_gracefully(servers[2].server_id)

    hosts = await wait_for_cql_and_get_hosts(cql, [servers[1]], time.time() + 60)
    results = await cql.run_async(SimpleStatement(f"SELECT * from {ks}.test", consistency_level=ConsistencyLevel.ONE), host=hosts[0])
    rows_query = [(r.pk, r.ck, r.data) for r in results]
    assert sorted(rows) == sorted(rows_query)

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_repair_multiple_rows_merge_fragments_nr(manager: ScyllaClusterManager):
    await run_tablet_repair_multiple_rows_merge(manager, "row_level_repair_max_fragments_nr", "10")

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_repair_multiple_rows_merge_fragments_size(manager: ScyllaClusterManager):
    await run_tablet_repair_multiple_rows_merge(manager, "row_level_repair_max_fragments_size", "1000")

async def live_update_config(manager: ScyllaClusterManager, servers: list[ServerInfo], key: str, value: str):
    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, servers, deadline = time.time() + 60)
    await asyncio.gather(*[cql.run_async("UPDATE system.config SET value=%s WHERE name=%s", [value, key], host=host) for host in hosts])

async def config_auto_repair(manager, servers, ks, table, auto_repair_enabled, auto_repair_threshold, config_per_table = False):
    if not config_per_table:
        await live_update_config(manager, servers, 'auto_repair_threshold_default_in_seconds', str(auto_repair_threshold))
        await live_update_config(manager, servers, 'auto_repair_enabled_default', str(auto_repair_enabled).lower())
    else:
        cql = manager.get_cql()
        await cql.run_async(f"ALTER TABLE {ks}.{table} WITH auto_repair_enabled = {str(auto_repair_enabled).lower()} AND auto_repair_threshold_in_seconds = {auto_repair_threshold}")

async def list_auto_repair_tasks(tm: TaskManagerClient, server: ServerInfo, ks: str):
    return [t for t in await tm.list_tasks(server.ip_addr, "tablets") if t.type == "auto_repair" and t.keyspace == ks]

async def resume_paused_repairs(manager: ScyllaClusterManager, servers: list[ServerInfo], injection: str):
    await inject_error_off(manager, injection, servers)
    for s in servers:
        await manager.api.message_injection(s.ip_addr, injection)

async def pause_repairs_and_start_auto_repair(manager: ScyllaClusterManager, tm: TaskManagerClient, servers: list[ServerInfo], ks: str, injection: str):
    """Pause tablet repairs with the injection, turn on auto repair with a one second threshold and wait for an auto repair to be in progress."""
    await inject_error_on(manager, injection, servers)
    await config_auto_repair(manager, servers, ks, "test", auto_repair_enabled=True, auto_repair_threshold=1)
    while not await list_auto_repair_tasks(tm, servers[0], ks):
        await asyncio.sleep(0.1)

@use_cluster(NoFlushCacheRefreshNodes)
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_user_repair_waits_for_auto_repair(manager: ScyllaClusterManager):
    """A user repair request on a tablet under auto repair is queued, not rejected.

    Pause tablet repairs in repair_tablet_repair_task_impl_run, turn on auto
    repair and wait for an auto repair to be in progress. A request for all
    tokens is accepted and sits in pending_repair_request on the tablets
    under auto repair. Once repairs resume, the auto repair of such a tablet
    finishes before its user repair starts, and every tablet is repaired
    once under the user task id.
    """
    servers, cql, hosts, ks, table_id = await create_table_for_repair(manager)
    tm = TaskManagerClient(manager.api)
    injection = "repair_tablet_repair_task_impl_run"
    nr_tablets = 8

    await pause_repairs_and_start_auto_repair(manager, tm, servers, ks, injection)
    logs = [await manager.server_open_log(s.server_id) for s in servers]
    marks = [await log.mark() for log in logs]
    res = await manager.api.tablet_repair(servers[0].ip_addr, ks, "test", token="all", await_completion=False)
    task_id = res['tablet_task_id']

    await read_barrier(manager.api, servers[0].ip_addr)
    rows = await cql.run_async(f"SELECT last_token, transition, repair_task_info, pending_repair_request FROM system.tablets WHERE table_id = {table_id}", host=hosts[0])
    assert len(rows) == nr_tablets
    # The rows are in last_token order, which is the tablet id order.
    busy = [tid for tid, row in enumerate(rows)
            if row.transition == "repair" and row.repair_task_info is not None and row.repair_task_info.request_type == "auto_repair"]
    assert busy
    for tid in busy:
        assert rows[tid].pending_repair_request['tablet_task_id'] == task_id

    await resume_paused_repairs(manager, servers, injection)
    await manager.api.wait_task(servers[0].ip_addr, task_id)

    finished = 0
    for log, mark in zip(logs, marks):
        finished += len(await log.grep(r"Finished tablet repair .*request_type=user_repair", from_mark=mark))
    assert finished == nr_tablets

    # The auto repair of a busy tablet finished before its user repair
    # started. Both lines come from the coordinator; they are collected
    # from all logs and ordered by timestamp in case the coordinator moved.
    for tid in busy:
        gid = f"{table_id}:{tid}"
        auto_finished = re.compile(rf"Finished tablet repair .*tablet={gid} .*request_type=auto_repair")
        user_initiated = re.compile(rf"Initiating tablet repair .*tablet={gid} request_type=user_repair")
        lines = []
        for log, mark in zip(logs, marks):
            lines += [line for line, _ in await log.grep(rf"{auto_finished.pattern}|{user_initiated.pattern}", from_mark=mark)]
        lines.sort(key=lambda line: line.split()[1:3])
        kinds = ["auto" if auto_finished.search(line) else "user" for line in lines]
        assert "user" in kinds, f"no user repair of tablet {gid} was initiated"
        assert "auto" in kinds and kinds.index("auto") < kinds.index("user"), f"{gid}: {lines}"
    await config_auto_repair(manager, servers, ks, "test", AUTO_REPAIR_ENABLED_DEFAULT, AUTO_REPAIR_THRESHOLD_DEFAULT_IN_SECONDS)
    await inject_error_off(manager, injection, servers)
    await cql.run_async(f"DROP KEYSPACE {ks}")

@use_cluster(NoFlushCacheRefreshNodes)
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_user_repair_pending_abort(manager: ScyllaClusterManager):
    """Aborting a user repair request removes it from the tablets where it is still pending.

    Pause tablet repairs in repair_tablet_repair_task_impl_run, turn on auto
    repair and wait for an auto repair to be in progress. A request for all
    tokens is queued and its task is aborted: no tablet carries the request
    in either slot afterwards, and the paused auto repairs still finish.
    """
    servers, cql, hosts, ks, table_id = await create_table_for_repair(manager)
    tm = TaskManagerClient(manager.api)
    injection = "repair_tablet_repair_task_impl_run"

    await pause_repairs_and_start_auto_repair(manager, tm, servers, ks, injection)
    logs = [await manager.server_open_log(s.server_id) for s in servers]
    marks = [await log.mark() for log in logs]
    res = await manager.api.tablet_repair(servers[0].ip_addr, ks, "test", token="all", await_completion=False)
    task_id = res['tablet_task_id']

    await read_barrier(manager.api, servers[0].ip_addr)
    pending = await load_tablet_pending_repair_requests(cql, hosts[0], table_id)
    assert task_id in [info['tablet_task_id'] for info in pending.values()]

    await manager.api.abort_task(servers[0].ip_addr, task_id)
    await read_barrier(manager.api, servers[0].ip_addr)
    assert not await load_tablet_pending_repair_requests(cql, hosts[0], table_id)
    infos = await load_tablet_repair_task_infos(cql, hosts[0], table_id)
    assert task_id not in [str(info.tablet_task_id) for info in infos.values()]

    await resume_paused_repairs(manager, servers, injection)
    async def auto_repair_finished():
        for log, mark in zip(logs, marks):
            if await log.grep(r"Finished tablet repair .*request_type=auto_repair", from_mark=mark):
                return True
        return False
    while not await auto_repair_finished():
        await asyncio.sleep(0.1)
    await config_auto_repair(manager, servers, ks, "test", AUTO_REPAIR_ENABLED_DEFAULT, AUTO_REPAIR_THRESHOLD_DEFAULT_IN_SECONDS)
    await inject_error_off(manager, injection, servers)
    await cql.run_async(f"DROP KEYSPACE {ks}")

@use_cluster(RepairNodes)
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_user_repair_await_completion_split(manager: ScyllaClusterManager):
    """A repair call with await_completion returns only after both tablets of a split finish.

    Hold repair plans with tablet_skip_repair_plan and issue a request for
    all tokens with await_completion. Split the table by raising
    min_tablet_count, so each new tablet carries the request, then let only
    the right tablets (odd ids) repair.
    The call must still be waiting; once the left tablets repair too, it
    returns and every tablet was repaired under the request.
    """
    servers, cql, hosts, ks, table_id = await create_table_for_repair(manager)
    nr_tablets = 8
    logs = [await manager.server_open_log(s.server_id) for s in servers]
    marks = [await log.mark() for log in logs]

    async def finished_user_repairs():
        n = 0
        for log, mark in zip(logs, marks):
            n += len(await log.grep(r"Finished tablet repair .*request_type=user_repair", from_mark=mark))
        return n

    await inject_error_on(manager, "tablet_skip_repair_plan", servers)
    call = asyncio.create_task(manager.api.tablet_repair(servers[0].ip_addr, ks, "test", token="all", await_completion=True))
    while True:
        assert not call.done(), f"repair call returned early: {call.result()}"
        await read_barrier(manager.api, servers[0].ip_addr)
        if len(await load_tablet_pending_repair_requests(cql, hosts[0], table_id)) == nr_tablets:
            break
        await asyncio.sleep(0.1)

    mark = await logs[0].mark()
    await cql.run_async(f"ALTER TABLE {ks}.test WITH tablets = {{'min_tablet_count': {2 * nr_tablets}}}")
    await logs[0].wait_for("Detected tablet split for table", from_mark=mark)
    await read_barrier(manager.api, servers[0].ip_addr)
    assert len(await load_tablet_pending_repair_requests(cql, hosts[0], table_id)) == 2 * nr_tablets

    left = ",".join(str(tid) for tid in range(0, 2 * nr_tablets, 2))
    await inject_error_on(manager, "tablet_repair_skip_sched", servers, params={'value': left})
    await inject_error_off(manager, "tablet_skip_repair_plan", servers)
    while await finished_user_repairs() < nr_tablets:
        await asyncio.sleep(0.1)
    await read_barrier(manager.api, servers[0].ip_addr)
    await asyncio.sleep(1)
    assert not call.done(), f"repair call returned with the left tablets still pending: {call.result()}"

    await inject_error_off(manager, "tablet_repair_skip_sched", servers)
    await asyncio.wait_for(call, timeout=300)
    assert await finished_user_repairs() == 2 * nr_tablets
    await cql.run_async(f"DROP KEYSPACE {ks}")

@use_cluster(NoFlushCacheRefreshNodes)
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_auto_repair(manager: ScyllaClusterManager):
    servers, cql, hosts, ks, table_id = await create_table_for_repair(manager)

    # Enable auto repair
    await config_auto_repair(manager, servers, ks, "test", True, 1)

    map1 = {}
    map2 = {}

    timeout = 300
    start = time.time()
    while True:
        map1 = await load_tablet_repair_time(cql, hosts[0:1], table_id)
        logger.info(f'map1={map1}')
        has_repair_time = True
        for k, v in map1.items():
            if v == None:
              has_repair_time = False
        if has_repair_time:
            break;
        duration = time.time() - start
        # check the first auto repair is finished in less than 5 minutes
        assert duration < timeout
        time.sleep(1)

    start = time.time()
    while True:
        map2 = await load_tablet_repair_time(cql, hosts[0:1], table_id)
        logger.info(f'map1={map1}, map2={map2}')
        repair_time_updated = True
        for k, v in map2.items():
            if map1[k] >= v:
                repair_time_updated = False
        if repair_time_updated:
            break
        duration = time.time() - start
        # check the second auto repair is finished in less than 5 minutes
        assert duration < timeout
        time.sleep(1)
    await config_auto_repair(manager, servers, ks, "test", AUTO_REPAIR_ENABLED_DEFAULT, AUTO_REPAIR_THRESHOLD_DEFAULT_IN_SECONDS)
    await cql.run_async(f"DROP KEYSPACE {ks}")

async def check_has_repair_time(cql, hosts, table_id, timeout = 300):
    timeout = 300
    start = time.time()
    while True:
        m = await load_tablet_repair_time(cql, hosts[0:1], table_id)
        has_repair_time = True
        for k, v in m.items():
            if v == None:
              has_repair_time = False
        if has_repair_time:
            break;
        duration = time.time() - start
        assert duration < timeout
        time.sleep(1)

async def test_tablet_auto_repair_cfg_enable(manager: ScyllaClusterManager):
    cmdline = ["--auto-repair-enabled-default", "1",  "--auto-repair-threshold-default-in-seconds", "1"]
    servers, cql, hosts, ks, table_id = await create_table_insert_data_for_repair(manager, cmdline=cmdline, fast_stats_refresh=True, disable_flush_cache_time=True)
    # Check repair is executed
    await check_has_repair_time(cql, hosts[0:1], table_id)

@use_cluster(AutoRepairNodes)
async def test_tablet_auto_repair_cfg_disable_per_table_enable(manager: ScyllaClusterManager):
    servers, cql, hosts, ks, table_id = await create_table_for_repair(manager)

    # Enable auto repair for the table only
    await config_auto_repair(manager, servers, ks, "test", auto_repair_enabled=True, auto_repair_threshold=1, config_per_table=True)

    # Check repair is executed
    await check_has_repair_time(cql, hosts[0:1], table_id)
    await cql.run_async(f"DROP KEYSPACE {ks}")

async def test_tablet_auto_repair_cfg_disable_cluster_enable(manager: ScyllaClusterManager):
    cmdline = ["--auto-repair-enabled-default", "0",  "--auto-repair-threshold-default-in-seconds", "1"]
    servers, cql, hosts, ks, table_id = await create_table_insert_data_for_repair(manager, cmdline=cmdline, fast_stats_refresh=True, disable_flush_cache_time=True)

    # Enable auto repair at cluster scope
    await cql.run_async("ALTER CLUSTER WITH auto_repair_enabled = true")
    await cql.run_async("ALTER CLUSTER WITH auto_repair_threshold_in_seconds = 1")

    # Check repair is executed
    await check_has_repair_time(cql, hosts[0:1], table_id)

@use_cluster(AutoRepairNodes)
async def test_tablet_auto_repair_cfg_enable_per_table_disable(manager: ScyllaClusterManager):
    """
    A table-scope auto_repair_enabled = false override wins over a yaml default that
    enables auto repair.

    Steps: start with auto repair disabled in yaml, disable it explicitly for the
    test table, then enable it in yaml on every node. A control table in the same
    keyspace gets repaired, which shows the scheduler is running, while the test
    table never gets a repair_time.
    """
    servers, cql, hosts, ks, table_id = await create_table_for_repair(manager)

    await cql.run_async(f"CREATE TABLE {ks}.control (pk int PRIMARY KEY, c int)")
    await cql.run_async(f"INSERT INTO {ks}.control (pk, c) VALUES (1, 1)")
    control_id = await manager.get_table_id(ks, "control")

    await config_auto_repair(manager, servers, ks, "test", auto_repair_enabled=False, auto_repair_threshold=1, config_per_table=True)
    await live_update_config(manager, servers, 'auto_repair_enabled_default', 'true')

    await check_has_repair_time(cql, hosts[0:1], control_id)

    repair_time = await load_tablet_repair_time(cql, hosts[0:1], table_id)
    assert all(v is None for v in repair_time.values()), f"auto repair ran on a table that disables it: {repair_time}"
    await live_update_config(manager, servers, 'auto_repair_enabled_default', 'false')
    await cql.run_async(f"DROP KEYSPACE {ks}")

@use_cluster(AutoRepairNeverNodes)
async def test_tablet_auto_repair_size_based_trigger(manager: ScyllaClusterManager):
    """The size-based trigger repairs a tablet whose unrepaired data has grown past a
    fraction of the tablet, well before the time-based threshold would fire."""
    servers, cql, hosts, ks, table_id = await create_table_for_repair(manager)

    # Load stats only account for sstables, so the inserted data has to reach disk before the
    # trigger can see it as unrepaired.
    await asyncio.gather(*[manager.api.keyspace_flush(s.ip_addr, ks, "test") for s in servers])

    # Every sstable is unrepaired at this point, so the unrepaired fraction is 1.0 and any
    # threshold below that selects the tablet.
    await cql.run_async(f"ALTER TABLE {ks}.test WITH auto_repair_enabled = true "
                        f"AND auto_repair_threshold_size_fraction = 0.5 "
                        f"AND auto_repair_threshold_min_size_in_bytes = 1")

    await check_has_repair_time(cql, hosts[0:1], table_id)
    await cql.run_async(f"DROP KEYSPACE {ks}")

async def count_repair_planning_rounds(manager, servers):
    """How many repair plans each server has built so far, to be passed to
    wait_for_repair_planning_rounds() as a baseline. Requires the tablet_dump_repair_plan
    injection."""
    return {s.server_id: len(await (await manager.server_open_log(s.server_id)).grep(r"dump_repair_plans="))
            for s in servers}

async def wait_for_repair_planning_rounds(manager, servers, count, base):
    """Wait until some server has built a repair plan `count` more times than it had in
    `base`, so that a test asserting that nothing was selected knows the planner actually ran
    and declined under the settings the test applied after taking that baseline. Counting
    from node start instead would let rounds that predate the settings satisfy the wait.
    Requires the tablet_dump_repair_plan injection."""
    async def enough_rounds():
        counts = await count_repair_planning_rounds(manager, servers)
        if any(n - base.get(server_id, 0) >= count for server_id, n in counts.items()):
            return True
        return None
    await wait_for(enough_rounds, time.time() + 60)

async def test_tablet_auto_repair_size_based_trigger_only(manager: ScyllaClusterManager):
    """A table can be repaired on size alone while a cluster-wide repair interval stands: it
    sets its own interval to 0, which disables the time-based trigger for it, and a fraction,
    which is then the only thing that can select its tablets.

    The cluster-wide interval is set so large that it could not fire here anyway; what the
    test shows is that disabling the interval per table does not disable auto repair for it,
    the size-based trigger still applying."""
    cmdline = ["--auto-repair-enabled-default", "0",
               "--auto-repair-threshold-default-in-seconds", str(AUTO_REPAIR_THRESHOLD_NEVER_IN_SECONDS)]
    servers, cql, hosts, ks, table_id = await create_table_insert_data_for_repair(
            manager, cmdline=cmdline, fast_stats_refresh=True, disable_flush_cache_time=True)

    await asyncio.gather(*[manager.api.keyspace_flush(s.ip_addr, ks, "test") for s in servers])

    await cql.run_async(f"ALTER CLUSTER WITH auto_repair_threshold_in_seconds = {AUTO_REPAIR_THRESHOLD_NEVER_IN_SECONDS}")
    await cql.run_async(f"ALTER TABLE {ks}.test WITH auto_repair_enabled = true "
                        f"AND auto_repair_threshold_in_seconds = 0 "
                        f"AND auto_repair_threshold_size_fraction = 0.5 "
                        f"AND auto_repair_threshold_min_size_in_bytes = 1")

    await check_has_repair_time(cql, hosts[0:1], table_id)

async def test_tablet_unrepaired_sizes_reported_only_where_used(manager: ScyllaClusterManager):
    """A node measures the unrepaired size of a table's tablets only while the size-based
    trigger can fire for the table: with auto repair enabled and a fraction above 0. Measuring
    it walks every sstable of the table on each load stats refresh, which is wasted where
    nothing reads the result.

    The floor is set out of reach so that no repair runs and changes what the test looks at."""
    cmdline = ["--auto-repair-enabled-default", "0",
               "--auto-repair-threshold-default-in-seconds", str(AUTO_REPAIR_THRESHOLD_NEVER_IN_SECONDS),
               "--logger-log-level", "storage_service=debug"]
    servers, cql, hosts, ks, table_id = await create_table_insert_data_for_repair(
            manager, cmdline=cmdline, fast_stats_refresh=True, disable_flush_cache_time=True)
    logs = [await manager.server_open_log(s.server_id) for s in servers]

    async def wait_for_reported_tables(count):
        marks = [await log.mark() for log in logs]
        await asyncio.gather(*[log.wait_for(f"Reporting unrepaired tablet sizes for {count} of ", from_mark=mark, timeout=60)
                               for log, mark in zip(logs, marks)])

    # Auto repair is disabled.
    await wait_for_reported_tables(0)

    await cql.run_async(f"ALTER TABLE {ks}.test WITH auto_repair_enabled = true "
                        f"AND auto_repair_threshold_size_fraction = 0.5 "
                        f"AND auto_repair_threshold_min_size_in_bytes = {2**60}")
    await wait_for_reported_tables(1)

    # Enabled, but with the size-based trigger off.
    await cql.run_async(f"ALTER TABLE {ks}.test WITH auto_repair_threshold_size_fraction = 0")
    await wait_for_reported_tables(0)

async def last_repair_plan_triggers(manager, servers):
    """The trigger of each entry of the most recent repair plan dump, in plan order. The dump
    is written by whichever node is the topology coordinator, so every server is searched and
    the longest log of them wins. Requires the tablet_dump_repair_plan injection."""
    dumps = []
    for s in servers:
        log = await manager.server_open_log(s.server_id)
        dumps.append(await log.grep(r"dump_repair_plans="))
    newest = max(dumps, key=len)
    assert newest, "no repair plan was dumped"
    return re.findall(r"trigger=(\w+)", newest[-1][0])

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_auto_repair_plan_ordered_by_urgency(manager: ScyllaClusterManager):
    """Tablets are planned by how far past their own threshold they are, on whichever trigger
    selected them: a tablet overdue by many repair intervals is planned ahead of one the size
    trigger selected a few multiples past its fraction, however recently the latter was
    repaired.

    Only the head of a repair plan is acted on - whatever streaming capacity does not reach is
    dropped and the plan is rebuilt next round - so an order that put every size-selected
    tablet first would, on a cluster where those alone fill every round, never reach a tablet
    weeks past its interval that holds little unrepaired data. The order of the two terms
    themselves is covered by test_auto_repair_urgency in tablets_test.cc; this checks that the
    plan is built from them."""
    cmdline = ["--auto-repair-enabled-default", "0",
               "--auto-repair-threshold-default-in-seconds", str(AUTO_REPAIR_THRESHOLD_NEVER_IN_SECONDS)]
    servers, cql, hosts, ks, table_id = await create_table_insert_data_for_repair(
            manager, cmdline=cmdline, fast_stats_refresh=True, disable_flush_cache_time=True)

    # A second table that is never repaired here. Its tablets carry no repair time at all,
    # which counts as the longest possible time since the last repair: once the interval
    # selects them they are overdue by far more intervals than the first table's tablets are
    # past their fraction, which is a few multiples of it at most.
    await cql.run_async(f"CREATE TABLE {ks}.aged (pk int PRIMARY KEY, c int) WITH tombstone_gc = {{'mode':'repair'}}")
    await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.aged (pk, c) VALUES ({k}, {k})") for k in range(256)])

    await asyncio.gather(*[manager.api.keyspace_flush(s.ip_addr, ks, "test") for s in servers])

    # Repair the first table on size, which gives its tablets a recent repair time.
    await cql.run_async(f"ALTER TABLE {ks}.test WITH auto_repair_enabled = true "
                        f"AND auto_repair_threshold_size_fraction = 0.1 "
                        f"AND auto_repair_threshold_min_size_in_bytes = 1")
    await check_has_repair_time(cql, hosts[0:1], table_id)

    # Stop acting on the plans, so that the tablets selected below stay selected and the plan
    # the assertion reads does not change under it. The plan is still built and dumped every
    # round; only the scheduling of it is skipped.
    await inject_error_on(manager, "tablet_skip_repair_plan", servers)
    await inject_error_on(manager, "tablet_dump_repair_plan", servers)

    # Give the repaired table new unrepaired data, so that the size trigger selects it again
    # while its repair time is still recent.
    await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k})") for k in range(256, 512)])
    await asyncio.gather(*[manager.api.keyspace_flush(s.ip_addr, ks, "test") for s in servers])

    # Now the interval selects the second table, and size alone selects the first: the first
    # table keeps the yaml interval, which never fires, and the second disables the fraction.
    await cql.run_async(f"ALTER TABLE {ks}.aged WITH auto_repair_enabled = true "
                        f"AND auto_repair_threshold_in_seconds = 1 "
                        f"AND auto_repair_threshold_size_fraction = 0")

    # The two triggers do not start selecting on the same round. The interval selects the
    # second table as soon as the planner sees the new options, while size selects the first
    # only once every replica has reported the unrepaired size of the data flushed above,
    # measured after the repair that preceded it; how many rounds that takes depends on when
    # the next load stats refresh lands. So wait for a plan that holds both, rather than for
    # a number of rounds. Nothing acts on the plans, so once selected a tablet stays selected.
    triggers = []
    async def plan_with_both_triggers():
        nonlocal triggers
        triggers = await last_repair_plan_triggers(manager, servers)
        return triggers if "size" in triggers and "time" in triggers else None
    try:
        await wait_for(plan_with_both_triggers, time.time() + 300)
    except AssertionError as e:
        raise AssertionError(f"The plan must exercise both triggers for the order to mean anything, got {triggers}") from e
    logger.info(f'repair plan triggers={triggers}')
    assert triggers == sorted(triggers, key=lambda t: 0 if t == "time" else 1), \
            f"The tablets overdue by many intervals must be planned before the ones a few multiples past their fraction, got {triggers}"

@use_cluster(AutoRepairNeverNodes)
async def test_tablet_auto_repair_logs_trigger(manager: ScyllaClusterManager):
    """The topology coordinator logs which trigger selected each tablet it schedules for auto
    repair, with the unrepaired fraction for the size-based one and the urgency that ordered
    it. The trigger is not persisted, so this line is the only way to tell afterwards why a
    tablet was repaired when it was."""
    servers, cql, hosts, ks, table_id = await create_table_for_repair(manager)
    await cql.run_async(f"CREATE TABLE {ks}.timed (pk int PRIMARY KEY, c int) WITH tombstone_gc = {{'mode':'repair'}}")
    await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.timed (pk, c) VALUES ({k}, {k})") for k in range(256)])
    timed_id = await manager.get_table_id(ks, "timed")
    await asyncio.gather(*[manager.api.keyspace_flush(s.ip_addr, ks) for s in servers])

    async def scheduling_lines(table):
        # Written by whichever node is the topology coordinator.
        lines = []
        for s in servers:
            log = await manager.server_open_log(s.server_id)
            lines += [line for line, _ in await log.grep(rf"Scheduling tablet repair tablet={table}:\d+ request_type=auto_repair")]
        return lines

    # Size alone can select the first table, and the interval alone the second.
    # Enable the second only after the first was repaired: with a 1 second
    # interval, a tablet of the second table outranks the first table's
    # before its first repair, and again once its last repair is a few
    # seconds old. In slow builds (debug, aarch64) that holds in every round,
    # so the first table's tablets might never be scheduled (SCYLLADB-7256).
    await cql.run_async(f"ALTER TABLE {ks}.test WITH auto_repair_enabled = true "
                        f"AND auto_repair_threshold_size_fraction = 0.5 "
                        f"AND auto_repair_threshold_min_size_in_bytes = 1")
    await check_has_repair_time(cql, hosts[0:1], table_id)
    await cql.run_async(f"ALTER TABLE {ks}.timed WITH auto_repair_enabled = true "
                        f"AND auto_repair_threshold_in_seconds = 1 "
                        f"AND auto_repair_threshold_size_fraction = 0")
    await check_has_repair_time(cql, hosts[0:1], timed_id)

    by_size = await scheduling_lines(table_id)
    assert by_size, "no scheduling line for the table repaired on size"
    for line in by_size:
        assert re.search(r"request_type=auto_repair trigger=size unrepaired_fraction=[0-9.]+ urgency=[0-9.]+$", line), line

    by_time = await scheduling_lines(timed_id)
    assert by_time, "no scheduling line for the table repaired on the interval"
    for line in by_time:
        assert re.search(r"request_type=auto_repair trigger=time urgency=[0-9.]+$", line), line
    await cql.run_async(f"DROP KEYSPACE {ks}")

@use_cluster(AutoRepairNeverNodes)
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_auto_repair_size_based_trigger_below_min_size(manager: ScyllaClusterManager):
    """A tablet holding less unrepaired data than the configured floor is left to the
    time-based trigger, even though its unrepaired fraction is 1.0."""
    servers, cql, hosts, ks, table_id = await create_table_for_repair(manager)

    await asyncio.gather(*[manager.api.keyspace_flush(s.ip_addr, ks, "test") for s in servers])
    await inject_error_on(manager, "tablet_dump_repair_plan", servers)

    # The fraction alone would select every tablet; the floor is what holds them back.
    rounds_before = await count_repair_planning_rounds(manager, servers)
    await cql.run_async(f"ALTER TABLE {ks}.test WITH auto_repair_enabled = true "
                        f"AND auto_repair_threshold_size_fraction = 0.5 "
                        f"AND auto_repair_threshold_min_size_in_bytes = 1099511627776")

    # Let the planner run a few rounds with the floor in place and decline each one, rather
    # than sleeping for a guessed interval.
    await wait_for_repair_planning_rounds(manager, servers, 3, rounds_before)
    m = await load_tablet_repair_time(cql, hosts[0:1], table_id)
    logger.info(f'repair times={m}')
    assert all(v is None for v in m.values()), \
            f"No tablet should have been repaired below the size floor, got {m}"

    # Lowering the floor lets the same tablets through, which shows the floor was the only
    # thing holding them back.
    await cql.run_async(f"ALTER TABLE {ks}.test WITH auto_repair_threshold_min_size_in_bytes = 1")
    await check_has_repair_time(cql, hosts[0:1], table_id)
    await inject_error_off(manager, "tablet_dump_repair_plan", servers)
    await cql.run_async(f"DROP KEYSPACE {ks}")

async def test_tablet_auto_repair_size_based_trigger_not_repeated(manager: ScyllaClusterManager):
    """A size-triggered repair must not fire again while the load stats that triggered it are
    still in flight. Load stats are refreshed periodically, so for a whole refresh interval
    after a repair the coordinator still holds the pre-repair unrepaired sizes; without the
    sstables_repaired_at carried alongside each measurement, the balancer would keep
    re-selecting the tablet for the rest of that interval."""
    refresh_interval = 5
    cmdline = ["--auto-repair-enabled-default", "0",
               "--auto-repair-threshold-default-in-seconds", str(AUTO_REPAIR_THRESHOLD_NEVER_IN_SECONDS),
               "--tablet-load-stats-refresh-interval-in-seconds", str(refresh_interval)]
    servers, cql, hosts, ks, table_id = await create_table_insert_data_for_repair(
            manager, cmdline=cmdline, fast_stats_refresh=False, disable_flush_cache_time=True)

    await asyncio.gather(*[manager.api.keyspace_flush(s.ip_addr, ks, "test") for s in servers])

    await cql.run_async(f"ALTER TABLE {ks}.test WITH auto_repair_enabled = true "
                        f"AND auto_repair_threshold_size_fraction = 0.5 "
                        f"AND auto_repair_threshold_min_size_in_bytes = 1")

    await check_has_repair_time(cql, hosts[0:1], table_id)

    # Watch for longer than a refresh interval. Each tablet is repaired exactly once: the
    # repair clears its unrepaired data, and the stale stats that still say otherwise are
    # recognized as predating the repair and ignored.
    deadline = time.time() + 2 * refresh_interval + 2
    while time.time() < deadline:
        m = await load_tablet_sstables_repaired_at(manager, cql, servers[0], hosts[0], table_id)
        logger.info(f'sstables_repaired_at={m}')
        for token, repaired_at in m.items():
            assert repaired_at <= 1, \
                    f"Tablet {token} was repaired {repaired_at} times, expected at most one size-triggered repair"
        await asyncio.sleep(1)

def parse_repair_plans(log_line):
    """
    Parses a log line containing repair plans with diff_seconds as float.
    Format: [{key=value ...}, {key=value ...}]
    """
    # Isolate the list content between [ and ]
    start = log_line.find('[')
    end = log_line.rfind(']')

    if start == -1 or end == -1:
        return []

    list_content = log_line[start+1:end]

    # Extract individual plan strings enclosed in curly braces {}
    plan_strings = re.findall(r'\{([^}]+)\}', list_content)

    parsed_plans = []

    for plan_str in plan_strings:
        plan_data = {}
        # Extract key=value pairs within each plan
        pairs = re.findall(r'(\w+)=([^\s,]+)', plan_str)
        for key, value in pairs:
            if value.lower() == 'true':
                plan_data[key] = True
            elif value.lower() == 'false':
                plan_data[key] = False
            elif key == 'diff_seconds':
                try:
                    plan_data[key] = float(value)
                except ValueError:
                    plan_data[key] = value
            else:
                try:
                    plan_data[key] = int(value)
                except ValueError:
                    plan_data[key] = value
        parsed_plans.append(plan_data)

    return parsed_plans

def verify_sort_order(plans):
    """
    Verifies the list is sorted by:
    1. is_user_req (True first)
    2. diff_seconds (Larger first)
    """
    is_sorted = True
    for i in range(len(plans) - 1):
        curr = plans[i]
        next_p = plans[i+1]
        # Check 1: User Request Priority (True > False)
        if curr['is_user_req'] < next_p['is_user_req']:
            is_sorted = False
        # Check 2: Diff Seconds Priority (Larger > Smaller)
        elif curr['is_user_req'] == next_p['is_user_req']:
            if curr['diff_seconds'] < next_p['diff_seconds']:
                is_sorted = False
    return is_sorted

@use_cluster(NoFlushCacheRefreshNodes)
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_user_and_auto_repair_priority(manager: ScyllaClusterManager):
    servers, cql, hosts, ks, table_id = await create_table_for_repair(manager)

    # Add delay so each tablet has a differnt repair_time
    await inject_error_on(manager, "repair_tablet_repair_task_delay", servers, params={'value':'1000'})
    await manager.api.tablet_repair(servers[0].ip_addr, ks, "test", token="all", await_completion=True)

    # No delay after the first repair
    await inject_error_off(manager, "repair_tablet_repair_task_delay", servers)

    # Schedule but do not exeucte the repair plan
    await inject_error_on(manager, "tablet_skip_repair_plan", servers)

    # Enable auto repair
    await config_auto_repair(manager, servers, ks, "test", auto_repair_enabled=True, auto_repair_threshold=1)

    # Issue user repair
    res = await manager.api.tablet_repair(servers[0].ip_addr, ks, "test", token="-1", await_completion=False)
    task_id = res['tablet_task_id']

    # Dump repair plans
    logs = [await manager.server_open_log(s.server_id) for s in servers]
    marks = [await log.mark() for log in logs]
    await inject_error_on(manager, "tablet_dump_repair_plan", servers)

    async def check_repair_plan():
        # Check order in repair plan is correct
        found = False
        while True:
            for log, mark in zip(logs, marks):
                plans = await log.grep(r"dump_repair_plans=(\[.*?\])", from_mark=mark)
                for line, match in plans:
                    results = parse_repair_plans(match.group(1))
                    assert verify_sort_order(results)
                    found = True
            if found:
                break

    await check_repair_plan()

    await inject_error_off(manager, "tablet_skip_repair_plan", servers)

    await manager.api.wait_task(servers[0].ip_addr, task_id)

    await check_repair_plan()
    await inject_error_off(manager, "tablet_dump_repair_plan", servers)
    await config_auto_repair(manager, servers, ks, "test", AUTO_REPAIR_ENABLED_DEFAULT, AUTO_REPAIR_THRESHOLD_DEFAULT_IN_SECONDS)
    await cql.run_async(f"DROP KEYSPACE {ks}")
