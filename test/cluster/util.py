#
# Copyright (C) 2022-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""
Test consistency of schema changes with topology changes.
"""
import asyncio
import glob
import json
import uuid
import logging
import functools
import math
import operator
import os
import struct
import pathlib
import shutil
import time
import re
from contextlib import asynccontextmanager, contextmanager, suppress
from copy import deepcopy
from dataclasses import dataclass, field
from enum import Enum

import pytest
from cassandra import AlreadyExists
from cassandra.cluster import ConnectionException, ConsistencyLevel, NoHostAvailable, Session, SimpleStatement  # type: ignore # pylint: disable=no-name-in-module
from cassandra.pool import Host                          # type: ignore # pylint: disable=no-name-in-module
from test.pylib.internal_types import ServerInfo, HostID, ServerNum
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.rest_client import HTTPError, get_host_api_address, read_barrier, wait_for_apply_committed
from test.pylib.util import wait_for, wait_for_cql_and_get_hosts, get_available_host, unique_name
from typing import Optional, List, Union

logger = logging.getLogger(__name__)

UUID_REGEX = re.compile(r"([0-9a-fA-F]{8}\b-[0-9a-fA-F]{4}\b-[0-9a-fA-F]{4}\b-[0-9a-fA-F]{4}\b-[0-9a-fA-F]{12})")

# A node that is rolled back out of a join may terminate on the ban notification instead of
# on its own failed request, so tests that expect a join to fail must accept either message.
BANNED_NOTIFICATION = "received notification of being banned from the cluster from"


@dataclass(frozen=True)
class FeatureConfig:
    """Describes how a test's keyspace, table and cluster config should be
    adjusted to run under a particular storage/consistency configuration.

    - ``ks_opts``: appended to the keyspace ``WITH ...`` clause.
    - ``table_opts``: appended to the ``CREATE TABLE ...`` statement.
    - ``cluster_cfg``: merged into the per-server config dict passed to
      ``manager.server_add``.
    - ``on_object_storage``: the keyspace lives on S3 or GCS rather than on the
      local filesystem.
    """
    ks_opts: str = ""
    table_opts: str = ""
    cluster_cfg: dict = field(default_factory=dict)
    on_object_storage: bool = False

    @property
    def strongly_consistent(self) -> bool:
        """True if this configuration creates a strongly-consistent keyspace.
        NOTE: it checks only global, since local strong consistency is not yet implemented.
        """
        return "consistency = 'global'" in ' '.join(self.ks_opts.split())


    def get_cluster_cfg(self, base: dict | None = None) -> dict:
        """Merge a FeatureConfig's cluster_cfg into a test's base config dict.

        List-valued keys (e.g. 'experimental_features', 'error_injections_at_startup')
        are unioned so a configuration can add features without clobbering the ones
        the test already relies on. Other keys overwrite the base value. The base
        dict is not modified; a new merged dict is returned.
        """
        merged = deepcopy(base or {})
        for key, value in self.cluster_cfg.items():
            if isinstance(value, list) and isinstance(merged.get(key), list):
                merged[key] = merged[key] + [v for v in value if v not in merged[key]]
            else:
                merged[key] = deepcopy(value)
        return merged

    @staticmethod
    def _merge_with_clause(stmt: str, opts: str) -> str:
        """Merge a WITH clause into a CQL statement, preserving validity.

        If the statement already contains a WITH clause, the option is folded in with AND.
        A trailing ';' is preserved.
        """
        if not opts:
            return stmt

        stmt = stmt.rstrip()
        has_semicolon = stmt.endswith(";")
        if has_semicolon:
            stmt = stmt[:-1].rstrip()

        # A statement can only have one WITH clause, so fold ours in with AND.
        if "with " in stmt.lower():
            opts = opts.replace(" WITH ", " AND ", 1)

        return f"{stmt}{opts}{';' if has_semicolon else ''}"

    def get_table_opts(self, create_stmt: str) -> str:
        """Append a FeatureConfig's table_opts to a CREATE TABLE statement."""
        return self._merge_with_clause(create_stmt, self.table_opts)

    def get_keyspace_opts(self, create_stmt: str) -> str:
        """Append a FeatureConfig's ks_opts to a CREATE KEYSPACE statement."""
        return self._merge_with_clause(create_stmt, self.ks_opts)


class FeatureConfigurations(Enum):
    # Servers of the version under test run with every experimental feature
    # (see make_scylla_conf()), so only the keyspace and the table have to ask
    # for strong consistency and logstor.
    EVENTUAL_CONSISTENCY = FeatureConfig()
    STRONG_CONSISTENCY = FeatureConfig(
        ks_opts=" WITH consistency = 'global'",
    )
    LOGSTOR_EVENTUAL_CONSISTENCY = FeatureConfig(
        table_opts=" WITH storage_engine = 'logstor'",
        cluster_cfg={"logstor_disk_size_in_mb":20, "logstor_file_size_in_mb":1},
    )
    # TODO: Re-evaluate existing tests for logstor + strong consistency combination
    # after it becomes supported (SCYLLADB-5759) and add a mark for it here.

    def with_marks(self, *marks):
        """Return this configuration as a pytest.param with the given marks, e.g. to skip
        only this configuration of a test while a bug is open. The enum name becomes the test id.
        """
        return pytest.param(self.value, id=self.name.lower(), marks=marks)


def feature_configs(*configs):
    """Build pytest.mark.parametrize arguments for the named configurations.
    The enum name becomes the test id. Each argument is a FeatureConfigurations
    member, or the result of with_marks() to give one configuration marks.
    """
    return [config.with_marks() if isinstance(config, FeatureConfigurations) else config for config in configs]


async def count_rows(cql, feature_config: FeatureConfig, query_template: str, ks: str, table: str, keys, partition_key: str):
    """Count rows in a table, honoring the feature config's consistency model.

    ``query_template`` must be a ``SELECT COUNT(*)`` aggregate that references
    the table as ``{ks}.{table}`` (this token is used as the insertion anchor).
    Post-FROM clauses (e.g. ``BYPASS CACHE``, ``LIMIT``) are allowed.

    Eventual-consistency keyspaces run ``query_template`` once at CL=ALL and
    return the count.

    Strongly-consistent keyspaces reject that query on two counts: CL=ALL is not
    allowed ("must use QUORUM/LOCAL_QUORUM or ONE/LOCAL_ONE"), and scans are
    rejected ("strongly consistent queries can only target a single partition").
    For those we run the same template scoped to a single partition by inserting
    ``WHERE {partition_key} = <key>`` after the table token (so clause order
    stays valid) for each key at LOCAL_QUORUM, and sum the per-partition counts.
    """

    async def run_query_with_semaphore(sem, head, sep, tail, key):
        async with sem:
            return await cql.run_async(SimpleStatement(
                    f"{head}{sep} WHERE {partition_key} = {key}{tail}",
                    consistency_level=ConsistencyLevel.LOCAL_QUORUM))

    query = query_template.format(ks=ks, table=table)
    if feature_config.strongly_consistent:
        semaphore = asyncio.Semaphore(100)
        anchor = f"{ks}.{table}"
        head, sep, tail = query.partition(anchor)
        rows = await asyncio.gather(*[run_query_with_semaphore(semaphore, head, sep, tail, key) for key in keys])
        return sum(r[0].count for r in rows)
    else:
        row = await cql.run_async(SimpleStatement(
            query,
            consistency_level=ConsistencyLevel.ALL))
        return row[0].count


async def reconnect_driver(manager: ScyllaClusterManager) -> Session:
    """Can be used as a workaround for scylladb/python-driver#295.

       When restarting a node, a pre-existing session connected to the cluster
       may reconnect to the restarted node multiple times. Even if we verify
       that the session can perform a query on that node (e.g. like `wait_for_cql`,
       which tries to select from system.local), the driver may again reconnect
       after that, and following queries may fail.

       The new session created by this function *should* not have this problem,
       although (if I remember correctly) there is no 100% guarantee; still,
       the chance of this problem appearing should be significantly decreased
       with the new session.
    """
    logging.info(f"Reconnecting driver")
    manager.driver_close()
    await manager.driver_connect()
    logging.info(f"Driver reconnected")
    cql = manager.cql
    assert(cql)
    return cql


async def get_token_ring_host_ids(manager: ScyllaClusterManager, srv: ServerInfo) -> set[str]:
    """Get the host IDs of normal token owners known by `srv`."""
    token_endpoint_map = await manager.api.client.get_json("/storage_service/tokens_endpoint", srv.ip_addr)
    normal_endpoints = {e["value"] for e in token_endpoint_map}
    logger.info(f"Normal endpoints' IPs by {srv}: {normal_endpoints}")
    host_id_map = await manager.api.client.get_json('/storage_service/host_id', srv.ip_addr)
    all_host_ids = {e["value"] for e in host_id_map}
    logger.info(f"All host IDs by {srv}: {all_host_ids}")
    normal_host_ids = {e["value"] for e in host_id_map if e["key"] in normal_endpoints}
    logger.info(f"Normal endpoints' host IDs by {srv}: {normal_host_ids}")
    return normal_host_ids


async def get_current_group0_config(manager: ScyllaClusterManager, srv: ServerInfo) -> set[tuple[str, bool]]:
    """Get the current Raft group 0 configuration known by `srv`.
       The first element of each tuple is the Raft ID of the node (which is equal to the Host ID),
       the second element indicates whether the node is a voter.
     """
    assert manager.cql
    host = (await wait_for_cql_and_get_hosts(manager.cql, [srv], time.time() + 60))[0]
    await read_barrier(manager.api, srv.ip_addr)
    group0_id = (await manager.cql.run_async(
        "select value from system.scylla_local where key = 'raft_group0_id'",
        host=host))[0].value
    config = await manager.cql.run_async(
        f"select server_id, can_vote from system.raft_state where group_id = {group0_id} and disposition = 'CURRENT'",
        host=host)
    result = {(str(m.server_id), bool(m.can_vote)) for m in config}
    logger.info(f"Group 0 members by {srv}: {result}")
    return result


async def get_topology_coordinator(manager: ScyllaClusterManager) -> HostID:
    """Get the host ID of the topology coordinator."""
    host = await get_available_host(manager.cql, time.time() + 60)
    host_address = get_host_api_address(host)
    await read_barrier(manager.api, host_address)
    # The leader can go away between the barrier and this query; wait for the next one.
    return await wait_for(lambda: manager.api.get_raft_leader(host_address), time.time() + 60, label="group0 leader")


async def get_topology_version(cql: Session, host: Host) -> int:
    rows = await cql.run_async(
        "select version from system.topology where key = 'topology'",
        host=host)
    return rows[0].version



async def check_token_ring_and_group0_consistency(manager: ScyllaClusterManager) -> None:
    """Ensure that the normal token owners and group 0 members match
       according to each currently running server.

       Note that the normal token owners and group 0 members never match
       in the presence of zero-token nodes.
    """
    servers = await manager.running_servers()
    for srv in servers:
        group0_members = await get_current_group0_config(manager, srv)
        group0_ids = {m[0] for m in group0_members}
        token_ring_ids = await get_token_ring_host_ids(manager, srv)
        assert token_ring_ids == group0_ids


async def wait_for_no_pending_topology_transition(manager: ScyllaClusterManager, deadline: float) -> None:
    """Wait until there is no pending topology transition.
    Polls system.topology until the transition_state column is null,
    indicating that the topology coordinator has finished processing the
    current operation (whether it completed successfully or was rolled back).
    """
    cql = manager.get_cql()

    async def no_transition():
        try:
            host = await get_available_host(cql, deadline)
            await read_barrier(manager.api, get_host_api_address(host))
            rs = await cql.run_async(
                "select transition_state from system.topology where key = 'topology'",
                host=host)
        except NoHostAvailable as e:
            logger.info(f"Topology transition check failed, retrying: {e}")
            return None
        except ConnectionException as e:
            logger.info(f"Topology transition check failed, retrying: {e}")
            return None
        except HTTPError as e:
            logger.info(f"Read barrier failed, retrying: {e}")
            return None

        if not rs:
            logger.warning(f"Topology transition not visible: system.topology row not found, retrying")
            return None
        if rs[0].transition_state is not None:
            logger.warning(f"Topology transition still in progress: {rs[0].transition_state}")
            return None
        return True

    await wait_for(no_transition, deadline)


async def wait_for_no_running_compactions(manager: ScyllaClusterManager,
                                          servers: List[ServerInfo],
                                          deadline: float) -> None:
    """Wait until there are no running compactions on any of the given nodes.
    Assumes autocompaction has already been disabled so no new compactions
    will be started while we wait for in-flight ones to finish.
    """
    async def no_compactions():
        for srv in servers:
            compactions = await manager.api.client.get_json(
                "/compaction_manager/compactions", host=srv.ip_addr)
            if compactions:
                return None
        return True

    await wait_for(no_compactions, deadline)


async def wait_for_token_ring_and_group0_consistency(manager: ScyllaClusterManager, deadline: float) -> None:
    """
    Weaker version of the above check.

    In the Raft-based topology, a decommissioning node is removed from group 0 after the decommission request is
    considered finished (and the token ring is updated).

    Moreover, in the gossip-based topology, the token ring is not immediately updated after
    bootstrap/replace/decommission - the normal tokens propagate through gossip.

    Take this into account and wait for the equality condition to hold, with a timeout.
    """
    servers = await manager.running_servers()
    for srv in servers:
        async def token_ring_and_group0_match():
            group0_members = await get_current_group0_config(manager, srv)
            group0_ids = {m[0] for m in group0_members}
            token_ring_ids = await get_token_ring_host_ids(manager, srv)
            diff = token_ring_ids ^ group0_ids
            if diff:
                logger.warning(f"Group 0 members and token ring members don't yet match" \
                               f" according to {srv}, symmetric difference: {diff}")
                return None
            return True
        await wait_for(token_ring_and_group0_match, deadline, period=.5)


async def find_recovery_leader_after_apply_committed(manager: ScyllaClusterManager, servers: list[ServerInfo]) -> ServerInfo:
    """Find a recovery leader for the Raft-based recovery procedure among live `servers`.

    Each server first applies all group 0 entries it knows to be committed. Then, the server with the largest
    group 0 commit index is chosen (the first one in `servers` in case of a tie).
    """
    indexes = await asyncio.gather(*(wait_for_apply_committed(manager.api, srv.ip_addr) for srv in servers))
    logging.info(f'Group 0 commit indexes of {servers}: {indexes}')
    assert all(idx > 0 for idx in indexes), f'Unexpected group 0 commit indexes of {servers}: {indexes}'
    return max(zip(servers, indexes), key=lambda p: p[1])[0]


async def delete_discovery_state_and_group0_id(cql: Session, host: Host) -> None:
    await cql.run_async("truncate table system.discovery", host=host)
    await cql.run_async("delete value from system.scylla_local where key = 'raft_group0_id'", host=host)


async def delete_raft_group_data(group_id: str, cql: Session, host: Host) -> None:
    await cql.run_async(f'delete from system.raft where group_id = {group_id}', host=host)
    await cql.run_async(f'delete from system.raft_snapshots where group_id = {group_id}', host=host)
    await cql.run_async(f'delete from system.raft_snapshot_config where group_id = {group_id}', host=host)


async def wait_for_cdc_generations_publishing(cql: Session, hosts: list[Host], deadline: float):
    for host in hosts:
        async def all_generations_published():
            topo_res = await cql.run_async("SELECT unpublished_cdc_generations FROM system.topology", host=host)
            assert len(topo_res) != 0
            unpublished_generations = topo_res[0].unpublished_cdc_generations
            return unpublished_generations is None or len(unpublished_generations) == 0 or None

        await wait_for(all_generations_published, deadline=deadline)


async def check_system_topology_and_cdc_generations_v3_consistency(manager: ScyllaClusterManager, live_hosts: list[Host], cqls: Optional[list[Session]] = None, ignored_hosts: list[Host] = []):
    # The cqls parameter is a temporary workaround for testing the recovery mode in the presence of live zero-token
    # nodes. A zero-token node requires a different cql session not to be ignored by the driver because of empty tokens
    # in the system.peers table.
    assert len(live_hosts) != 0

    logging.info(f"Nodes that will be ignored by check_system_topology_and_cdc_generations_v3_consistency: {ignored_hosts}")

    if cqls is None:
        cqls = [manager.cql] * len(live_hosts)

    live_host_ids = frozenset(host.host_id for host in live_hosts)
    ignored_host_ids = frozenset(host.host_id for host in ignored_hosts)

    topo_results = await asyncio.gather(*(cql.run_async("SELECT * FROM system.topology", host=host) for cql, host in zip(cqls, live_hosts)))

    for host, topo_res in zip(live_hosts, topo_results):
        logging.info(f"Dumping the state of system.topology as seen by {host}:")
        for row in topo_res:
            logging.info(f"  {row}")

    for cql, host, topo_res in zip(cqls, live_hosts, topo_results):
        assert len(topo_res) != 0

        for row in topo_res:
            num_tokens = 0 if row.tokens is None else len(row.tokens)
            if row.host_id in live_host_ids:
                assert row.datacenter is not None
                assert row.ignore_msb is not None
                assert row.node_state == "normal"
                assert row.num_tokens is not None
                assert row.rack is not None
                assert row.release_version is not None
                assert row.supported_features is not None
                assert row.shard_count is not None
                assert num_tokens == row.num_tokens
            else:
                assert row.host_id is not None
                assert row.host_id in ignored_host_ids
                assert row.node_state == "left"
                assert num_tokens == 0

        live_topo_res = [row for row in topo_res if row.host_id in live_host_ids]

        assert live_topo_res[0].committed_cdc_generations is not None
        committed_generations = frozenset(gen[1] for gen in live_topo_res[0].committed_cdc_generations)

        assert live_topo_res[0].fence_version is not None
        assert live_topo_res[0].upgrade_state == "done"

        assert live_host_ids == frozenset(row.host_id for row in live_topo_res)

        computed_enabled_features = functools.reduce(operator.and_, (frozenset(row.supported_features) for row in live_topo_res))
        assert live_topo_res[0].enabled_features is not None
        enabled_features = frozenset(live_topo_res[0].enabled_features)
        assert enabled_features == computed_enabled_features
        assert "SUPPORTS_CONSISTENT_TOPOLOGY_CHANGES" in enabled_features

        cdc_res = await cql.run_async("SELECT * FROM system.cdc_generations_v3", host=host)
        assert len(cdc_res) != 0

        all_generations = frozenset(row.id for row in cdc_res)
        assert committed_generations.issubset(all_generations)

        # Check that the contents fetched from the current host are the same as for other nodes
        # (ignoring the dead rows as the orphan node remover might have removed them
        # at a different time on different nodes).
        assert [row for row in topo_results[0] if row.host_id in live_host_ids] == live_topo_res

async def check_node_log_for_failed_mutations(manager: ScyllaClusterManager, server: ServerInfo):
    logging.info(f"Checking that node {server} had no failed mutations")
    log = await manager.server_open_log(server.server_id)
    occurrences = await log.grep(expr="Failed to apply mutation from", filter_expr="(TRACE|DEBUG|INFO)")
    assert len(occurrences) == 0


async def start_writes(cql: Session, rf: int, cl: ConsistencyLevel, concurrency: int = 3,
                       ks_name: Optional[str] = None, node_shutdowns: bool = False):
    logging.info(f"Starting to asynchronously write, concurrency = {concurrency}")

    stop_event = asyncio.Event()

    if ks_name is None:
        ks_name = unique_name()
    await cql.run_async(f"CREATE KEYSPACE IF NOT EXISTS {ks_name} WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {rf}}}")
    await cql.run_async(f"USE {ks_name}")
    await cql.run_async(f"CREATE TABLE IF NOT EXISTS tbl (pk int PRIMARY KEY, v int)")

    # In the test we only care about whether operations report success or not
    # and whether they trigger errors in the nodes' logs. Inserting the same
    # value repeatedly is enough for our purposes.
    stmt = SimpleStatement("INSERT INTO tbl (pk, v) VALUES (0, 0)", consistency_level=cl)

    async def do_writes(worker_id: int):
        write_count = 0
        while not stop_event.is_set():
            start_time = time.time()
            try:
                await cql.run_async(stmt)
                write_count += 1
            except NoHostAvailable as e:
                for _, err in e.errors.items():
                    # ConnectionException can be raised when the node is shutting down.
                    if not node_shutdowns or not isinstance(err, ConnectionException):
                        logger.error(f"Write started {time.time() - start_time}s ago failed: {e}")
                        raise
            except Exception as e:
                logging.error(f"Write started {time.time() - start_time}s ago failed: {e}")
                raise
            await asyncio.sleep(0.01)
        logging.info(f"Worker #{worker_id} did {write_count} successful writes")

    tasks = [asyncio.create_task(do_writes(worker_id)) for worker_id in range(concurrency)]

    async def finish():
        logging.info("Stopping write workers")
        stop_event.set()
        await asyncio.gather(*tasks)

    return finish



async def trigger_snapshot(manager, server: ServerInfo) -> None:
    cql = manager.get_cql()
    group0_id = (await cql.run_async(
        "select value from system.scylla_local where key = 'raft_group0_id'"))[0].value

    host = cql.cluster.metadata.get_host(server.ip_addr)
    await manager.api.client.post(f"/raft/trigger_snapshot/{group0_id}", host=server.ip_addr)

async def trigger_stepdown(manager, server: ServerInfo, group_id: str | None = None,
                           target_host_id: Optional[HostID] = None) -> None:
    """Make `server` step down as the leader of `group_id`, or of group0 if not given.

    Fails if `server` is not the leader of that group. If `target_host_id` is given,
    leadership is handed to that node; it must be a voter of the group other than
    `server`, otherwise the transfer cannot complete and the call fails after a timeout.
    """
    params = {}
    if group_id is not None:
        params["group_id"] = group_id
    if target_host_id is not None:
        params["target_host_id"] = target_host_id
    await manager.api.client.post("/raft/trigger_stepdown", host=server.ip_addr, params=params or None)



async def get_coordinator_host_ids(manager: ScyllaClusterManager) -> list[HostID]:
    """ Get coordinator host id from history

    Select all records with elected coordinator
    from description column in system.group0_history table and 
    return list of coordinator host ids, where
    first element in list is active coordinator
    """
    stm = SimpleStatement("select description from system.group0_history "
                          "where key = 'history' and description LIKE 'Starting new topology coordinator%' ALLOW FILTERING;")

    cql = manager.get_cql()
    result = await cql.run_async(stm)
    coordinators_ids: list[HostID] = []
    for row in result:
        coordinator_host_id = get_uuid_from_str(row.description)
        if coordinator_host_id:
            coordinators_ids.append(HostID(coordinator_host_id))
    assert len(coordinators_ids) > 0, f"No coordinator ids {coordinators_ids} were found"
    return coordinators_ids


async def get_coordinator_host(manager: ScyllaClusterManager) -> ServerInfo:
    """Get topology coordinator ServerInfo

    Queries system.group0_history to find the current topology coordinator
    host ID, then matches it against running servers.  The lookup is retried
    for up to 60 seconds because we sometimes have to wait until a new topology
    coordinator is started, for example if the function is called just after
    stopping the previous topology coordinator (see SCYLLADB-1553).
    """

    async def _find_coordinator() -> ServerInfo | None:
        coordinator_host_id = (await get_coordinator_host_ids(manager))[0]
        host_ids = []
        for s_info in await manager.running_servers():
            with suppress(Exception):
                host_ids.append(await manager.get_host_id(s_info.server_id))
                if host_ids[-1] == coordinator_host_id:
                    return s_info
        logger.warning(f"Node with host id {coordinator_host_id} was not found in cluster host ids {host_ids}")
        return None

    return await wait_for(_find_coordinator, deadline=time.time() + 60)


async def ensure_group0_leader_on(manager: ScyllaClusterManager, server: ServerInfo, timeout_seconds = 60):
    """
    Ensure that raft group0 leader runs on a given server, triggering stepdowns if necessary.
    Assumes that servers are not added concurrently.
    """
    await ensure_raft_group_leader_on(manager, server, None, timeout_seconds)

async def ensure_raft_group_leader_on(manager: ScyllaClusterManager, server: ServerInfo, group_id: Optional[str], timeout_seconds = 60):
    """
    Ensure that the leader of given raft group runs on a given server, triggering stepdowns if necessary.
    If group_id is None, then group0 is assumed as the given group.
    The given server must remain a voter throughout the duration of the call of the function.
    """
    deadline = time.time() + timeout_seconds
    servers_by_host = await manager.all_servers_by_host_id()
    desired_host_id = await manager.get_host_id(server.server_id)

    group_name = "group0" if group_id is None else f"raft group {group_id}"

    while True:
        if time.time() > deadline:
            raise RuntimeError(f"timed out")

        await read_barrier(manager.api, server.ip_addr, group_id, timeout=max(1, math.ceil(deadline - time.time())))
        coord = await manager.api.get_raft_leader(server.ip_addr, group_id)
        if coord == desired_host_id:
            break

        if coord is None:
            logger.info("no leader")
            continue

        logger.info(f"{group_name} leader is {coord}, want {desired_host_id}")
        coord_host = servers_by_host[coord]
        logger.info(
            f"{group_name}, triggering stepdown of {coord}/{coord_host.ip_addr} in favor of {desired_host_id}")
        await trigger_stepdown(manager, coord_host, group_id=group_id, target_host_id=desired_host_id)

async def get_non_coordinator_host(manager: ScyllaClusterManager) -> ServerInfo | None:
    """Get first non-coordinator ServerInfo."""

    coordinator_id = (await get_coordinator_host(manager=manager)).server_id
    return next((s_info for s_info in await manager.running_servers() if s_info.server_id != coordinator_id), None)


def get_uuid_from_str(string: str) -> str:
    """Search uuid in string"""
    uuid = ""
    if match := UUID_REGEX.search(string):
        uuid = match.group(1)
    return uuid


async def wait_new_coordinator_elected(manager: ScyllaClusterManager, previous_coordinator_id: HostID, deadline: float) -> None:
    """Wait for a node other than previous_coordinator_id to become topology coordinator

    previous_coordinator_id is the host id of the node which held the coordinator
    role and then stopped or crashed, taken from that node itself.
    """
    async def new_coordinator_elected():
        coordinators_ids = await get_coordinator_host_ids(manager)
        logger.debug(f"Coordinators ids in history: {coordinators_ids}")
        if coordinators_ids[0] != previous_coordinator_id:
            return True
        logger.warning("New coordinator was not elected, still %s, history %s",
                       previous_coordinator_id, coordinators_ids)

    await wait_for(new_coordinator_elected, deadline=deadline)

async def wipe_server_data(manager: ScyllaClusterManager, server_id: ServerNum) -> None:
    """Delete everything a stopped server has stored, except its configuration,
    so that it starts again as a new node with the same IP address and a new
    host ID, which the manager then asks the node for again.
    """
    assert server_id not in {s.server_id for s in await manager.running_servers()}, \
        f"server {server_id} must be stopped before its data is wiped"
    workdir = pathlib.Path(await manager.server_get_workdir(server_id))
    for entry in workdir.iterdir():
        if entry.name == "conf":
            continue
        if entry.is_dir():
            shutil.rmtree(entry)
        else:
            entry.unlink()
    manager.servers[server_id].forget_host_id()

def vnodes_keyspace(replication: int | str) -> str:
    """Options of a vnodes keyspace (tablets disabled) with NetworkTopologyStrategy:
    a replication factor, or the replication options as CQL ("'dc1': 1, 'dc2': 2")."""
    if isinstance(replication, int):
        replication = f"'replication_factor': {replication}"
    return f"WITH replication = {{'class': 'NetworkTopologyStrategy', {replication}}} AND tablets = {{'enabled': false}}"


async def create_new_test_keyspace(cql: Session, opts, host=None):
    """
    A utility function for creating a new temporary keyspace with given
    options.
    """
    keyspace = unique_name()
    # Use CREATE KEYSPACE IF NOT EXISTS as a workaround for
    # https://github.com/scylladb/python-driver/issues/317
    await cql.run_async(f"CREATE KEYSPACE IF NOT EXISTS {keyspace} {opts}", host=host)
    # Explicitly wait for schema agreement
    # Respect max_schema_agreement_wait so that callers using
    # disable_schema_agreement_wait() are not overridden.
    wait_time = cql.cluster.max_schema_agreement_wait
    if wait_time and wait_time > 0:
        try:
            agreed = await asyncio.get_event_loop().run_in_executor(
                None, lambda: cql.cluster.control_connection.wait_for_schema_agreement(wait_time=wait_time))
        except ConnectionException as e:
            logger.warning("wait_for_schema_agreement failed: %s", e)
        else:
            # wait_for_schema_agreement() returns False when it times out.
            # Continuing anyway would only fail later with a misleading error,
            # such as "Can't find a keyspace" from a node that did not yet
            # apply the new keyspace.
            if agreed is False:
                raise RuntimeError(f"Schema agreement not reached within {wait_time} seconds after creating keyspace {keyspace}")
    return keyspace

@asynccontextmanager
async def new_test_keyspace(manager: ScyllaClusterManager, opts, host=None):
    """
    A utility function for creating a new temporary keyspace with given
    options. It can be used in a "async with", as:
        async with new_test_keyspace(ScyllaClusterManager, '...') as keyspace:
    """
    keyspace = await create_new_test_keyspace(manager.get_cql(), opts, host)
    try:
        yield keyspace
    except:
        logger.info(f"Error happened while using keyspace '{keyspace}', the keyspace is left in place for investigation")
        raise
    else:
        # Use DROP KEYSPACE IF EXISTS as a workaround for
        # https://github.com/scylladb/python-driver/issues/317
        await manager.get_cql().run_async("DROP KEYSPACE IF EXISTS " + keyspace, host=host)

previously_used_table_names = []
@asynccontextmanager
async def new_test_table(manager: ScyllaClusterManager, keyspace, schema, extra="", host=None, reuse_tables=True):
    """
    A utility function for creating a new temporary table with a given schema.
    Because Scylla becomes slower when a huge number of uniquely-named tables
    are created and deleted (see https://github.com/scylladb/scylla/issues/7620)
    we keep here a list of previously used but now deleted table names, and
    reuse one of these names when possible.
    This function can be used in a "async with", as:
       async with create_table(cql, test_keyspace, '...') as table:
    """
    global previously_used_table_names
    if reuse_tables:
        if not previously_used_table_names:
            previously_used_table_names.append(unique_name())
        table_name = previously_used_table_names.pop()
    else:
        table_name = unique_name()
    table = keyspace + "." + table_name
    await manager.get_cql().run_async("CREATE TABLE " + table + "(" + schema + ")" + extra, host=host)
    try:
        yield table
    finally:
        await manager.get_cql().run_async("DROP TABLE " + table, host=host)
        if reuse_tables:
            previously_used_table_names.append(table_name)

@asynccontextmanager
async def new_materialized_view(manager: ScyllaClusterManager, table, select, pk, where, extra=""):
    """
    A utility function for creating a new temporary materialized view in
    an existing table.
    """
    keyspace = table.split('.')[0]
    mv = keyspace + "." + unique_name()
    await manager.get_cql().run_async(f"CREATE MATERIALIZED VIEW {mv} AS SELECT {select} FROM {table} WHERE {where} PRIMARY KEY ({pk}) {extra}")
    try:
        yield mv
    finally:
        await manager.get_cql().run_async(f"DROP MATERIALIZED VIEW {mv}")


async def keyspace_has_tablets(manager: ScyllaClusterManager, keyspace: str) -> bool:
    """
    Checks whether the given keyspace uses tablets.
    Adapted from its counterpart in the cqlpy test: cqlpy/util.py::keyspace_has_tablets.
    """
    cql = manager.get_cql()
    rows_iter = await cql.run_async(f"SELECT * FROM system_schema.scylla_keyspaces WHERE keyspace_name='{keyspace}'")
    rows = list(rows_iter)
    return len(rows) > 0 and getattr(rows[0], "initial_tablets", None) is not None


async def get_raft_log_size(cql, host) -> int:
    query = "select count(\"index\") from system.raft"
    return (await cql.run_async(query, host=host))[0][0]


async def get_raft_snap_id(cql, host) -> str:
    query = "select snapshot_id from system.raft limit 1"
    return (await cql.run_async(query, host=host))[0].snapshot_id


@contextmanager
def disable_schema_agreement_wait(cql: Session):
    """
    A context manager that temporarily disables the schema agreement wait
    for the given cql session.
    """
    assert hasattr(cql.cluster, "max_schema_agreement_wait")
    old_value = cql.cluster.max_schema_agreement_wait
    cql.cluster.max_schema_agreement_wait = 0
    try:
        yield
    finally:
        cql.cluster.max_schema_agreement_wait = old_value


ReplicationOption = Union[str, List[str]]
ReplicationOptions = dict[str, ReplicationOption]


def parse_replication_options(replication_column) -> ReplicationOptions:
    """
    Parses the value of "replication_v2" or "replication" column from system_schema.keyspaces,
    which is a flattened map of options, into an expanded map.
    Expands a flattened map like {"dc0:0": "r1", "dc0:1": "r2"} into {"dc0": ["r1", "r2"]}.
    See docs/dev/system_schema_keyspace.md
    """
    result = {}
    for key, value in replication_column.items():
        if ':' in key:
            sub_key, index_str = key.split(':', 1)
            if sub_key not in result:
                result[sub_key] = []
            index = int(index_str)
            while len(result[sub_key]) <= index:
                result[sub_key].append(None)
            if index >= 0:
                result[sub_key][index] = value
        else:
            result[key] = value
    return result


def get_replication(cql, keyspace) -> ReplicationOptions:
    """
    Returns replication options for a given keyspace.

    Example result: {"dc1": "2", "dc2": ["rack1", "rack2"]}
    """
    row = cql.execute(f"SELECT replication, replication_v2 FROM system_schema.keyspaces WHERE keyspace_name='{keyspace}'").one()
    return parse_replication_options(row.replication_v2 or row.replication)


def get_replica_count(rf: ReplicationOption) -> int:
    """
    Returns replica count corresponding to the given replication option.

    Examples:
        get_replica_count(["rack1", "rack2"]) == 2
        get_replica_count(["2"]) == 2
    """
    return len(rf) if type(rf) is list else int(rf)


def get_commitlog_segment_id(segment_name: str) -> int:
    """
    The id of a commitlog segment, taken from its name: <prefix>-<version>-<id>[.<tag>].log.
    """
    suffix = segment_name.rsplit("-", 1)[1]
    prefix = suffix.split(".", 1)[0]
    return int(prefix)


def get_commitlog_segment_alignment(path: str) -> int:
    """
    The sector size of a commitlog segment, read from its header.
    """
    segment_header_size = 24
    segment_magic = b"SCLC"

    with open(path, "rb") as f:
        header = f.read(segment_header_size)

    assert len(header) == segment_header_size, f"{path} is too short to hold a segment header"
    magic, _version, _segment_id, alignment, _checksum = struct.unpack(">IIQII", header)
    assert magic.to_bytes(4, "big") == segment_magic, f"{path} is not a commitlog segment"
    return alignment


def _commitlog_sector_has_data(file, sector: int, alignment: int) -> bool:
    """
    Whether a sector of an open segment holds anything the reader would look at.
    """
    assert sector >= 0
    file.seek(sector * alignment)
    return any(file.read(alignment))


def commitlog_sector_has_data(path: str, sector: int) -> bool:
    """
    Whether a given segment has data in a given sector.
    """
    assert sector >= 0
    alignment = get_commitlog_segment_alignment(path)
    with open(path, "rb") as f:
        return _commitlog_sector_has_data(f, sector, alignment)


def corrupt_commitlog_segment(path: str, sector: int = 1) -> None:
    """
    Damage a commitlog segment so that commitlog reports the corruption
    once it reaches `sector`. It's done via flipping the CRC at the end
    of the given sector.

    Sector 0 holds the segment header and the first entries. Tests that need
    the reader to hand out some entries before it fails should leave it alone.

    Inspired by corrupt_segment() from test/boost/commitlog_test.cc.
    """
    assert sector >= 0
    alignment = get_commitlog_segment_alignment(path)
    crc_size = 4
    # The last crc_size bytes of a sector is its CRC.
    crc_offset = (sector + 1) * alignment - crc_size

    with open(path, "r+b") as f:
        if not _commitlog_sector_has_data(f, sector, alignment):
            # Technically, flipping the bits in such a segment could work
            # in some cases, but it's not reliable. Reject it.
            pytest.fail(f"Sector {sector} of {path} holds no data")
        f.seek(crc_offset)
        stored = f.read(crc_size)
        assert len(stored) == crc_size, f"{path} is shorter than sector {sector}"
        f.seek(crc_offset)
        f.write(bytes(b ^ 0xff for b in stored))


CLUSTER_CONFIGS_QUERY = "SELECT configs FROM system_schema.scylla_clusters"
KEYSPACE_CONFIGS_QUERY = "SELECT configs FROM system_schema.scylla_keyspaces WHERE keyspace_name = %s"
TABLE_CONFIGS_QUERY = "SELECT configs FROM system_schema.scylla_tables WHERE keyspace_name = %s AND table_name = %s"


async def wait_for_config_map_value(cql, host, query: str, params: list[str], config_name: str, expected_value: str | None) -> None:
    async def configs_map_value_equal():
        rows = await cql.run_async(query, params, host=host)
        configs = (rows[0].configs if rows else None) or {}
        value = configs.get(config_name)
        if value == expected_value:
            return True
        logger.info("Observed config map value for %s: %s on host=%s expected=%s", config_name, value, host, expected_value)
        return None

    # 120s to match the schema-agreement waits of the cluster config tests:
    # debug and sanitize builds propagate schema-backed config much more
    # slowly than dev builds.
    await wait_for(configs_map_value_equal, deadline=time.time() + 120)


async def wait_for_config_map_value_on_hosts(cql, hosts, query: str, params: list[str], config_name: str, expected_value: str | None) -> None:
    await asyncio.gather(*[
        wait_for_config_map_value(cql, host, query, params, config_name, expected_value)
        for host in hosts
    ])


async def set_cluster_config(manager: ScyllaClusterManager, cql, servers: list[ServerInfo], hosts, name: str, value: str) -> None:
    """
    Sets a cluster scope option and waits until every node resolves the new value. The schema map
    holds the value before the cluster config cache, which is refreshed in the background, does.
    Needs cluster_config_manager logging at debug level.
    """
    logs = [await manager.server_open_log(s.server_id) for s in servers]
    marks = [await log.mark() for log in logs]
    await cql.run_async(f"ALTER CLUSTER WITH {name} = {value}")
    await wait_for_config_map_value_on_hosts(cql, hosts, CLUSTER_CONFIGS_QUERY, [], name, value)
    for log, mark in zip(logs, marks):
        await log.wait_for(rf"Refreshed cluster config cache.*\b{name}={value}\b", from_mark=mark, timeout=60)


_ASAN_WARNING = re.compile(r"^==\d+==WARNING: ASan .*\n?", re.MULTILINE)


def strip_asan_warnings(text: str) -> str:
    """
    Drops the warnings AddressSanitizer itself prints in debug builds (for
    example "==N==WARNING: ASan doesn't fully support makecontext/swapcontext
    functions ..."), so that a tool's stderr holds only the tool's output.
    """
    return _ASAN_WARNING.sub("", text)


async def run_nodetool(manager: ScyllaClusterManager, server: ServerInfo, *args: str,
                       check: bool = True) -> tuple[str, str, int]:
    """
    Runs "scylla nodetool <args>" against the server, the way an operator
    would, and returns its stdout, stderr (without ASan's own warnings) and
    exit code. With check=True a non-zero exit code fails the test.
    """
    exe = await manager.server_get_exe(server.server_id)
    # The host option goes before a "--", after which all arguments are positional.
    i = args.index("--") if "--" in args else len(args)
    proc = await asyncio.create_subprocess_exec(exe, "nodetool", *args[:i], "-h", server.ip_addr, *args[i:],
                                                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
    out, err = await proc.communicate()
    stdout, stderr = out.decode(), strip_asan_warnings(err.decode())
    if check:
        assert proc.returncode == 0, f"nodetool {' '.join(args)} failed ({proc.returncode}): {stderr}"
    return stdout, stderr, proc.returncode


async def get_table_dir(manager: ScyllaClusterManager, server: ServerInfo, ks: str, cf: str) -> str:
    """The data directory of table ks.cf on the server."""
    workdir = await manager.server_get_workdir(server.server_id)
    [table_dir] = glob.glob(f"{workdir}/data/{ks}/{cf}-*")
    return table_dir


async def dump_sstables(manager: ScyllaClusterManager, server: ServerInfo, ks: str, cf: str) -> list[dict]:
    """
    The partitions of all sstables of ks.cf, merged, as printed by "scylla
    sstable dump-data --merge". Like the dtests' node.dump_sstables(), the
    sstables are dumped from a snapshot (removed afterwards), with
    autocompaction of system_schema and of the table disabled meanwhile.
    """
    tag = f"sstable-dump-{uuid.uuid1()}"
    # The dtests' helper read the table's autocompaction state first.
    assert await manager.api.client.get_json(f"/column_family/autocompaction/{ks}:{cf}", host=server.ip_addr)
    await manager.api.disable_autocompaction(server.ip_addr, "system_schema")
    await manager.api.disable_autocompaction(server.ip_addr, ks, cf)
    try:
        await run_nodetool(manager, server, "snapshot", "-t", tag, f"{ks}.{cf}")
        try:
            table_dir = await get_table_dir(manager, server, ks, cf)
            data_files = glob.glob(f"{table_dir}/snapshots/{tag}/*-Data.db")
            if not data_files:
                return []
            exe = await manager.server_get_exe(server.server_id)
            # Run it outside the source tree, where no conf/scylla.yaml is found,
            # as for the dtests: the tool then enables all experimental features.
            # Not in the snapshot directory either: its schema.cql would be read as
            # the default --schema-file, while the dtests' tool falls back to the
            # schema stored in the sstable.
            proc = await asyncio.create_subprocess_exec(exe, "sstable", "dump-data", "--merge", *data_files,
                                                        cwd=table_dir,
                                                        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
            out, err = await proc.communicate()
            assert proc.returncode == 0, err.decode()
        finally:
            await run_nodetool(manager, server, "clearsnapshot", "-t", tag, ks)
        return json.loads(out)["sstables"]["anonymous"]
    finally:
        await manager.api.enable_autocompaction(server.ip_addr, ks, cf)
        await manager.api.enable_autocompaction(server.ip_addr, "system_schema")


class CassandraStressFailed(AssertionError):
    """cassandra-stress exited with an error."""


async def cassandra_stress(manager: ScyllaClusterManager, server: ServerInfo, *args: str, rf: int = 1,
                           create_keyspace: bool = True, check_end: bool = True) -> str:
    """
    Runs cassandra-stress with the given arguments (for example "write",
    "n=1000") against the server and returns its output. Like the dtests'
    stress() helper, it first creates keyspace1 with the given replication
    factor, with NetworkTopologyStrategy instead of cassandra-stress's
    default SimpleStrategy, unless create_keyspace=False; as there, a
    keyspace1 created before is left as it is.
    A non-zero exit raises CassandraStressFailed. Like the dtests'
    assert_cs_success(), the output without its log lines must also end
    with END or DONE, unless check_end=False (for "n=0", which only
    creates the schema and prints no such marker).
    """
    if create_keyspace:
        with suppress(AlreadyExists):
            await manager.get_cql().run_async("CREATE KEYSPACE keyspace1 WITH replication = "
                                              f"{{'class': 'NetworkTopologyStrategy', 'replication_factor': {rf}}}")
    proc = await asyncio.create_subprocess_exec("cassandra-stress", *args, "-node", server.ip_addr,
                                                "-mode", "native", "cql3", "user=cassandra", "password=cassandra",
                                                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)
    out, _ = await proc.communicate()
    output = out.decode()
    if proc.returncode != 0:
        raise CassandraStressFailed(f"cassandra-stress {' '.join(args)} failed: {output}")
    if check_end:
        filtered = "\n".join(line for line in output.splitlines() if not line.startswith(("INFO  [", "WARN  [", "ERROR  [")))
        assert filtered.strip().endswith(("END", "DONE")), f"cassandra-stress {' '.join(args)} did not complete: {output}"
    return output


async def stop_servers_gracefully(manager: ScyllaClusterManager) -> None:
    """
    Stops the test's running servers gracefully, as the dtests' teardown
    (ccm's cluster.stop()) did: shutdown flushes the memtables and closes
    the sstables, where the harness would otherwise kill the nodes.
    """
    for server in await manager.running_servers():
        await manager.server_stop_gracefully(server.server_id)
