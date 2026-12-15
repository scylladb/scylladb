#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""
Keeps the system keyspaces which start on tablets with a single replica (audit and
system_traces, see service/rack_list_system_keyspaces.hh) replicated to every token-owning
rack, as the operator of a real cluster is expected to: the cluster manager extends them after
it starts nodes, and shrinks them before it removes the last node of a rack.
"""

import asyncio
import logging
import time
from typing import Awaitable, Callable, Collection

from cassandra.cluster import NoHostAvailable  # type: ignore # pylint: disable=no-name-in-module
from cassandra.cluster import Session as CassandraSession  # type: ignore # pylint: disable=no-name-in-module
from cassandra.pool import Host  # type: ignore # pylint: disable=no-name-in-module

from test.pylib.internal_types import HostID


logger = logging.getLogger(__name__)

RACK_LIST_SYSTEM_KEYSPACES = ("audit", "system_traces")

# ALTER KEYSPACE errors after which the state is read again and the next step is retried: an RF
# change of the keyspace, or another global topology request, is in progress, or a concurrent
# caller changed the keyspace since it was read, so that the statement would drop a DC or replace
# a rack which that caller added.
RETRIABLE_ERRORS = ("please retry", "retry altering", "Only one DC's RF can be changed at a time",
                    "Attempted to implicitly drop replicas", "replacing racks unsupported")

ALTER_TIMEOUT = 600

# How long a SELECT is retried while the session has no host to send it to.
NO_HOST_TIMEOUT = 60


def _parse_replication(replication: dict[str, str]) -> dict[str, list[str] | str]:
    """Expands a flattened replication map, {"dc1:0": "r1", "dc1:1": "r2"} into {"dc1": ["r1", "r2"]}."""
    result: dict[str, list[str] | str] = {}
    lists: dict[str, dict[int, str]] = {}
    for key, value in replication.items():
        if ':' in key:
            dc, index = key.split(':', 1)
            lists.setdefault(dc, {})[int(index)] = value
        else:
            result[key] = value
    for dc, racks in lists.items():
        result[dc] = [racks[i] for i in sorted(racks) if i >= 0]
    return result


async def _select(cql: CassandraSession, query: str, host: Host | None = None) -> list:
    """
    Runs the query, again while the session has no host to send it to. The session finds out that
    a node which was restarted has closed its connections only when a statement fails on them, so
    the first statement after the restart of the only node it can use fails.
    """
    deadline = time.time() + NO_HOST_TIMEOUT
    while True:
        try:
            return list(await cql.run_async(query, host=host))
        except NoHostAvailable as e:
            if time.time() > deadline:
                raise
            logger.info("Retrying %s: %s", query, e)
            await asyncio.sleep(0.2)


async def _token_owning_racks(cql: CassandraSession, excluded: Collection[HostID] = (),
                              host: Host | None = None) -> dict[str, set[str]]:
    """The racks of every DC which have a normal token-owning node, leaving out the nodes in `excluded`."""
    left_out = {str(host_id) for host_id in excluded}
    rows = await _select(cql, "SELECT host_id, datacenter, rack, node_state, num_tokens FROM system.topology WHERE key = 'topology'", host)
    racks: dict[str, set[str]] = {}
    for row in rows:
        if row.node_state == "normal" and row.num_tokens and str(row.host_id) not in left_out:
            racks.setdefault(row.datacenter, set()).add(row.rack)
    return racks


async def _rack_lists(cql: CassandraSession, host: Host | None = None) -> dict[str, dict[str, list[str]]]:
    """The rack lists, per DC, of the system keyspaces above which exist and use tablets with rack lists."""
    result = {}
    for ks in RACK_LIST_SYSTEM_KEYSPACES:
        rows = await _select(cql, f"SELECT initial_tablets FROM system_schema.scylla_keyspaces WHERE keyspace_name = '{ks}'", host)
        if not rows or rows[0].initial_tablets is None:
            continue
        rows = await _select(cql, f"SELECT replication, replication_v2 FROM system_schema.keyspaces WHERE keyspace_name = '{ks}'", host)
        if not rows:
            continue
        options = _parse_replication(rows[0].replication_v2 or rows[0].replication)
        options.pop("class", None)
        if all(isinstance(racks, list) for racks in options.values()):
            result[ks] = options
    return result


def _alter_statement(ks: str, rack_lists: dict[str, list[str]]) -> str:
    replication = ", ".join(f"'{dc}': [{', '.join(repr(r) for r in racks)}]" for dc, racks in sorted(rack_lists.items()))
    return f"ALTER KEYSPACE \"{ks}\" WITH replication = {{'class': 'NetworkTopologyStrategy', {replication}}}"


async def _alter(cql: CassandraSession, statement: str, deadline: float, host: Host | None = None) -> None:
    """Runs the statement. After a retriable error it returns as well, for the caller to read the state again."""
    logger.info("%s", statement)
    try:
        await cql.run_async(statement, host=host)
    except Exception as e:  # pylint: disable=broad-exception-caught
        if not any(err in str(e) for err in RETRIABLE_ERRORS) or time.time() > deadline:
            raise
        logger.info("Retrying with the state read again: %s", e)
        await asyncio.sleep(0.5)


async def _change_racks(cql: CassandraSession, barrier: Callable[[], Awaitable[None]], change,
                        excluded: Collection[HostID] = (), host: Host | None = None,
                        before_alter: Callable[[], Awaitable[None]] | None = None) -> None:
    """
    Applies `change` to the rack lists of the system keyspaces, one rack at a time, as ALTER KEYSPACE
    allows. change(owners, rack_lists) returns the next (dc, rack, add) to apply to rack_lists, or None.
    Each step re-reads the state after barrier(), which makes every node see the latest topology and
    schema, so that concurrent callers converge. The statements go to `host` if given, and
    before_alter() runs once, before the first ALTER KEYSPACE.
    """
    deadline = time.time() + ALTER_TIMEOUT
    for ks in RACK_LIST_SYSTEM_KEYSPACES:
        while True:
            await barrier()
            owners = await _token_owning_racks(cql, excluded, host)
            rack_lists = (await _rack_lists(cql, host)).get(ks)
            if rack_lists is None:
                break
            step = change(owners, rack_lists)
            if step is None:
                break
            dc, rack, add = step
            racks = list(rack_lists.get(dc, []))
            if add:
                racks.append(rack)
            else:
                racks.remove(rack)
            if before_alter is not None:
                await before_alter()
                before_alter = None
            await _alter(cql, _alter_statement(ks, {**rack_lists, dc: racks}), deadline, host)


async def extend_system_keyspaces(cql: CassandraSession, barrier: Callable[[], Awaitable[None]]) -> None:
    """Adds every token-owning rack which the system keyspaces on tablets do not replicate to yet."""
    def next_missing(owners, rack_lists):
        for dc, racks in sorted(owners.items()):
            for rack in sorted(racks):
                if rack not in rack_lists.get(dc, []):
                    return dc, rack, True
        return None
    await _change_racks(cql, barrier, next_missing)


async def shrink_system_keyspaces(cql: CassandraSession, barrier: Callable[[], Awaitable[None]],
                                  host_id: HostID, dc: str, rack: str, ignored_dead: Collection[HostID] = (),
                                  host: Host | None = None,
                                  before_alter: Callable[[], Awaitable[None]] | None = None) -> None:
    """
    Removes rack `rack` of DC `dc` from the system keyspaces on tablets if node `host_id` is its
    last token-owning node, before the node is decommissioned or removed. The dead nodes which a
    removenode ignores, `ignored_dead`, do not count as token owners: they cannot take over the
    replicas of the removed node. A keyspace whose only replica is in the rack is first extended
    to another rack, if there is one.
    See _change_racks() for `host` and `before_alter`.
    """
    def next_lost(owners, rack_lists):
        if rack in owners.get(dc, set()) or rack not in rack_lists.get(dc, []):
            return None
        if sum(len(racks) for racks in rack_lists.values()) <= 1:
            for other_dc, other_racks in sorted(owners.items()):
                for other_rack in sorted(other_racks):
                    return other_dc, other_rack, True
            return None
        return dc, rack, False
    await _change_racks(cql, barrier, next_lost, excluded=[host_id, *ignored_dead], host=host, before_alter=before_alter)
