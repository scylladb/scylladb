#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Tests for the ALTER KEYSPACE statements which keep the system keyspaces on tablets on every rack.

The CQL session is a stand-in which answers from, and applies the statements to, a topology and
the rack lists held in memory: no Scylla process is involved.
"""

import asyncio
import ast
import pathlib
import re
from types import SimpleNamespace
from typing import Any

from test.pylib.internal_types import HostID, ServerNum
from test.pylib.rest_client import HTTPError
from test.pylib.system_keyspaces import RACK_LIST_SYSTEM_KEYSPACES, extend_system_keyspaces, shrink_system_keyspaces
from test.pylib_test._cluster import make_cluster


class Session:
    """Token-owning nodes as {host_id: rack} of one DC, dc1, and the rack list of every system keyspace in it."""

    def __init__(self, nodes: dict[str, str], racks: list[str]) -> None:
        self.nodes = nodes
        self.rack_lists = {ks: list(racks) for ks in RACK_LIST_SYSTEM_KEYSPACES}
        self.events: list[str] = []

    async def run_async(self, query: str, host: Any = None) -> list[SimpleNamespace]:
        # Like a request to a server, let concurrent callers run in between.
        await asyncio.sleep(0)
        if "system.topology" in query:
            return [SimpleNamespace(host_id=host_id, datacenter="dc1", rack=rack, node_state="normal", num_tokens=16)
                    for host_id, rack in self.nodes.items()]
        ks = next(ks for ks in RACK_LIST_SYSTEM_KEYSPACES if f'"{ks}"' in query or f"'{ks}'" in query)
        if "scylla_keyspaces" in query:
            return [SimpleNamespace(initial_tablets=1)]
        if "system_schema.keyspaces" in query:
            replication = {"class": "NetworkTopologyStrategy"} | {f"dc1:{i}": rack for i, rack in enumerate(self.rack_lists[ks])}
            return [SimpleNamespace(replication=replication, replication_v2=None)]
        options = re.fullmatch(r"ALTER KEYSPACE .* WITH replication = (\{.*\})", query)
        assert options, query
        racks = ast.literal_eval(options[1])["dc1"]
        if unknown := set(racks) - set(self.nodes.values()):
            raise RuntimeError(f"Unrecognized rack name {unknown}")
        self.rack_lists[ks] = racks
        self.events.append(f"{ks} {self.rack_lists[ks]}")
        return []

    async def barrier(self) -> None:
        pass

    async def exclude(self) -> None:
        self.events.append("exclude")


async def test_extend_adds_the_missing_racks_one_at_a_time() -> None:
    session = Session({"a": "r1", "b": "r2", "c": "r3"}, ["r1"])
    await extend_system_keyspaces(session, session.barrier)

    assert session.events == [f"{ks} {racks}" for ks in RACK_LIST_SYSTEM_KEYSPACES for racks in (["r1", "r2"], ["r1", "r2", "r3"])]


async def test_shrink_leaves_a_rack_with_another_token_owner() -> None:
    session = Session({"a": "r1", "b1": "r2", "b2": "r2"}, ["r1", "r2"])
    await shrink_system_keyspaces(session, session.barrier, HostID("b1"), "dc1", "r2", before_alter=session.exclude)

    assert not session.events


async def test_shrink_removes_the_rack_of_its_last_token_owner() -> None:
    session = Session({"a": "r1", "b1": "r2"}, ["r1", "r2"])
    await shrink_system_keyspaces(session, session.barrier, HostID("b1"), "dc1", "r2", before_alter=session.exclude)

    assert session.events == ["exclude"] + [f"{ks} ['r1']" for ks in RACK_LIST_SYSTEM_KEYSPACES]


async def test_shrink_does_not_count_ignored_dead_nodes_as_token_owners() -> None:
    session = Session({"a": "r1", "b1": "r2", "b2": "r2"}, ["r1", "r2"])
    await shrink_system_keyspaces(session, session.barrier, HostID("b1"), "dc1", "r2", ignored_dead=[HostID("b2")],
                                  before_alter=session.exclude)

    assert session.events == ["exclude"] + [f"{ks} ['r1']" for ks in RACK_LIST_SYSTEM_KEYSPACES]


async def test_shrink_moves_the_only_replica_to_another_rack_first() -> None:
    session = Session({"a": "r1", "b1": "r2"}, ["r2"])
    await shrink_system_keyspaces(session, session.barrier, HostID("b1"), "dc1", "r2")

    assert session.events == [f"{ks} {racks}" for ks in RACK_LIST_SYSTEM_KEYSPACES for racks in (["r2", "r1"], ["r1"])]


async def test_concurrent_remove_node_calls_shrink_in_turn(tmp_path: pathlib.Path) -> None:
    """
    Two nodes, the last of their racks, removed concurrently, each ignoring the other. If both shrinks
    read the rack lists before either changes them, the second one sends lists which still have the
    rack of the first, a rack which has no node once the first removal is done. When they take turns,
    the second one must not ask to exclude the node which the first removal took out of the cluster.
    """
    session = Session({"a": "r1", "b": "r2", "c": "r3"}, ["r1", "r2", "r3"])
    session.cluster = SimpleNamespace(metadata=SimpleNamespace(all_hosts=lambda: []))  # type: ignore[attr-defined]
    host_ids = {1: "a", 2: "b", 3: "c"}
    racks = dict(session.nodes)

    cluster = make_cluster(tmp_path)
    servers, api = cluster.servers, cluster.api

    async def get_host_id(server_id: ServerNum) -> HostID:
        return HostID(host_ids[server_id])

    async def exclude_node(ip: str, host_ids: list[HostID]) -> None:
        # Like the API, refuse a node which is not in the cluster, e.g. one removed already.
        if gone := [h for h in host_ids if h not in session.nodes]:
            raise HTTPError("exclude_node", 400, {}, None, f"Host ID {gone[0]} does not belong to this cluster")
        session.events.append(f"exclude {','.join(host_ids)}")

    async def remove_node(initiator_id: ServerNum, server_id: ServerNum, **kwargs: Any) -> None:
        del session.nodes[host_ids[server_id]]
        session.events.append(f"removed {host_ids[server_id]}")

    cluster.cql = session  # type: ignore[assignment]
    cluster.servers = {n: SimpleNamespace(ip_addr=f"127.0.0.{n}", server_info=lambda n=n: SimpleNamespace(
        datacenter="dc1", rack=racks[host_ids[n]])) for n in host_ids}  # type: ignore[assignment]
    cluster.api = SimpleNamespace(exclude_node=exclude_node)  # type: ignore[assignment]
    cluster.get_host_id = get_host_id  # type: ignore[method-assign]
    cluster._remove_node = remove_node  # type: ignore[method-assign]
    cluster._driver_update = lambda: None  # type: ignore[method-assign]
    try:
        await asyncio.gather(
            cluster.remove_node(ServerNum(1), ServerNum(2), ignore_dead=[HostID("c")], wait_dead=False),
            cluster.remove_node(ServerNum(1), ServerNum(3), ignore_dead=[HostID("b")], wait_dead=False))
    finally:
        cluster.cql = None
        cluster.servers, cluster.api = servers, api
        await cluster.recycle()

    assert [e for e in session.events if e.split()[0] in RACK_LIST_SYSTEM_KEYSPACES] == \
        [f"{ks} {racks}" for racks in (["r1", "r3"], ["r1"]) for ks in RACK_LIST_SYSTEM_KEYSPACES]
    # The second shrink runs after the first removal: it excludes only the node which is still in the cluster.
    after_first_removal = session.events[session.events.index("removed b") + 1:]
    assert [e for e in after_first_removal if e.startswith("exclude")] == ["exclude c"]
