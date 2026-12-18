#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Tests for the ALTER KEYSPACE statements which keep the system keyspaces on tablets on every rack.

The CQL session is a stand-in which answers from, and applies the statements to, a topology and
the rack lists held in memory: no Scylla process is involved.
"""

import ast
import re
from types import SimpleNamespace
from typing import Any

from test.pylib.internal_types import HostID
from test.pylib.system_keyspaces import RACK_LIST_SYSTEM_KEYSPACES, extend_system_keyspaces, shrink_system_keyspaces


class Session:
    """Token-owning nodes as {host_id: rack} of one DC, dc1, and the rack list of every system keyspace in it."""

    def __init__(self, nodes: dict[str, str], racks: list[str]) -> None:
        self.nodes = nodes
        self.rack_lists = {ks: list(racks) for ks in RACK_LIST_SYSTEM_KEYSPACES}
        self.events: list[str] = []

    async def run_async(self, query: str, host: Any = None) -> list[SimpleNamespace]:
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
        self.rack_lists[ks] = ast.literal_eval(options[1])["dc1"]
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
