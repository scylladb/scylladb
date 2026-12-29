#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""
Where new keyspaces default to tablets, as in these tests, audit and system_traces are created on
tablets with a single replica, and the operator extends them to every rack with ALTER KEYSPACE.
CREATE and ALTER KEYSPACE warn about, or with system_keyspace_rack_check = 'error' reject, a user
keyspace on tablets which replicates to a rack they do not replicate to, and an ALTER of one of them
which removes a rack a user keyspace on tablets replicates to. User keyspaces on vnodes are not checked.
"""

import logging

import pytest
from cassandra.protocol import InvalidRequest

from test.pylib.async_cql import _wrap_future
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.cluster.util import parse_replication_options


logger = logging.getLogger(__name__)

AUDIT_KS = "audit"
SYSTEM_TRACES_KS = "system_traces"
AUDIT_CFG = {"audit": "table"}
VNODES_CFG = {"tablets_mode_for_new_keyspaces": "disabled"}
CHECK_CMDLINE = ["--logger-log-level", "cluster_config_manager=debug"]
RACK_WARNING = "would replicate to racks which system keyspaces"
REMOVAL_WARNING = "would stop replicating to racks"


@pytest.fixture
async def unmanaged(manager: ScyllaClusterManager):
    """The manager, without it extending the system keyspaces to the racks of new nodes."""
    manager.manage_system_keyspaces = False
    try:
        yield manager
    finally:
        manager.manage_system_keyspaces = True


async def replication(cql, ks: str) -> dict[str, list[str] | str]:
    rows = await cql.run_async(f"SELECT replication, replication_v2 FROM system_schema.keyspaces WHERE keyspace_name = '{ks}'")
    assert len(rows) == 1, f"Keyspace {ks} not found"
    options = parse_replication_options(rows[0].replication_v2 or rows[0].replication)
    return {dc: sorted(racks) if isinstance(racks, list) else racks for dc, racks in options.items() if racks}


async def execute(cql, statement: str) -> list[str]:
    """Executes `statement` and returns its warnings."""
    future = cql.execute_async(statement)
    await _wrap_future(future)
    return list(future.warnings or [])


async def set_check(manager: ScyllaClusterManager, cql, servers, value: str | None) -> None:
    """
    Sets system_keyspace_rack_check, or resets it with None, and waits until every node uses the new value:
    the nodes pick a cluster config option up in the background. Needs CHECK_CMDLINE.
    """
    logs = [await manager.server_open_log(s.server_id) for s in servers]
    marks = [await log.mark() for log in logs]
    await cql.run_async(f"ALTER CLUSTER WITH system_keyspace_rack_check = {'null' if value is None else repr(value)}")
    # After a reset the option is either gone from the cluster scope or back at its default.
    in_cluster_scope = r"(?![^}]*\bsystem_keyspace_rack_check=(?!warn\b))" if value is None else rf"[^}}]*\bsystem_keyspace_rack_check={value}\b"
    for log, mark in zip(logs, marks):
        await log.wait_for(r"Refreshed cluster config cache, cluster scope: \{" + in_cluster_scope, from_mark=mark, timeout=60)


@pytest.mark.asyncio
async def test_system_keyspaces_start_with_one_replica(unmanaged: ScyllaClusterManager):
    """Both keyspaces are created on tablets with the rack of the first node only."""
    manager = unmanaged
    for rack in ("r1", "r2", "r3"):
        await manager.server_add(config=AUDIT_CFG, property_file={"dc": "dc1", "rack": rack})
    cql = manager.get_cql()
    for ks in (AUDIT_KS, SYSTEM_TRACES_KS):
        assert await replication(cql, ks) == {"class": "org.apache.cassandra.locator.NetworkTopologyStrategy", "dc1": ["r1"]}
        rows = await cql.run_async(f"SELECT initial_tablets FROM system_schema.scylla_keyspaces WHERE keyspace_name = '{ks}'")
        assert rows and rows[0].initial_tablets is not None, f"{ks} is not on tablets"


@pytest.mark.asyncio
async def test_system_keyspaces_on_vnodes_without_tablets_by_default(manager: ScyllaClusterManager):
    """Where new keyspaces default to vnodes, the keyspaces are created as before and nothing is checked."""
    servers = [await manager.server_add(config=VNODES_CFG, property_file={"dc": "dc1", "rack": rack}) for rack in ("r1", "r2")]
    cql = manager.get_cql()
    assert await replication(cql, SYSTEM_TRACES_KS) == {"class": "org.apache.cassandra.locator.SimpleStrategy", "replication_factor": "2"}
    warnings = await execute(cql, "CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 2} AND tablets = {'enabled': true}")
    assert not any(RACK_WARNING in w for w in warnings), warnings
    assert len(servers) == 2


@pytest.mark.asyncio
async def test_test_framework_follows_racks(manager: ScyllaClusterManager):
    """The test framework extends the keyspaces to new racks and shrinks them off removed ones."""
    servers = [await manager.server_add(config=AUDIT_CFG, property_file={"dc": "dc1", "rack": rack}) for rack in ("r1", "r2", "r3")]
    cql = manager.get_cql()
    for ks in (AUDIT_KS, SYSTEM_TRACES_KS):
        assert (await replication(cql, ks))["dc1"] == ["r1", "r2", "r3"]
    await manager.decommission_node(servers[2].server_id)
    await manager.server_add(config=AUDIT_CFG, property_file={"dc": "dc2", "rack": "r1"})
    for ks in (AUDIT_KS, SYSTEM_TRACES_KS):
        options = await replication(cql, ks)
        assert (options["dc1"], options["dc2"]) == (["r1", "r2"], ["r1"])


@pytest.mark.asyncio
async def test_user_keyspace_check(unmanaged: ScyllaClusterManager):
    """
    A user keyspace on tablets replicating to a rack a system keyspace lacks gets a warning, or with
    system_keyspace_rack_check = 'error' is rejected, until both system keyspaces are extended to the rack.
    An ALTER is checked on the racks it adds. A user keyspace on vnodes is not checked.
    """
    manager = unmanaged
    servers = [await manager.server_add(config=AUDIT_CFG, cmdline=CHECK_CMDLINE, property_file={"dc": "dc1", "rack": rack}) for rack in ("r1", "r2")]
    cql = manager.get_cql()
    for ks in (AUDIT_KS, SYSTEM_TRACES_KS):
        assert (await replication(cql, ks))["dc1"] == ["r1"]

    # A rack list within the racks of the system keyspaces.
    warnings = await execute(cql, "CREATE KEYSPACE ks1 WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['r1']}")
    assert not any(RACK_WARNING in w for w in warnings), warnings

    # A numeric replication factor reaching r2, the default is a warning.
    warnings = await execute(cql, "CREATE KEYSPACE ks2 WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 2}")
    assert any(RACK_WARNING in w and SYSTEM_TRACES_KS in w and "r2" in w for w in warnings), warnings
    assert (await replication(cql, "ks2"))["dc1"] == ["r1", "r2"]

    await execute(cql, "CREATE KEYSPACE ks4 WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['r1', 'r2']}")

    # A keyspace on vnodes reaching r2 is not checked.
    warnings = await execute(cql, "CREATE KEYSPACE ks_vnodes_nts WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 2}"
                                  " AND tablets = {'enabled': false}")
    assert not any(RACK_WARNING in w for w in warnings), warnings

    await set_check(manager, cql, servers, "error")
    try:
        await cql.run_async("CREATE KEYSPACE ks_vnodes_simple WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"
                            " AND tablets = {'enabled': false}")
        with pytest.raises(InvalidRequest, match=RACK_WARNING):
            await cql.run_async("CREATE KEYSPACE ks3 WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['r2']}")
        with pytest.raises(InvalidRequest, match=RACK_WARNING):
            await cql.run_async("ALTER KEYSPACE ks1 WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['r1', 'r2']}")
        assert (await replication(cql, "ks1"))["dc1"] == ["r1"]

        # ks4 already replicates to r2. An ALTER which adds no rack is accepted, also one which takes it off r2;
        # adding r2 back is rejected.
        await cql.run_async("ALTER KEYSPACE ks4 WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['r1', 'r2']}")
        await cql.run_async("ALTER KEYSPACE ks4 WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['r1']}")
        with pytest.raises(InvalidRequest, match=RACK_WARNING):
            await cql.run_async("ALTER KEYSPACE ks4 WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['r1', 'r2']}")
        assert (await replication(cql, "ks4"))["dc1"] == ["r1"]

        # Extending one of the system keyspaces to r2 is not enough, the error names the other one.
        await cql.run_async(f"ALTER KEYSPACE {SYSTEM_TRACES_KS} WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['r1', 'r2']}}")
        with pytest.raises(InvalidRequest, match=f"system keyspaces {AUDIT_KS} do not replicate to"):
            await cql.run_async("CREATE KEYSPACE ks3 WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['r2']}")

        # Once the operator extends both, the statements are accepted.
        await cql.run_async(f"ALTER KEYSPACE {AUDIT_KS} WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['r1', 'r2']}}")
        await cql.run_async("CREATE KEYSPACE ks3 WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['r2']}")
        await cql.run_async("ALTER KEYSPACE ks1 WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['r1', 'r2']}")

        # Removing r2 from system_traces while user keyspaces replicate to it is rejected...
        with pytest.raises(InvalidRequest, match=REMOVAL_WARNING):
            await cql.run_async(f"ALTER KEYSPACE {SYSTEM_TRACES_KS} WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['r1']}}")
        assert (await replication(cql, SYSTEM_TRACES_KS))["dc1"] == ["r1", "r2"]
    finally:
        await set_check(manager, cql, servers, None)

    # ... and with the default, executed with a warning naming them, but not the keyspaces on vnodes.
    warnings = await execute(cql, f"ALTER KEYSPACE {SYSTEM_TRACES_KS} WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['r1']}}")
    assert any(REMOVAL_WARNING in w and all(ks in w for ks in ("ks1", "ks2", "ks3")) for w in warnings), warnings
    assert not any("ks_vnodes" in w for w in warnings), warnings
    assert (await replication(cql, SYSTEM_TRACES_KS))["dc1"] == ["r1"]


@pytest.mark.asyncio
async def test_user_keyspace_check_new_dc(unmanaged: ScyllaClusterManager):
    """A user keyspace replicating to a DC which the system keyspaces do not replicate to is warned about."""
    manager = unmanaged
    await manager.server_add(config=AUDIT_CFG, property_file={"dc": "dc1", "rack": "r1"})
    await manager.server_add(config=AUDIT_CFG, property_file={"dc": "dc2", "rack": "r1"})
    cql = manager.get_cql()
    warnings = await execute(cql, "CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 1, 'dc2': 1}")
    assert any(RACK_WARNING in w and "dc2: [r1]" in w for w in warnings), warnings
    for sys_ks in (AUDIT_KS, SYSTEM_TRACES_KS):
        await cql.run_async(f"ALTER KEYSPACE {sys_ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['r1'], 'dc2': ['r1']}}")
    warnings = await execute(cql, "ALTER KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['r1'], 'dc2': ['r1']}")
    assert not any(RACK_WARNING in w for w in warnings), warnings
