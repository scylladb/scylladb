# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# The enforce_rack_list cluster config option requires every tablet keyspace to use rack lists.

import time
from pathlib import Path

import pytest
from cassandra.protocol import ConfigurationException, InvalidRequest  # type: ignore # pylint: disable=no-name-in-module

from test import TOP_SRC_DIR
from test.cluster.util import CLUSTER_CONFIGS_QUERY, get_replication, get_topology_coordinator, reconnect_driver, wait_for_config_map_value_on_hosts
from test.pylib.rest_client import HTTPError, inject_error_one_shot
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.scylla_server import ScyllaVersionDescription, get_current_version_description
from test.pylib.util import wait_for, wait_for_cql_and_get_hosts, wait_for_feature


# test.py enables rf_rack_valid_keyspaces, which also turns a numeric replication factor into a
# rack list. Disable it, so that only enforce_rack_list decides.
YAML_FALSE = {"rf_rack_valid_keyspaces": False, "enforce_rack_list": False}
YAML_TRUE = {"rf_rack_valid_keyspaces": False, "enforce_rack_list": True}
RACK1 = {"dc": "dc1", "rack": "rack1"}
THREE_RACKS = [{"dc": "dc1", "rack": f"rack{i}"} for i in (1, 2, 3)]
FEATURE = "CLUSTER_CONFIG_ENFORCE_RACK_LIST"
# The initial cluster config that the installed scylla.yaml names.
SHIPPED_INITIAL_CONFIG = {"initial_cluster_config_file": str(TOP_SRC_DIR / "conf" / "initial-cluster-config.cql")}


def create_keyspace(name: str, rf: int) -> str:
    return (f"CREATE KEYSPACE {name} WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {rf}}}"
            " AND tablets = {'enabled': true}")


def to_rack_list(name: str, racks: list[str]) -> str:
    return f"ALTER KEYSPACE {name} WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': {racks}}}"


def old_version(suppressed_features: str) -> dict:
    """Config that makes a node act like a version without the given features (separated by ';')."""
    return {"error_injections_at_startup": [{"name": "suppress_features", "value": suppressed_features}]}


async def finish_upgrade(manager: ScyllaClusterManager, servers):
    """Restart every node as the new version and wait until the cluster has the option."""
    for server in servers:
        await manager.server_update_config(server.server_id, "error_injections_at_startup", [])
    await manager.rolling_restart(servers)
    await manager.driver_connect()
    cql, hosts = await manager.get_ready_cql(servers)
    deadline = time.time() + 60
    for host in hosts:
        await wait_for_feature(FEATURE, cql, host, deadline)
    return cql, hosts


async def test_new_cluster_enforces_rack_lists(manager: ScyllaClusterManager) -> None:
    """A cluster created with the shipped initial cluster config enforces rack lists from the
    start. CREATE KEYSPACE turns a numeric replication factor into a rack list, so a cluster with
    one rack allows only replication factor 1, and a keyspace cannot move from vnodes to tablets."""
    server = await manager.server_add(config=YAML_FALSE | SHIPPED_INITIAL_CONFIG | {"num_tokens": 16}, property_file=RACK1)
    cql, _ = await manager.get_ready_cql([server])

    await cql.run_async(create_keyspace("ks", 1))
    assert get_replication(cql, "ks")["dc1"] == ["rack1"]
    with pytest.raises(ConfigurationException, match=r"Replication factor 2 exceeds the number of racks \(1\) in dc dc1"):
        await cql.run_async(create_keyspace("ks_rf2", 2))

    await cql.run_async("CREATE KEYSPACE ks_vnodes WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}"
                        " AND tablets = {'enabled': false}")
    await cql.run_async("CREATE TABLE ks_vnodes.t (pk int PRIMARY KEY)")
    with pytest.raises(HTTPError, match="Cannot migrate keyspace ks_vnodes to tablets: the enforce_rack_list option is enabled"):
        await manager.api.create_vnode_tablet_migration(server.ip_addr, "ks_vnodes")


async def test_alter_cluster_enforce_rack_list(manager: ScyllaClusterManager) -> None:
    """ALTER CLUSTER turns enforce_rack_list on only when every tablet keyspace uses rack lists.
    Removing the value turns enforcement off, as before any value was stored."""
    server = await manager.server_add(config=YAML_FALSE, property_file=RACK1)
    cql, hosts = await manager.get_ready_cql([server])
    await cql.run_async("ALTER CLUSTER WITH enforce_rack_list = false")
    await cql.run_async(create_keyspace("ks", 1))
    assert get_replication(cql, "ks")["dc1"] == "1"

    with pytest.raises(InvalidRequest, match="Cannot set 'enforce_rack_list' to true: keyspaces ks use numeric replication factors"):
        await cql.run_async("ALTER CLUSTER WITH enforce_rack_list = true")

    await cql.run_async("ALTER KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['rack1']}")
    await cql.run_async("ALTER CLUSTER WITH enforce_rack_list = true")
    await wait_for_config_map_value_on_hosts(cql, hosts, CLUSTER_CONFIGS_QUERY, [], "enforce_rack_list", "true")

    await cql.run_async("ALTER CLUSTER WITH enforce_rack_list = null")
    await cql.run_async(create_keyspace("ks2", 1))
    assert get_replication(cql, "ks2")["dc1"] == "1"


@pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")
async def test_alter_cluster_waits_for_rf_change(manager: ScyllaClusterManager) -> None:
    """The topology coordinator builds the replication of a pending RF change with the value it
    reads when it gets to the change, so ALTER CLUSTER cannot change the value until then. A
    statement that keeps the value, such as the one in a replayed schema dump, is accepted."""
    servers = await manager.servers_add(2, property_file=[RACK1, {"dc": "dc1", "rack": "rack2"}])
    cql, _ = await manager.get_ready_cql(servers)
    await cql.run_async("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['rack1']}"
                        " AND tablets = {'enabled': true}")

    host_ids = [await manager.get_host_id(server.server_id) for server in servers]
    coordinator = servers[host_ids.index(str(await get_topology_coordinator(manager)))]
    injection = await inject_error_one_shot(manager.api, coordinator.ip_addr, "pause-before-handling-keyspace-rf-change")
    rf_change = cql.run_async("ALTER KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['rack1', 'rack2']}")
    await manager.api.wait_for_injection_enter(coordinator.ip_addr, "pause-before-handling-keyspace-rf-change")
    with pytest.raises(InvalidRequest, match="Cannot change 'enforce_rack_list' while an RF change for keyspace ks is ongoing"):
        await cql.run_async("ALTER CLUSTER WITH enforce_rack_list = true")
    await cql.run_async("ALTER CLUSTER WITH enforce_rack_list = false")

    await injection.message()
    await rf_change
    await cql.run_async("ALTER CLUSTER WITH enforce_rack_list = true")


@pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")
async def test_ddl_follows_the_value_committed_before_it(manager: ScyllaClusterManager) -> None:
    """Each node applies a new value in the background. CREATE KEYSPACE right after ALTER CLUSTER
    must follow the new value, even while the node has not applied it yet."""
    server = await manager.server_add(config=YAML_FALSE, property_file=RACK1)
    cql, _ = await manager.get_ready_cql([server])

    # The node applies every cluster option in one pass, so once system.config shows the
    # tablets_per_shard_goal set after it, enforce_rack_list = false is applied too.
    await cql.run_async("ALTER CLUSTER WITH enforce_rack_list = false")
    await cql.run_async("ALTER CLUSTER WITH tablets_per_shard_goal = 200")

    async def goal_applied():
        rows = await cql.run_async("SELECT value FROM system.config WHERE name = 'tablets_per_shard_goal'")
        return rows[0].value == "200" or None
    await wait_for(goal_applied, time.time() + 60)

    injection = await inject_error_one_shot(manager.api, server.ip_addr, "pause-cluster-config-refresh")
    await cql.run_async("ALTER CLUSTER WITH enforce_rack_list = true")
    await manager.api.wait_for_injection_enter(server.ip_addr, "pause-cluster-config-refresh")
    await cql.run_async(create_keyspace("ks", 1))
    assert get_replication(cql, "ks")["dc1"] == ["rack1"]
    await injection.message()


async def test_vnodes_to_tablets_migration_needs_enforce_rack_list_false(manager: ScyllaClusterManager) -> None:
    """A keyspace keeps its numeric replication factor when it moves from vnodes to tablets, so
    the move is refused while the cluster enforces rack lists, and enforcement cannot be turned
    on while a keyspace moves."""
    server = await manager.server_add(config=YAML_FALSE | {"num_tokens": 16}, property_file=RACK1)
    cql, _ = await manager.get_ready_cql([server])
    await cql.run_async("ALTER CLUSTER WITH enforce_rack_list = true")
    await cql.run_async("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}"
                        " AND tablets = {'enabled': false}")
    await cql.run_async("CREATE TABLE ks.t (pk int PRIMARY KEY)")

    with pytest.raises(HTTPError, match="Cannot migrate keyspace ks to tablets: the enforce_rack_list option is enabled"):
        await manager.api.create_vnode_tablet_migration(server.ip_addr, "ks")

    await cql.run_async("ALTER CLUSTER WITH enforce_rack_list = false")
    await manager.api.create_vnode_tablet_migration(server.ip_addr, "ks")
    with pytest.raises(InvalidRequest, match="Cannot set 'enforce_rack_list' to true: keyspaces ks use numeric replication factors or are moving from vnodes to tablets"):
        await cql.run_async("ALTER CLUSTER WITH enforce_rack_list = true")


async def test_describe_schema_lists_enforce_rack_list_before_keyspaces(manager: ScyllaClusterManager) -> None:
    """DESCRIBE SCHEMA lists enforce_rack_list before the keyspaces in every tier, false while no
    value is stored. WITH INTERNALS lists the other cluster options after the keyspaces. Replayed
    in that order into a cluster that enforces rack lists, the dump of a cluster that does not
    keeps its numeric replication factors."""
    server = await manager.server_add(config=YAML_FALSE, property_file=RACK1)
    cql, _ = await manager.get_ready_cql([server])
    await cql.run_async("ALTER CLUSTER WITH auto_repair_enabled = true")
    await cql.run_async(create_keyspace("ks", 1))

    plain_dump = [(row.type, row.name, row.create_statement) for row in cql.execute("DESC SCHEMA")]
    assert plain_dump[0] == ("cluster_config", "cluster", "ALTER CLUSTER WITH enforce_rack_list = false;")
    dump = [(row.type, row.name, row.create_statement) for row in cql.execute("DESC SCHEMA WITH INTERNALS")]
    enforce_row = ("schema_prerequisite", "cluster", "ALTER CLUSTER WITH enforce_rack_list = false;")
    other_cluster_row = ("cluster_config", "cluster", "ALTER CLUSTER WITH auto_repair_enabled = true;")
    create_ks = next(statement for row_type, name, statement in dump if row_type == "keyspace" and name == "ks")
    keyspace_row = ("keyspace", "ks", create_ks)
    assert dump.index(enforce_row) == 0
    assert dump.index(keyspace_row) < dump.index(other_cluster_row)

    # Restore into the same cluster, which enforces rack lists by now.
    await cql.run_async("DROP KEYSPACE ks")
    await cql.run_async("ALTER CLUSTER WITH enforce_rack_list = true")
    await cql.run_async(enforce_row[2])
    await cql.run_async(keyspace_row[2])
    assert get_replication(cql, "ks")["dc1"] == "1"


async def create_numeric_keyspace_while_enforced(manager: ScyllaClusterManager, servers, rf: int) -> None:
    """Enforce rack lists, then create the tablet keyspace ks with a numeric replication factor,
    which only an error injection allows."""
    cql = manager.get_cql()
    await cql.run_async("ALTER CLUSTER WITH enforce_rack_list = true")
    for server in servers:
        await manager.api.enable_injection(server.ip_addr, "create_with_numeric", one_shot=False)
    await cql.run_async(create_keyspace("ks", rf))
    for server in servers:
        await manager.api.disable_injection(server.ip_addr, "create_with_numeric")
    assert get_replication(cql, "ks")["dc1"] == str(rf)


async def restart_ignoring_rack_list_violations(manager: ScyllaClusterManager, server) -> None:
    """Restart a node that refuses to start, with ignore_rack_list_violations_at_startup."""
    await manager.server_stop_gracefully(server.server_id)
    with pytest.raises(RuntimeError, match="failed to start the node"):
        await manager.server_start(server.server_id)
    log = await manager.server_open_log(server.server_id)
    assert await log.grep("set ignore_rack_list_violations_at_startup and follow the steps in "
                          "https://docs.scylladb.com/manual/.*/architecture/tablets.html#enforce-rack-list-startup-recovery")
    await manager.server_stop_gracefully(server.server_id)

    await manager.server_start(server.server_id,
                               cmdline_options_override=["--ignore-rack-list-violations-at-startup", "true"])


@pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")
async def test_ignore_rack_list_violations_at_startup(manager: ScyllaClusterManager) -> None:
    """A node refuses to start while the cluster enforces rack lists and a tablet keyspace has a
    numeric replication factor. The recovery steps in docs/architecture/tablets.rst bring the
    cluster back to enforcing rack lists, and the node starts without the option."""
    servers = await manager.servers_add(3, config=YAML_FALSE, property_file=RACK1)
    cql, _ = await manager.get_ready_cql(servers)
    await create_numeric_keyspace_while_enforced(manager, servers, rf=1)
    await restart_ignoring_rack_list_violations(manager, servers[2])

    await cql.run_async("ALTER CLUSTER WITH enforce_rack_list = false")
    await cql.run_async(to_rack_list("ks", ["rack1"]))
    assert get_replication(cql, "ks")["dc1"] == ["rack1"]
    await cql.run_async("ALTER CLUSTER WITH enforce_rack_list = true")

    await manager.server_restart(servers[2].server_id)


@pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")
async def test_recover_keyspace_with_rf_above_racks(manager: ScyllaClusterManager) -> None:
    """The keyspace that keeps a node from starting has RF=3 in a datacenter with 2 racks, so no
    rack list fits its replication factor. The recovery steps in docs/architecture/tablets.rst
    lower the replication factor first, which needs enforce_rack_list turned off."""
    servers = await manager.servers_add(3, config=YAML_FALSE, property_file=[
        {"dc": "dc1", "rack": "rack1"}, {"dc": "dc1", "rack": "rack1"}, {"dc": "dc1", "rack": "rack2"}])
    cql, _ = await manager.get_ready_cql(servers)
    await create_numeric_keyspace_while_enforced(manager, servers, rf=3)
    await cql.run_async("CREATE TABLE ks.t (pk int PRIMARY KEY)")
    await restart_ignoring_rack_list_violations(manager, servers[2])

    # While rack lists are enforced, the keyspace cannot be fixed.
    lower_rf = "ALTER KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 2}"
    with pytest.raises(ConfigurationException, match="Cannot change replication factor for 'dc1' from '3' to 2, only rack list is allowed"):
        await cql.run_async(lower_rf)
    with pytest.raises(ConfigurationException, match="Cannot change replication factor from numeric to rack list and rf value at the same time"):
        await cql.run_async(to_rack_list("ks", ["rack1", "rack2"]))

    # Lower the replication factor to the number of racks, then convert it.
    await cql.run_async("ALTER CLUSTER WITH enforce_rack_list = false")
    await cql.run_async(lower_rf)
    assert get_replication(cql, "ks")["dc1"] == "2"
    await cql.run_async(to_rack_list("ks", ["rack1", "rack2"]))
    assert get_replication(cql, "ks")["dc1"] == ["rack1", "rack2"]
    await cql.run_async("ALTER CLUSTER WITH enforce_rack_list = true")

    await manager.server_restart(servers[2].server_id)


@pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")
@pytest.mark.parametrize("suppressed_features", [FEATURE, f"CLUSTER_CONFIG;{FEATURE}"],
                         ids=["without_option", "without_cluster_config"])
async def test_upgrade_ignores_yaml_enforce_rack_list(manager: ScyllaClusterManager, suppressed_features: str) -> None:
    """Nodes ignore enforce_rack_list in scylla.yaml, also while the cluster lacks the option, so
    an upgraded cluster keeps numeric keyspaces until ALTER CLUSTER turns the option on. Its nodes
    restart, and new nodes join, while a numeric keyspace exists. The cluster may come from a
    version without the option, or without cluster config at all."""
    servers = await manager.servers_add(3, config=YAML_TRUE | old_version(suppressed_features), property_file=THREE_RACKS)
    cql, _ = await manager.get_ready_cql(servers)
    await cql.run_async(create_keyspace("ks_before", 2))
    assert get_replication(cql, "ks_before")["dc1"] == "2"
    with pytest.raises(InvalidRequest, match="not yet supported by this cluster"):
        await cql.run_async("ALTER CLUSTER WITH enforce_rack_list = true")

    cql, _ = await finish_upgrade(manager, servers)
    await cql.run_async(create_keyspace("ks_after", 2))
    assert get_replication(cql, "ks_after")["dc1"] == "2"

    await manager.server_restart(servers[0].server_id)
    await manager.server_add(config=YAML_TRUE, property_file=RACK1)


async def test_upgrade_from_old_binary_keeps_numeric_keyspaces(manager: ScyllaClusterManager, scylla_binary: Path,
                                                              scylla_2026_1: ScyllaVersionDescription) -> None:
    """A cluster of a released version, which reads enforce_rack_list from scylla.yaml, stops
    enforcing rack lists when its nodes are upgraded, and enforces them again once its keyspaces
    are converted and ALTER CLUSTER turns the option on."""
    new_version = get_current_version_description(str(scylla_binary))
    servers = await manager.servers_add(3, version=scylla_2026_1, config=YAML_TRUE, property_file=THREE_RACKS)
    cql, _ = await manager.get_ready_cql(servers)
    await cql.run_async(create_keyspace("ks_old", 2))
    assert len(get_replication(cql, "ks_old")["dc1"]) == 2

    for server in servers:
        await manager.server_change_version(server.server_id, str(scylla_binary), new_version)
    cql = await reconnect_driver(manager)
    cql, hosts = await manager.get_ready_cql(servers)
    deadline = time.time() + 60
    for host in hosts:
        await wait_for_feature(FEATURE, cql, host, deadline)

    await cql.run_async(create_keyspace("ks_new", 2))
    assert get_replication(cql, "ks_new")["dc1"] == "2"
    with pytest.raises(InvalidRequest, match="keyspaces ks_new use numeric replication factors"):
        await cql.run_async("ALTER CLUSTER WITH enforce_rack_list = true")
    await cql.run_async(to_rack_list("ks_new", ["rack1", "rack2"]))
    await cql.run_async("ALTER CLUSTER WITH enforce_rack_list = true")
    await cql.run_async(create_keyspace("ks_enforced", 2))
    assert len(get_replication(cql, "ks_enforced")["dc1"]) == 2


async def test_rollback_to_old_binary_after_numeric_keyspace(manager: ScyllaClusterManager, scylla_binary: Path,
                                                             scylla_2026_1: ScyllaVersionDescription) -> None:
    """An upgraded node ignores enforce_rack_list in scylla.yaml, so a tablet keyspace created
    through it during the upgrade can have a numeric replication factor. A node rolled back to the
    released version, which reads scylla.yaml, then refuses to start until that keyspace is
    converted to rack lists, as the rollback steps in docs/architecture/tablets.rst say."""
    new_version = get_current_version_description(str(scylla_binary))
    # The rolled-back node reads the sstables that the new version wrote, in a format the released
    # version knows.
    servers = await manager.servers_add(3, version=scylla_2026_1, config=YAML_TRUE | {"sstable_format": "me"},
                                        property_file=THREE_RACKS)
    upgraded = servers[0]
    await manager.server_change_version(upgraded.server_id, str(scylla_binary), new_version)
    cql = await reconnect_driver(manager)
    upgraded_host = (await wait_for_cql_and_get_hosts(cql, [upgraded], time.time() + 60))[0]
    await cql.run_async(create_keyspace("ks", 2), host=upgraded_host)
    assert get_replication(cql, "ks")["dc1"] == "2"

    await manager.server_stop_gracefully(upgraded.server_id)
    await manager.server_switch_executable(upgraded.server_id, scylla_2026_1.path, scylla_2026_1)
    with pytest.raises(RuntimeError, match="failed to start the node"):
        await manager.server_start(upgraded.server_id)
    await manager.server_stop_gracefully(upgraded.server_id)

    # Upgrade it again, convert the keyspace with every node up, and roll back.
    await manager.server_switch_executable(upgraded.server_id, str(scylla_binary), new_version)
    await manager.server_start(upgraded.server_id)
    cql = await reconnect_driver(manager)
    await manager.get_ready_cql(servers)
    await cql.run_async(to_rack_list("ks", ["rack1", "rack2"]))
    await manager.server_change_version(upgraded.server_id, scylla_2026_1.path, scylla_2026_1)
