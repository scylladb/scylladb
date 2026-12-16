# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

import asyncio
import glob
import logging
import os
import time
from pathlib import Path

import pytest
from cassandra.protocol import ConfigurationException, InvalidRequest, SyntaxException  # type: ignore # pylint: disable=no-name-in-module

from test import TOP_SRC_DIR
from test.cluster.util import reconnect_driver, wait_for_config_map_value, wait_for_config_map_value_on_hosts, \
    CLUSTER_CONFIGS_QUERY, KEYSPACE_CONFIGS_QUERY, TABLE_CONFIGS_QUERY
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.rest_client import read_barrier
from test.pylib.scylla_server import EXPERIMENTAL_FEATURES_IN_ALL_VERSIONS, ScyllaVersionDescription, \
    get_current_version_description
from test.pylib.util import wait_for, wait_for_feature


logger = logging.getLogger(__name__)


def get_old_scylla_version(scylla_binary: Path, fallback: ScyllaVersionDescription) -> tuple[Path, ScyllaVersionDescription]:
    scylla_binary = Path(scylla_binary)
    old_scylla_binary = scylla_binary.with_name("scylla.no.cluster.config")
    if old_scylla_binary.exists():
        # Like the 2026.1 fallback, the old binary may predate features of the default list.
        config = {'experimental_features': list(EXPERIMENTAL_FEATURES_IN_ALL_VERSIONS)}
        return old_scylla_binary, ScyllaVersionDescription(path=str(old_scylla_binary), config=config, argv=[])

    return Path(fallback.path), fallback


async def get_schema_version(manager: ScyllaClusterManager, server) -> str:
    version = await manager.api.client.get_json("/storage_service/schema_version", host=server.ip_addr)
    assert isinstance(version, str) and len(version) > 0
    return version


async def wait_for_schema_agreement(manager: ScyllaClusterManager, servers, deadline: float) -> str:
    """Wait until every given server reports the same schema version and return it.

    Used as an end-to-end liveness check for a mixed-version cluster (a cluster-config-aware
    node joined to cluster-config-unaware nodes before the CLUSTER_CONFIG
    feature is enabled): the cluster must converge on a single schema version. Note that
    with GROUP0_SCHEMA_VERSIONING the reported version is a persisted group0 state-id rather
    than a locally computed digest, so this guards overall schema-propagation liveness, not
    the digest gating in isolation (see the C++ tests for that).
    """
    async def schema_versions_agree():
        for srv in servers:
            await read_barrier(manager.api, srv.ip_addr)
        versions = await asyncio.gather(*(get_schema_version(manager, srv) for srv in servers))
        if len(set(versions)) == 1:
            return versions[0]
        logger.info("Schema versions do not yet agree: %s", dict(zip((s.server_id for s in servers), versions)))
        return None

    return await wait_for(schema_versions_agree, deadline)


@pytest.mark.asyncio
async def test_cluster_config_auto_repair_table_scope_persistence(manager: ScyllaClusterManager) -> None:
    servers = [
        await manager.server_add(property_file={"dc": "dc1", "rack": "rack1"}),
        await manager.server_add(property_file={"dc": "dc1", "rack": "rack2"}),
        await manager.server_add(property_file={"dc": "dc2", "rack": "rack1"}),
    ]
    await manager.driver_connect()
    cql, hosts = await manager.get_ready_cql(servers)

    await cql.run_async("CREATE KEYSPACE ks_cfg WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}")
    await cql.run_async("CREATE TABLE ks_cfg.tbl (pk int PRIMARY KEY, v int)")

    await cql.run_async("ALTER CLUSTER WITH auto_repair_enabled = true")
    await wait_for_config_map_value_on_hosts(cql, hosts, CLUSTER_CONFIGS_QUERY, [], "auto_repair_enabled", "true")

    await cql.run_async("ALTER KEYSPACE ks_cfg WITH auto_repair_enabled = false")
    await wait_for_config_map_value_on_hosts(cql, hosts, KEYSPACE_CONFIGS_QUERY, ["ks_cfg"], "auto_repair_enabled", "false")

    await cql.run_async("ALTER TABLE ks_cfg.tbl WITH auto_repair_enabled = true")
    await wait_for_config_map_value_on_hosts(cql, hosts, TABLE_CONFIGS_QUERY, ["ks_cfg", "tbl"], "auto_repair_enabled", "true")

    await cql.run_async("ALTER TABLE ks_cfg.tbl WITH auto_repair_enabled = null")
    await wait_for_config_map_value_on_hosts(cql, hosts, TABLE_CONFIGS_QUERY, ["ks_cfg", "tbl"], "auto_repair_enabled", None)

    await cql.run_async("ALTER KEYSPACE ks_cfg WITH auto_repair_enabled = null")
    await wait_for_config_map_value_on_hosts(cql, hosts, KEYSPACE_CONFIGS_QUERY, ["ks_cfg"], "auto_repair_enabled", None)

    await cql.run_async("ALTER CLUSTER WITH auto_repair_enabled = null")
    await wait_for_config_map_value_on_hosts(cql, hosts, CLUSTER_CONFIGS_QUERY, [], "auto_repair_enabled", None)

    # The integer option follows the same chain and is stored as its canonical text.
    await cql.run_async("ALTER CLUSTER WITH auto_repair_threshold_in_seconds = 3600")
    await wait_for_config_map_value_on_hosts(cql, hosts, CLUSTER_CONFIGS_QUERY, [], "auto_repair_threshold_in_seconds", "3600")

    await cql.run_async("ALTER KEYSPACE ks_cfg WITH auto_repair_threshold_in_seconds = 7200")
    await wait_for_config_map_value_on_hosts(cql, hosts, KEYSPACE_CONFIGS_QUERY, ["ks_cfg"], "auto_repair_threshold_in_seconds", "7200")

    await cql.run_async("ALTER TABLE ks_cfg.tbl WITH auto_repair_threshold_in_seconds = 60")
    await wait_for_config_map_value_on_hosts(cql, hosts, TABLE_CONFIGS_QUERY, ["ks_cfg", "tbl"], "auto_repair_threshold_in_seconds", "60")

    with pytest.raises(ConfigurationException, match="expected 64-bit integer"):
        await cql.run_async("ALTER TABLE ks_cfg.tbl WITH auto_repair_threshold_in_seconds = 'soon'")

    await cql.run_async("ALTER TABLE ks_cfg.tbl WITH auto_repair_threshold_in_seconds = null")
    await wait_for_config_map_value_on_hosts(cql, hosts, TABLE_CONFIGS_QUERY, ["ks_cfg", "tbl"], "auto_repair_threshold_in_seconds", None)

    await cql.run_async("ALTER KEYSPACE ks_cfg WITH auto_repair_threshold_in_seconds = null")
    await wait_for_config_map_value_on_hosts(cql, hosts, KEYSPACE_CONFIGS_QUERY, ["ks_cfg"], "auto_repair_threshold_in_seconds", None)

    await cql.run_async("ALTER CLUSTER WITH auto_repair_threshold_in_seconds = null")
    await wait_for_config_map_value_on_hosts(cql, hosts, CLUSTER_CONFIGS_QUERY, [], "auto_repair_threshold_in_seconds", None)


@pytest.mark.asyncio
async def test_auto_scrub_period_reaches_existing_and_new_tables(manager: ScyllaClusterManager) -> None:
    server = await manager.server_add()
    await manager.driver_connect()
    cql, _ = await manager.get_ready_cql([server])
    log = await manager.server_open_log(server.server_id)

    await cql.run_async("CREATE KEYSPACE ks_scrub WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}")
    await cql.run_async("CREATE TABLE ks_scrub.before (pk int PRIMARY KEY)")

    mark = await log.mark()
    await cql.run_async("ALTER CLUSTER WITH auto_scrub_period_seconds = 86400")
    await log.wait_for("Automatic scrub period for ks_scrub.before set to 86400s", from_mark=mark)

    # A table created after the value was already stored still receives it: CREATE TABLE
    # writes system_schema.scylla_tables, which is itself a cluster-config table, so the
    # schema merge triggers a refresh pass and the new target has no previously delivered
    # value to compare against.
    mark = await log.mark()
    await cql.run_async("CREATE TABLE ks_scrub.after (pk int PRIMARY KEY)")
    await log.wait_for("Automatic scrub period for ks_scrub.after set to 86400s", from_mark=mark)


@pytest.mark.asyncio
async def test_auto_scrub_period_narrower_scope_wins_at_the_consumer(manager: ScyllaClusterManager) -> None:
    server = await manager.server_add()
    await manager.driver_connect()
    cql, _ = await manager.get_ready_cql([server])
    log = await manager.server_open_log(server.server_id)

    await cql.run_async("CREATE KEYSPACE ks_scrub WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}")
    await cql.run_async("CREATE TABLE ks_scrub.tbl (pk int PRIMARY KEY)")

    mark = await log.mark()
    await cql.run_async("ALTER CLUSTER WITH auto_scrub_period_seconds = 604800")
    await log.wait_for("Automatic scrub period for ks_scrub.tbl set to 604800s", from_mark=mark)

    mark = await log.mark()
    await cql.run_async("ALTER KEYSPACE ks_scrub WITH auto_scrub_period_seconds = 86400")
    await log.wait_for("Automatic scrub period for ks_scrub.tbl set to 86400s", from_mark=mark)

    mark = await log.mark()
    await cql.run_async("ALTER TABLE ks_scrub.tbl WITH auto_scrub_period_seconds = 3600")
    await log.wait_for("Automatic scrub period for ks_scrub.tbl set to 3600s", from_mark=mark)

    # 0 at table scope disables scrub for this table alone, outranking the broader scopes
    # rather than falling back to them.
    mark = await log.mark()
    await cql.run_async("ALTER TABLE ks_scrub.tbl WITH auto_scrub_period_seconds = 0")
    await log.wait_for("Automatic scrub disabled for ks_scrub.tbl", from_mark=mark)

    # Removing the table override falls back to the keyspace value.
    mark = await log.mark()
    await cql.run_async("ALTER TABLE ks_scrub.tbl WITH auto_scrub_period_seconds = null")
    await log.wait_for("Automatic scrub period for ks_scrub.tbl set to 86400s", from_mark=mark)


@pytest.mark.asyncio
async def test_auto_scrub_period_is_reapplied_after_restart(manager: ScyllaClusterManager) -> None:
    server = await manager.server_add()
    await manager.driver_connect()
    cql, _ = await manager.get_ready_cql([server])
    log = await manager.server_open_log(server.server_id)

    await cql.run_async("CREATE KEYSPACE ks_scrub WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}")
    await cql.run_async("CREATE TABLE ks_scrub.tbl (pk int PRIMARY KEY)")
    mark = await log.mark()
    await cql.run_async("ALTER TABLE ks_scrub.tbl WITH auto_scrub_period_seconds = 43200")
    await log.wait_for("Automatic scrub period for ks_scrub.tbl set to 43200s", from_mark=mark)

    # The period lives only in memory on replica::table, so a restarted node must rebuild it
    # from the stored override rather than come back with automatic scrub silently off.
    mark = await log.mark()
    await manager.server_restart(server.server_id)
    await manager.driver_connect()
    cql, _ = await manager.get_ready_cql([server])
    await log.wait_for("Automatic scrub period for ks_scrub.tbl set to 43200s", from_mark=mark)


@pytest.mark.asyncio
async def test_auto_scrub_period_rejects_invalid_values_and_node_scopes(manager: ScyllaClusterManager) -> None:
    server = await manager.server_add(property_file={"dc": "dc1", "rack": "rack1"})
    await manager.driver_connect()
    cql, _ = await manager.get_ready_cql([server])

    await cql.run_async("CREATE KEYSPACE ks_scrub WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}")
    await cql.run_async("CREATE TABLE ks_scrub.tbl (pk int PRIMARY KEY)")

    # 0 or a seconds count from one hour up to the uint32_t maximum, so no consumer has to
    # defend against a negative, unrepresentable or shorter-than-an-hour period.
    await cql.run_async("ALTER CLUSTER WITH auto_scrub_period_seconds = 4294967295")
    await cql.run_async("ALTER CLUSTER WITH auto_scrub_period_seconds = 3600")
    await cql.run_async("ALTER CLUSTER WITH auto_scrub_period_seconds = 0")
    for bad in ("-1", "1", "3599", "4294967296", "1.5"):
        with pytest.raises(ConfigurationException):
            await cql.run_async(f"ALTER TABLE ks_scrub.tbl WITH auto_scrub_period_seconds = {bad}")

    # The option is table-oriented, so the node-oriented scopes must refuse it.
    with pytest.raises(InvalidRequest):
        await cql.run_async('ALTER DATACENTER "dc1" WITH auto_scrub_period_seconds = 86400')
    with pytest.raises(InvalidRequest):
        await cql.run_async('ALTER RACK "dc1" "rack1" WITH auto_scrub_period_seconds = 86400')


async def written_sstable_versions(manager: ScyllaClusterManager, server, cql, ks: str, table: str) -> set[str]:
    """Replace the table's content with one freshly flushed row and return the versions of
    its sstables, so that only what the table writes now is reported."""
    await cql.run_async(f"TRUNCATE {ks}.{table}")
    await cql.run_async(f"INSERT INTO {ks}.{table} (pk) VALUES (0)")
    await manager.api.keyspace_flush(server.ip_addr, ks, table)
    workdir = await manager.server_get_workdir(server.server_id)
    # A data file is named <version>-<generation>-<format>-Data.db.
    data_files = glob.glob(os.path.join(workdir, "data", ks, f"{table}-*", "*-Data.db"))
    assert data_files, f"no sstables found for {ks}.{table}"
    return {os.path.basename(f).split("-", 1)[0] for f in data_files}


async def wait_for_written_sstable_versions(manager: ScyllaClusterManager, server, cql, ks: str, table: str, expected: set[str]) -> None:
    """Wait until the table writes only sstables of the expected versions. A changed format
    reaches each shard's table on its own, and the table logs it on shard 0 only, so the log
    does not tell when the other shards have it."""
    async def writes_expected_versions():
        versions = await written_sstable_versions(manager, server, cql, ks, table)
        if versions == expected:
            return True
        logger.info("%s.%s writes %s, waiting for %s", ks, table, versions, expected)
        return None

    await wait_for(writes_expected_versions, time.time() + 60)


@pytest.mark.asyncio
async def test_sstable_format_follows_the_narrowest_scope_and_falls_back_to_yaml(manager: ScyllaClusterManager) -> None:
    """sstable_format set through cluster config decides the format a table writes, the
    narrowest scope that sets it wins, and a table that no scope covers follows the node's
    scylla.yaml value."""
    server = await manager.server_add(config={"sstable_format": "mt"})
    await manager.driver_connect()
    cql, _ = await manager.get_ready_cql([server])
    log = await manager.server_open_log(server.server_id)

    await cql.run_async("CREATE KEYSPACE ks_fmt WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}")
    await cql.run_async("CREATE TABLE ks_fmt.t1 (pk int PRIMARY KEY)")
    await cql.run_async("CREATE TABLE ks_fmt.t2 (pk int PRIMARY KEY)")

    async def expect_versions(t1: str, t2: str) -> None:
        await wait_for_written_sstable_versions(manager, server, cql, "ks_fmt", "t1", {t1})
        await wait_for_written_sstable_versions(manager, server, cql, "ks_fmt", "t2", {t2})

    async def alter(statement: str, *expected_log: str) -> None:
        # The value reaches a table asynchronously, after the statement returned.
        mark = await log.mark()
        await cql.run_async(statement)
        for line in expected_log:
            await log.wait_for(line, from_mark=mark)

    await expect_versions("mt", "mt")

    await alter("ALTER CLUSTER WITH sstable_format = 'me'",
                "SSTable format for ks_fmt.t1 set to me", "SSTable format for ks_fmt.t2 set to me")
    await expect_versions("me", "me")

    await alter("ALTER KEYSPACE ks_fmt WITH sstable_format = 'mu'",
                "SSTable format for ks_fmt.t1 set to mu", "SSTable format for ks_fmt.t2 set to mu")
    await expect_versions("mu", "mu")

    await alter("ALTER TABLE ks_fmt.t1 WITH sstable_format = 'me'", "SSTable format for ks_fmt.t1 set to me")
    await expect_versions("me", "mu")

    # Removing a value falls back to the next broader scope that sets one.
    await alter("ALTER TABLE ks_fmt.t1 WITH sstable_format = null", "SSTable format for ks_fmt.t1 set to mu")
    await alter("ALTER KEYSPACE ks_fmt WITH sstable_format = null",
                "SSTable format for ks_fmt.t1 set to me", "SSTable format for ks_fmt.t2 set to me")
    await expect_versions("me", "me")

    # With no scope left, the tables follow scylla.yaml again, also when it changes.
    await alter("ALTER CLUSTER WITH sstable_format = null",
                "SSTable format for ks_fmt.t1 follows the sstable_format config option",
                "SSTable format for ks_fmt.t2 follows the sstable_format config option")
    await expect_versions("mt", "mt")
    await cql.run_async("UPDATE system.config SET value = 'mu' WHERE name = 'sstable_format'")
    await expect_versions("mu", "mu")

    # The formats which the option does not offer, and the node-oriented scopes, are refused.
    for bad in ("ms", "md", "MT", ""):
        with pytest.raises(ConfigurationException):
            await cql.run_async(f"ALTER TABLE ks_fmt.t1 WITH sstable_format = '{bad}'")
    host_id = await manager.get_host_id(server.server_id)
    with pytest.raises(InvalidRequest):
        await cql.run_async(f"ALTER NODE {host_id} WITH sstable_format = 'mt'")


@pytest.mark.asyncio
async def test_sstable_format_reaches_new_tables_and_survives_restart(manager: ScyllaClusterManager) -> None:
    """The format is kept in memory on each table, so a table created after the value was
    stored and a restarted node both have to be handed it again."""
    server = await manager.server_add(config={"sstable_format": "mt"})
    await manager.driver_connect()
    cql, _ = await manager.get_ready_cql([server])
    log = await manager.server_open_log(server.server_id)

    await cql.run_async("CREATE KEYSPACE ks_fmt WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}")
    await cql.run_async("ALTER KEYSPACE ks_fmt WITH sstable_format = 'me'")

    mark = await log.mark()
    await cql.run_async("CREATE TABLE ks_fmt.t1 (pk int PRIMARY KEY)")
    await log.wait_for("SSTable format for ks_fmt.t1 set to me", from_mark=mark)
    await wait_for_written_sstable_versions(manager, server, cql, "ks_fmt", "t1", {"me"})

    # A table dropped and created again under the same name is a new table.
    await cql.run_async("DROP TABLE ks_fmt.t1")
    mark = await log.mark()
    await cql.run_async("CREATE TABLE ks_fmt.t1 (pk int PRIMARY KEY)")
    await log.wait_for("SSTable format for ks_fmt.t1 set to me", from_mark=mark)
    await wait_for_written_sstable_versions(manager, server, cql, "ks_fmt", "t1", {"me"})

    mark = await log.mark()
    await manager.server_restart(server.server_id)
    await manager.driver_connect()
    cql, _ = await manager.get_ready_cql([server])
    await log.wait_for("SSTable format for ks_fmt.t1 set to me", from_mark=mark)
    await wait_for_written_sstable_versions(manager, server, cql, "ks_fmt", "t1", {"me"})


@pytest.mark.asyncio
async def test_rack_name_is_not_globally_unique(manager: ScyllaClusterManager) -> None:
    """Regression guard: rack names are not required to be globally unique.

    Two nodes in different datacenters are allowed to use the same rack name.
    If global uniqueness is ever enforced, the second server_add should fail.
    """
    servers = [
        await manager.server_add(property_file={"dc": "dc1", "rack": "rack1"}),
        await manager.server_add(property_file={"dc": "dc2", "rack": "rack1"}),
    ]
    await manager.driver_connect()
    _, hosts = await manager.get_ready_cql(servers)

    assert len(hosts) == 2
    assert {server.datacenter for server in servers} == {"dc1", "dc2"}
    assert {server.rack for server in servers} == {"rack1"}


@pytest.mark.asyncio
async def test_cluster_config_auto_repair_survives_restart_and_join(manager: ScyllaClusterManager) -> None:
    servers = [
        await manager.server_add(property_file={"dc": "dc1", "rack": "rack1"}),
        await manager.server_add(property_file={"dc": "dc1", "rack": "rack2"}),
    ]
    await manager.driver_connect()
    cql, hosts = await manager.get_ready_cql(servers)

    await cql.run_async("ALTER CLUSTER WITH auto_repair_enabled = true")
    await wait_for_config_map_value_on_hosts(cql, hosts, CLUSTER_CONFIGS_QUERY, [], "auto_repair_enabled", "true")

    await manager.server_restart(servers[1].server_id, wait_others=1)
    await manager.driver_connect()
    cql, hosts = await manager.get_ready_cql(servers)
    await wait_for_config_map_value_on_hosts(cql, hosts, CLUSTER_CONFIGS_QUERY, [], "auto_repair_enabled", "true")

    new_server = await manager.server_add(property_file={"dc": "dc2", "rack": "rack1"})
    servers.append(new_server)
    await manager.driver_connect()
    cql, hosts = await manager.get_ready_cql(servers)
    await wait_for_config_map_value_on_hosts(cql, hosts, CLUSTER_CONFIGS_QUERY, [], "auto_repair_enabled", "true")

    await cql.run_async("ALTER CLUSTER WITH auto_repair_enabled = null")
    await wait_for_config_map_value_on_hosts(cql, hosts, CLUSTER_CONFIGS_QUERY, [], "auto_repair_enabled", None)


# Regression test: finalizing a vnodes-to-tablets migration rebuilds keyspace_metadata
# field-by-field in topology_coordinator::finalize_migration(). If it drops config_options,
# make_create_keyspace_mutations() emits a collection tombstone for the empty map and every
# keyspace-scope override is silently erased.
@pytest.mark.asyncio
async def test_keyspace_config_survives_vnodes_to_tablets_migration(manager: ScyllaClusterManager) -> None:
    server = await manager.server_add(config={"num_tokens": 16})
    await manager.driver_connect()
    cql, hosts = await manager.get_ready_cql([server])

    await cql.run_async(
        "CREATE KEYSPACE ks_mig WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}"
        " AND tablets = {'enabled': false}")
    await cql.run_async("CREATE TABLE ks_mig.t (pk int PRIMARY KEY)")

    await cql.run_async("ALTER KEYSPACE ks_mig WITH auto_repair_enabled = false")
    await wait_for_config_map_value_on_hosts(cql, hosts, KEYSPACE_CONFIGS_QUERY, ["ks_mig"], "auto_repair_enabled", "false")

    await manager.api.create_vnode_tablet_migration(server.ip_addr, "ks_mig")
    await manager.api.upgrade_node_to_tablets(server.ip_addr)
    await manager.server_restart(server.server_id)
    await manager.driver_connect()
    cql, hosts = await manager.get_ready_cql([server])
    await manager.api.finalize_vnode_tablet_migration(server.ip_addr, "ks_mig")

    rows = await cql.run_async("SELECT initial_tablets, configs FROM system_schema.scylla_keyspaces WHERE keyspace_name = 'ks_mig'")
    assert len(rows) == 1 and rows[0].initial_tablets is not None, "keyspace still uses vnodes after finalization"
    assert (rows[0].configs or {}).get("auto_repair_enabled") == "false", \
        "keyspace-scope cluster-config override was lost by tablets migration finalization"


@pytest.mark.asyncio
async def test_mixed_version_upgrade_with_old_binary(
    manager: ScyllaClusterManager, scylla_binary: Path, scylla_2026_1: ScyllaVersionDescription,
) -> None:
    scylla_binary = Path(scylla_binary)
    _, old_scylla_version = get_old_scylla_version(scylla_binary, scylla_2026_1)
    current_version = get_current_version_description(str(scylla_binary))

    servers = await manager.servers_add(2, version=old_scylla_version)
    cql, host_list = await manager.get_ready_cql(servers)

    with pytest.raises((InvalidRequest, SyntaxException)):
        await cql.run_async("ALTER CLUSTER WITH auto_repair_enabled = true", host=host_list[0])

    await manager.server_change_version(servers[0].server_id, str(scylla_binary), current_version)
    cql = await reconnect_driver(manager)
    cql, ready_hosts = await manager.get_ready_cql(servers)

    with pytest.raises(InvalidRequest):
        await cql.run_async("ALTER CLUSTER WITH auto_repair_enabled = true", host=ready_hosts[0])

    await manager.server_change_version(servers[1].server_id, str(scylla_binary), current_version)
    cql = await reconnect_driver(manager)
    cql, ready_hosts = await manager.get_ready_cql(servers)

    await wait_for_feature("CLUSTER_CONFIG", cql, ready_hosts[0], time.time() + 60)
    await cql.run_async("ALTER CLUSTER WITH auto_repair_enabled = true", host=ready_hosts[0])
    await wait_for_config_map_value_on_hosts(cql, ready_hosts, CLUSTER_CONFIGS_QUERY, [], "auto_repair_enabled", "true")

    new_server = await manager.server_add()
    servers.append(new_server)
    cql = await reconnect_driver(manager)
    cql, ready_hosts = await manager.get_ready_cql(servers)
    await wait_for_config_map_value_on_hosts(cql, ready_hosts, CLUSTER_CONFIGS_QUERY, [], "auto_repair_enabled", "true")

    await cql.run_async("ALTER CLUSTER WITH auto_repair_enabled = null")
    await wait_for_config_map_value_on_hosts(cql, ready_hosts, CLUSTER_CONFIGS_QUERY, [], "auto_repair_enabled", None)


@pytest.mark.asyncio
async def test_mixed_version_downgrade_with_old_binary_is_rejected_after_feature_enablement(
    manager: ScyllaClusterManager, scylla_binary: Path, scylla_2026_1: ScyllaVersionDescription,
) -> None:
    scylla_binary = Path(scylla_binary)
    old_scylla_binary, old_scylla_version = get_old_scylla_version(scylla_binary, scylla_2026_1)

    # Use a sstable format that the old binary can still read: node 1 is going to be
    # downgraded below while carrying data (e.g. system_schema) written by the current
    # binary, and the current binary's default sstable_format ('mt', see
    # test/pylib/scylla_cluster.py) is newer than what 2026.1 understands.
    servers = await manager.servers_add(2, config={"sstable_format": "me"})
    cql, hosts = await manager.get_ready_cql(servers)

    await cql.run_async("ALTER CLUSTER WITH auto_repair_enabled = true", host=hosts[0])
    await wait_for_config_map_value_on_hosts(cql, hosts, CLUSTER_CONFIGS_QUERY, [], "auto_repair_enabled", "true")

    await asyncio.gather(*(wait_for_feature("CLUSTER_CONFIG", cql, host, time.time() + 60) for host in hosts))

    await manager.server_stop_gracefully(servers[0].server_id)
    await manager.server_switch_executable(servers[0].server_id, str(old_scylla_binary), old_scylla_version)
    # feature_service::check_features() rejects the first unsupported feature it finds while
    # iterating the cluster's persisted (sorted) feature set, which -- when falling back to the
    # real 2026.1 release rather than a purpose-built "no cluster config" binary -- may well be
    # some other feature enabled since 2026.1 (e.g. ALTERNATOR_STREAMS) rather than
    # CLUSTER_CONFIG itself. Match the shared "was previously enabled in the cluster"
    # wording used for both the "unknown feature" and "known but disabled feature" cases instead of
    # pinning to CLUSTER_CONFIG specifically.
    await manager.server_start(
        servers[0].server_id,
        expected_error="was previously enabled in the cluster|Feature check failed|received notification of being banned from the cluster from",
    )


@pytest.mark.asyncio
async def test_old_binary_cannot_join_after_cluster_config_feature_enablement(
    manager: ScyllaClusterManager, scylla_binary: Path, scylla_2026_1: ScyllaVersionDescription,
) -> None:
    scylla_binary = Path(scylla_binary)
    _, old_scylla_version = get_old_scylla_version(scylla_binary, scylla_2026_1)

    servers = await manager.servers_add(2)
    cql, hosts = await manager.get_ready_cql(servers)

    await cql.run_async("ALTER CLUSTER WITH auto_repair_enabled = true", host=hosts[0])
    await wait_for_config_map_value_on_hosts(cql, hosts, CLUSTER_CONFIGS_QUERY, [], "auto_repair_enabled", "true")

    await asyncio.gather(*(wait_for_feature("CLUSTER_CONFIG", cql, host, time.time() + 60) for host in hosts))

    new_server = await manager.server_add(version=old_scylla_version, start=False)
    await manager.server_start(
        new_server.server_id,
        expected_error="Feature check failed|received notification of being banned from the cluster from|Unknown feature 'CLUSTER_CONFIG' was previously enabled in the cluster",
    )


@pytest.mark.asyncio
async def test_joining_node_observes_preexisting_schema_backed_config_metadata(manager: ScyllaClusterManager) -> None:
    servers = [
        await manager.server_add(property_file={"dc": "dc1", "rack": "rack1"}),
        await manager.server_add(property_file={"dc": "dc1", "rack": "rack2"}),
    ]
    await manager.driver_connect()
    cql, hosts = await manager.get_ready_cql(servers)

    await cql.run_async("CREATE KEYSPACE ks_cfg_join WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}")
    await cql.run_async("CREATE TABLE ks_cfg_join.tbl (pk int PRIMARY KEY, v int)")
    await cql.run_async("ALTER CLUSTER WITH auto_repair_enabled = true")
    await cql.run_async("ALTER KEYSPACE ks_cfg_join WITH auto_repair_enabled = false")
    await cql.run_async("ALTER TABLE ks_cfg_join.tbl WITH auto_repair_enabled = true")

    await wait_for_config_map_value_on_hosts(cql, hosts, KEYSPACE_CONFIGS_QUERY, ["ks_cfg_join"], "auto_repair_enabled", "false")

    new_server = await manager.server_add(property_file={"dc": "dc2", "rack": "rack1"})
    servers.append(new_server)
    await manager.driver_connect()
    cql, hosts = await manager.get_ready_cql(servers)
    new_host = hosts[2]

    await wait_for_config_map_value(cql, new_host, CLUSTER_CONFIGS_QUERY, [], "auto_repair_enabled", "true")
    await wait_for_config_map_value(cql, new_host, KEYSPACE_CONFIGS_QUERY, ["ks_cfg_join"], "auto_repair_enabled", "false")
    await wait_for_config_map_value(cql, new_host, TABLE_CONFIGS_QUERY, ["ks_cfg_join", "tbl"], "auto_repair_enabled", "true")


@pytest.mark.asyncio
async def test_mixed_version_schema_agreement_before_feature_enablement(
    manager: ScyllaClusterManager, scylla_binary: Path, scylla_2026_1: ScyllaVersionDescription,
) -> None:
    """Integration regression: a cluster-config-aware node joins a cluster of
    cluster-config-unaware ("old") binaries before the CLUSTER_CONFIG
    cluster feature is enabled, and the cluster keeps working — nodes reach schema
    agreement and schema changes flow from both old and new nodes.

    The node-oriented config tables (scylla_clusters/scylla_datacenters/scylla_racks/
    scylla_nodes) are created locally on the new node but are gated out of schema-digest
    participation by the CLUSTER_CONFIG_TABLES schema feature until the cluster feature is
    enabled; an old binary does not have these tables at all. This test exercises that the
    presence of those local tables on the new node does not break joining or schema
    operations in a mixed cluster, and that DROP KEYSPACE (which must not fabricate
    keyspace-keyed mutations for those non-keyspace-keyed tables) works across versions.

    Scope note: this is a broad end-to-end regression. It does NOT isolate the schema-digest
    gating itself, because in a GROUP0_SCHEMA_VERSIONING cluster (both binaries enable it)
    the gossiped/compared schema version is a persisted group0 state-id, not a locally
    computed digest, and empty/tombstone-only config tables are digest-neutral regardless.
    The authoritative, isolating proof of the digest gating and the drop-keyspace fix lives
    in the C++ unit tests (test/boost/schema_change_test.cc:
    test_cluster_config_tables_gated_by_schema_feature,
    test_cluster_config_tables_digest_neutral_when_empty,
    test_drop_keyspace_does_not_mutate_config_tables).
    """
    scylla_binary = Path(scylla_binary)
    _, old_scylla_version = get_old_scylla_version(scylla_binary, scylla_2026_1)

    # Start with old (cluster-config-unaware) binaries only.
    old_servers = await manager.servers_add(2, version=old_scylla_version)
    await manager.driver_connect()
    await manager.get_ready_cql(old_servers)

    # The feature must not be enabled in an all-old cluster.
    old_cql = await manager.get_cql_exclusive(old_servers[0])
    with pytest.raises((InvalidRequest, SyntaxException)):
        await old_cql.run_async("ALTER CLUSTER WITH auto_repair_enabled = true")

    # A schema change issued by an old node, before the new node joins.
    await old_cql.run_async("CREATE KEYSPACE ks_pre WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}")
    await wait_for_schema_agreement(manager, old_servers, deadline=time.time() + 60)

    # Add a new (cluster-config-aware) node. It joins while the cluster feature stays
    # disabled (the old nodes do not support it). server_add without an explicit version
    # uses the default (under-test) binary, which is the cluster-config-aware one.
    new_server = await manager.server_add()
    all_servers = old_servers + [new_server]

    # Core assertion: the whole mixed cluster converges on a single schema version even
    # though only the new node has the node-oriented config tables locally.
    await wait_for_schema_agreement(manager, all_servers, deadline=time.time() + 120)

    # Even with a new node present, the feature is not yet enabled cluster-wide, so
    # cluster config writes are still rejected (we are genuinely in the mixed window).
    new_cql = await manager.get_cql_exclusive(new_server)
    with pytest.raises(InvalidRequest):
        await new_cql.run_async("ALTER CLUSTER WITH auto_repair_enabled = true")

    # Schema changes from the new node must propagate and keep the cluster in agreement.
    await new_cql.run_async("CREATE KEYSPACE ks_new WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}")
    await new_cql.run_async("CREATE TABLE ks_new.tbl (pk int PRIMARY KEY, v int)")
    await wait_for_schema_agreement(manager, all_servers, deadline=time.time() + 120)

    # Schema changes from an old node must likewise keep agreement (including DROP
    # KEYSPACE, which previously fabricated keyspace-keyed mutations for the
    # non-keyspace-keyed config tables on the new node).
    old_cql = await manager.get_cql_exclusive(old_servers[1])
    await old_cql.run_async("DROP KEYSPACE ks_pre")
    await old_cql.run_async("CREATE KEYSPACE ks_old WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}")
    await wait_for_schema_agreement(manager, all_servers, deadline=time.time() + 120)



async def stored_config_state(cql) -> dict:
    """The stored cluster/keyspace/table config maps for user objects, as plain dicts.

    This is the state the round-trip test compares: replaying a dump must reproduce it
    exactly — no invented overrides, no dropped ones. Objects with no stored overrides
    are represented by an absent key.
    """
    state: dict = {"cluster": {}, "keyspaces": {}, "tables": {}}
    for row in await cql.run_async(CLUSTER_CONFIGS_QUERY):
        state["cluster"] = dict(row.configs or {})
    for row in await cql.run_async("SELECT keyspace_name, configs FROM system_schema.scylla_keyspaces"):
        if row.keyspace_name.startswith("ks_rt") and row.configs:
            state["keyspaces"][row.keyspace_name] = dict(row.configs)
    for row in await cql.run_async("SELECT keyspace_name, table_name, configs FROM system_schema.scylla_tables"):
        if row.keyspace_name.startswith("ks_rt") and row.configs:
            state["tables"][(row.keyspace_name, row.table_name)] = dict(row.configs)
    return state


# The round-trip acceptance test for the DESCRIBE format (the executable slot carries only
# stored overrides; DESC SCHEMA WITH INTERNALS emits them as a trailing block of config rows): dump,
# wipe, replay, and require the stored configs maps to be reproduced exactly at every
# scope. Then prove inheritance survived the trip: a broader-scope ALTER in the restored
# cluster still propagates to the purely-inheriting table.
@pytest.mark.asyncio
async def test_describe_schema_internals_round_trips_stored_config(manager: ScyllaClusterManager) -> None:
    server = await manager.server_add()
    await manager.driver_connect()
    cql, hosts = await manager.get_ready_cql([server])

    replication = "{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}"
    # ks_rt1: override at keyspace AND at one table; ks_rt2: override stored equal to the
    # registry default (must round-trip as a stored override, not be dropped); ks_rt3 and
    # its table: purely inheriting — must come back with NO stored entry.
    await cql.run_async(f"CREATE KEYSPACE ks_rt1 WITH replication = {replication}")
    await cql.run_async("CREATE TABLE ks_rt1.t1 (pk int PRIMARY KEY)")
    await cql.run_async(f"CREATE KEYSPACE ks_rt2 WITH replication = {replication}")
    await cql.run_async(f"CREATE KEYSPACE ks_rt3 WITH replication = {replication}")
    await cql.run_async("CREATE TABLE ks_rt3.t3 (pk int PRIMARY KEY)")

    await cql.run_async("ALTER CLUSTER WITH auto_repair_enabled = true")
    await cql.run_async("ALTER KEYSPACE ks_rt1 WITH auto_repair_enabled = false")
    await cql.run_async("ALTER TABLE ks_rt1.t1 WITH auto_repair_enabled = true")
    await cql.run_async("ALTER KEYSPACE ks_rt2 WITH auto_repair_enabled = false")  # equals the registry default
    await wait_for_config_map_value_on_hosts(cql, hosts, CLUSTER_CONFIGS_QUERY, [], "auto_repair_enabled", "true")

    source_state = await stored_config_state(cql)
    assert source_state["cluster"] == {"auto_repair_enabled": "true"}
    assert source_state["keyspaces"] == {"ks_rt1": {"auto_repair_enabled": "false"},
                                         "ks_rt2": {"auto_repair_enabled": "false"}}
    assert source_state["tables"] == {("ks_rt1", "t1"): {"auto_repair_enabled": "true"}}

    def dump_schema():
        return [(row.keyspace_name, row.type, row.name, row.create_statement)
                for row in cql.execute("DESC SCHEMA WITH INTERNALS")]

    dump = dump_schema()

    # The config overrides of all scopes follow all keyspaces as config rows, led by the
    # cluster row, and INTERNALS output is pure CQL (no comment lines).
    config_types = ("cluster_config", "keyspace_config", "table_config")
    config_rows = [row for row in dump if row[1] in config_types]
    assert config_rows[0] == (None, "cluster_config", "cluster", "ALTER CLUSTER WITH auto_repair_enabled = true;")
    assert [row for row in config_rows if (row[0] or "").startswith("ks_rt")] == [
        ("ks_rt1", "keyspace_config", "ks_rt1", "ALTER KEYSPACE ks_rt1 WITH auto_repair_enabled = false;"),
        ("ks_rt1", "table_config", "t1", "ALTER TABLE ks_rt1.t1 WITH auto_repair_enabled = true;"),
        ("ks_rt2", "keyspace_config", "ks_rt2", "ALTER KEYSPACE ks_rt2 WITH auto_repair_enabled = false;"),
    ]
    assert all(row[1] not in ("keyspace", "table") for row in dump[dump.index(config_rows[0]):])

    # Determinism: a second dump of the unchanged source is identical.
    assert dump_schema() == dump

    # Wipe: drop the schema and clear the cluster-scope override, then replay the dump the
    # way a restore tool would - skipping the comment-wrapped topology block (none here)
    # and the pre-existing auth/service-level objects.
    await cql.run_async("DROP KEYSPACE ks_rt1")
    await cql.run_async("DROP KEYSPACE ks_rt2")
    await cql.run_async("DROP KEYSPACE ks_rt3")
    await cql.run_async("ALTER CLUSTER WITH auto_repair_enabled = null")
    wiped = await stored_config_state(cql)
    assert wiped == {"cluster": {}, "keyspaces": {}, "tables": {}}

    # Replay only what this test wiped: the cluster config and the ks_rt* keyspaces with
    # their config (the dump also carries unrelated pre-existing objects such as the audit
    # keyspace, roles, and service levels, which still exist in the target).
    for row_keyspace, row_type, row_name, create_statement in dump:
        if row_type in config_types and (row_type == "cluster_config" or (row_keyspace or "").startswith("ks_rt")):
            # A config row holds one ALTER statement per line. The rows follow all CREATE
            # statements in the dump, so the objects they alter exist by now.
            for statement in create_statement.splitlines():
                await cql.run_async(statement)
        elif row_type in ("keyspace", "table") and (row_keyspace or "").startswith("ks_rt"):
            await cql.run_async(create_statement)

    restored_state = await stored_config_state(cql)
    assert restored_state == source_state, f"round-trip changed stored config: {restored_state} != {source_state}"

    # Propagation survived: flipping the cluster scope in the restored cluster reaches the
    # purely-inheriting table, which must NOT have acquired a stored override of its own.
    await cql.run_async("ALTER CLUSTER WITH auto_repair_enabled = false")
    await wait_for_config_map_value_on_hosts(cql, hosts, CLUSTER_CONFIGS_QUERY, [], "auto_repair_enabled", "false")
    t3_rows = [row for row in cql.execute("DESCRIBE TABLE ks_rt3.t3") if row.name == "t3"]
    assert len(t3_rows) == 1
    assert "\n    -- AND auto_repair_enabled = false  -- from cluster (table=NULL, keyspace=NULL, cluster=false)" in t3_rows[0].create_statement
    assert "\n    AND auto_repair_enabled" not in t3_rows[0].create_statement


async def get_config_entry(cql, server, name: str) -> tuple[str, str]:
    """The (source, value) system.config reports for option `name` on `server`."""
    host = next(h for h in cql.cluster.metadata.all_hosts() if h.address == server.rpc_address)
    rows = await cql.run_async("SELECT source, value FROM system.config WHERE name = %s", [name], host=host)
    return rows[0].source, rows[0].value


async def wait_for_config_entry(cql, expected: dict, name: str) -> None:
    """Wait until system.config on each server reports the expected (source, value) for `name`."""
    async def entries_match():
        actual = {srv.server_id: await get_config_entry(cql, srv, name) for srv in expected}
        if actual == {srv.server_id: value for srv, value in expected.items()}:
            return True
        logger.info("Observed %s: %s, expected %s", name, actual, {srv.server_id: v for srv, v in expected.items()})
        return None

    await wait_for(entries_match, deadline=time.time() + 120)


@pytest.mark.asyncio
async def test_db_config_option_applies_cluster_wide_and_restores_yaml_value(manager: ScyllaClusterManager) -> None:
    """tablets_per_shard_goal is a db::config option managed through cluster config at the CLUSTER scope.

    Checks that an override is applied to db::config on every node with source cluster_config,
    as system.config reports it; that the node-oriented ALTER forms and out-of-range values are
    rejected; that a node-local UPDATE system.config is refused while the override is in effect;
    and that removing the override returns each node to its own scylla.yaml value and source.
    """
    servers = [
        await manager.server_add(property_file={"dc": "dc1", "rack": "rack1"}),
        await manager.server_add(property_file={"dc": "dc1", "rack": "rack2"},
                                 config={"tablets_per_shard_goal": 50}),
        await manager.server_add(property_file={"dc": "dc2", "rack": "rack1"}),
    ]
    s1, s2, s3 = servers
    await manager.driver_connect()
    cql, _ = await manager.get_ready_cql(servers)
    name = "tablets_per_shard_goal"

    await wait_for_config_entry(cql, {s1: ("default", "100"), s2: ("config", "50"), s3: ("default", "100")}, name)

    await cql.run_async("ALTER CLUSTER WITH tablets_per_shard_goal = 200")
    await wait_for_config_entry(cql, {s1: ("cluster_config", "200"), s2: ("cluster_config", "200"), s3: ("cluster_config", "200")}, name)

    host_id1 = await manager.get_host_id(s1.server_id)
    for stmt in ("ALTER DATACENTER dc1 WITH tablets_per_shard_goal = 300",
                 "ALTER RACK dc1 rack1 WITH tablets_per_shard_goal = 300",
                 f"ALTER NODE {host_id1} WITH tablets_per_shard_goal = 300",
                 "ALTER CLUSTER WITH tablets_per_shard_goal = 0",
                 "ALTER CLUSTER WITH tablets_per_shard_goal = -1",
                 f"ALTER CLUSTER WITH tablets_per_shard_goal = {2**32}"):
        with pytest.raises(InvalidRequest):
            await cql.run_async(stmt)

    # A node-local write is refused while the override owns the value.
    host2 = next(h for h in cql.cluster.metadata.all_hosts() if h.address == s2.rpc_address)
    with pytest.raises(Exception, match="managed by cluster config"):
        await cql.run_async("UPDATE system.config SET value = '7' WHERE name = 'tablets_per_shard_goal'", host=host2)
    await wait_for_config_entry(cql, {s2: ("cluster_config", "200")}, name)

    # Removing the override returns each node to its own scylla.yaml value and source.
    await cql.run_async("ALTER CLUSTER WITH tablets_per_shard_goal = null")
    await wait_for_config_entry(cql, {s1: ("default", "100"), s2: ("config", "50"), s3: ("default", "100")}, name)

    # The node-local write works again once the override is gone.
    await cql.run_async("UPDATE system.config SET value = '7' WHERE name = 'tablets_per_shard_goal'", host=host2)
    await wait_for_config_entry(cql, {s2: ("cql", "7")}, name)


@pytest.mark.asyncio
async def test_db_config_option_survives_restart_and_reaches_joining_node(manager: ScyllaClusterManager) -> None:
    """A stored override is re-applied after a node restarts and applied by a node that joins
    after it was set; removing it returns each node to its scylla.yaml value."""
    servers = [await manager.server_add(property_file={"dc": "dc1", "rack": "rack1"},
                                        config={"tablets_per_shard_goal": 50})]
    await manager.driver_connect()
    cql, _ = await manager.get_ready_cql(servers)
    name = "tablets_per_shard_goal"

    await cql.run_async("ALTER CLUSTER WITH tablets_per_shard_goal = 200")
    await wait_for_config_entry(cql, {servers[0]: ("cluster_config", "200")}, name)

    await manager.server_restart(servers[0].server_id)
    await manager.driver_connect()
    cql, _ = await manager.get_ready_cql(servers)
    await wait_for_config_entry(cql, {servers[0]: ("cluster_config", "200")}, name)

    new_server = await manager.server_add(property_file={"dc": "dc1", "rack": "rack2"},
                                          config={"tablets_per_shard_goal": 60})
    cql, _ = await manager.get_ready_cql(servers + [new_server])
    await wait_for_config_entry(cql, {servers[0]: ("cluster_config", "200"), new_server: ("cluster_config", "200")}, name)

    await cql.run_async("ALTER CLUSTER WITH tablets_per_shard_goal = null")
    await wait_for_config_entry(cql, {servers[0]: ("config", "50"), new_server: ("config", "60")}, name)


def initial_cluster_config_file(path: Path, statements: str) -> dict[str, str]:
    """Writes the statements to the file and returns the node config that names it."""
    path.write_text(statements)
    return {"initial_cluster_config_file": str(path)}


@pytest.mark.asyncio
async def test_initial_cluster_config_is_applied_by_the_node_that_creates_the_cluster(manager: ScyllaClusterManager, tmp_path: Path) -> None:
    """The node that creates the cluster stores the config of its initial_cluster_config_file and has
    it applied when it starts serving CQL. A node that joins, and a node that restarts, ignore theirs."""
    name = "tablets_per_shard_goal"
    first_file = tmp_path / "first.cql"
    first = await manager.server_add(config=initial_cluster_config_file(first_file,
        "-- settings of the new cluster\nALTER CLUSTER WITH tablets_per_shard_goal = 200;\nALTER CLUSTER WITH auto_repair_enabled = true;\n"))
    await manager.driver_connect()
    cql, _ = await manager.get_ready_cql([first])

    # No waiting: the config is in place before the node serves clients.
    assert await get_config_entry(cql, first, name) == ("cluster_config", "200")
    rows = await cql.run_async(CLUSTER_CONFIGS_QUERY)
    assert dict(rows[0].configs) == {"tablets_per_shard_goal": "200", "auto_repair_enabled": "true"}
    first_log = await manager.server_open_log(first.server_id)
    assert await first_log.grep("creating the cluster with the initial cluster config: CLUSTER: tablets_per_shard_goal = 200; CLUSTER: auto_repair_enabled = true")

    second = await manager.server_add(config=initial_cluster_config_file(
        tmp_path / "second.cql", "ALTER CLUSTER WITH tablets_per_shard_goal = 300"))
    cql, _ = await manager.get_ready_cql([first, second])
    assert await get_config_entry(cql, second, name) == ("cluster_config", "200")
    assert await get_config_entry(cql, first, name) == ("cluster_config", "200")
    second_log = await manager.server_open_log(second.server_id)
    assert await second_log.grep("Ignoring the initial cluster config: this node joins an existing cluster")
    # Its config is not the one the cluster was created with, so it is told that it has no effect.
    assert await second_log.grep(r"The initial cluster config of this node \[CLUSTER: tablets_per_shard_goal = 300\] differs from the one"
                                 r" the cluster was created with \[CLUSTER: auto_repair_enabled = true; CLUSTER: tablets_per_shard_goal = 200\]")

    await cql.run_async("ALTER CLUSTER WITH tablets_per_shard_goal = 400")
    await wait_for_config_entry(cql, {first: ("cluster_config", "400"), second: ("cluster_config", "400")}, name)

    await manager.server_restart(first.server_id)
    await manager.driver_connect()
    cql, _ = await manager.get_ready_cql([first, second])
    assert await get_config_entry(cql, first, name) == ("cluster_config", "400")
    assert await first_log.grep("Ignoring the initial cluster config: this node is already a member of a cluster")
    # The creating node still has the config the cluster was created with: nothing to warn about.
    assert not await first_log.grep("differs from the one the cluster was created with")

    # Editing the file after the cluster was created has no effect, and the node says so.
    first_file.write_text("ALTER CLUSTER WITH tablets_per_shard_goal = 500")
    await manager.server_restart(first.server_id)
    await manager.driver_connect()
    cql, _ = await manager.get_ready_cql([first, second])
    assert await get_config_entry(cql, first, name) == ("cluster_config", "400")
    assert await first_log.grep(r"The initial cluster config of this node \[CLUSTER: tablets_per_shard_goal = 500\] differs")


@pytest.mark.asyncio
async def test_shipped_initial_cluster_config_selects_the_mu_sstable_format(manager: ScyllaClusterManager) -> None:
    """A cluster created with the initial cluster config that is installed with Scylla writes mu
    sstables, whatever sstable_format its scylla.yaml sets. Removing the value from the cluster
    scope returns the node to its scylla.yaml value."""
    shipped = TOP_SRC_DIR / "conf" / "initial-cluster-config.cql"
    server = await manager.server_add(config={"initial_cluster_config_file": str(shipped), "sstable_format": "mt"})
    await manager.driver_connect()
    cql, _ = await manager.get_ready_cql([server])

    rows = await cql.run_async(CLUSTER_CONFIGS_QUERY)
    assert dict(rows[0].configs).get("sstable_format") == "mu"

    await cql.run_async("CREATE KEYSPACE ks_fmt WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}")
    await cql.run_async("CREATE TABLE ks_fmt.t1 (pk int PRIMARY KEY)")
    await wait_for_written_sstable_versions(manager, server, cql, "ks_fmt", "t1", {"mu"})

    # The REST API reports the cluster's format and not the one in scylla.yaml, which tools
    # use to tell what "nodetool upgradesstables" rewrites sstables to.
    async def chosen_is(expected: str):
        chosen = await manager.api.client.get_json("/system/chosen_sstable_version", host=server.ip_addr)
        return True if chosen == expected else None

    await wait_for(lambda: chosen_is("mu"), time.time() + 60)

    await cql.run_async("ALTER CLUSTER WITH sstable_format = null")
    await wait_for_written_sstable_versions(manager, server, cql, "ks_fmt", "t1", {"mt"})
    await wait_for(lambda: chosen_is("mt"), time.time() + 60)


@pytest.mark.asyncio
async def test_initial_cluster_config_file_on_the_command_line(manager: ScyllaClusterManager, tmp_path: Path) -> None:
    """The file can be named on the command line instead of in scylla.yaml, also when its path has a space."""
    path = tmp_path / "initial config.cql"
    path.write_text("ALTER CLUSTER WITH tablets_per_shard_goal = 250;\n")
    first = await manager.server_add(cmdline=["--initial-cluster-config-file", str(path)])
    await manager.driver_connect()
    cql, _ = await manager.get_ready_cql([first])
    rows = await cql.run_async(CLUSTER_CONFIGS_QUERY)
    assert dict(rows[0].configs) == {"tablets_per_shard_goal": "250"}


@pytest.mark.asyncio
async def test_unreadable_initial_cluster_config_file_fails_the_start(manager: ScyllaClusterManager, tmp_path: Path) -> None:
    """The node that would create the cluster does not start when its initial_cluster_config_file does not exist."""
    path = tmp_path / "missing.cql"
    await manager.server_add(config={"initial_cluster_config_file": str(path)},
                             expected_error=f"Invalid initial cluster config: cannot read '{path}'")


@pytest.mark.asyncio
@pytest.mark.parametrize("statements, error", [
    pytest.param("ALTER CLUSTER WITH no_such_option = 1",
                 "Invalid initial cluster config: Unknown cluster config option 'no_such_option'", id="unknown_option"),
    pytest.param("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}",
                 "Invalid initial cluster config: only ALTER CLUSTER, ALTER DATACENTER and ALTER RACK statements are accepted", id="other_statement"),
])
async def test_invalid_initial_cluster_config_fails_the_start(manager: ScyllaClusterManager, tmp_path: Path, statements: str, error: str) -> None:
    """The node that would create the cluster does not start with an invalid initial_cluster_config_file
    and creates no cluster: it creates one when started again with a valid file."""
    path = tmp_path / "initial.cql"
    server = await manager.server_add(config=initial_cluster_config_file(path, statements), expected_error=error)
    path.write_text("ALTER CLUSTER WITH tablets_per_shard_goal = 200")
    await manager.server_start(server.server_id)
    await manager.driver_connect()
    cql, _ = await manager.get_ready_cql([server])
    rows = await cql.run_async(CLUSTER_CONFIGS_QUERY)
    assert dict(rows[0].configs) == {"tablets_per_shard_goal": "200"}


@pytest.mark.asyncio
async def test_invalid_initial_cluster_config_is_ignored_by_a_joining_node(manager: ScyllaClusterManager, tmp_path: Path) -> None:
    """A node that joins an existing cluster starts with an invalid initial_cluster_config_file and warns about it."""
    first = await manager.server_add(config=initial_cluster_config_file(
        tmp_path / "first.cql", "ALTER CLUSTER WITH tablets_per_shard_goal = 200"))
    second = await manager.server_add(config=initial_cluster_config_file(
        tmp_path / "second.cql", "ALTER CLUSTER WITH no_such_option = 1"))
    cql, _ = await manager.get_ready_cql([first, second])
    assert await get_config_entry(cql, second, "tablets_per_shard_goal") == ("cluster_config", "200")
    log = await manager.server_open_log(second.server_id)
    assert await log.grep(r"Ignoring the initial cluster config, which is invalid \(.*Unknown cluster config option 'no_such_option'.*\):"
                          r" this node joins an existing cluster")

