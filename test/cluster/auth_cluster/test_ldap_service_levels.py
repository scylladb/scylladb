#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import asyncio
import logging
import os
import time

from cassandra.auth import PlainTextAuthProvider
from cassandra.cluster import ShardAwareOptions

from test.cluster.auth_cluster import extra_scylla_config_options as auth_config
from test.cluster.util import new_test_keyspace, new_test_table
from test.pylib.driver_utils import safe_driver_shutdown
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.skip_types import skip_env
from test.pylib.util import unique_name, wait_for, wait_for_cql_and_get_hosts

logger = logging.getLogger(__name__)

# The slapd fixture data (test/pylib/ldap_server.py) defines people jsmith
# (member of group role1) and jdoe (member of group role3).
LDAP_GROUPS = ["role1", "role2", "role3"]

BATCH_QUERIES = 10


def ldap_config():
    host = os.environ.get("SEASTAR_LDAP_HOST")
    port = os.environ.get("SEASTAR_LDAP_PORT")
    if not host or not port:
        skip_env("needs the LDAP server started by the test.py harness")
    return {
        **auth_config,
        "role_manager": "com.scylladb.auth.LDAPRoleManager",
        "ldap_url_template":
            f"ldap://{host}:{port}/dc=example,dc=com?cn?sub"
            "?(uniqueMember=uid={USER},ou=People,dc=example,dc=com)",
        "ldap_attr_role": "cn",
        "ldap_bind_dn": "cn=root,dc=example,dc=com",
        "ldap_bind_passwd": "secret",
    }


async def start_server(manager: ScyllaClusterManager):
    server = await manager.server_add(config=ldap_config())
    cql = manager.get_cql()
    await wait_for_cql_and_get_hosts(cql, [server], time.time() + 60)

    for group in LDAP_GROUPS:
        await cql.run_async(f"CREATE ROLE {group}")

    # A connection moves from the sl:driver group to its user's service
    # level group when it runs a query on a user table, such as demo.t.
    await cql.run_async("CREATE KEYSPACE demo WITH replication = "
                        "{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}")
    await cql.run_async("CREATE TABLE demo.t (id int PRIMARY KEY)")

    return server, cql


def run_query_batch(session):
    for _ in range(BATCH_QUERIES):
        session.execute("SELECT * FROM demo.t")


async def requests_served_in_group(manager: ScyllaClusterManager, server, group):
    metrics = await manager.metrics.query(server.ip_addr)
    count = metrics.get("scylla_transport_cql_requests_count",
                        {"scheduling_group_name": group})
    return count or 0


async def wait_until_served_in_group(manager, server, user_session, group, deadline):
    # Nothing else maps to `group`, so the counter growing by a full batch
    # proves the user's requests execute under the attached service level.
    async def full_batch_lands_in_group():
        before = await requests_served_in_group(manager, server, group)
        await asyncio.to_thread(run_query_batch, user_session)
        after = await requests_served_in_group(manager, server, group)
        if after - before >= BATCH_QUERIES:
            return True
        logger.info("%s served %d of %d requests", group, after - before, BATCH_QUERIES)
        return None
    await wait_for(full_batch_lands_in_group, deadline, label=f"requests in {group}")


async def wait_until_not_served_in_group(manager, server, user_session, group, deadline):
    async def batch_avoids_group():
        before = await requests_served_in_group(manager, server, group)
        await asyncio.to_thread(run_query_batch, user_session)
        after = await requests_served_in_group(manager, server, group)
        if after <= before:
            return True
        logger.info("%s still served %d requests", group, after - before)
        return None
    await wait_for(batch_avoids_group, deadline, label=f"no requests in {group}")


def connect_as(manager: ScyllaClusterManager, server, username, password):
    cluster = manager.con_gen([server.ip_addr], manager.port, manager.use_ssl,
                              PlainTextAuthProvider(username=username, password=password))
    return cluster, cluster.connect()


async def test_ldap_attach_service_level(manager: ScyllaClusterManager):
    """ATTACH, LIST and DROP SERVICE LEVEL for a user whose roles come from
    LDAP."""
    server, cql = await start_server(manager)

    sl = "sl_" + unique_name()
    await cql.run_async(f"CREATE SERVICE LEVEL {sl}")
    await cql.run_async("CREATE ROLE jsmith WITH password='jsmithpass' AND login=true")
    await cql.run_async("GRANT SELECT ON demo.t TO jsmith")

    await cql.run_async(f"ATTACH SERVICE LEVEL {sl} TO jsmith")

    attached = await cql.run_async("LIST ATTACHED SERVICE LEVEL OF jsmith")
    assert [(row.role, row.service_level) for row in attached] == [("jsmith", sl)]
    attached = await cql.run_async("LIST ALL ATTACHED SERVICE LEVELS")
    assert ("jsmith", sl) in [(row.role, row.service_level) for row in attached]

    listed = await cql.run_async(f"LIST SERVICE LEVEL {sl}")
    assert [row.service_level for row in listed] == [sl]
    assert sl in [row.service_level for row in await cql.run_async("LIST ALL SERVICE LEVELS")]

    cluster, session = connect_as(manager, server, "jsmith", "jsmithpass")
    try:
        await wait_until_served_in_group(manager, server, session, f"sl:{sl}",
                                         time.time() + 60)

        await cql.run_async("DETACH SERVICE LEVEL FROM jsmith")
        assert len(await cql.run_async("LIST ATTACHED SERVICE LEVEL OF jsmith")) == 0
        await wait_until_not_served_in_group(manager, server, session, f"sl:{sl}",
                                             time.time() + 60)

        await cql.run_async(f"ATTACH SERVICE LEVEL {sl} TO jsmith")
        await wait_until_served_in_group(manager, server, session, f"sl:{sl}",
                                         time.time() + 60)

        # DROP also detaches the level from every role.
        await cql.run_async(f"DROP SERVICE LEVEL {sl}")
        assert sl not in [row.service_level for row in await cql.run_async("LIST ALL SERVICE LEVELS")]
        assert len(await cql.run_async("LIST ATTACHED SERVICE LEVEL OF jsmith")) == 0
        await wait_until_not_served_in_group(manager, server, session, f"sl:{sl}",
                                             time.time() + 60)
    finally:
        safe_driver_shutdown(cluster)


async def test_ldap_granted_role_service_level(manager: ScyllaClusterManager):
    """A service level attached to a group role reaches the group's members.
    jdoe is a member of role3 in the LDAP directory only. No GRANT statement
    runs, the grant comes from LDAP."""
    server, cql = await start_server(manager)

    sl = "sl_" + unique_name()
    await cql.run_async(f"CREATE SERVICE LEVEL {sl}")
    await cql.run_async("CREATE ROLE jdoe WITH password='jdoepass' AND login=true")
    await cql.run_async("GRANT SELECT ON demo.t TO jdoe")

    await cql.run_async(f"ATTACH SERVICE LEVEL {sl} TO role3")

    effective = await cql.run_async("LIST EFFECTIVE SERVICE LEVEL OF jdoe")
    assert effective and all(row.effective_service_level == sl for row in effective)

    cluster, session = connect_as(manager, server, "jdoe", "jdoepass")
    try:
        await wait_until_served_in_group(manager, server, session, f"sl:{sl}",
                                         time.time() + 60)

        await cql.run_async(f"DROP SERVICE LEVEL {sl}")
        await wait_until_not_served_in_group(manager, server, session, f"sl:{sl}",
                                             time.time() + 60)
    finally:
        safe_driver_shutdown(cluster)


def connect_to_shard(manager: ScyllaClusterManager, server, shard, username, password):
    """Opens a session whose only connection is served by the given shard."""
    rejected = []
    try:
        for _ in range(20):
            cluster = manager.con_gen([server.ip_addr], manager.port, manager.use_ssl,
                                      PlainTextAuthProvider(username=username, password=password))
            cluster.shard_aware_options = ShardAwareOptions(disable=True)
            session = cluster.connect()
            [pool] = session.get_pools()
            [connection] = pool._connections.values()
            if connection.features.shard_id == shard:
                return cluster, session
            # The server picks the shard with the fewest connections. With only the control
            # connection left open, the next session gets the other shard.
            session.shutdown()
            rejected.append(cluster)
    finally:
        for cluster in rejected:
            safe_driver_shutdown(cluster)
    raise RuntimeError(f"no connection to shard {shard}")


async def test_role_change_copies_no_cached_permissions(manager: ScyllaClusterManager):
    """Shard 0 passes a changed role to the other shards while it already uses
    the role to authorize requests. The other shards must not read the
    permissions that shard 0 caches in the meantime.
    Reproduces SCYLLADB-7462."""
    server = await manager.server_add(cmdline=["--smp=2"], config=ldap_config() | {
        # The periodic reload of the cached permissions holds up role changes on shard 1.
        "permissions_update_interval_in_ms": 10,
    })
    cql = manager.get_cql()
    await wait_for_cql_and_get_hosts(cql, [server], time.time() + 60)
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as ks, \
            new_test_table(manager, ks, "id int PRIMARY KEY") as table:
        await cql.run_async("CREATE ROLE jdoe WITH password='jdoepass' AND login=true")
        await cql.run_async(f"GRANT SELECT ON {table} TO jdoe")

        async def cached_permissions(shard):
            metrics = await manager.metrics.query(server.ip_addr)
            return metrics.get("scylla_auth_cache_permissions", {"shard": str(shard)})

        clusters = []
        try:
            cluster, admin = await asyncio.to_thread(connect_to_shard, manager, server, 1, "cassandra", "cassandra")
            clusters.append(cluster)
            cluster, user = await asyncio.to_thread(connect_to_shard, manager, server, 0, "jdoe", "jdoepass")
            clusters.append(cluster)

            # Give shard 1 many permissions to reload.
            tables = await admin.run_async("SELECT table_name FROM system_schema.tables WHERE keyspace_name = 'system'")
            for row in tables:
                await admin.run_async(f'SELECT * FROM system."{row.table_name}" LIMIT 1')
            await admin.run_async("ALTER ROLE jdoe WITH login = true")
            before = await cached_permissions(1)
            assert before

            stop = asyncio.Event()

            async def query_on_shard_0():
                while not stop.is_set():
                    await user.run_async(f"SELECT * FROM {table}")

            queries = asyncio.create_task(query_on_shard_0())
            try:
                for _ in range(20):
                    await admin.run_async("ALTER ROLE jdoe WITH login = true")
                    # jdoe queries the table only on shard 0, so nothing of his can be cached on shard 1.
                    assert await cached_permissions(1) == before
            finally:
                stop.set()
                await queries
        finally:
            for cluster in clusters:
                safe_driver_shutdown(cluster)
