#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import asyncio
import logging
import os
import time

import pytest
from cassandra import InvalidRequest
from cassandra.auth import PlainTextAuthProvider
from cassandra.cluster import NoHostAvailable
from cassandra.protocol import ServerError

from test.cluster.auth_cluster import extra_scylla_config_options as auth_config
from test.cluster.util import reconnect_driver
from test.pylib.driver_utils import safe_driver_shutdown
from test.pylib.rest_client import read_barrier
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


class LdapProxy:
    """Forwards to the LDAP server, and can stop doing so for an outage:
    refuse connections, or go silent while they stay open."""

    def __init__(self, upstream_host, upstream_port):
        self.upstream = (upstream_host, upstream_port)
        self.port = 0
        self.connections = set()
        self.silent_connections = set()
        self.silent = False
        self.response_swallowed = asyncio.Event()

    async def start(self):
        self.server = await asyncio.start_server(self.serve, self.upstream[0], self.port)
        self.port = self.server.sockets[0].getsockname()[1]

    def refuse_connections(self):
        self.server.close()
        for writer in self.connections:
            writer.close()

    def silence_open_connections(self):
        self.silent_connections |= self.connections

    async def serve(self, reader, writer):
        self.connections.add(writer)
        upstream_reader, upstream_writer = await asyncio.open_connection(*self.upstream)

        def is_silent():
            return self.silent or writer in self.silent_connections

        async def forward_responses():
            while data := await upstream_reader.read(65536):
                if is_silent():
                    self.response_swallowed.set()
                else:
                    writer.write(data)
            if not is_silent():
                writer.close()

        responses = asyncio.create_task(forward_responses())
        try:
            while data := await reader.read(65536):
                upstream_writer.write(data)
            if is_silent():
                # A frozen server doesn't react to the client's FIN either.
                await asyncio.Event().wait()
        except ConnectionError:
            pass
        finally:
            responses.cancel()
            upstream_writer.close()
            writer.close()


async def start_ldap_proxy():
    """Returns a proxy and the configuration of a server which uses it."""
    config = ldap_config()
    host, port = os.environ["SEASTAR_LDAP_HOST"], os.environ["SEASTAR_LDAP_PORT"]
    proxy = LdapProxy(host, int(port))
    await proxy.start()
    config["ldap_url_template"] = config["ldap_url_template"].replace(f"{host}:{port}", f"{host}:{proxy.port}")
    return proxy, config


@pytest.mark.parametrize("outage", ["refused", "silent"])
async def test_ldap_outage_during_service_level_change(manager: ScyllaClusterManager, outage):
    """A node whose LDAP server is down must still apply service level
    changes, using the grants it knows, and must not lose group0. Reproduces SCYLLADB-7740."""
    proxy, config = await start_ldap_proxy()
    # The statements run on the second node, whose own LDAP queries work.
    affected = await manager.server_add(config=config)
    other = await manager.server_add(config=ldap_config())
    cql = manager.get_cql()
    affected_host, other_host = await wait_for_cql_and_get_hosts(cql, [affected, other], time.time() + 60)

    async def effective_service_level():
        await read_barrier(manager.api, affected.ip_addr, timeout=100)
        try:
            rows = await cql.run_async("LIST EFFECTIVE SERVICE LEVEL OF jdoe", host=affected_host)
        except InvalidRequest as e:
            assert "doesn't have assigned any service level" in str(e)
            return set()
        return {row.effective_service_level for row in rows}

    await cql.run_async("CREATE ROLE role3", host=other_host)
    await cql.run_async("CREATE ROLE jdoe", host=other_host)
    await cql.run_async("CREATE SERVICE LEVEL sl1", host=other_host)
    await cql.run_async("CREATE SERVICE LEVEL sl2", host=other_host)
    await cql.run_async("ATTACH SERVICE LEVEL sl1 TO role3", host=other_host)
    assert await effective_service_level() == {"sl1"}

    if outage == "refused":
        proxy.refuse_connections()
    else:
        proxy.silence_open_connections()
    await cql.run_async("ATTACH SERVICE LEVEL sl2 TO role3", host=other_host)
    assert await effective_service_level() == {"sl2"}

    if outage == "refused":
        # The node must also boot without its LDAP server.
        await manager.server_restart(affected.server_id)
        cql = await reconnect_driver(manager)
        affected_host, _ = await wait_for_cql_and_get_hosts(cql, [affected, other], time.time() + 60)
        # It knows no grants now, and must fetch them when LDAP is back, without another change.
        assert await effective_service_level() == set()

        await proxy.start()

        async def grants_are_fetched():
            return await effective_service_level() == {"sl2"} or None
        await wait_for(grants_are_fetched, time.time() + 60)

    async def create_role():
        # May fail once per shard whose connection is still a silent one.
        await cql.run_async("CREATE ROLE IF NOT EXISTS role1", host=affected_host)
        return True
    await wait_for(create_role, time.time() + 60)


async def start_server_behind_proxy(manager: ScyllaClusterManager):
    proxy, config = await start_ldap_proxy()
    # Each shard has its own LDAP connection.
    server = await manager.server_add(config=config, cmdline=["--smp", "1"])
    cql = manager.get_cql()
    await wait_for_cql_and_get_hosts(cql, [server], time.time() + 60)
    await cql.run_async("CREATE ROLE role1")
    # Unlike CREATE, this leaves cached permissions behind, whose periodic reload queries LDAP.
    await cql.run_async("ALTER ROLE role1 WITH login = true")
    return proxy, server, cql


async def test_ldap_recovers_from_silent_connection(manager: ScyllaClusterManager):
    """When LDAP connections go silent without being closed, new ones must
    replace them, and role changes must work again.
    Reproduces SCYLLADB-7609."""
    proxy, _, cql = await start_server_behind_proxy(manager)
    proxy.silence_open_connections()

    # The reload of the cached permissions gets no answer now, and holds up role changes.
    await asyncio.wait_for(proxy.response_swallowed.wait(), 60)

    async def create_role():
        await cql.run_async("CREATE ROLE IF NOT EXISTS role2", timeout=30)
        return True
    await wait_for(create_role, time.time() + 60)


async def test_ldap_role_lookup_with_silent_connection(manager: ScyllaClusterManager):
    """A role that doesn't exist locally is looked up in LDAP, also when a
    user logs in. The lookup must end although the server is silent.
    Reproduces SCYLLADB-7609."""
    proxy, _, cql = await start_server_behind_proxy(manager)
    lookup = "LIST EFFECTIVE SERVICE LEVEL OF nobody"
    with pytest.raises(InvalidRequest, match="doesn't exist"):
        await cql.run_async(lookup)
    proxy.silence_open_connections()

    # It fails on the silent connection, unless that one was already replaced.
    # Older drivers retry a server error and end with NoHostAvailable.
    with pytest.raises((ServerError, NoHostAvailable, InvalidRequest)):
        await cql.run_async(lookup, timeout=60)


async def test_ldap_shutdown_with_silent_server(manager: ScyllaClusterManager):
    """A node must shut down although its LDAP server stopped answering.
    Reproduces SCYLLADB-7609."""
    proxy, server, _ = await start_server_behind_proxy(manager)
    proxy.silent = True

    await asyncio.wait_for(proxy.response_swallowed.wait(), 60)
    await manager.server_stop_gracefully(server.server_id, timeout=60)
