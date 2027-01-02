#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import json
import logging
import time

import pytest
from cassandra import InvalidRequest
from cassandra.protocol import ConfigurationException

from test.cluster.util import without_conf_initial_cluster_config
from test.pylib.object_storage import format_tuples
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import wait_for

logger = logging.getLogger(__name__)

# test.py configures its S3 server by default. These tests need nodes without it.
NO_ENDPOINTS = {'object_storage_endpoints': []}


async def wait_for_endpoints(manager: ScyllaClusterManager, expected: dict) -> None:
    """Wait until each server reports exactly the expected endpoint names with the expected uri."""
    async def endpoints_match():
        for server, endpoints in expected.items():
            actual = await manager.api.get_config(server.ip_addr, 'object_storage_endpoints')
            actual = {name: json.loads(conf).get('uri') for name, conf in actual.items()}
            if actual != endpoints:
                logger.info('Endpoints of %s: %s, expected %s', server.ip_addr, actual, endpoints)
                return None
        return True

    await wait_for(endpoints_match, deadline=time.time() + 120)


def create_keyspace_statement(ks, object_storage, endpoint):
    replication_opts = format_tuples({'class': 'NetworkTopologyStrategy', 'replication_factor': '1'})
    storage_opts = format_tuples(type=f'{object_storage.type}', endpoint=endpoint, bucket=object_storage.bucket_name)
    return f'CREATE KEYSPACE {ks} WITH REPLICATION = {replication_opts} AND STORAGE = {storage_opts};'


async def test_keyspace_on_endpoint_from_cluster_config(manager: ScyllaClusterManager, object_storage):
    '''A keyspace is created on an endpoint that only cluster config defines, and its sstables
    are readable after a restart, when the node has to know the endpoint before it loads them.'''
    manager.initial_cluster_config = without_conf_initial_cluster_config()
    server = await manager.server_add(config={'enable_user_defined_functions': False, **NO_ENDPOINTS})
    cql = manager.get_cql()
    await wait_for_endpoints(manager, {server: {}})

    create_keyspace = create_keyspace_statement('ks', object_storage, 'store')
    with pytest.raises(ConfigurationException, match='not configured'):
        cql.execute(create_keyspace)

    base = object_storage.create_endpoint_conf()[0]
    endpoints = [{**base, 'name': 'store', 'uri': base['name']}]
    await cql.run_async(f"ALTER CLUSTER WITH object_storage_endpoints = '{json.dumps(endpoints, indent=1).replace(chr(10), ' ')}'")
    await wait_for_endpoints(manager, {server: {'store': base['name']}})

    # The stored value, which DESCRIBE echoes, is compact JSON whatever the spacing of the statement.
    canonical = json.dumps(endpoints, separators=(',', ':'))
    stored = [dict(row.configs) for row in await cql.run_async('SELECT configs FROM system_schema.scylla_clusters')]
    assert stored == [{'object_storage_endpoints': canonical}]
    described = [row.create_statement for row in cql.execute('DESC SCHEMA WITH INTERNALS')]
    assert any(f"object_storage_endpoints = '{canonical}'" in statement for statement in described), described

    cql.execute(create_keyspace)
    cql.execute('CREATE TABLE ks.test (name text PRIMARY KEY, value int);')
    await cql.run_async("INSERT INTO ks.test (name, value) VALUES ('key', 1);")
    await manager.api.flush_keyspace(server.ip_addr, 'ks')
    read = "SELECT value FROM ks.test WHERE name = 'key' BYPASS CACHE;"
    assert cql.execute(read).one().value == 1, 'Unexpected value before the restart'

    # A list without the endpoint of the keyspace would leave no node able to load it.
    other = json.dumps([{**base, 'name': 'other', 'uri': base['name']}])
    with pytest.raises(InvalidRequest, match="Keyspace 'ks' uses the object storage endpoint 'store'"):
        await cql.run_async(f"ALTER CLUSTER WITH object_storage_endpoints = '{other}'")
    # Removing the option returns each node to a scylla.yaml list that nothing has checked.
    with pytest.raises(InvalidRequest, match="Keyspace 'ks' uses the object storage endpoint 'store': set a list"):
        await cql.run_async('ALTER CLUSTER WITH object_storage_endpoints = null')

    # An endpoint that stays in the list can change only its credentials.
    changed = json.dumps([{**endpoints[0], 'uri': 'http://127.0.0.1:1'}])
    with pytest.raises(InvalidRequest, match='endpoint store changes its type, address or region'):
        await cql.run_async(f"ALTER CLUSTER WITH object_storage_endpoints = '{changed}'")

    # Adding an endpoint, and dropping it while unused, leave the client of the open sstables in
    # place, so they stay readable (SCYLLADB-6469).
    extra = endpoints + [{**base, 'name': 'extra', 'uri': base['name']}]
    await cql.run_async(f"ALTER CLUSTER WITH object_storage_endpoints = '{json.dumps(extra)}'")
    await wait_for_endpoints(manager, {server: {'store': base['name'], 'extra': base['name']}})
    assert cql.execute(read).one().value == 1, 'Unexpected value after adding an endpoint'
    await cql.run_async(f"ALTER CLUSTER WITH object_storage_endpoints = '{json.dumps(endpoints)}'")
    await wait_for_endpoints(manager, {server: {'store': base['name']}})
    assert cql.execute(read).one().value == 1, 'Unexpected value after dropping an endpoint'

    await manager.server_restart(server.server_id)
    cql, _ = await manager.get_ready_cql([server])
    await wait_for_endpoints(manager, {server: {'store': base['name']}})
    assert cql.execute(read).one().value == 1, 'Unexpected value after the restart'

    # The keyspace cannot be created without the endpoint, so the dump leads with the list, in a
    # row of its own type that a restore does not take for config it may apply late or skip.
    dump = list(cql.execute('DESC SCHEMA WITH INTERNALS'))
    assert (dump[0].type, dump[0].name) == ('schema_prerequisite', 'cluster'), dump[0]
    assert dump[0].create_statement == f"ALTER CLUSTER WITH object_storage_endpoints = '{canonical}';"
    assert not any('object_storage_endpoints' in row.create_statement for row in dump[1:])

    # Replayed in the order of the dump, on a cluster that has no endpoint.
    cql.execute('DROP KEYSPACE ks')
    await cql.run_async('ALTER CLUSTER WITH object_storage_endpoints = null')
    await wait_for_endpoints(manager, {server: {}})
    for row in dump:
        if row.type == 'schema_prerequisite' or row.keyspace_name == 'ks':
            cql.execute(row.create_statement)
        if row.type == 'schema_prerequisite':
            # FIXME: ALTER CLUSTER returns before the node applies the value. Drop the wait
            # once SCYLLADB-6125 is fixed.
            await wait_for_endpoints(manager, {server: {'store': base['name']}})
    assert cql.execute(read).one() is None


async def test_cluster_endpoints_replace_the_node_list(manager: ScyllaClusterManager):
    '''The list set for the cluster replaces the scylla.yaml list of every node as a whole,
    and removing it returns each node to its own list.'''
    def endpoint(name, uri):
        return {'name': name, 'type': 'gs', 'uri': uri, 'credentials_file': 'none'}

    with_list = await manager.server_add(config={'object_storage_endpoints': [endpoint('local', 'http://127.0.0.1:1')]})
    without = await manager.server_add(config=NO_ENDPOINTS)
    cql, _ = await manager.get_ready_cql([with_list, without])
    await wait_for_endpoints(manager, {with_list: {'local': 'http://127.0.0.1:1'}, without: {}})

    everywhere = {'store': 'http://127.0.0.1:3', 'archive': 'http://127.0.0.1:4'}
    value = json.dumps([endpoint(name, uri) for name, uri in everywhere.items()])
    await cql.run_async(f"ALTER CLUSTER WITH object_storage_endpoints = '{value}'")
    await wait_for_endpoints(manager, {with_list: everywhere, without: everywhere})

    await cql.run_async('ALTER CLUSTER WITH object_storage_endpoints = null')
    await wait_for_endpoints(manager, {with_list: {'local': 'http://127.0.0.1:1'}, without: {}})


@pytest.mark.requires_error_injection
async def test_endpoint_change_checked_against_committed_list(manager: ScyllaClusterManager):
    '''ALTER CLUSTER checks a change of an endpoint against the last committed list, not against
    a node config that has not applied it yet.'''
    def endpoint(name, uri):
        return {'name': name, 'type': 'gs', 'uri': uri, 'credentials_file': 'none'}

    server = await manager.server_add(config=NO_ENDPOINTS)
    cql, _ = await manager.get_ready_cql([server])
    await wait_for_endpoints(manager, {server: {}})

    await manager.api.enable_injection(server.ip_addr, 'cluster_config_skip_change_refresh', one_shot=False)
    added = json.dumps([endpoint('store', 'http://127.0.0.1:1')])
    await cql.run_async(f"ALTER CLUSTER WITH object_storage_endpoints = '{added}'")
    assert await manager.api.get_config(server.ip_addr, 'object_storage_endpoints') == {}, 'the node applied the list'

    moved = json.dumps([endpoint('store', 'http://127.0.0.1:2')])
    with pytest.raises(InvalidRequest, match='endpoint store changes its type, address or region'):
        await cql.run_async(f"ALTER CLUSTER WITH object_storage_endpoints = '{moved}'")

    # The other way around: a node that still has an endpoint the last committed list dropped
    # accepts the endpoint again at another address.
    await manager.api.disable_injection(server.ip_addr, 'cluster_config_skip_change_refresh')
    await cql.run_async(f"ALTER CLUSTER WITH object_storage_endpoints = '{added}'")
    await wait_for_endpoints(manager, {server: {'store': 'http://127.0.0.1:1'}})
    await manager.api.enable_injection(server.ip_addr, 'cluster_config_skip_change_refresh', one_shot=False)
    await cql.run_async("ALTER CLUSTER WITH object_storage_endpoints = '[]'")
    assert await manager.api.get_config(server.ip_addr, 'object_storage_endpoints') != {}, 'the node applied the list'
    await cql.run_async(f"ALTER CLUSTER WITH object_storage_endpoints = '{moved}'")
