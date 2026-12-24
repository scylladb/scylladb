#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Tests of four kinds side by side, outside the directories that their fixtures were written for.

They check test.py, not Scylla: that the fixtures of test/cqlpy, test/alternator, test/rest_api and test/cluster work in any
directory.  Remove them once a directory of real tests has all four kinds.
"""

import pytest

from test.alternator.cluster_specs import AlternatorNode
from test.cluster.cluster_specs import EmptyCluster
from test.cqlpy.cluster_specs import CqlpyNode, use_cluster
from test.cqlpy.util import new_test_table


@use_cluster(CqlpyNode)
@pytest.mark.usefixtures("cql_test_connection")
def test_cql(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, v int") as table:
        cql.execute(f"INSERT INTO {table} (p, v) VALUES (1, 2)")
        assert list(cql.execute(f"SELECT v FROM {table} WHERE p = 1")) == [(2,)]


@use_cluster(AlternatorNode)
@pytest.mark.usefixtures("dynamodb_test_connection")
def test_alternator(test_table_s, alternator_only, alternator_cql, rest_api_url):
    test_table_s.put_item(Item={"p": "x", "a": "y"})
    assert test_table_s.get_item(Key={"p": "x"}, ConsistentRead=True)["Item"] == {"p": "x", "a": "y"}
    assert list(alternator_cql.execute(f'SELECT p FROM "alternator_{test_table_s.name}"."{test_table_s.name}"')) == [("x",)]


@use_cluster(CqlpyNode)
def test_rest_api(rest_api, test_keyspace_vnodes):
    response = rest_api.send("GET", "storage_service/keyspaces")
    response.raise_for_status()
    assert test_keyspace_vnodes in response.json()


@use_cluster(EmptyCluster)
async def test_cluster(manager):
    await manager.servers_add(2)
    assert len(await manager.get_cql().run_async("SELECT * FROM system.peers")) == 1
