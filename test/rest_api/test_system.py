# Copyright 2021-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

import time

import pytest
import requests

from ..cqlpy.util import new_test_table, new_test_keyspace

def test_system_uptime_ms(rest_api):
    resp = rest_api.send('GET', "system/uptime_ms")
    resp.raise_for_status()


def test_system_highest_sstable_format(rest_api):
    resp = rest_api.send('GET', "system/highest_supported_sstable_version")
    resp.raise_for_status()
    assert resp.json() == "mu"

def test_chosen_sstable_format(rest_api):
    resp = rest_api.send('GET', "system/chosen_sstable_version")
    resp.raise_for_status()
    assert resp.json() == "mt"

def test_chosen_sstable_format_of_table(cql, this_dc, rest_api):
    """With the keyspace and table parameters, system/chosen_sstable_version reports the
    version which that table writes. Without them it reports the version a table writes
    when neither it nor its keyspace sets the sstable_format cluster config option: the
    one set for the cluster, and the one of the node's configuration when none is."""
    def chosen(**params):
        resp = rest_api.send('GET', "system/chosen_sstable_version", params=params)
        resp.raise_for_status()
        return resp.json()

    def wait_for_chosen(expected, **params):
        # The option reaches the table asynchronously, after the statement returned.
        deadline = time.time() + 60
        while chosen(**params) != expected:
            assert time.time() < deadline, f"chosen sstable version is not {expected}"
            time.sleep(0.1)

    ksdef = f"WITH REPLICATION = {{ 'class' : 'NetworkTopologyStrategy', '{this_dc}' : '1' }}"
    with new_test_keyspace(cql, ksdef) as keyspace:
        with new_test_table(cql, keyspace, "a int, PRIMARY KEY (a)") as t:
            table = t.split('.')[1]
            assert chosen(keyspace=keyspace, table=table) == "mt"

            cql.execute(f"ALTER TABLE {t} WITH sstable_format = 'me'")
            wait_for_chosen("me", keyspace=keyspace, table=table)
            # What other tables write is not affected.
            assert chosen() == "mt"

            cql.execute(f"ALTER TABLE {t} WITH sstable_format = null")
            wait_for_chosen("mt", keyspace=keyspace, table=table)

            try:
                cql.execute("ALTER CLUSTER WITH sstable_format = 'mu'")
                wait_for_chosen("mu")
                wait_for_chosen("mu", keyspace=keyspace, table=table)
            finally:
                cql.execute("ALTER CLUSTER WITH sstable_format = null")
            wait_for_chosen("mt")
            wait_for_chosen("mt", keyspace=keyspace, table=table)

            for params in ({"keyspace": keyspace}, {"table": table},
                           {"keyspace": keyspace, "table": "no_such_table"},
                           {"keyspace": "no_such_keyspace", "table": table}):
                resp = rest_api.send('GET', "system/chosen_sstable_version", params=params)
                assert resp.status_code == requests.codes.bad_request, params

@pytest.mark.parametrize("params", [
    ("storage_service/compaction_throughput", "value"),
    ("storage_service/stream_throughput", "value")
])
def test_io_throughput(rest_api, params):
    resp = rest_api.send("POST", params[0], params={ params[1]: 100 })
    resp.raise_for_status()
    resp = rest_api.send("GET", params[0])
    resp.raise_for_status()
    assert resp.json() == 100
    resp = rest_api.send("POST", params[0], params={ params[1]: 0 })
    resp.raise_for_status()
    resp = rest_api.send("GET", params[0])
    resp.raise_for_status()
    assert resp.json() == 0
    resp = rest_api.send("POST", params[0])
    assert resp.status_code == requests.codes.bad_request
