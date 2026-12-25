# Copyright 2023-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

import pytest
import time
from test.cqlpy import nodetool
from test.cqlpy.util import new_test_table
from test.cqlpy.cluster_specs import CqlpyNode, OwnNode, use_cluster
from cassandra.cluster import NoHostAvailable
from cassandra.query import SimpleStatement, BatchStatement, BatchType

pytestmark = [use_cluster(CqlpyNode), pytest.mark.usefixtures("cql_test_connection"), pytest.mark.cql_api]

# Test that disabling the CQL server ("nodetool disablebinary") makes
# requests fail, and enabling it again ("nodetool enablebinary") makes them
# work again, and that "nodetool statusbinary" reports whether it is running.
# The statusbinary checks were translated from scylla-dtest's
# nodetool_additional_test.py::TestNodetool::test_binary.
# Under test.py, the test gets a server of its own: while the CQL server is
# disabled, the sessions of the tests after it could not connect.
@use_cluster(OwnNode)
def test_enable_disable_binary(cql, test_keyspace):
    schema = 'k text, v text, primary key (k)'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"INSERT INTO {table} (k,v) VALUES ('foo', 'bar')")
        cql.execute(f"SELECT * FROM {table}")
        assert nodetool.statusbinary(cql)

        nodetool.disablebinary(cql)
        # If a check fails while the CQL server is disabled, enable it
        # anyway, so the following tests can still connect.
        try:
            assert not nodetool.statusbinary(cql)
            with pytest.raises(NoHostAvailable):
                cql.execute(f"SELECT * FROM {table}")
        finally:
            nodetool.enablebinary(cql)
        assert nodetool.statusbinary(cql)
        pause = 0.1
        while pause < 100:
            try:
                cql.execute(f"SELECT * FROM {table}")
                break
            except NoHostAvailable:
                time.sleep(pause)
                pause += pause
        else:
            assert False


def test_query_with_custom_payload(cql):
    cql.execute(
        SimpleStatement("SELECT * FROM system.local"),
        custom_payload={"request-id": b"test-request-id"}
    )


def test_execute_prepared_with_custom_payload(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, v text") as table:
        prepared = cql.prepare(f"INSERT INTO {table} (p, v) VALUES (?, ?)")
        cql.execute(
            prepared.bind([1, "hello"]),
            custom_payload={"request-id": b"test-request-id"}
        )


def test_batch_with_custom_payload(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, v text") as table:
        batch = BatchStatement(batch_type=BatchType.UNLOGGED)
        batch.add(SimpleStatement(f"INSERT INTO {table} (p, v) VALUES (1, 'a')"))
        batch.add(SimpleStatement(f"INSERT INTO {table} (p, v) VALUES (2, 'b')"))
        cql.execute(batch, custom_payload={"request-id": b"test-request-id"})


def test_request_with_multiple_payload_entries(cql):
    cql.execute(
        SimpleStatement("SELECT * FROM system.local"),
        custom_payload={
            "key-one": b"value-one",
            "key-two": b"\xde\xad\xbe\xef",
            "key-three": b"",
        }
    )


def test_request_with_large_payload_value(cql):
    cql.execute(
        SimpleStatement("SELECT * FROM system.local"),
        custom_payload={"large-key": b"x" * 8192}
    )


def test_custom_payload_does_not_affect_query_result(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, v text") as table:
        cql.execute(f"INSERT INTO {table} (p, v) VALUES (1, 'hello')")
        cql.execute(f"INSERT INTO {table} (p, v) VALUES (2, 'world')")

        without = sorted(cql.execute(f"SELECT p, v FROM {table}"))
        with_payload = sorted(cql.execute(
            SimpleStatement(f"SELECT p, v FROM {table}"),
            custom_payload={
                "key-a": b"A" * 100,
                "key-b": b"B" * 200,
            }
        ))
        assert without == with_payload
