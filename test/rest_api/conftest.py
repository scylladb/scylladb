# Copyright 2021-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# This file configures pytest for all tests in this directory, and also
# defines common test fixtures for all of them to use. A "fixture" is some
# setup which an individual test requires to run; The fixture has setup code
# and teardown code, and if multiple tests require the same fixture, it can
# be set up only once - while still allowing the user to run individual tests
# and automatically setting up the fixtures they need.

import pytest
import requests

from test.cluster_specs import SharedNode, use_cluster
from test.conftest import dynamic_scope
from test.cqlpy.conftest import host, cql, this_dc  # add required fixtures
from test.cqlpy.util import unique_name, new_test_keyspace, keyspace_has_tablets, is_scylla
from test.pylib.skip_types import skip_env
from test.pylib.connect_options import add_host_option, add_cql_connection_options


class RestApiNode(SharedNode):
    """The server that the tests of test/rest_api share."""

    cmdline_options = [
        "--enable-tablets=true",
        "--tablets-initial-scale-factor=1",
    ]


pytestmark = use_cluster(RestApiNode)


# By default, tests run against a Scylla server listening
# on localhost:9042 for CQL and localhost:10000 for the REST API.
# Add the --host, --port, --ssl, or --api-port options to allow overriding these defaults.
def pytest_addoption(parser):
    add_host_option(parser)
    add_cql_connection_options(parser)
    parser.addoption('--api-port', action='store', default='10000',
        help='server REST API port to connect to')

class RestApiSession:
    def __init__(self, host, port):
        self.host = host
        self.port = port
        self.session = requests.Session()

    def send(self, method, path, params={}, json_body=None):
        url=f"http://{self.host}:{self.port}/{path}"
        if params:
            sep = '?'
            for key, value in params.items():
                if isinstance(value, list):
                    for v in value:
                        url += f"{sep}{key}={v}"
                        sep = '&'
                else:
                    url += f"{sep}{key}={value}"
                    sep = '&'
        req = self.session.prepare_request(requests.Request(method, url, json=json_body))
        return self.session.send(req)

# "api" fixture: set up client object for communicating with Scylla API.
# The host/port combination of the server are determined by the --host and
# --port options, and defaults to localhost and 10000, respectively.
@pytest.fixture(scope=dynamic_scope())
def rest_api(request, host):
    port = request.config.getoption('api_port')
    return RestApiSession(host, port)

# Keyspace scrub takes a snapshot of the tables it scrubs, and dropping a
# keyspace doesn't delete its snapshots. A test which leaves snapshots
# behind uses this fixture to delete them, so they don't pile up on a
# server which later tests reuse. Snapshots taken before the test are
# kept: the tests may run against an existing server.
@pytest.fixture(scope="function")
def delete_snapshots(rest_api):
    def snapshot_tags():
        resp = rest_api.send("GET", "storage_service/snapshots")
        resp.raise_for_status()
        return {snapshot["key"] for snapshot in resp.json()}
    tags_before = snapshot_tags()
    yield
    for tag in snapshot_tags() - tags_before:
        rest_api.send("DELETE", "storage_service/snapshots", {"tag": tag}).raise_for_status()

# The "scylla_only" fixture can be used by tests for Scylla-only features,
# which do not exist on Apache Cassandra. A test using this fixture will be
# skipped if running with "run-cassandra".
@pytest.fixture(scope=dynamic_scope())
def scylla_only(cql):
    # We recognize Scylla by checking if there is any system table whose name
    # contains the word "scylla":
    if not is_scylla(cql):
        skip_env('Scylla-only test skipped')

@pytest.fixture(scope=dynamic_scope())
def has_tablets(cql):
    with new_test_keyspace(cql, " WITH REPLICATION = {'class' : 'NetworkTopologyStrategy', 'replication_factor': 1}") as keyspace:
        return keyspace_has_tablets(cql, keyspace)

@pytest.fixture(scope="function")
def skip_with_tablets(has_tablets):
    if has_tablets:
        skip_env("Test may crash with tablets experimental feature on")

@pytest.fixture(scope="function")
def skip_without_tablets(scylla_only, has_tablets):
    if not has_tablets:
        skip_env("Test needs tablets experimental feature on")

@pytest.fixture(scope=dynamic_scope())
def test_keyspace_vnodes(cql, this_dc, has_tablets):
    name = unique_name()
    if has_tablets:
        cql.execute("CREATE KEYSPACE " + name + " WITH REPLICATION = { 'class' : 'NetworkTopologyStrategy', '" + this_dc + "' : 1 } AND TABLETS = {'enabled': false}")
    else:
        # If tablets are not available or not enabled, we just create a regular keyspace
        cql.execute("CREATE KEYSPACE " + name + " WITH REPLICATION = { 'class' : 'NetworkTopologyStrategy', '" + this_dc + "' : 1 }")
    yield name
    cql.execute("DROP KEYSPACE " + name)

# This keyspace uses tablets (if enabled), and some tests need no keyspace
# using tablets to exist (e.g., the storage_service/ownership API refuses
# to work if a keyspace uses tablets), so this fixture must not be
# session-scoped, and leave this keyspace behind for all following tests.
@pytest.fixture(scope="module")
def test_keyspace(cql, this_dc):
    name = unique_name()
    cql.execute("CREATE KEYSPACE " + name + " WITH REPLICATION = { 'class' : 'NetworkTopologyStrategy', '" + this_dc + "' : 1 }")
    yield name
    cql.execute("DROP KEYSPACE " + name)
