# Copyright 2020-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# This file configures pytest for all tests in this directory, and also
# defines common test fixtures for all of them to use. A "fixture" is some
# setup which an individual test requires to run; The fixture has setup code
# and teardown code, and if multiple tests require the same fixture, it can
# be set up only once - while still allowing the user to run individual tests
# and automatically setting up the fixtures they need.

import pytest
from cassandra.cluster import NoHostAvailable
from cassandra.protocol import SyntaxException, ConfigurationException, InvalidRequest
from cassandra.connection import DRIVER_NAME, DRIVER_VERSION
from cassandra.protocol import ConfigurationException
import json
import os
import subprocess
import tempfile
import time
import random

from test.pylib.skip_types import skip_env
from test.pylib.connect_options import add_host_option, add_cql_connection_options, add_s3_options
from test.pylib.scylla_cluster import ScyllaCluster
from .util import StorageEngine, unique_name, new_test_keyspace, new_function, keyspace_has_tablets, cql_session, local_process_id, local_process_command, is_scylla, config_value_context, is_cassandra_older_than, Clock
from .nodetool import scylla_log
from ..conftest import dynamic_scope
from .vector_store_mock import VectorStoreMock

print(f"Driver name {DRIVER_NAME}, version {DRIVER_VERSION}")


# By default, tests run against a CQL server (Scylla or Cassandra) listening
# on localhost:9042. Add the --host and --port options to allow overriding
# these defaults.
def pytest_addoption(parser):
    add_host_option(parser)
    add_cql_connection_options(parser)
    parser.addoption('--no-s3', action="store_true", help="Signal to not run S3 related tests")
    add_s3_options(parser)


@pytest.fixture(scope=dynamic_scope())
async def host(request, scylla_cluster: ScyllaCluster | None) -> str:
    if scylla_cluster is None:
        return request.config.getoption("--host")
    return scylla_cluster.endpoint()


# "cql" fixture: set up client object for communicating with the CQL API.
# The host/port combination of the server are determined by the --host and
# --port options, and defaults to localhost and 9042, respectively.
@pytest.fixture(scope=dynamic_scope())
def cql(request, host):
    port = request.config.getoption("--port")
    try:
        # Use the default superuser credentials, which work for both Scylla and Cassandra
        with cql_session(
                host=host,
                port=port,
                is_ssl=request.config.getoption("--ssl"),
                username=request.config.getoption("--auth_username") or "cassandra",
                password=request.config.getoption("--auth_password") or "cassandra",
        ) as session:
            # Many tests do a non-LWT write followed by an LWT write to the
            # same row. On Cassandra, an LWT's write uses a timestamp with
            # millisecond granularity, so it may be older than the driver's
            # microsecond-granularity client-side timestamp of the preceding
            # non-LWT write in the same millisecond. The LWT is then reported
            # as applied but loses to the earlier write (CASSANDRA-11000,
            # "Won't Fix"). Avoid this by letting Cassandra generate all timestamps,
            # as Cassandra's own unit tests do: server-side timestamps and LWT
            # timestamps come from the same monotonic clock.
            if not is_scylla(session):
                session.use_client_timestamp = False
            yield session
            session.shutdown()
    except NoHostAvailable:
        # We couldn't create a cql connection. Instead of reporting that
        # each individual test failed, let's just exit immediately.
        pytest.exit(f"Cannot connect to Scylla at --host={host} --port={port}", returncode=pytest.ExitCode.INTERNAL_ERROR)

# A function-scoped autouse=True fixture allows us to test after every test
# that the CQL connection is still alive - and if not report the test which
# crashed Scylla and stop running any more tests.
@pytest.fixture(scope="function", autouse=True)
def cql_test_connection(cql, request):
    scylla_log(cql, f'test/cqlpy: Starting {request.node.parent.name}::{request.node.name}', 'info')
    if cql_test_connection.scylla_crashed:
        skip_env('Server down')
    yield
    # A test must not run "USE" on the shared cql session - that will not only
    # modify the current connection for other tests, it can permanently break
    # reconnection attempts if the USEd keyspace (remembered by the driver in
    # cql.keyspace) has been already deleted. So if a test did change the
    # keyspace, we declare the test failed, but then "repair" the driver's
    # state so the following tests can continue normally. We must do this
    # before checking the connection below, because that check may itself
    # fail if the connection needs to be reopened.
    if cql.keyspace is not None:
        cql.keyspace = None
        for host in cql.cluster.metadata.all_hosts():
            future = cql.add_or_renew_pool(host, False)
            # We have not been able to reconnect, we can't continue the tests
            if not future or not future.result():
                cql_test_connection.scylla_crashed = True
        pytest.fail(f'Test {request.node.parent.name}::{request.node.name} used "USE" on the shared session. Use new_cql() if you want to use "USE"')
    try:
        # We want to run a do-nothing CQL command.
        # "BEGIN BATCH APPLY BATCH" is the closest to do-nothing I could find...
        cql.execute("BEGIN BATCH APPLY BATCH")
    except:
        cql_test_connection.scylla_crashed = True
        pytest.fail(f'Scylla appears to have crashed in test {request.node.parent.name}::{request.node.name}')
    scylla_log(cql, f'test/cqlpy: Ended {request.node.parent.name}::{request.node.name}', 'info')

cql_test_connection.scylla_crashed = False

# Until Cassandra 4, NetworkTopologyStrategy did not support the option
# replication_factor (https://issues.apache.org/jira/browse/CASSANDRA-14303).
# We want to allow these tests to run on Cassandra 3.* (for the convenience
# of developers who happen to have it installed), so we'll use the older
# syntax that needs to specify a DC name explicitly. For this, will have
# a "this_dc" fixture to figure out the name of the current DC, so it can be
# used in NetworkTopologyStrategy.
@pytest.fixture(scope=dynamic_scope())
def this_dc(cql):
    yield cql.execute("SELECT data_center FROM system.local").one()[0]

# A keyspace using tablets, or None if tablets aren't supported (Cassandra,
# or old versions of Scylla). Tablets don't need to be enabled by default
# (see has_tablets) - a keyspace can explicitly ask to use tablets.
@pytest.fixture(scope=dynamic_scope())
def test_keyspace_tablets(cql, this_dc, has_tablets):
    if not is_scylla(cql):
        yield None
        return

    name = unique_name()
    try:
        cql.execute("CREATE KEYSPACE " + name + " WITH REPLICATION = { 'class' : 'NetworkTopologyStrategy', '" + this_dc + "' : 1 } AND TABLETS = {'enabled': true}")
    except (SyntaxException, ConfigurationException, InvalidRequest):
        # Old versions of Scylla (e.g., test/cqlpy/run --release) may not
        # support tablets, or not enable them. But if tablets are the
        # default, creating a keyspace with tablets must work, so don't
        # hide its failure - which would silently skip tablets tests.
        if has_tablets:
            raise
        yield None
        return
    yield name
    cql.execute("DROP KEYSPACE " + name)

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

# "test_keyspace" fixture: Creates and returns a temporary keyspace to be
# used in tests that need a keyspace. The keyspace is created with RF=1,
# and automatically deleted at the end.
@pytest.fixture(scope=dynamic_scope())
def test_keyspace(request, test_keyspace_vnodes, test_keyspace_tablets, cql, this_dc):
    if hasattr(request, "param"):
        if request.param == "vnodes":
            yield test_keyspace_vnodes
        elif request.param == "tablets":
            if not test_keyspace_tablets:
                skip_env("tablet-specific test skipped")
            yield test_keyspace_tablets
        else:
            pytest.fail(f"test_keyspace(): invalid request parameter: {request.param}")
    else:
        name = unique_name()
        cql.execute("CREATE KEYSPACE " + name + " WITH REPLICATION = { 'class' : 'NetworkTopologyStrategy', '" + this_dc + "' : 1 }")
        yield name
        cql.execute("DROP KEYSPACE " + name)

# The "storage_engine" fixture returns the StorageEngine of the table of a
# test. A test that uses the fixture lists its engines in a parametrize mark,
# for example:
#   @pytest.mark.parametrize("storage_engine", storage_engines(StorageEngine.NORMAL, StorageEngine.LOGSTOR), indirect=True)
# The test adds storage_engine.table_options to the CREATE TABLE statement of
# its table.
# The fixture fails a test that does not list its engines, so that the reader
# of a test always sees the engines that the test runs on.
# The logstor engine is a Scylla-only feature, so the fixture skips the
# logstor case when the test runs on Cassandra. A logstor table needs a
# keyspace with tablets, so the fixture also skips the logstor case when new
# keyspaces use vnodes by default (test/cqlpy/run --vnodes).
@pytest.fixture
def storage_engine(request, cql, has_tablets):
    if not hasattr(request, "param"):
        pytest.fail("storage_engine: parametrize the test with storage_engines() and indirect=True")
    if request.param is StorageEngine.LOGSTOR and not is_scylla(cql):
        skip_env("The logstor storage engine is a Scylla-only feature")
    if request.param is StorageEngine.LOGSTOR and not has_tablets:
        skip_env("The logstor storage engine needs tablets enabled by default")
    return request.param

# The "scylla_only" fixture can be used by tests for Scylla-only features,
# which do not exist on Apache Cassandra. A test using this fixture will be
# skipped if running with "run-cassandra".
@pytest.fixture(scope=dynamic_scope())
def scylla_only(cql):
    # We recognize Scylla by checking if there is any system table whose name
    # contains the word "scylla":
    if not is_scylla(cql):
        skip_env('Scylla-only test skipped')

# "cassandra_bug" is similar to "scylla_only", except instead of skipping
# the test, it is expected to fail (xfail) on Cassandra. It should be used
# in rare cases where we consider Scylla's behavior to be the correct one,
# and Cassandra's to be the bug.
@pytest.fixture(scope=dynamic_scope())
def cassandra_bug(cql):
    # We recognize Scylla by checking if there is any system table whose name
    # contains the word "scylla":
    names = [row.table_name for row in cql.execute("SELECT * FROM system_schema.tables WHERE keyspace_name = 'system'")]
    if not any('scylla' in name for name in names):
        pytest.xfail('A known Cassandra bug')

# "new_to_cassandra_6" can be used by tests of features which Cassandra added
# only in Cassandra 6. A test using this fixture is skipped when running on
# an older version of Cassandra, but runs on Scylla and on Cassandra 6 or newer.
@pytest.fixture(scope=dynamic_scope())
def new_to_cassandra_6(cql):
    if is_cassandra_older_than(cql, (6, 0)):
        skip_env('Test needs Cassandra 6 or newer')

# "cassandra_6_bug" is like "cassandra_bug", but for a bug which Cassandra
# introduced in Cassandra 6: A test using this fixture is expected to fail
# (xfail) on Cassandra 6 or newer, but runs normally on Scylla and on older
# Cassandra, where it passes.
@pytest.fixture(scope=dynamic_scope())
def cassandra_6_bug(cql):
    if not is_scylla(cql) and not is_cassandra_older_than(cql, (6, 0)):
        pytest.xfail('A known Cassandra 6 bug')

# Unfortunately, while ScyllaDB and Cassandra support the same UDF
# feature, each supports a different choice of languages. In particular,
# Cassandra supports Java and ScyllaDB doesn't - but ScyllaDB supports
# Lua. The following fixture can be used to check if the server supports
# Java UDFs - and if it doesn't, the test should use Lua.
@pytest.fixture(scope=dynamic_scope())
def has_java_udf(cql, test_keyspace):
    try:
        with new_function(cql, test_keyspace, "(i int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return 42;'"):
            return True
    except InvalidRequest as e:
        # When the language "java" is not supported, Scylla prints the
        # error message "Language 'java' is not supported". Cassandra
        # isn't expected to fail here because it does support Java.
        # Any other error here indicates an unexpected bug.
        assert "Language 'java' is not supported" in str(e)
        return False

# Older versions of the Cassandra driver had a bug where if Scylla returns
# an empty page, the driver would immediately stop reading even if this was
# not the last page. Some tests which filter out most of the results can end
# up with some empty pages, and break on buggy versions of the driver. These
# tests should be skipped when using a buggy version of the driver. This is
# the purpose of the following fixture.
# This driver bug was fixed in Scylla driver 3.24.5 and Datastax driver
# 3.25.1, in the following commits:
# https://github.com/scylladb/python-driver/commit/6ed53d9f7004177e18d9f2ea000a7d159ff9278e,
# https://github.com/datastax/python-driver/commit/1d9077d3f4c937929acc14f45c7693e76dde39a9
@pytest.fixture(scope="function")
def driver_bug_1():
    scylla_driver = 'Scylla' in DRIVER_NAME
    driver_version = tuple(int(x) for x in DRIVER_VERSION.split('.'))
    if (scylla_driver and driver_version < (3, 24, 5) or
            not scylla_driver and driver_version <= (3, 25, 0)):
        skip_env("Python driver too old to run this test")

# `random_seed` fixture should be used when the test uses random module.
# If the fixture is used, the seed is visible in case of test's failure,
# so it can be easily recreated.
# The state of random module is restored to before-test state after the test finishes.
@pytest.fixture(scope="function")
def random_seed():
    state = random.getstate()
    seed = time.time()
    print(f"Using seed {seed}")
    random.seed(seed)
    yield seed
    random.setstate(state)

# TODO: use new_test_table and "yield from" to make shared test_table
# fixtures with some common schemas.

# To run the Scylla tools, we need to run Scylla executable itself, so we
# need to find the path of the executable that was used to run Scylla for
# this test. We do this by trying to find a local process which is listening
# to the address and port to which our our CQL connection is connected.
# If such a process exists, we verify that it is Scylla, and return the
# path of the command that started it, not of its executable: in the
# relocatable package, only the command (bin/scylla) sets up the libraries
# that the executable needs. If we can't find it we use skip_env() to skip
# tests relying on this executable.
@pytest.fixture(scope=dynamic_scope())
def scylla_path(cql):
    pid = local_process_id(cql)
    if not pid:
        skip_env("Can't find local Scylla process")
    # Now that we know the process id, use /proc to find the command.
    try:
        path = local_process_command(pid)
    except OSError:
        skip_env("Can't find local Scylla executable")
    # Confirm that this command is a real tool-providing Scylla by trying
    # to run it with the "--list-tools" option
    try:
        subprocess.check_output([path, '--list-tools'])
    except:
        skip_env("Local server isn't Scylla")
    return path

# A fixture for finding Scylla's data directory. We get it using the CQL
# interface to Scylla's configuration. If the server is remote, the directory
# retrieved this way is irrelevant, whether or not it exists on the local
# machine, and the tests using this fixture access the directory. So this
# fixture skips the test if the running Scylla is not on the local machine.
@pytest.fixture(scope=dynamic_scope())
def scylla_data_dir(cql):
    if not local_process_id(cql):
        skip_env("Can't find local Scylla process")
    try:
        dir = json.loads(cql.execute("SELECT value FROM system.config WHERE name = 'data_file_directories'").one().value)[0]
        return dir
    except:
        skip_env("Can't find Scylla sstable directory")

@pytest.fixture(scope="function")
def temp_workdir():
    """ Creates a temporary work directory, for the scope of a single test. """
    with tempfile.TemporaryDirectory() as workdir:
        yield workdir

# "has_tablets" is true if new keyspaces use tablets *by default*. Note that
# it doesn't mean whether tablets are supported at all: when it's false, it
# may be Cassandra or an old Scylla without tablets, but also a Scylla where
# the default is vnodes (e.g., test/cqlpy/run --vnodes), where a keyspace can
# still explicitly ask to use tablets (see test_keyspace_tablets).
@pytest.fixture(scope=dynamic_scope())
def has_tablets(cql, this_dc):
    with new_test_keyspace(cql, " WITH REPLICATION = {'class' : 'NetworkTopologyStrategy', '" + this_dc + "': 1}") as keyspace:
        return keyspace_has_tablets(cql, keyspace)

@pytest.fixture(scope="function")
def skip_without_tablets(scylla_only, has_tablets):
    if not has_tablets:
        skip_env("Test needs tablets enabled by default")


# Like skip_without_tablets but does not require scylla_only, so Cassandra
# tests using this fixture will run (Cassandra has no tablet prerequisite).
@pytest.fixture(scope="function")
def skip_on_scylla_vnodes(cql, has_tablets):
    if is_scylla(cql) and not has_tablets:
        skip_env("Test needs tablets enabled by default")

# A keyspace whose tables are strongly consistent. The test is skipped on
# Cassandra and with --vnodes, which don't support strongly consistent tables,
# and on a build without the strongly-consistent-tables experimental feature
# (such as an older release under --release). Any other error creating the
# keyspace is a regression and fails the test.
@pytest.fixture(scope="module")
def sc_keyspace(cql, scylla_only, has_tablets):
    if not has_tablets:
        skip_env('Strongly consistent tables need a tablet based keyspace')
    keyspace = unique_name()
    try:
        cql.execute(f"CREATE KEYSPACE {keyspace} WITH replication = "
                    "{'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                    "AND tablets = {'initial': 1} AND consistency = 'global'")
    except ConfigurationException as e:
        if 'strongly_consistent_tables' not in str(e):
            raise
        skip_env('Strongly consistent tables need the strongly-consistent-tables feature on')
    yield keyspace
    cql.execute(f"DROP KEYSPACE {keyspace}")

# Recent versions of Scylla deprecated the "WITH COMPACT STORAGE" feature,
# but it can be enabled temporarily for a test. So to keep our old compact
# storage tests alive for a while longer (at least until this feature is
# completely removed from Scylla), the "compact_storage" fixture can be
# added to enable WITH COMPACT STORAGE for the duration of this test.
@pytest.fixture(scope="function")
def compact_storage(cql):
    try:
        with config_value_context(cql, 'enable_create_table_with_compact_storage', 'true') as ctx:
            yield ctx
    except:
        # enable_create_table_with_compact_storage is a scylla only feature
        # so the above may fail on cassandra.
        # This is fine since compact storage is enabled there by default.
        yield

# Skip tests that require a running S3 server if the --no-s3 option is set, intended to be set from test/cqlpy/run
# Otherwise, use the provided S3 server to run all S3 related tests
@pytest.fixture
def skip_s3_tests(request):
    if request.config.getoption("--no-s3", default=None):
        skip_env("Skipping S3 related tests being run from test/cqlpy/run")


# Module-scoped, so vector store client settings set by mock does not leak into other test files.
@pytest.fixture(scope="module")
def _vector_store_mock_session(cql):
    mock = VectorStoreMock()
    if not is_scylla(cql):
        # Yield a mock without starting the HTTP server so tests can run
        # on Cassandra (where the vector store service is not needed).
        yield mock
        return

    if not local_process_id(cql):
        skip_env("Vector store mock requires a local Scylla process")
    host = cql.hosts[0].endpoint.address
    mock.start(host)
    try:
        with config_value_context(cql, "vector_store_primary_uri", f"http://{host}:{mock.port}"):
            yield mock
    finally:
        mock.stop()


# Fixture for tests which need a working vector store - tests that really
# perform vector searches, as opposed to tests which only check syntax.
# On Scylla, such tests are skipped unless Scylla is configured to use a
# vector store (e.g., test/cqlpy/run was run with the "--vs" option, which
# also runs a vector store). Cassandra has vector search built in, so these
# tests always run on Cassandra.
@pytest.fixture(scope=dynamic_scope())
def needs_vector_store(cql):
    if is_scylla(cql):
        uri = list(cql.execute("SELECT value FROM system.config WHERE name = 'vector_store_primary_uri'"))
        # The value is JSON, so an empty URI is '""'.
        if not uri or not json.loads(uri[0].value):
            skip_env('Vector Store is not configured (run with --vs)')

@pytest.fixture(scope="function")
def vector_store_mock(_vector_store_mock_session):
    _vector_store_mock_session.reset()
    yield _vector_store_mock_session

# The "clock" fixture lets a test move the server's clock forward instead
# of really waiting. See the Clock class in util.py.
@pytest.fixture(scope="function")
def clock(cql):
    c = Clock(cql)
    yield c
    c._restore()
