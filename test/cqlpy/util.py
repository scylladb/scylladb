# Copyright 2020-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
##################################################################

# Various utility functions which are useful for multiple tests.
# Note that fixtures aren't here - they are in conftest.py.

import string
import random
import time
import socket
import os
import requests
import collections
import json
import re
import ssl
import pytest
from enum import Enum
from contextlib import contextmanager

import pytest

from cassandra.auth import PlainTextAuthProvider
from cassandra.cluster import Cluster, ConsistencyLevel, ExecutionProfile, EXEC_PROFILE_DEFAULT, NoHostAvailable
from cassandra.policies import RoundRobinPolicy
from cassandra.protocol import ServerError

from test.pylib.driver_utils import safe_driver_shutdown
from test.pylib.skip_types import skip_env

@contextmanager
def assert_server_error(match=None):
    # Older drivers retry SERVER_ERROR on other hosts and wrap it in
    # NoHostAvailable. Newer drivers rethrow it for non-idempotent statements.
    with pytest.raises((ServerError, NoHostAvailable), match=match) as excinfo:
        yield
    if isinstance(excinfo.value, NoHostAvailable):
        errors = excinfo.value.errors.values()
        assert errors and all(isinstance(error, ServerError) for error in errors)


def random_string(length=10, chars=string.ascii_uppercase + string.digits):
    return ''.join(random.choice(chars) for x in range(length))

def random_bytes(length=10):
    return bytearray(random.getrandbits(8) for _ in range(length))

# sleep to let a ttl (of `seconds`) expire and
# the commitlog minimum gc time, in seconds,
# to be greater than the tombstone deletion time
def sleep_till_whole_second(seconds=1):
    t = time.time()
    time.sleep(seconds - (t - int(t)))

# A function for picking a unique name for test keyspace or table.
# This name doesn't need to be quoted in CQL - it only contains
# lowercase letters, numbers, and underscores, and starts with a letter.
unique_name_prefix = 'cql_test_'
def unique_name():
    current_ms = int(round(time.time() * 1000))
    # If unique_name() is called twice in the same millisecond...
    if unique_name.last_ms >= current_ms:
        current_ms = unique_name.last_ms + 1
    unique_name.last_ms = current_ms
    return unique_name_prefix + str(current_ms)
unique_name.last_ms = 0

# Retries check() until it stops raising, for up to 60 seconds; returns its result.
# For example, ALTER CLUSTER applies a value in the background.
def eventually(check):
    deadline = time.time() + 60
    while True:
        try:
            return check()
        except Exception:
            if time.time() > deadline:
                raise
            time.sleep(0.1)

# Functions for picking a unique key to use when multiple tests want to use
# the same shared table and need to pick different keys so as not to collide.
# Because different runs do not share the same table (unique_name() above
# is used to pick the table name), the uniqueness of the keys we generate
# here does not need to be global - we can just use a simple counter to
# guarantee uniqueness.
def unique_key_string():
    unique_key_string.i += 1
    return 's' + str(unique_key_string.i)
unique_key_string.i = 0

def unique_key_int():
    unique_key_int.i += 1
    return unique_key_int.i
unique_key_int.i = 0


def is_scylla(cql):
    """ Check whether we are running against Scylla or not """
    # We recognize Scylla by checking if there is any system table whose name
    # contains the word "scylla":
    names = [row.table_name for row in cql.execute("SELECT * FROM system_schema.tables WHERE keyspace_name = 'system'")]
    return any('scylla' in name for name in names)

# Wait until the vector index with the given name, in the given keyspace,
# is ready for vector searches. In Scylla, a vector index is built
# asynchronously by an external vector store (see the "--vs" option of
# test/cqlpy/run), so a test that creates a vector index and immediately
# searches it may get an error that the index is missing. We wait until all
# the vector store nodes report the index as SERVING, and, if expected_size
# is given, until they have indexed this number of vectors - writes reach
# the vector store asynchronously too. In Cassandra, the vector index (SAI)
# is updated synchronously, so there is nothing to wait for.
VECTOR_STORE_TIMEOUT = 20
VECTOR_STORE_POLL_INTERVAL = 0.05

def wait_for_vector_index(cql, keyspace, index, expected_size=None, timeout=VECTOR_STORE_TIMEOUT):
    if not is_scylla(cql):
        return
    deadline = time.monotonic() + timeout
    while True:
        rows = list(cql.execute("SELECT index_state, size FROM system.custom_indexes WHERE keyspace_name = %s AND index_name = %s", (keyspace, index)))
        if rows and all(r.index_state == 'SERVING' and (expected_size is None or r.size == expected_size) for r in rows):
            return
        if time.monotonic() > deadline:
            raise TimeoutError(f'Timed out waiting for vector index {keyspace}.{index}: {rows}')
        time.sleep(VECTOR_STORE_POLL_INTERVAL)

# Repeatedly runs a vector search (or any other) query, until condition(rows)
# is true for its result rows, or `timeout` seconds elapse - like Alternator's
# test_vector.py::wait_for_search_vectors(). In Scylla, the vector store is
# eventually consistent: after a write, the vector index takes time to
# reflect it, so a test that checks a search result needs to retry. Errors
# are tolerated while waiting, but if the deadline is reached, we fail with
# `message`, and the last error (if any). In Cassandra, the vector index is
# updated synchronously, so the first attempt is expected to succeed.
def wait_for_vector_search(cql, query, condition, message, *args, timeout=VECTOR_STORE_TIMEOUT):
    deadline = time.monotonic() + timeout
    last_exception = None
    rows = None
    while True:
        try:
            rows = list(cql.execute(query, args) if args else cql.execute(query))
            last_exception = None
            if condition(rows):
                return rows
        except Exception as e:
            last_exception = e
        if time.monotonic() > deadline:
            msg = message(rows) if callable(message) else message
            if last_exception is not None:
                msg += f' (last error: {last_exception})'
            raise AssertionError(msg)
        time.sleep(VECTOR_STORE_POLL_INTERVAL)

# Check whether we are running against Cassandra older than the given
# version (a tuple, e.g., (6, 0)). Always false on Scylla (whose system.local
# reports a fake old release_version). Useful for tests of features which
# Cassandra added only in a recent version - see also the new_to_cassandra_6
# fixture.
def is_cassandra_older_than(cql, version):
    if is_scylla(cql):
        return False
    release_version = cql.execute("SELECT release_version FROM system.local").one().release_version
    # release_version looks like "5.0.4" or "6.0-alpha1"
    return tuple(int(x) for x in re.findall(r'\d+', release_version)[:len(version)]) < version

# Scylla's system.clients table lists the clients connected to it.
# Cassandra (4.0 and above) has a similar table, called system_views.clients.
def clients_table(cql):
    return 'system.clients' if is_scylla(cql) else 'system_views.clients'

def keyspace_has_tablets(cql, keyspace):
    """ Return true if the keyspace was created with tablets.

    We support running cqlpy against an older version of scylla, so we do
    the detection in a way that accounts for scylla possibly not even knowing
    what tablets is.
    For cassandra, this will always return no.

    If the keyspace was created with tablets, it will have an entry in
    `system_schema.scylla_keyspaces`, with `initial_tablets` set.
    So here, we simply query this table, looking for a partition for the
    appropriate keyspace. If the result has the `initial_tablets` column and it
    is set, the keyspace has tablets.
    """
    if not is_scylla(cql):
        return False

    try:
        res = list(cql.execute(f"SELECT * FROM system_schema.scylla_keyspaces WHERE keyspace_name='{keyspace}'"))
    except:
        # Antique versions of Scylla are is_scylla() but did not have
        # the scylla_keyspaces table. They didn't have tablets either, so
        # we should just return False.
        return False
    # The row might exist due to storage related options, but the tablets
    # related fields are null.
    # So we check that:
    # * the row exists
    # * `initial_tablets` has a value
    if not res:
        return False
    return getattr(res[0], "initial_tablets", None) is not None

# A utility function for creating a new temporary keyspace with given options.
# It can be used in a "with", as:
#   with new_test_keyspace(cql, '...') as keyspace:
# This is not a fixture - see those in conftest.py.
@contextmanager
def new_test_keyspace(cql, opts):
    keyspace = unique_name()
    cql.execute("CREATE KEYSPACE " + keyspace + " " + opts)
    try:
        yield keyspace
    finally:
        cql.execute("DROP KEYSPACE " + keyspace)

# A utility function for creating a new temporary table with a given schema.
# Because Scylla becomes slower when a huge number of uniquely-named tables
# are created and deleted (see https://github.com/scylladb/scylla/issues/7620)
# we keep here a list of previously used but now deleted table names, and
# reuse one of these names when possible.
# This function can be used in a "with", as:
#   with create_table(cql, test_keyspace, '...') as table:
previously_used_table_names = []
@contextmanager
def new_test_table(cql, keyspace, schema, extra=""):
    global previously_used_table_names
    if not previously_used_table_names:
        previously_used_table_names.append(unique_name())
    table_name = previously_used_table_names.pop()
    table = keyspace + "." + table_name
    cql.execute("CREATE TABLE " + table + "(" + schema + ")" + extra)
    try:
        yield table
    finally:
        cql.execute("DROP TABLE " + table)
        previously_used_table_names.append(table_name)

# A utility function for creating a new temporary user-defined type.
@contextmanager
def new_type(cql, keyspace, cmd, name=None):
    type_name = keyspace + "." + (name or unique_name())
    cql.execute("CREATE TYPE " + type_name + " " + cmd)
    try:
        yield type_name
    finally:
        cql.execute("DROP TYPE " + type_name)

# A utility function for creating a new temporary user-defined function.
@contextmanager
def new_function(cql, keyspace, body, name=None, args=None):
    fun = name if name else unique_name()
    cql.execute(f"CREATE FUNCTION {keyspace}.{fun} {body}")
    try:
        yield fun
    finally:
        if args:
            cql.execute(f"DROP FUNCTION {keyspace}.{fun}({args})")
        else:
            cql.execute(f"DROP FUNCTION {keyspace}.{fun}")

# A utility function for creating a new temporary user-defined aggregate.
@contextmanager
def new_aggregate(cql, keyspace, body):
    aggr = unique_name()
    cql.execute(f"CREATE AGGREGATE {keyspace}.{aggr} {body}")
    try:
        yield aggr
    finally:
        cql.execute(f"DROP AGGREGATE {keyspace}.{aggr}")

# A utility function for creating a new temporary materialized view in
# an existing table.
@contextmanager
def new_materialized_view(cql, table, select, pk, where, extra=""):
    keyspace = table.split('.')[0]
    mv = keyspace + "." + unique_name()
    cql.execute(f"CREATE MATERIALIZED VIEW {mv} AS SELECT {select} FROM {table} WHERE {where} PRIMARY KEY ({pk}) {extra}")
    try:
        yield mv
    finally:
        cql.execute(f"DROP MATERIALIZED VIEW {mv}")

# A utility function for creating a new temporary secondary index of
# an existing table.
@contextmanager
def new_secondary_index(cql, table, column, name='', extra=''):
    keyspace = table.split('.')[0]
    if not name:
        name = unique_name()
    cql.execute(f"CREATE INDEX {name} ON {table} ({column}) {extra}")
    try:
        yield f"{keyspace}.{name}"
    finally:
        cql.execute(f"DROP INDEX {keyspace}.{name}")

def index_table_name(index_name : str):
    return f"{index_name}_index"

# Helper function for establishing a connection with given username and password
@contextmanager
def cql_session(host, port, is_ssl, username, password, request_timeout=120, protocol_version=4):
    profile = ExecutionProfile(
        load_balancing_policy=RoundRobinPolicy(),
        consistency_level=ConsistencyLevel.LOCAL_QUORUM,
        serial_consistency_level=ConsistencyLevel.LOCAL_SERIAL,
        # The default timeout (in seconds) for execute() commands is 10, which
        # should have been more than enough, but in some extreme cases with a
        # very slow debug build running on a very busy machine and a very slow
        # request (e.g., a DROP KEYSPACE needing to drop multiple tables)
        # 10 seconds may not be enough, so let's increase it. See issue #7838.
        request_timeout=request_timeout)
    if is_ssl:
        ssl_context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        # PROTOCOL_TLS_CLIENT verifies the server's certificate and host name
        # by default, but the tests run Scylla with a self-signed certificate
        # (see setup_ssl_certificate() in run.py), so we must disable these
        # checks.
        ssl_context.check_hostname = False
        ssl_context.verify_mode = ssl.CERT_NONE
    else:
        ssl_context = None
    cluster = Cluster(execution_profiles={EXEC_PROFILE_DEFAULT: profile},
        contact_points=[host],
        port=int(port),
        protocol_version=protocol_version,
        auth_provider=PlainTextAuthProvider(username=username, password=password),
        ssl_context=ssl_context,
        # The default timeout for new connections is 5 seconds, and for
        # requests made by the control connection is 2 seconds. These should
        # have been more than enough, but in some extreme cases with a very
        # slow debug build running on a very busy machine, they may not be.
        # so let's increase them to 60 seconds. See issue #11289.
        connect_timeout = 60,
        control_connection_timeout = 60,
    )
    try:
        yield cluster.connect()
    finally:
        safe_driver_shutdown(cluster)

@contextmanager
def new_user(cql, username='', with_superuser_privileges=False):
    if not username:
        username = unique_name()
    cql.execute(f"CREATE ROLE {username} WITH PASSWORD = '{username}' AND SUPERUSER = {with_superuser_privileges} AND LOGIN = true")
    try:
        yield username
    finally:
        cql.execute(f"DROP ROLE {username}")

@contextmanager
def new_session(cql, username):
    endpoint = cql.hosts[0].endpoint
    with cql_session(host=endpoint.address, port=endpoint.port, is_ssl=(cql.cluster.ssl_context is not None), username=username, password=username) as session:
        yield session
        session.shutdown()

# new_cql() returns a new object similar to the given cql fixture,
# connected to the same endpoint but with a separate connection.
# This can be useful for tests which require a separate connection -
# for example for testing the "USE" statement (which, after used once
# on a connection, cannot be undone).
@contextmanager
def new_cql(cql):
    session = cql.cluster.connect()
    try:
        yield session
    finally:
        session.shutdown()

def project(column_name_string, rows):
    """Returns a list of column values from each of the rows."""
    return [getattr(r, column_name_string) for r in rows]

# Utility function for trying to find a local process which is listening to
# the address and port to which our our CQL connection is connected. If such a
# process exists, return its process id (as a string). Otherwise, return None.
# Note that the local process needs to belong to the same user running this
# test, or it cannot be found.
def local_process_id(cql):
    ip = socket.gethostbyname(cql.cluster.contact_points[0])
    port = cql.cluster.port
    # Implement something like the shell "lsof -Pni @{ip}:{port}", just
    # using /proc without any external shell command.
    # First, we look in /proc/net/tcp for a LISTEN socket (state 0x0A) at the
    # desired local address. The address is specially-formatted hex of the ip
    # and port, with 0100007F:2352 for 127.0.0.1:9042. We check for two
    # listening addresses: one is the specific IP address given, and the
    # other is listening on address 0 (INADDR_ANY).
    ip2hex = lambda ip: ''.join([f'{int(x):02X}' for x in reversed(ip.split('.'))])
    port2hex = lambda port: f'{int(port):04X}'
    addr1 = ip2hex(ip) + ':' + port2hex(port)
    addr2 = ip2hex('0.0.0.0') + ':' + port2hex(port)
    LISTEN = '0A'
    with open('/proc/net/tcp', 'r') as f:
        for line in f:
            cols = line.split()
            if cols[3] == LISTEN and (cols[1] == addr1 or cols[1] == addr2):
                inode = cols[9]
                break
        else:
            # Didn't find a process listening on the given address
            return None
    # Now look in /proc/*/fd/* for processes that have this socket "inode"
    # as one of its open files. We can only find a process that belongs to
    # the same user.
    target = f'socket:[{inode}]'
    for proc in os.listdir('/proc'):
        if not proc.isnumeric():
            continue
        dir = f'/proc/{proc}/fd/'
        try:
            for fd in os.listdir(dir):
                try:
                    if os.readlink(dir + fd) == target:
                        # Found the process!
                        return proc
                except:
                    pass
        except:
            # Ignore errors. We can't check processes we don't own.
            pass
    return None

# Return the path of the command that started the local process "pid", to
# run it again (e.g., to run Scylla's tools). This is the process's argv[0],
# not the executable it runs (/proc/<pid>/exe): In the relocatable package,
# bin/scylla is a script that sets LD_LIBRARY_PATH (and more) and then runs
# libexec/scylla with its own path as argv[0]. Run directly, libexec/scylla
# can't find the libraries that only the package has. An argv[0] without a
# slash was looked up in PATH, so it isn't a path we can use; in that case,
# or if argv[0] isn't a file, return the executable. Raises OSError if the
# process can't be inspected.
def local_process_command(pid):
    with open(f'/proc/{pid}/cmdline', 'rb') as f:
        argv0 = os.fsdecode(f.read().split(b'\0')[0])
    path = os.path.join(os.readlink(f'/proc/{pid}/cwd'), argv0)
    if '/' not in argv0 or not os.path.isfile(path):
        path = os.readlink(f'/proc/{pid}/exe')
    return path

# user_type("a", 1, "b", 2) creates a named tuple with component names "a", "b"
# and values 1, 2. The return of this function can be used to bind to a UDT.
# The number of arguments is assumed to be even.
def user_type(*args):
    return collections.namedtuple('user_type', args[::2])(*args[1::2])

class config_value_context:
    """Change the value of a config item while the context is active.

    The config item has to be live-updatable.
    system.config is node-local: if `host` is given, the config item is
    changed (and restored) on that node, otherwise on whichever node the
    driver picks.
    """
    def __init__(self, cql, key, value, host=None):
        self._cql = cql
        self._key = key
        self._value = value
        self._host = host
        self._original_value = None
        self._select = cql.prepare("SELECT value FROM system.config WHERE name=?")
        self._update = cql.prepare("UPDATE system.config SET value=? WHERE name=?")

    def __enter__(self):
        self._original_value = self._cql.execute(self._select, (self._key,), host=self._host).one().value
        # system.config returns values in JSON, but an UPDATE of a string
        # option takes the raw string, so to be able to restore the original
        # value of a string option we need to decode it.
        if self._original_value.startswith('"'):
            self._original_value = json.loads(self._original_value)
        self._cql.execute(self._update, (self._value, self._key), host=self._host)

    def __exit__(self, exc_type, exc_value, exc_traceback):
        self._cql.execute(self._update, (self._original_value, self._key), host=self._host)

class ScyllaMetrics:
    def __init__(self, lines):
        self._lines = lines
    @staticmethod
    def query(cql):
        url = f'http://{cql.cluster.contact_points[0]}:9180/metrics'
        return ScyllaMetrics(requests.get(url).text.split('\n'))
    def get(self, name, labels = None, shard='total'):
        """Return the value of the metric `name`, or None if it doesn't exist.

        `labels` restricts which series of the metric are matched, and can express
        both AND and OR conditions:
          - Different keys in `labels` are ANDed together, e.g.
            labels={'class': 'user', 'ks': 'ks1'} matches series with both
            class="user" and ks="ks1".
          - A single key may be given a collection of accepted values (list, tuple,
            set or frozenset) to OR across them, e.g. labels={'class': {'sl:default',
            'sl:driver'}} matches series with class="sl:default" OR class="sl:driver".
        All matching series (across shards, and across OR'ed label values) are
        summed up and returned as a single value.

        `shard` restricts the result to a specific shard instead of the 'total'
        (all-shards sum) pseudo-shard that Scylla itself reports.
        """
        result = None
        # An OR'ed label means more than one series per shard can match, so the
        # early-exit-after-first-match optimization below (for shard != 'total')
        # must be disabled in that case, or it would silently drop the other
        # OR'ed series.
        has_or_label = labels is not None and any(
            isinstance(v, (list, tuple, set, frozenset)) for v in labels.values())
        for l in self._lines:
            if not l.startswith(name) or l[len(name):len(name) + 1] not in ('{', ' '):
                continue
            labels_start = l.find('{')
            labels_finish = l.find('}')
            if labels_start == -1 or labels_finish == -1:
                raise ValueError(f'invalid metric format [{l}]')
            def match_kv(kv):
                key, val = kv.split('=')
                val = val.strip('"')
                if key == 'shard':
                    return shard == 'total' or val == shard
                if labels is None:
                    return True
                expected = labels.get(key, None)
                if isinstance(expected, (list, tuple, set, frozenset)):
                    return val in expected
                return expected == val
            match = all(match_kv(kv) for kv in l[labels_start + 1:labels_finish].split(','))
            if match:
                value = float(l[labels_finish + 2:])
                if result is None:
                    result = value
                else:
                    result += value
                if shard != 'total' and not has_or_label:
                    break
        return result
    def label_values(self, name, label):
        values = set()
        for l in self._lines:
            if l.startswith(name + '{'):
                for kv in l[l.find('{') + 1:l.find('}')].split(','):
                    key, val = kv.split('=')
                    if key == label:
                        values.add(val.strip('"'))
        return values

# The number of pages so far that re-derived their statement with the query
# plan their paging state pins. Tests watch it to tell a real exercise of
# that code from a vacuous pass. 0 on Cassandra.
def paging_plan_rederivations(cql):
    if not is_scylla(cql):
        return 0
    count = ScyllaMetrics.query(cql).get('scylla_cql_select_paging_plan_rederivations')
    return count if count is not None else 0

# The "clock" fixture lets a test move the server's clock forward, instead of
# really waiting - so a test can make a TTL expire, or data become expired,
# without taking seconds to run. It is the Python counterpart of the C++
# tests' forward_jump_clocks(), and like it, clock.jump(n) is cumulative and
# stays in effect until the end of the test.
#
# How it does it depends on what we are testing:
#  * On Scylla, it sets the test-only "test_clocks_offset_seconds"
#    configuration option through the system.config virtual table. This is
#    instantaneous.
#  * On a Scylla release build the option doesn't exist - it is only compiled
#    in builds which enable error injection - so the test is skipped.
#  * On Cassandra, which has no such knob, it really sleeps. The test is then
#    slow, but still tests the same thing, which is what lets us keep running
#    these tests on Cassandra.
#
# The offset is reset when the test ends, so a test run against a shared or
# pre-existing server leaves that server's clock as it found it. Two things
# are worth knowing about that reset:
#
#  1. Moving the offset back makes the timestamps which the *server* generates
#     go backwards for as long as the jump was, so anything the server wrote
#     while the clock was forward has a future timestamp and can shadow a
#     later write to the same row. The writes a test itself makes are not a
#     problem - the Python driver timestamps them on the client side, so the
#     server's offset doesn't reach them - but schema changes are written by
#     the server. Creating or dropping a table while the clock is moved
#     forward is still safe, because Scylla gives each schema change a
#     timestamp later than that of the previous schema change (see
#     generate_group0_state_id()), even if the clock went backwards. So a
#     table created after the offset is reset - even with the same name as a
#     table dropped while the clock was forward, which new_test_table() may
#     reuse - is not shadowed by that drop.
#  2. Updating system.config only affects the node we are connected to, so
#     this only works on a single-node cluster - which is what cqlpy tests.
#
# The "clock" fixture itself is defined in conftest.py, using this class.
OFFSET_CONFIG = 'test_clocks_offset_seconds'

class Clock:
    # A TTL which is long enough that nothing expires until the test jumps the
    # clock past it on purpose. Many tests just need "a long TTL" and then
    # jump ttl+1 seconds to expire it - the actual number is meaningless to
    # them. On Scylla we can afford a large number, because
    # jumping the clock is free.
    ttl = 100

    # On Cassandra the jump is a real sleep, so the number has to be small -
    # but not too small, because the test has to get from the write to the
    # check before the TTL runs out on its own. What makes that slow is
    # nodetool: against Cassandra it is an external Java program, and each
    # flush spends about a second starting a JVM (measured: 0.96-1.21s). The
    # tightest tests in test_materialized_view_old.py flush twice between the TTL'd write and the check
    # that the row is still alive, so roughly 2.3 seconds pass before it runs.
    # A TTL of 3 left too little room for that and made those tests flaky;
    # 8 leaves a margin of well over 5 seconds.
    ttl_cassandra = 8

    def __init__(self, cql):
        self._cql = cql
        self._jumped = 0
        self._original = None
        if not is_scylla(cql):
            self.ttl = self.ttl_cassandra
            return
        row = cql.execute(f"SELECT value FROM system.config WHERE name = '{OFFSET_CONFIG}'").one()
        if row is None:
            skip_env(f"Scylla is missing the {OFFSET_CONFIG} option - "
                     "try compiling in dev/debug/sanitize mode")
        self._original = int(row.value)

    # Move the server's clock "seconds" seconds forward, cumulatively.
    def jump(self, seconds):
        self._jumped += seconds
        if self._original is None:
            time.sleep(seconds)
        else:
            self._set(self._original + self._jumped)

    def _set(self, offset):
        self._cql.execute("UPDATE system.config SET value = %s WHERE name = %s",
                          (str(offset), OFFSET_CONFIG))

    def _restore(self):
        if self._original is not None and self._jumped:
            self._set(self._original)

# StorageEngine is the storage engine of a test table. The value of each
# member is the clause that a test adds to the CREATE TABLE statement of its
# table to select the engine.
class StorageEngine(Enum):
    NORMAL = ""
    LOGSTOR = " WITH storage_engine = 'logstor'"

    @property
    def table_options(self):
        return self.value

    # Returns this engine as a pytest.param with the given marks, for example
    # to mark only this engine of a test as xfail. The test ID is the name of
    # the engine in lowercase.
    def with_marks(self, *marks):
        return pytest.param(self, id=self.name.lower(), marks=marks)

# Returns the arguments of pytest.mark.parametrize for the "storage_engine"
# fixture. Each argument is a StorageEngine member, or the result of
# with_marks() to give marks to one engine.
def storage_engines(*engines):
    return [e.with_marks() if isinstance(e, StorageEngine) else e for e in engines]
