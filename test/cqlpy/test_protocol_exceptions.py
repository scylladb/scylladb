# -*- coding: utf-8 -*-
# Copyright 2025-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

from cassandra.cluster import NoHostAvailable
from cassandra.connection import Connection
from contextlib import contextmanager
import pytest
import re
import requests
import socket
import struct
from unittest import mock
from test.cqlpy import cql_frames
from test.cqlpy import nodetool
from test.cqlpy.cql_frames import recv_frame, send_frame
from test.cqlpy.util import cql_session, new_test_table
from test.pylib.skip_types import skip_env

def get_protocol_error_metrics(host) -> int:
    result = 0
    metrics = requests.get(f"http://{host}:9180/metrics").text
    pattern = re.compile(r'^scylla_transport_cql_errors_total\{shard="\d+",type="protocol_error"\} (\d+)')

    for metric_line in metrics.split('\n'):
        match = pattern.match(metric_line)
        if match:
            count = int(match.group(1))
            result += count

    return result

def get_cpp_exceptions_metrics(host) -> int:
    result = 0
    metrics = requests.get(f"http://{host}:9180/metrics").text
    pattern = re.compile(r'^scylla_reactor_cpp_exceptions\{shard="\d+"\} (\d+)')

    for metric_line in metrics.split('\n'):
        match = pattern.match(metric_line)
        if match:
            count = int(match.group(1))
            result += count

    return result

@contextmanager
def cql_with_protocol(host_str, port, creds, protocol_version):
    try:
        with cql_session(
                host=host_str,
                port=port,
                is_ssl=creds["ssl"],
                username=creds["username"],
                password=creds["password"],
                protocol_version=protocol_version,
        ) as session:
            yield session
            session.shutdown()
    except NoHostAvailable:
        yield None

def try_connect(host, port, creds, protocol_version):
    with cql_with_protocol(host, port, creds, protocol_version) as session:
        return 1 if session else 0

@pytest.fixture
def debug_exceptions_logging(request, cql):
    def _read_level() -> str | None:
        try:
            level = nodetool.getlogginglevel(cql, "exception")
            if level:
                level = level.strip().strip('"').lower()
            return level
        except Exception as exc:
            print(f"Failed to read exception logger level: {exc}")
            return None

    def _set_and_verify(level: str) -> bool:
        try:
            nodetool.setlogginglevel(cql, "exception", level)
        except Exception as exc:
            print(f"Failed to set exception logger level to '{level}': {exc}")
            return False

        observed = _read_level()
        if observed == level:
            return True

        print(f"Exception logger level observed as '{observed}' while expecting '{level}'")
        return False

    def _restore_logging():
        if not enabled and previous_level is None:
            return

        target_level = previous_level or "info"
        _set_and_verify(target_level)

    previous_level = _read_level()
    enabled = _set_and_verify("debug")

    yield
    _restore_logging()

# If there is a protocol version mismatch, the server should
# raise a protocol error, which is counted in the metrics.
def test_protocol_version_mismatch(scylla_only, debug_exceptions_logging, request, host):
    run_count = 200
    cpp_exception_threshold = 20

    cpp_exception_metrics_before = get_cpp_exceptions_metrics(host)
    protocol_exception_metrics_before = get_protocol_error_metrics(host)

    port = request.config.getoption("--port")
    # Use the default superuser credentials, which work for both Scylla and Cassandra
    creds = {
        "ssl": request.config.getoption("--ssl"),
        "username": request.config.getoption("--auth_username") or "cassandra",
        "password": request.config.getoption("--auth_password") or "cassandra",
    }

    successful_session_count = try_connect(host, port, creds, protocol_version=4)
    assert successful_session_count == 1, "Expected to connect successfully with protocol version 4"

    for _ in range(run_count):
        successful_session_count = try_connect(host, port, creds, protocol_version=42)
        assert successful_session_count == 0, "Expected to fail connecting with protocol version 42"

    protocol_exception_metrics_after = get_protocol_error_metrics(host)
    assert protocol_exception_metrics_after > protocol_exception_metrics_before, "Expected protocol errors to increase after the test"

    cpp_exception_metrics_after = get_cpp_exceptions_metrics(host)
    assert cpp_exception_metrics_after - cpp_exception_metrics_before <= cpp_exception_threshold, "Expected C++ protocol errors to not increase after the test"

# Many protocol errors are caused by sending malformed messages.
# It is not possible to reproduce them with the Python driver,
# so we use a low-level socket connection to send the messages.
# To avoid code duplication of this low-level code, we use a common
# implementation function with parameters. To trigger a specific
# protocol error, the appropriate trigger should be set to True.
def _protocol_error_impl(
        host, *,
        trigger_bad_batch=False,
        trigger_unexpected_auth=False,
        trigger_process_startup_invalid_string_map=False,
        trigger_unknown_compression=False,
        trigger_process_query_internal_malformed_query=False,
        trigger_process_query_internal_fail_read_options=False,
        trigger_process_prepare_malformed_query=False,
        trigger_process_execute_internal_malformed_cache_key=False,
        trigger_process_register_malformed_string_list=False):
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.connect((host, 9042))
    try:
        if trigger_process_startup_invalid_string_map:
            # STARTUP opcode = 0x01.
            # Body: map count = 1 (uint16), but no entries -> truncated
            body = b'\x00\x01'
            send_frame(s, opcode=0x01, stream=1, body=body)
            recv_frame(s)
            return

        if trigger_unknown_compression:
            # send STARTUP with an unknown COMPRESSION option
            # two entries in the string map: CQL_VERSION and COMPRESSION
            body = (
                b'\x00\x02'
                b'\x00\x0bCQL_VERSION\x00\x053.0.0'
                b'\x00\x0bCOMPRESSION\x00\x07invalid_compression_algorithm'
            )
            send_frame(s, opcode=0x01, stream=1, body=body)
            recv_frame(s)
            return

        # STARTUP
        body = b'\x00\x01\x00\x0bCQL_VERSION\x00\x053.0.0'
        send_frame(s, opcode=0x01, stream=1, body=body)
        frame = recv_frame(s)

        # READY or AUTHENTICATE?
        op = frame[4]
        assert op in (0x02, 0x03), f"expected READY(2) or AUTHENTICATE(3), got {hex(op)}"

        if op == 0x02:
            # READY path
            if trigger_unexpected_auth:
                skip_env("server not configured with authentication, skipping unexpected auth test")
        elif op == 0x03:
            # AUTHENTICATE path
            if trigger_unexpected_auth:
                # send OPTIONS to trigger auth‐state exception
                send_frame(s, opcode=0x05, stream=2, body=b'')
                recv_frame(s)
                return

            # send correct AUTH_RESPONSE
            body = b'\x00cassandra\x00cassandra'
            send_frame(s, opcode=0x0F, stream=2, body=body)
            # wait for AUTH_SUCCESS (0x10)
            resp = recv_frame(s)
            assert resp[4] == 0x10, f"expected AUTH_SUCCESS, got {hex(resp[4])}"

        if trigger_bad_batch:
            # BATCH opcode = 0x0D.
            # Body: batch type = LOGGED (0), 1 statement, but invalid kind = 255
            body = bytearray()
            body += struct.pack("!B", 0x00)      # batch type = LOGGED
            body += struct.pack("!H", 0x01)      # 1 statement
            body += struct.pack("!B", 0xFF)      # INVALID kind = 255
            # BATCH opcode 0x0D
            send_frame(s, opcode=0x0D, stream=3, body=body)
            recv_frame(s)
            return
        
        if trigger_process_query_internal_malformed_query:
            # QUERY opcode = 0x07.
            # Body: long-string length (uint32) = 100, but send only 2 bytes -> truncated
            long_string_len = 100
            body = struct.pack("!I", long_string_len) + b"AB"
            send_frame(s, opcode=0x07, stream=2, body=body)
            resp = recv_frame(s)
            # Expect ERROR frame (opcode 0x00)
            assert bool(resp) and resp[4] == 0x00
            return

        if trigger_process_query_internal_fail_read_options:
            # QUERY opcode = 0x07
            # Body: long-string query (uint32 len) + options; PAGE_SIZE flag set but page_size truncated (only 2 bytes provided instead of 4)
            query = b"SELECT 1"
            long_len = struct.pack("!I", len(query))
            # options: consistency (uint16) + flags (byte with PAGE_SIZE bit = 0x04) + truncated page_size (2 bytes only)
            options = struct.pack("!H", 0x0001) + struct.pack("!B", 0x04) + b'\x00\x10'  # only 2 bytes instead of 4
            body = long_len + query + options
            send_frame(s, opcode=0x07, stream=2, body=body)
            resp = recv_frame(s)
            # Expect ERROR frame (opcode 0x00)
            assert bool(resp) and resp[4] == 0x00
            return
        
        if trigger_process_prepare_malformed_query:
            # PREPARE opcode = 0x09.
            # Body: long-string length (uint32) = 100, but send only 2 bytes -> truncated
            long_string_len = 100
            body = struct.pack("!I", long_string_len) + b"AB" 
            send_frame(s, opcode=0x09, stream=2, body=body)
            resp = recv_frame(s)
            # Expect ERROR frame (opcode 0x00)
            assert bool(resp) and resp[4] == 0x00
            return
        
        if trigger_process_execute_internal_malformed_cache_key:
            # EXECUTE opcode = 0x0A.
            # Body: short-bytes length (uint16) = 5, but send only 3 bytes -> truncated id
            declared_len = 5
            body = struct.pack("!H", declared_len) + b'ABC'  # actual = 2 + 3 = 5 bytes
            send_frame(s, opcode=0x0A, stream=2, body=body)
            resp = recv_frame(s)
            # Expect ERROR frame (opcode 0x00)
            assert bool(resp) and resp[4] == 0x00
            return
        
        if trigger_process_register_malformed_string_list:
            # REGISTER opcode = 0x0B
            # Body: string list count = 1 (uint16) then a string with declared length = 5 but only 3 bytes provided -> truncated
            body = b'\x00\x01' + b'\x00\x05' + b'ABC'
            send_frame(s, opcode=0x0B, stream=2, body=body)
            resp = recv_frame(s)
            # Expect ERROR frame (opcode 0x00)
            assert bool(resp) and resp[4] == 0x00

    finally:
        s.close()

def _test_impl(host, flag):
    run_count = 200
    cpp_exception_threshold = 20

    cpp_exception_metrics_before = get_cpp_exceptions_metrics(host)
    protocol_exception_metrics_before = get_protocol_error_metrics(host)

    for _ in range(run_count):
        kwargs = {flag: True}
        _protocol_error_impl(host, **kwargs)

    protocol_exception_metrics_after = get_protocol_error_metrics(host)
    assert protocol_exception_metrics_after > protocol_exception_metrics_before, f"Expected protocol errors to increase after running test with {flag}"

    cpp_exception_metrics_after = get_cpp_exceptions_metrics(host)
    assert cpp_exception_metrics_after - cpp_exception_metrics_before <= cpp_exception_threshold, f"Expected C++ protocol errors to not increase after running test with {flag}"

@pytest.fixture
def no_ssl(request):
    if request.config.getoption("--ssl"):
        skip_env("skipping non-SSL test on SSL-enabled run")
    yield

# Malformed BATCH with an invalid kind triggers a protocol error.
def test_invalid_kind_in_batch_message(scylla_only, no_ssl, debug_exceptions_logging, host):
    _test_impl(host, "trigger_bad_batch")

# Send OPTIONS during AUTHENTICATE to trigger auth-state error.
def test_unexpected_message_during_auth(scylla_only, no_ssl, debug_exceptions_logging, host):
    _test_impl(host, "trigger_unexpected_auth")

# STARTUP with an invalid/missing string-map entry should produce a protocol error.
def test_process_startup_invalid_string_map(scylla_only, no_ssl, debug_exceptions_logging, host):
    _test_impl(host, "trigger_process_startup_invalid_string_map")

# STARTUP with unknown COMPRESSION option should produce a protocol error.
def test_unknown_compression_algorithm(scylla_only, no_ssl, debug_exceptions_logging, host):
    _test_impl(host, "trigger_unknown_compression")

# QUERY long-string truncation: declared length > provided bytes triggers protocol error.
def test_process_query_internal_malformed_query(scylla_only, no_ssl, debug_exceptions_logging, host):
    _test_impl(host, "trigger_process_query_internal_malformed_query")

# QUERY options malformed: PAGE_SIZE flag set but page_size truncated triggers protocol error.
def test_process_query_internal_fail_read_options(scylla_only, no_ssl, debug_exceptions_logging, host):
    _test_impl(host, "trigger_process_query_internal_fail_read_options")

# PREPARE long-string truncation: declared length > provided bytes triggers protocol error.
def test_process_prepare_malformed_query(scylla_only, no_ssl, debug_exceptions_logging, host):
    _test_impl(host, "trigger_process_prepare_malformed_query")

# EXECUTE cache-key malformed: short-bytes length > provided bytes triggers protocol error.
def test_process_execute_internal_malformed_cache_key(scylla_only, no_ssl, debug_exceptions_logging, host):
    _test_impl(host, "trigger_process_execute_internal_malformed_cache_key")

# REGISTER malformed string list: declared string length > provided bytes triggers protocol error.
def test_process_register_malformed_string_list(scylla_only, no_ssl, debug_exceptions_logging, host):
    _test_impl(host, "trigger_process_register_malformed_string_list")

# Test if the protocol exceptions do not decrease after running the test happy path.
# This is to ensure that the protocol exceptions are not cleared or reset
# during the test execution.
def test_no_protocol_exceptions(scylla_only, no_ssl, debug_exceptions_logging, host):
    run_count = 200
    cpp_exception_threshold = 20

    cpp_exception_metrics_before = get_cpp_exceptions_metrics(host)
    protocol_exception_metrics_before = get_protocol_error_metrics(host)

    for _ in range(run_count):
        _protocol_error_impl(host)

    protocol_exception_metrics_after = get_protocol_error_metrics(host)
    assert protocol_exception_metrics_after == protocol_exception_metrics_before, "Expected protocol errors to not increase"

    cpp_exception_metrics_after = get_cpp_exceptions_metrics(host)
    assert cpp_exception_metrics_after - cpp_exception_metrics_before <= cpp_exception_threshold, "Expected C++ protocol errors to not increase"

# Regression test for GitHub issue #27452.
def test_supported_includes_host_id(scylla_only, no_ssl, cql, host, request):
    expected_host_id = str(cql.execute("SELECT host_id FROM system.local WHERE key = 'local'").one()[0])
    captured_supported = {}
    original_handle = Connection._handle_options_response

    def _capture_supported(self, options_response):
        if hasattr(options_response, "options"):
            captured_supported.update(options_response.options)
        return original_handle(self, options_response)

    with mock.patch.object(Connection, "_handle_options_response", _capture_supported):
        with cql_session(
                host=host,
                port=request.config.getoption("--port"),
                is_ssl=False,
                username=request.config.getoption("--auth_username") or "cassandra",
                password=request.config.getoption("--auth_password") or "cassandra",
        ):
            pass

    assert captured_supported["SCYLLA_HOST_ID"] == [expected_host_id]

PROTOCOL_ERROR = 0x000A
PARTITION_START = 0
CLUSTERED = 2

INT_0 = struct.pack(">i", 0)

# A paging state that ends at the given position, laid out as in
# idl/paging_state.idl.hh. The keys are lists of components. The fields after
# the position are left out.
def _paging_state(pk, ck, region=CLUSTERED, weight=0):
    def key(components):
        body = struct.pack("<I", len(components)) + b"".join(struct.pack("<I", len(c)) + c for c in components)
        return struct.pack("<I", 4 + len(body)) + body
    fields = key(pk)
    fields += b"\x00" if ck is None else b"\x01" + key(ck)
    fields += struct.pack("<I", 100)  # rows remaining
    fields += bytes(16 + 4 + 1 + 12)  # no query id, last replicas, read repair decision or rows fetched
    fields += struct.pack("<bB", weight, region)
    return struct.pack("<iI", 0, 4 + len(fields)) + fields  # format version, size

@pytest.fixture(scope="module")
def select_partition(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int, c int, PRIMARY KEY (p, c)") as table:
        for c in range(6):
            cql.execute(f"INSERT INTO {table} (p, c) VALUES (0, {c})")
        yield cql.prepare(f"SELECT * FROM {table} WHERE p = ?").query_id

# Reproduces SCYLLADB-3884.
@pytest.mark.parametrize("ck, position", [
    pytest.param(None, dict(), id="clustered_without_key"),
    pytest.param(None, dict(region=200), id="unknown_region"),
    pytest.param([INT_0], dict(weight=77), id="unknown_weight"),
    pytest.param([INT_0], dict(region=PARTITION_START), id="partition_start_with_key"),
])
def test_paging_state_invalid_position(scylla_only, no_ssl, request, host, select_partition, ck, position):
    with cql_frames.connection(host, int(request.config.getoption("--port"))) as sock:
        response = cql_frames.execute(sock, select_partition, [0], page_size=100, paging_state=_paging_state([INT_0], ck, **position))
    assert response.opcode == cql_frames.ERROR
    assert response.body.read_int() == PROTOCOL_ERROR
    assert response.body.read_string() == "Invalid position in the paging state"

INVALID_REQUEST = 0x2200

# The keys in the paging state must match the table's schema. Reproduces SCYLLADB-7771.
@pytest.mark.parametrize("pk, ck", [
    pytest.param([INT_0], [bytes(8)], id="clustering_component_wrong_size"),
    pytest.param([INT_0], [INT_0, INT_0], id="too_many_clustering_components"),
    pytest.param([bytes(8)], [INT_0], id="partition_component_wrong_size"),
])
def test_paging_state_invalid_key(scylla_only, no_ssl, request, host, select_partition, pk, ck):
    with cql_frames.connection(host, int(request.config.getoption("--port"))) as sock:
        response = cql_frames.execute(sock, select_partition, [0], page_size=100, paging_state=_paging_state(pk, ck))
    assert response.opcode == cql_frames.ERROR
    assert response.body.read_int() == INVALID_REQUEST
    assert "keys in the paging state" in response.body.read_string()

@pytest.mark.parametrize("type, value, bad_value", [
    pytest.param("tinyint", "1", bytes(2), id="tinyint"),
    pytest.param("smallint", "1", bytes(4), id="smallint"),
    pytest.param("date", "'2024-01-01'", bytes(8), id="date"),
    pytest.param("time", "'00:00:01'", bytes(4), id="time"),
    pytest.param("decimal", "1", bytes(3), id="decimal"),
    pytest.param("frozen<list<int>>", "[1]", bytes(3), id="list"),
])
def test_paging_state_invalid_value_of_type(cql, test_keyspace, scylla_only, no_ssl, request, host, type, value, bad_value):
    with new_test_table(cql, test_keyspace, f"p int, c {type}, PRIMARY KEY (p, c)") as table:
        cql.execute(f"INSERT INTO {table} (p, c) VALUES (0, {value})")
        select = cql.prepare(f"SELECT * FROM {table} WHERE p = ?").query_id
        with cql_frames.connection(host, int(request.config.getoption("--port"))) as sock:
            response = cql_frames.execute(sock, select, [0], page_size=100, paging_state=_paging_state([INT_0], [bad_value]))
    assert response.opcode == cql_frames.ERROR
    assert response.body.read_int() == INVALID_REQUEST
    assert "keys in the paging state" in response.body.read_string()

# The scan would continue from the token of the incomplete key.
def test_paging_state_incomplete_partition_key(cql, test_keyspace, scylla_only, no_ssl, request, host):
    with new_test_table(cql, test_keyspace, "p1 int, p2 int, c int, PRIMARY KEY ((p1, p2), c)") as table:
        select = cql.prepare(f"SELECT * FROM {table}").query_id
        with cql_frames.connection(host, int(request.config.getoption("--port"))) as sock:
            response = cql_frames.execute(sock, select, [], page_size=100, paging_state=_paging_state([INT_0], [INT_0]))
    assert response.opcode == cql_frames.ERROR
    assert response.body.read_int() == INVALID_REQUEST
    assert "keys in the paging state" in response.body.read_string()

# Scylla itself makes paging states with these values, although they aren't valid for the type.
@pytest.mark.parametrize("type, value, component", [
    pytest.param("frozen<list<int>>", "[1]", b"", id="empty_collection"),
    pytest.param("text", "'a'", b"\xff", id="not_utf8"),
])
def test_paging_state_accepted_key_component(cql, test_keyspace, scylla_only, no_ssl, request, host, type, value, component):
    with new_test_table(cql, test_keyspace, f"p int, c {type}, PRIMARY KEY (p, c)") as table:
        cql.execute(f"INSERT INTO {table} (p, c) VALUES (0, {value})")
        select = cql.prepare(f"SELECT * FROM {table} WHERE p = ?").query_id
        with cql_frames.connection(host, int(request.config.getoption("--port"))) as sock:
            response = cql_frames.execute(sock, select, [0], page_size=100, paging_state=_paging_state([INT_0], [component]))
    assert response.opcode == cql_frames.RESULT

# Vectors report an invalid value with another exception than the other types.
@pytest.mark.parametrize("type, value, bad_value", [
    pytest.param("vector<int, 2>", "[1, 2]", bytes(3), id="too_short"),
    pytest.param("vector<text, 2>", "['a', 'b']", bytes(2), id="empty_element"),
])
def test_paging_state_invalid_vector(cql, test_keyspace, scylla_only, no_ssl, request, host, type, value, bad_value):
    with new_test_table(cql, test_keyspace, f"p int, c {type}, PRIMARY KEY (p, c)") as table:
        cql.execute(f"INSERT INTO {table} (p, c) VALUES (0, {value})")
        select = cql.prepare(f"SELECT * FROM {table} WHERE p = ?").query_id
        with cql_frames.connection(host, int(request.config.getoption("--port"))) as sock:
            response = cql_frames.execute(sock, select, [0], page_size=100, paging_state=_paging_state([INT_0], [bad_value]))
    assert response.opcode == cql_frames.ERROR
    assert response.body.read_int() == INVALID_REQUEST
    assert "keys in the paging state" in response.body.read_string()

# The keys in the paging state of an index query are those of the index's view. Reproduces SCYLLADB-7771.
@pytest.mark.parametrize("limit, page_size, view_pk, view_ck", [
    pytest.param("LIMIT 1", 100, [INT_0], [bytes(8), INT_0, bytes(8)], id="wrong_size_with_limit_1"),
    pytest.param("", None, [INT_0], [bytes(8), INT_0, bytes(8)], id="wrong_size_without_page_size"),
    pytest.param("", 1, [INT_0], [struct.pack(">q", -2**63 + 1)], id="without_base_key"),  # the lowest token
    pytest.param("", None, [], [bytes(8), INT_0, INT_0], id="without_partition_key"),
])
def test_paging_state_invalid_index_key(cql, test_keyspace, scylla_only, no_ssl, request, host, limit, page_size, view_pk, view_ck):
    with new_test_table(cql, test_keyspace, "p1 int, p2 int, c int, PRIMARY KEY ((p1, p2), c)") as table:
        cql.execute(f"CREATE INDEX ON {table} (p2)")
        for c in range(3):
            cql.execute(f"INSERT INTO {table} (p1, p2, c) VALUES (0, 0, {c})")
        select = cql.prepare(f"SELECT * FROM {table} WHERE p2 = ? {limit}").query_id
        with cql_frames.connection(host, int(request.config.getoption("--port"))) as sock:
            response = cql_frames.execute(sock, select, [0], page_size=page_size, paging_state=_paging_state(view_pk, view_ck))
    assert response.opcode == cql_frames.ERROR
    assert response.body.read_int() == INVALID_REQUEST
    assert "keys in the paging state" in response.body.read_string()

# ALTER TABLE keeps the stored bytes of a key, and they may not be valid for the new type.
@pytest.mark.parametrize("schema, values, altered, select", [
    pytest.param("p vector<int, 2> PRIMARY KEY, v int", "(p, v) VALUES ([{i}, {i}], {i})", "p", "SELECT * FROM {table}", id="scan"),
    pytest.param("p vector<int, 2> PRIMARY KEY, v int", "(p, v) VALUES ([{i}, {i}], {i})", "p",
                 "SELECT * FROM {table} WHERE v >= 0 ALLOW FILTERING", id="filtering"),
    pytest.param("p vector<int, 2>, c int, PRIMARY KEY (p, c)", "(p, c) VALUES ([{i}, {i}], 0)", "p",
                 "SELECT DISTINCT p FROM {table}", id="distinct"),
    pytest.param("p int, c vector<int, 2>, PRIMARY KEY (p, c)", "(p, c) VALUES ({i}, [0, 0])", "c",
                 "SELECT DISTINCT p FROM {table}", id="distinct_clustering_key"),
])
def test_paging_over_altered_key(cql, test_keyspace, scylla_only, no_ssl, request, host, schema, values, altered, select):
    with new_test_table(cql, test_keyspace, schema) as table:
        for i in range(3):
            cql.execute(f"INSERT INTO {table} {values.format(i=i)}")
        cql.execute(f"ALTER TABLE {table} ALTER {altered} TYPE vector<varint, 2>")
        statement = cql.prepare(select.format(table=table)).query_id
        # Not with the driver, which can't decode the old values.
        state, pages = None, 0
        with cql_frames.connection(host, int(request.config.getoption("--port"))) as sock:
            while state or not pages:
                state = cql_frames.paging_state_of(cql_frames.execute(sock, statement, [], page_size=1, paging_state=state))
                pages += 1
        assert pages >= 3

# If a page ends inside a partition, the key in the paging state is compared with
# others, which stopped the node if it isn't valid for the new type.
@pytest.mark.parametrize("schema, values, altered", [
    pytest.param("p int, c vector<int, 2>, PRIMARY KEY (p, c)", "(p, c) VALUES (0, [{i}, 1])", "c", id="clustering_key"),
    pytest.param("p vector<int, 2>, c int, PRIMARY KEY (p, c)", "(p, c) VALUES ([1, 1], {i})", "p", id="partition_key"),
])
def test_paging_inside_altered_partition(cql, test_keyspace, scylla_only, no_ssl, request, host, schema, values, altered):
    with new_test_table(cql, test_keyspace, schema) as table:
        for i in range(3):
            cql.execute(f"INSERT INTO {table} {values.format(i=i)}")
        cql.execute(f"ALTER TABLE {table} ALTER {altered} TYPE vector<varint, 2>")
        statement = cql.prepare(f"SELECT * FROM {table}").query_id
        with cql_frames.connection(host, int(request.config.getoption("--port"))) as sock:
            state = cql_frames.paging_state_of(cql_frames.execute(sock, statement, [], page_size=1, paging_state=None))
            response = cql_frames.execute(sock, statement, [], page_size=1, paging_state=state)
    assert response.opcode == cql_frames.ERROR
    assert response.body.read_int() == INVALID_REQUEST
    assert "keys in the paging state" in response.body.read_string()
