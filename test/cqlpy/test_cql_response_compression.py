# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

#############################################################################
# Tests for cql_response_compression_threshold_in_bytes: responses with a
# smaller body aren't compressed, even on a connection that negotiated
# compression. The compression flag is per frame, so a client that sent
# uncompressed requests still has to handle both kinds of responses.
#############################################################################

import struct
import time

import pytest

from test.cqlpy import cql_frames as f
from test.cqlpy.util import new_test_table, unique_name
from test.pylib.skip_types import skip_env

# Bodies under this size are never compressed, whatever the threshold.
MIN_COMPRESSIBLE_BODY = 32
LARGE = 2000  # The size of a value that is above every threshold used here.
DEFAULT_THRESHOLD = 256

@pytest.fixture(scope="module")
def table(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "k int PRIMARY KEY, v text") as table:
        yield table

@pytest.fixture
def sock(request, host):
    # The raw socket is plain TCP.
    if request.config.getoption("--ssl"):
        skip_env("skipping non-SSL test on SSL-enabled run")
    with f.connection(host, request.config.getoption("--port"), {"COMPRESSION": "lz4"}) as sock:
        yield sock

# Sends a CQL statement at ONE; returns (flags, body) of its response frame.
def query(sock, cql_text):
    body = f.encode_long_string(cql_text) + f.encode_short(f.ONE) + f.encode_byte(0)
    f.send_frame(sock, opcode=f.QUERY, stream=3, body=body)
    opcode, flags, body = f.read_raw_frame(sock)
    assert opcode == f.RESULT, f"expected RESULT, got {hex(opcode)}"
    return flags, body

def is_compressed(flags):
    return bool(flags & f.COMPRESSION_FLAG)

def uncompressed_length(body):
    return struct.unpack("!I", body[:4])[0]

# ALTER CLUSTER applies a value in the background, so retry until the
# connection's shard sees it.
def eventually(check):
    deadline = time.time() + 60
    while True:
        try:
            return check()
        except AssertionError:
            if time.time() > deadline:
                raise
            time.sleep(0.1)

def put(cql, table, k, size):
    cql.execute(f"INSERT INTO {table} (k, v) VALUES ({k}, '{'x' * size}')")

def select(sock, table, k):
    return query(sock, f"SELECT v FROM {table} WHERE k = {k}")

def effective(value):
    return max(value, MIN_COMPRESSIBLE_BODY)

# The SELECT RESULT body is `overhead` bytes plus the value's length, as in test_threshold_boundary.
@pytest.fixture
def overhead(cql, table, sock):
    put(cql, table, 0, 100)
    flags, body = select(sock, table, 0)
    assert not is_compressed(flags)  # the default threshold is above this body
    return len(body) - 100

# Sets the threshold and waits until the connection's shard applies it. The probe body
# is compressed under one of the old and new values only, so it tells them apart.
@pytest.fixture
def threshold(cql, table, sock, overhead):
    current = DEFAULT_THRESHOLD
    def set_threshold(value):
        nonlocal current
        old, current = current, DEFAULT_THRESHOLD if value == "null" else value
        cql.execute(f"ALTER CLUSTER WITH cql_response_compression_threshold_in_bytes = {value}")
        lo, hi = sorted((effective(old), effective(current)))
        probe = max(lo, overhead)
        if probe >= hi:
            return  # no SELECT body size tells the two apart
        put(cql, table, 0, probe - overhead)
        expected = effective(current) <= probe
        eventually(lambda: expect(is_compressed(select(sock, table, 0)[0]) == expected))
    yield set_threshold
    set_threshold("null")

def expect(cond):
    assert cond

# A body just under the threshold is sent as is, one at the threshold is compressed.
def test_threshold_boundary(cql, table, sock, threshold):
    threshold(1024 * 1024)
    put(cql, table, 1, 100)
    flags, body = select(sock, table, 1)
    assert not is_compressed(flags)
    overhead = len(body) - 100
    limit = 1024
    threshold(limit)
    put(cql, table, 2, limit - overhead - 1)
    put(cql, table, 3, limit - overhead)
    flags, body = select(sock, table, 2)
    assert len(body) == limit - 1 and not is_compressed(flags)
    flags, body = select(sock, table, 3)
    assert is_compressed(flags)
    assert uncompressed_length(body) == limit

# Above the threshold the body is compressed, with the length prefix.
def test_large_body_is_compressed(cql, table, sock, threshold):
    threshold(1024)
    put(cql, table, 4, LARGE)
    flags, body = select(sock, table, 4)
    assert is_compressed(flags)
    assert uncompressed_length(body) > LARGE
    assert len(body) < LARGE  # the repetitive value shrinks

# A threshold above the body size leaves even a large body alone.
def test_raised_threshold_disables_compression(cql, table, sock, threshold):
    threshold(1024 * 1024)
    put(cql, table, 5, LARGE)
    flags, body = select(sock, table, 5)
    assert not is_compressed(flags)
    assert len(body) > LARGE

# Threshold 0 compresses every body of 32 bytes or more, but never smaller ones.
def test_zero_threshold(cql, table, sock, threshold):
    threshold(0)
    put(cql, table, 6, 100)
    assert is_compressed(select(sock, table, 6)[0])
    # An INSERT's RESULT is VOID, a 4-byte body.
    flags, body = query(sock, f"INSERT INTO {table} (k, v) VALUES (7, 'a')")
    assert len(body) < MIN_COMPRESSIBLE_BODY
    assert not is_compressed(flags)

def uncompressed_size(flags, body):
    return uncompressed_length(body) if is_compressed(flags) else len(body)

# The 32-byte floor holds under threshold 0. A USE's SetKeyspace body grows with the
# keyspace name, so names of the right length give bodies of 31 and 32 bytes.
def test_zero_threshold_floor(cql, this_dc, test_keyspace, sock, threshold):
    threshold(0)
    overhead = uncompressed_size(*query(sock, f"USE {test_keyspace}")) - len(test_keyspace)
    for size, compressed in [(MIN_COMPRESSIBLE_BODY - 1, False), (MIN_COMPRESSIBLE_BODY, True)]:
        name = (unique_name() + "x" * MIN_COMPRESSIBLE_BODY)[:size - overhead]
        assert len(name) == size - overhead
        cql.execute(f"CREATE KEYSPACE {name} WITH REPLICATION = {{'class': 'NetworkTopologyStrategy', '{this_dc}': 1}}")
        try:
            flags, body = query(sock, f"USE {name}")
            assert uncompressed_size(flags, body) == size
            assert is_compressed(flags) == compressed
        finally:
            cql.execute(f"DROP KEYSPACE {name}")
