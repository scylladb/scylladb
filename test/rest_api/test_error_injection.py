#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import http.client

import pytest

MAX_PARAMS_SIZE = 1024 * 1024

def start_post(rest_api, transfer_header, body):
    """Send a request to enable an injection with the given part of a body, and return the connection."""
    # http.client, because requests can only send a whole body
    conn = http.client.HTTPConnection(rest_api.host, rest_api.port, timeout=20)
    conn.putrequest("POST", "/v2/error_injection/injection/no_such_injection?one_shot=true")
    conn.putheader(*transfer_header)
    conn.endheaders()
    conn.send(body)
    return conn

# Test that parameters over the limit are rejected before the rest of the
# request is read, so the limit bounds the memory which it takes.
# The client doesn't send the end of the body, so a server which first reads
# all of it doesn't respond.
# Reproduces SCYLLADB-7453.
@pytest.mark.parametrize("chunked", [True, False])
def test_injection_parameters_too_long(rest_api, chunked):
    body = b"x" * (MAX_PARAMS_SIZE + 1)
    if chunked:
        conn = start_post(rest_api, ("Transfer-Encoding", "chunked"), b"%x\r\n" % len(body) + body)
    else:
        conn = start_post(rest_api, ("Content-Length", str(100 * len(body))), body)
    try:
        response = conn.getresponse()
        assert response.status == 400
        assert "too long" in response.read().decode()
    finally:
        conn.close()

# Test that parameters exactly at the limit are accepted.
def test_injection_parameters_at_limit(rest_api):
    prefix, suffix = b'{"key": "', b'"}'
    body = prefix + b"x" * (MAX_PARAMS_SIZE - len(prefix) - len(suffix)) + suffix
    conn = start_post(rest_api, ("Content-Length", str(len(body))), body)
    try:
        assert conn.getresponse().status == 200
    finally:
        conn.close()
        rest_api.send("DELETE", "v2/error_injection/injection/no_such_injection").raise_for_status()
