#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import http.client

import pytest

from test.rest_api.rest_util import scylla_inject_error

MAX_PARAMS_SIZE = 1024 * 1024

@pytest.fixture
def injection_supported(rest_api):
    """Skip the test if the build doesn't support error injection."""
    with scylla_inject_error(rest_api, "no_such_injection"):
        pass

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
def test_injection_parameters_too_long(rest_api, injection_supported, chunked):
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
def test_injection_parameters_at_limit(rest_api, injection_supported):
    prefix, suffix = b'{"key": "', b'"}'
    body = prefix + b"x" * (MAX_PARAMS_SIZE - len(prefix) - len(suffix)) + suffix
    conn = start_post(rest_api, ("Content-Length", str(len(body))), body)
    try:
        assert conn.getresponse().status == 200
    finally:
        conn.close()
        rest_api.send("DELETE", "v2/error_injection/injection/no_such_injection").raise_for_status()

# Test that enabling an injection fails in a build which doesn't support it,
# instead of succeeding without any effect.
def test_enable_injection_reports_missing_support(rest_api):
    path = "v2/error_injection/injection"
    response = rest_api.send("POST", f"{path}/no_such_injection")
    try:
        enabled = rest_api.send("GET", path)
        enabled.raise_for_status()
        if "no_such_injection" in enabled.json():
            assert response.status_code == 200
            return
        assert response.status_code == 501
    finally:
        rest_api.send("DELETE", f"{path}/no_such_injection").raise_for_status()

    # The end of the body is never sent, so a server which reads it doesn't respond.
    conn = start_post(rest_api, ("Content-Length", "2"), b"{")
    try:
        response = conn.getresponse()
        assert response.status == 501
        assert "not enabled in this build" in response.read().decode()
    finally:
        conn.close()
