# Copyright 2022-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1


# This file provides utility to REST API requests.
# Some metrics cannot be obtained by nodetool, but they are available by API.

import requests
from test.cqlpy import nodetool
import pytest
import threading
import time
from contextlib import contextmanager

from test.pylib.skip_types import skip_env

# Sends GET request to REST API. Response is returned as JSON.
# If API isn't available, `skip_env()` is called.
def get_request(cql, *path):
    if nodetool.has_rest_api(cql):
        response = requests.get(f"{nodetool.rest_api_url(cql)}/{'/'.join(path)}")
        return response.json()
    else:
        skip_env("REST API not available")

# Sends POST request to REST API. Response is returned as JSON or None
# if the response body was empty (this is typical). The optional "json" is
# sent as the request's body.
# If API isn't available, `skip_env()` is called.
def post_request(cql, *path, json=None):
    if nodetool.has_rest_api(cql):
        response = requests.post(f"{nodetool.rest_api_url(cql)}/{'/'.join(path)}", json=json)
        if not response.text:
            return None
        return response.json()
    else:
        skip_env("REST API not available")

# Sends DELETE request to REST API. Response is returned as JSON or None
# if the response body was empty (this is typical).
# If API isn't available, `skip_env()` is called.
def delete_request(cql, *path):
    if nodetool.has_rest_api(cql):
        response = requests.delete(f"{nodetool.rest_api_url(cql)}/{'/'.join(path)}")
        if not response.text:
            return None
        return response.json()
    else:
        skip_env("REST API not available")


# Get column family's metric.
# metric - name of metric
# table - (optional) column family name to add to request's path
#         Expected format: `keyspace.name`
def get_column_family_metric(cql, metric, table=None):
    args = ["column_family", "metrics", metric]
    if table != None:
        ks, cf = table.split('.')
        args.append(f"{ks}:{cf}")
        
    return get_request(cql, *args)

# scylla_inject_error() is a context manager, running a block of code with
# the given error injection enabled - and automatically disabling the
# injection when the block exits.
# This error-injection feature uses Scylla's REST API, so it only works on
# Scylla. Also, only works in specific build modes (dev, debug, sanitize).
# When Cassandra or non-supporting build of Scylla is being tested, using
# this function will cause the calling test to be skipped.
# The optional "parameters" is a dict of string parameters for the injection.
@contextmanager
def scylla_inject_error(cql, err, one_shot=False, parameters=None):
    post_request(cql, f'v2/error_injection/injection/{err}?one_shot={one_shot}', json=parameters)
    response = get_request(cql, f'v2/error_injection/injection')
    print("Enabled error injections:", response)
    if not err in response:
        skip_env("Error injection not enabled in Scylla - try compiling in dev/debug/sanitize mode")
    try:
        yield
    finally:
        print("Disabling error injection", err)
        delete_request(cql, f'v2/error_injection/injection/{err}')

# Waits until `count` fibers reach the given error injection. The injection's
# enter count is bumped before a fiber parks, so once it reaches `count`, that
# many fibers are paused in the injected code.
def wait_for_injection_enter(cql, err, timeout=60, count=1):
    tick = threading.Event()
    deadline = time.monotonic() + timeout
    while get_request(cql, f'v2/error_injection/injection/{err}/enters') < count:
        assert time.monotonic() < deadline, f'timed out waiting for injection {err}'
        tick.wait(0.01)

# Waits until the code of the given error injection sets the given parameter,
# on any shard. Unlike wait_for_injection_enter(), this works for injections
# whose code pauses only some of the fibers that reach it, and sets a parameter
# (e.g., "suspended") when it does.
def wait_for_injection_parameter(cql, err, parameter, timeout=60):
    deadline = time.monotonic() + timeout
    while not any(p['key'] == parameter for shard in get_request(cql, f'v2/error_injection/injection/{err}')
                  for p in shard.get('parameters', [])):
        assert time.monotonic() < deadline, f'timed out waiting for injection {err} to set {parameter}'
        time.sleep(0.01)

# Sends a message to a fiber paused on the given error injection, resuming it.
def message_injection(cql, err):
    post_request(cql, f'v2/error_injection/injection/{err}/message')

# Disables tablet load balancing for the duration of the context, so that the
# tablets stay where they are. Disabling it also waits until no tablet
# transition is in flight.
@contextmanager
def tablet_balancing_disabled(cql):
    post_request(cql, 'storage_service/tablets/balancing?enabled=false')
    try:
        yield
    finally:
        post_request(cql, 'storage_service/tablets/balancing?enabled=true')
