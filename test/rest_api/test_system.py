# Copyright 2021-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

import pytest
import requests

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

# Reproduces SCYLLADB-7454: a metrics-config element or member of the wrong
# JSON type used to fail a RapidJSON assertion and abort the server, and an
# invalid regex returned a 500, instead of both being rejected with a 400.
@pytest.mark.parametrize("body", [
    [1],
    [{"source_labels": "__name__"}],
    [{"source_labels": [1]}],
    [{"action": 1}],
    [{"replacement": []}],
    [{"separator": {}}],
    [{"target_label": True}],
    [{"regex": None}],
    [{"regex": "("}],
])
def test_set_metrics_config_invalid(rest_api, body):
    resp = rest_api.send("POST", "v2/metrics-config/", json_body=body)
    assert resp.status_code == requests.codes.bad_request
    rest_api.send("GET", "v2/metrics-config/").raise_for_status()

# Reproduces SCYLLADB-7695: the metrics-config body was parsed without the
# nesting limit that rjson applies, so deep nesting could exhaust the stack.
# The deep array sits under a member the handler ignores, so only the parser
# can reject it.
def test_set_metrics_config_deep_nesting(rest_api):
    deep = []
    for _ in range(100):
        deep = [deep]
    resp = rest_api.send("POST", "v2/metrics-config/", json_body=[{"x": deep}])
    assert resp.status_code == requests.codes.bad_request
    rest_api.send("GET", "v2/metrics-config/").raise_for_status()
