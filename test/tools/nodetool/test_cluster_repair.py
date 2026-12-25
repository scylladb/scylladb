#
# Copyright 2025-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import pytest

from test.tools.nodetool.utils import check_nodetool_fails_with_error_contains, check_nodetool_fails_with
from test.tools.nodetool.rest_api_mock import expected_request


def _remove_log_timestamp(res):
    """ Log timestamp[1] is impossible to match accurately, so just remove it

    E.g. for:

        [2023-12-22 09:18:06,615] Repair session 1

    We drop the [2023-12-22 09:18:06,615] part
    """
    rebuilt_res = []
    for line in res.split('\n'):
        if not line:
            rebuilt_res.append('')
            continue
        print(line)
        rebuilt_res.append(line.split('] ')[1])
    return "\n".join(rebuilt_res)

def test_repair_all_single_keyspace_tablets(nodetool):
    id1 = "ef1b7a61-66c8-494c-bb03-6f65724e6eee"
    id2 = "ef1b7a61-66c8-494c-bb03-6f65724e6eef"
    res = nodetool("cluster", "repair", expected_requests=[
        expected_request("GET", "/storage_service/keyspaces", params={"type": "non_local_strategy", "replication": "vnodes"}, response=[]),
        expected_request("GET", "/storage_service/keyspaces", params={"type": "non_local_strategy", "replication": "tablets", "consistency": "eventual"}, response=["ks1"]),
        expected_request("GET", "/column_family", response=[{"ks": "ks1", "cf": "table1"}, {"ks": "ks1", "cf": "table2"}]),
        expected_request(
            "POST",
            "/storage_service/tablets/repair",
            params={
                "ks": "ks1",
                "table": "table1",
                "tokens": "all"},
            response={"tablet_task_id": id1}),
        expected_request(
            "GET",
            f"/task_manager/wait_task/{id1}",
            response={"state": "done"}),
        expected_request(
            "POST",
            "/storage_service/tablets/repair",
            params={
                "ks": "ks1",
                "table": "table2",
                "tokens": "all"},
            response={"tablet_task_id": id2}),
        expected_request(
            "GET",
            f"/task_manager/wait_task/{id2}",
            response={"state": "done"})])

    assert _remove_log_timestamp(res.stdout) == f"""\
Starting repair with task_id={id1} keyspace=ks1 table=table1
Repair with task_id={id1} finished
Starting repair with task_id={id2} keyspace=ks1 table=table2
Repair with task_id={id2} finished
"""

def test_repair_all_two_keyspaces_tablets(nodetool):
    id1 = "ef1b7a61-66c8-494c-bb03-6f65724e6eee"
    id2 = "ef1b7a61-66c8-494c-bb03-6f65724e6eef"
    res = nodetool("cluster", "repair", expected_requests=[
        expected_request("GET", "/storage_service/keyspaces", params={"type": "non_local_strategy", "replication": "vnodes"}, response=[]),
        expected_request("GET", "/storage_service/keyspaces", params={"type": "non_local_strategy", "replication": "tablets", "consistency": "eventual"}, response=["ks1", "ks2"]),
        expected_request("GET", "/column_family", response=[{"ks": "ks1", "cf": "table1"}, {"ks": "ks2", "cf": "table2"}]),
        expected_request(
            "POST",
            "/storage_service/tablets/repair",
            params={
                "ks": "ks1",
                "table": "table1",
                "tokens": "all"},
            response={"tablet_task_id": id1}),
        expected_request(
            "GET",
            f"/task_manager/wait_task/{id1}",
            response={"state": "done"}),
        expected_request(
            "POST",
            "/storage_service/tablets/repair",
            params={
                "ks": "ks2",
                "table": "table2",
                "tokens": "all"},
            response={"tablet_task_id": id2}),
        expected_request(
            "GET",
            f"/task_manager/wait_task/{id2}",
            response={"state": "done"})])

    assert _remove_log_timestamp(res.stdout) == f"""\
Starting repair with task_id={id1} keyspace=ks1 table=table1
Repair with task_id={id1} finished
Starting repair with task_id={id2} keyspace=ks2 table=table2
Repair with task_id={id2} finished
"""

def test_repair_keyspace_tablets(nodetool):
    id1 = "ef1b7a61-66c8-494c-bb03-6f65724e6eee"
    id2 = "ef1b7a61-66c8-494c-bb03-6f65724e6eef"
    res = nodetool("cluster", "repair", "ks", expected_requests=[
        expected_request("GET", "/storage_service/keyspaces", response=["ks"]),
        expected_request("GET", "/storage_service/keyspaces", params={"replication": "tablets"}, response=["ks"]),
        expected_request("GET", "/storage_service/keyspaces", params={"consistency": "eventual"}, response=["ks"]),
        expected_request("GET", "/column_family", response=[{"ks": "ks", "cf": "table1"}, {"ks": "ks2", "cf": "table3"}, {"ks": "ks", "cf": "table2"}]),
        expected_request(
            "POST",
            "/storage_service/tablets/repair",
            params={
                "ks": "ks",
                "table": "table1",
                "tokens": "all"},
            response={"tablet_task_id": id1}),
         expected_request(
            "GET",
            f"/task_manager/wait_task/{id1}",
            response={"state": "done"}),
        expected_request(
            "POST",
            "/storage_service/tablets/repair",
            params={
                "ks": "ks",
                "table": "table2",
                "tokens": "all"},
            response={"tablet_task_id": id2}),
        expected_request(
            "GET",
            f"/task_manager/wait_task/{id2}",
            response={"state": "done"}),
        ])

    assert _remove_log_timestamp(res.stdout) == f"""\
Starting repair with task_id={id1} keyspace=ks table=table1
Repair with task_id={id1} finished
Starting repair with task_id={id2} keyspace=ks table=table2
Repair with task_id={id2} finished
"""

def test_repair_keyspace_tablets_with_colocated_table(nodetool):
    # repair an entire keyspace that contains a colocated table.
    # if we get an error that the colocated table cannot be repaired, it should be ignored, and all
    # others tables in the keyspace should be repaired.
    id1 = "ef1b7a61-66c8-494c-bb03-6f65724e6eee"
    id2 = "ef1b7a61-66c8-494c-bb03-6f65724e6eef"
    res = nodetool("cluster", "repair", "ks", expected_requests=[
        expected_request("GET", "/storage_service/keyspaces", response=["ks"]),
        expected_request("GET", "/storage_service/keyspaces", params={"replication": "tablets"}, response=["ks"]),
        expected_request("GET", "/storage_service/keyspaces", params={"consistency": "eventual"}, response=["ks"]),
        expected_request("GET", "/column_family", response=[{"ks": "ks", "cf": "table1"}, {"ks": "ks", "cf": "mv"}, {"ks": "ks", "cf": "table2"}]),
        expected_request(
            "POST",
            "/storage_service/tablets/repair",
            params={
                "ks": "ks",
                "table": "table1",
                "tokens": "all"},
            response={"tablet_task_id": id1}),
         expected_request(
            "GET",
            f"/task_manager/wait_task/{id1}",
            response={"state": "done"}),
        expected_request(
            "POST",
            "/storage_service/tablets/repair",
            params={
                "ks": "ks",
                "table": "mv",
                "tokens": "all"},
            response={"message": """
Cannot set repair request on table 'ks'.'mv' because it is colocated with the
base table 'ks'.'table1'. Repair requests can be made only on the base table.
Repairing the base table will also repair all tables colocated with it."""
                      , "code": 400}, response_status=400),
        expected_request(
            "POST",
            "/storage_service/tablets/repair",
            params={
                "ks": "ks",
                "table": "table2",
                "tokens": "all"},
            response={"tablet_task_id": id2}),
         expected_request(
            "GET",
            f"/task_manager/wait_task/{id2}",
            response={"state": "done"}),
        ])

    assert _remove_log_timestamp(res.stdout) == f"""\
Starting repair with task_id={id1} keyspace=ks table=table1
Repair with task_id={id1} finished
Starting repair with task_id={id2} keyspace=ks table=table2
Repair with task_id={id2} finished
"""

def test_repair_one_table_tablets(nodetool):
    id1 = "ef1b7a61-66c8-494c-bb03-6f65724e6eee"
    res = nodetool("cluster", "repair", "ks", "table1", expected_requests=[
        expected_request("GET", "/storage_service/keyspaces", response=["ks"]),
        expected_request("GET", "/storage_service/keyspaces", params={"replication": "tablets"}, response=["ks"]),
        expected_request("GET", "/storage_service/keyspaces", params={"consistency": "eventual"}, response=["ks"]),
        expected_request(
            "POST",
            "/storage_service/tablets/repair",
            params={
                "ks": "ks",
                "table": "table1",
                "tokens": "all"},
            response={"tablet_task_id": id1}),
         expected_request(
            "GET",
            f"/task_manager/wait_task/{id1}",
            response={"state": "done"}),
        ])

    assert _remove_log_timestamp(res.stdout) == f"""\
Starting repair with task_id={id1} keyspace=ks table=table1
Repair with task_id={id1} finished
"""

def test_repair_two_tables_tablets(nodetool):
    id1 = "ef1b7a61-66c8-494c-bb03-6f65724e6eee"
    id2 = "ef1b7a61-66c8-494c-bb03-6f65724e6eef"
    res = nodetool("cluster", "repair", "ks", "table1", "table2", expected_requests=[
        expected_request("GET", "/storage_service/keyspaces", response=["ks"]),
        expected_request("GET", "/storage_service/keyspaces", params={"replication": "tablets"}, response=["ks"]),
        expected_request("GET", "/storage_service/keyspaces", params={"consistency": "eventual"}, response=["ks"]),
        expected_request(
            "POST",
            "/storage_service/tablets/repair",
            params={
                "ks": "ks",
                "table": "table1",
                "tokens": "all"},
            response={"tablet_task_id": id1}),
         expected_request(
            "GET",
            f"/task_manager/wait_task/{id1}",
            response={"state": "done"}),
        expected_request(
            "POST",
            "/storage_service/tablets/repair",
            params={
                "ks": "ks",
                "table": "table2",
                "tokens": "all"},
            response={"tablet_task_id": id2}),
        expected_request(
            "GET",
            f"/task_manager/wait_task/{id2}",
            response={"state": "done"}),
        ])

    assert _remove_log_timestamp(res.stdout) == f"""\
Starting repair with task_id={id1} keyspace=ks table=table1
Repair with task_id={id1} finished
Starting repair with task_id={id2} keyspace=ks table=table2
Repair with task_id={id2} finished
"""

def test_repair_failed_tablets(nodetool):
    id1 = "ef1b7a61-66c8-494c-bb03-6f65724e6eee"
    check_nodetool_fails_with_error_contains(
        nodetool,
        ("cluster", "repair", "ks"),
        {"expected_requests": [
            expected_request("GET", "/storage_service/keyspaces", response=["ks"]),
            expected_request("GET", "/storage_service/keyspaces", params={"replication": "tablets"}, response=["ks"]),
            expected_request("GET", "/storage_service/keyspaces", params={"consistency": "eventual"}, response=["ks"]),
            expected_request("GET", "/column_family", response=[{"ks": "ks", "cf": "table1"}]),
            expected_request(
                "POST",
                "/storage_service/tablets/repair",
                params={
                    "ks": "ks",
                    "table": "table1",
                    "tokens": "all"},
                response={"tablet_task_id": id1}),
            expected_request(
                "GET",
                f"/task_manager/wait_task/{id1}",
                response={"state": "failed"})]
        },
        [f"Repair with task_id={id1} failed"])

def test_repair_failures_reported_on_stderr_tablets(nodetool):
    """Check that cluster repair goes on after a failed table, logs each
    failure to stdout, logs all failures to stderr in one message and
    exits with 1.

    table1: the repair request is rejected; table2: the repair task fails;
    table3: the repair succeeds.
    """
    id2 = "ef1b7a61-66c8-494c-bb03-6f65724e6eef"
    id3 = "ef1b7a61-66c8-494c-bb03-6f65724e6ef0"
    reject = "Tablet 5f0b2410-e81c-11f1-af4f-404fd50c0d41:0 is already in repair by tablet_task_id=0affa580-e82b-11f1-af4f-404fd50c0d41"
    def post(table, **kwargs):
        return expected_request("POST", "/storage_service/tablets/repair",
                                params={"ks": "ks", "table": table, "tokens": "all"}, **kwargs)
    res = nodetool("cluster", "repair", "ks", check_return_code=False, expected_requests=[
        expected_request("GET", "/storage_service/keyspaces", response=["ks"]),
        expected_request("GET", "/storage_service/keyspaces", params={"replication": "tablets"}, response=["ks"]),
        expected_request("GET", "/storage_service/keyspaces", params={"consistency": "eventual"}, response=["ks"]),
        expected_request("GET", "/column_family", response=[
            {"ks": "ks", "cf": "table1"}, {"ks": "ks", "cf": "table2"}, {"ks": "ks", "cf": "table3"}]),
        post("table1", response={"message": reject, "code": 500}, response_status=500),
        post("table2", response={"tablet_task_id": id2}),
        expected_request("GET", f"/task_manager/wait_task/{id2}", response={"state": "failed"}),
        post("table3", response={"tablet_task_id": id3}),
        expected_request("GET", f"/task_manager/wait_task/{id3}", response={"state": "done"}),
        ])

    # The API error message contains a newline, so match substrings.
    assert res.returncode == 1
    assert "ERROR: Repair request for keyspace=ks table=table1 failed with" in res.stdout
    assert f"ERROR: Repair with task_id={id2} failed" in res.stdout
    assert f"Repair with task_id={id3} finished" in res.stdout
    # All failures are logged to stderr in one message, which ends stderr.
    assert res.stderr.count("Some repair requests failed: ") == 1, res.stderr
    msg = res.stderr.split("Some repair requests failed: ")[1]
    assert msg.startswith("Repair request for keyspace=ks table=table1 failed with"), msg
    assert reject in msg
    assert f"; Repair with task_id={id2} keyspace=ks table=table2 failed" in msg
    assert "table3" not in msg

def _do_test_repair_options_tablets(
        nodetool,
        datacenter=None,
        hosts=None,
        tokens=None
        ):
    id1 = "ef1b7a61-66c8-494c-bb03-6f65724e6eee"

    args = ["cluster", "repair", "ks"]
    expected_params = {
        "ks": "ks",
        "table": "table",
        "tokens": "all"
    }

    expected_requests = [
        expected_request("GET", "/storage_service/keyspaces", response=["ks"]),
        expected_request("GET", "/storage_service/keyspaces", params={"replication": "tablets"}, response=["ks"]),
        expected_request("GET", "/storage_service/keyspaces", params={"consistency": "eventual"}, response=["ks"]),
        expected_request("GET", "/column_family", response=[{"ks": "ks", "cf": "table"}])
    ]

    if hosts is not None:
        host_params = []
        for arg, host in hosts:
            host_params.append(host)
            args += [arg, host]
        expected_params["hosts_filter"] = ",".join(host_params)

    if datacenter is not None:
        dcs = []
        for dc in datacenter:
            if len(dc) == 2:
                dcs.append(dc[1])

            args += list(dc)

            if dc[0] == "-local" or dc[0] == "--in-local-dc":
                expected_requests += [
                    expected_request("GET", "/snitch/datacenter", response="DC_local"),
                ]
                dcs.append("DC_local")

        expected_params["dcs_filter"] = ",".join(dcs)

    if tokens is not None:
        tokens_params = []
        for arg, t in tokens:
            tokens_params.append(t)
            args += [arg, t]
        expected_params["tokens"] = ",".join(tokens_params)

    expected_requests += [
        expected_request(
            "POST",
            "/storage_service/tablets/repair",
            expected_params,
            response={"tablet_task_id": id1}),
        expected_request(
            "GET",
            f"/task_manager/wait_task/{id1}",
            response={"state": "done"})
    ]

    res = nodetool(*args, expected_requests=expected_requests)

    assert _remove_log_timestamp(res.stdout) == f"""\
Starting repair with task_id={id1} keyspace=ks table=table
Repair with task_id={id1} finished
"""

@pytest.mark.parametrize("datacenter", [None,
                                        [("-dc", "DC1")],
                                        [("--in-dc", "DC1")],
                                        [("-dc", "DC1"), ("--in-dc", "DC2")],
                                        [("-dc", "DC1,DC2")]])
def test_repair_options_datacenter_tablets(nodetool, datacenter):
    _do_test_repair_options_tablets(nodetool, datacenter=datacenter)

@pytest.mark.parametrize("hosts", [None,
                                   [("-hosts", "HOST1")],
                                   [("-hosts", "HOST1,HOST2")],
                                   [("--in-hosts", "HOST1"), ("--in-hosts", "HOST2")]])
def test_repair_options_hosts_tablets(nodetool, hosts):
    _do_test_repair_options_tablets(nodetool, hosts=hosts)

@pytest.mark.parametrize("datacenter", [None,
                                        [("-dc", "DC1")]])
@pytest.mark.parametrize("hosts", [None,
                                   [("-hosts", "HOST1")]])
def test_repair_options_hosts_and_dcs_tablets(nodetool, datacenter, hosts):
    _do_test_repair_options_tablets(nodetool, datacenter=datacenter, hosts=hosts)

@pytest.mark.parametrize("tokens", [None,
                                   [("--tablet-tokens", "1")],
                                   [("--tablet-tokens", "-1,2")],
                                   [("--tablet-tokens", "-1"), ("--tablet-tokens", "2")]])
def test_repair_options_tokens_tablets(nodetool, tokens):
    _do_test_repair_options_tablets(nodetool, tokens=tokens)

def test_repair_all_with_vnode_keyspace(nodetool):
    id1 = "ef1b7a61-66c8-494c-bb03-6f65724e6eee"
    res = nodetool("cluster", "repair", expected_requests=[
        expected_request("GET", "/storage_service/keyspaces", params={"type": "non_local_strategy", "replication": "tablets", "consistency": "eventual"}, response=["ks1"]),
        expected_request("GET", "/storage_service/keyspaces", params={"type": "non_local_strategy", "replication": "vnodes"}, response=["ks2"]),
        expected_request("GET", "/column_family", response=[{"ks": "ks1", "cf": "table1"}, {"ks": "ks2", "cf": "table2"}]),
        expected_request(
            "POST",
            "/storage_service/tablets/repair",
            params={
                "ks": "ks1",
                "table": "table1",
                "tokens": "all"},
            response={"tablet_task_id": id1}),
        expected_request(
            "GET",
            f"/task_manager/wait_task/{id1}",
            response={"state": "done"})])

    assert "Warning: only tablet keyspaces will be repaired." in res.stdout

    assert _remove_log_timestamp(res.stdout) == f"""\
Starting repair with task_id={id1} keyspace=ks1 table=table1
Repair with task_id={id1} finished
"""

def test_repair_keyspace(nodetool):
    check_nodetool_fails_with(
        nodetool,
        ("cluster", "repair", "ks"),
        {"expected_requests": [
                expected_request("GET", "/storage_service/keyspaces", response=["ks"]),
                expected_request("GET", "/storage_service/keyspaces", params={"replication": "tablets"}, response=[]),
        ]},
        ["error processing arguments: nodetool cluster repair repairs only tablet keyspaces. To repair vnode keyspaces use nodetool repair."])

@pytest.mark.parametrize("mode", ["disabled", "incremental", "full"])
def test_repair_incremenatal_repair(nodetool, mode):
    id1 = "ef1b7a61-66c8-494c-bb03-6f65724e6eee"
    res = nodetool("cluster", "repair", "--incremental-mode", mode, "ks", "table1", expected_requests=[
        expected_request("GET", "/storage_service/keyspaces", response=["ks"]),
        expected_request("GET", "/storage_service/keyspaces", params={"replication": "tablets"}, response=["ks"]),
        expected_request("GET", "/storage_service/keyspaces", params={"consistency": "eventual"}, response=["ks"]),
        expected_request(
            "POST",
            "/storage_service/tablets/repair",
            params={
                "ks": "ks",
                "table": "table1",
                "incremental_mode": mode,
                "tokens": "all"},
            response={"tablet_task_id": id1}),
         expected_request(
            "GET",
            f"/task_manager/wait_task/{id1}",
            response={"state": "done"}),
        ])

    assert _remove_log_timestamp(res.stdout) == f"""\
Starting repair with task_id={id1} keyspace=ks table=table1
Repair with task_id={id1} finished
"""

def test_cluster_repair_table_dropped(nodetool):
    id1 = "ef1b7a61-66c8-494c-bb03-6f65724e6eee"
    res = nodetool("cluster", "repair", "ks", expected_requests=[
        expected_request("GET", "/storage_service/keyspaces", response=["ks"]),
        expected_request("GET", "/storage_service/keyspaces", params={"replication": "tablets"}, response=["ks"]),
        expected_request("GET", "/storage_service/keyspaces", params={"consistency": "eventual"}, response=["ks"]),
        expected_request("GET", "/column_family", response=[{"ks": "ks", "cf": "table1"}, {"ks": "ks", "cf": "table2"}]),
        expected_request(
            "POST",
            "/storage_service/tablets/repair",
            params={
                "ks": "ks",
                "table": "table1",
                "tokens": "all"},
            response={"message": "Can't find a column family table1 in keyspace ks", "code": 400}, response_status=400),
        expected_request(
            "POST",
            "/storage_service/tablets/repair",
            params={
                "ks": "ks",
                "table": "table2",
                "tokens": "all"},
            response={"tablet_task_id": id1}),
        expected_request(
            "GET",
            f"/task_manager/wait_task/{id1}",
            response={"state": "done"}),
        ])

    assert _remove_log_timestamp(res.stdout) == f"""\
Starting repair with task_id={id1} keyspace=ks table=table2
Repair with task_id={id1} finished
"""

def test_cluster_repair_specified_table_dropped(nodetool):
    id1 = "ef1b7a61-66c8-494c-bb03-6f65724e6eee"
    check_nodetool_fails_with_error_contains(
            nodetool,
            ("cluster", "repair", "ks", "table1", "table2"),
            {"expected_requests": [
                expected_request("GET", "/storage_service/keyspaces", response=["ks"]),
                expected_request("GET", "/storage_service/keyspaces", params={"replication": "tablets"}, response=["ks"]),
                expected_request("GET", "/storage_service/keyspaces", params={"consistency": "eventual"}, response=["ks"]),
                expected_request(
                    "POST",
                    "/storage_service/tablets/repair",
                    params={
                        "ks": "ks",
                        "table": "table1",
                        "tokens": "all"},
                    response={"message": "Can't find a column family table1 in keyspace ks", "code": 400}, response_status=400),
                expected_request(
                    "POST",
                    "/storage_service/tablets/repair",
                    params={
                        "ks": "ks",
                        "table": "table2",
                        "tokens": "all"},
                    response={"tablet_task_id": id1}),
                expected_request(
                    "GET",
                    f"/task_manager/wait_task/{id1}",
                    response={"state": "done"}),
                ]
            },
            [f"Can't find a column family table1 in keyspace ks"])


def test_repair_all_with_strongly_consistent_keyspace(nodetool):
    # Repairing all keyspaces lists only the eventually consistent ones, so it
    # leaves out the strongly consistent keyspace sc, which repair doesn't apply
    # to. The mock fails the test on any request for sc.
    id1 = "ef1b7a61-66c8-494c-bb03-6f65724e6eee"
    id2 = "ef1b7a61-66c8-494c-bb03-6f65724e6eef"
    res = nodetool("cluster", "repair", expected_requests=[
        expected_request("GET", "/storage_service/keyspaces", params={"type": "non_local_strategy", "replication": "vnodes"}, response=[]),
        expected_request("GET", "/storage_service/keyspaces", params={"type": "non_local_strategy", "replication": "tablets", "consistency": "eventual"}, response=["ks1", "ks2"]),
        expected_request("GET", "/column_family", response=[
            {"ks": "ks1", "cf": "table1"}, {"ks": "sc", "cf": "table1"}, {"ks": "ks2", "cf": "table2"}]),
        expected_request(
            "POST",
            "/storage_service/tablets/repair",
            params={
                "ks": "ks1",
                "table": "table1",
                "tokens": "all"},
            response={"tablet_task_id": id1}),
        expected_request(
            "GET",
            f"/task_manager/wait_task/{id1}",
            response={"state": "done"}),
        expected_request(
            "POST",
            "/storage_service/tablets/repair",
            params={
                "ks": "ks2",
                "table": "table2",
                "tokens": "all"},
            response={"tablet_task_id": id2}),
        expected_request(
            "GET",
            f"/task_manager/wait_task/{id2}",
            response={"state": "done"}),
        ])

    assert _remove_log_timestamp(res.stdout) == f"""\
Starting repair with task_id={id1} keyspace=ks1 table=table1
Repair with task_id={id1} finished
Starting repair with task_id={id2} keyspace=ks2 table=table2
Repair with task_id={id2} finished
"""

def test_repair_strongly_consistent_keyspace(nodetool):
    # Repairing a strongly consistent keyspace by name fails before any repair
    # is requested.
    check_nodetool_fails_with(
            nodetool,
            ("cluster", "repair", "sc"),
            {"expected_requests": [
                expected_request("GET", "/storage_service/keyspaces", response=["sc"]),
                expected_request("GET", "/storage_service/keyspaces", params={"replication": "tablets"}, response=["sc"]),
                expected_request("GET", "/storage_service/keyspaces", params={"consistency": "eventual"}, response=["ks"]),
                ]
            },
            ["error processing arguments: Cannot repair keyspace sc because it is strongly consistent. "
             "Repair is not supported for strongly consistent keyspaces."])
