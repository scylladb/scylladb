#
# Copyright 2023-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
from test.nodetool.utils import check_nodetool_fails_with
from test.nodetool.rest_api_mock import expected_request, approximate_value
import pytest
import re
import time
from typing import NamedTuple


def test_clearnapshot(nodetool):
    nodetool("clearsnapshot", expected_requests=[
        expected_request("DELETE", "/storage_service/snapshots")
    ])


def test_clearnapshot_keyspace(nodetool):
    nodetool("clearsnapshot", "ks1", expected_requests=[
        expected_request("GET", "/storage_service/keyspaces", multiple=expected_request.ANY,
                         response=["ks1", "ks2"]),
        expected_request("DELETE", "/storage_service/snapshots", params={"kn": "ks1"})
    ])


def test_clearnapshot_keyspaces(nodetool):
    nodetool("clearsnapshot", "ks1", "ks2", expected_requests=[
        expected_request("GET", "/storage_service/keyspaces", multiple=expected_request.ANY,
                         response=["ks1", "ks2"]),
        expected_request("DELETE", "/storage_service/snapshots", params={"kn": "ks1,ks2"})
    ])


def test_clearnapshot_nonexistent_keyspaces(nodetool):
    check_nodetool_fails_with(
            nodetool,
            ("clearsnapshot", "non_existent_ks"),
            {"expected_requests": [
                expected_request("GET", "/storage_service/keyspaces", response=["ks1", "ks2"])]},
            ["error processing arguments: keyspace non_existent_ks does not exist"])


def test_clearnapshot_tag(nodetool):
    nodetool("clearsnapshot", "-t", "snapshot_name", expected_requests=[
        expected_request("DELETE", "/storage_service/snapshots", params={"tag": "snapshot_name"})
    ])


def test_clearnapshot_tag_and_keyspace(nodetool):
    nodetool("clearsnapshot", "-t", "snapshot_name", "ks1", expected_requests=[
        expected_request("GET", "/storage_service/keyspaces", multiple=expected_request.ANY,
                         response=["ks1", "ks2"]),
        expected_request("DELETE", "/storage_service/snapshots", params={"kn": "ks1", "tag": "snapshot_name"})
    ])


def test_clearnapshot_tag_and_keyspaces(nodetool):
    nodetool("clearsnapshot", "-t", "snapshot_name", "ks1", "ks2", expected_requests=[
        expected_request("GET", "/storage_service/keyspaces", multiple=expected_request.ANY,
                         response=["ks1", "ks2"]),
        expected_request("DELETE", "/storage_service/snapshots", params={"kn": "ks1,ks2", "tag": "snapshot_name"})
    ])


@pytest.mark.parametrize("nowait,task_state,task_error", [(False, "done", ""),
                                                          (False, "failed", "error"),
                                                          (True, "", "")])
def test_cluster_clearsnapshot(nodetool, nowait, task_state, task_error):
    tag = "snapshot_name"
    task_id = "2c4a3e5f"
    start_time = "2024-08-08T14:29:25Z"
    end_time = "2024-08-08T14:30:42Z"
    task_status = {
        "id": task_id,
        "type": "cluster clear snapshot",
        "kind": "cluster",
        "scope": "cluster",
        "state": task_state,
        "is_abortable": True,
        "start_time": start_time,
        "end_time": end_time,
        "error": task_error,
        "sequence_number": 0,
        "shard": 0,
        "progress_total": 1.0,
        "progress_completed": 1.0,
        "children_ids": []
    }
    expected_requests = [
        expected_request(
            "DELETE",
            "/storage_service/tablets/snapshots",
            params={"tag": tag},
            response=task_id)
    ]
    args = ["cluster", "clearsnapshot", "-t", tag]
    if nowait:
        args.append("--nowait")
        res = nodetool(*args, expected_requests=expected_requests)
        assert task_id in res.stdout
    else:
        expected_requests.append(
            expected_request(
                "GET",
                f"/task_manager/wait_task/{task_id}",
                response=task_status))
        res = nodetool(*args, expected_requests=expected_requests, check_return_code=False)
        if task_state == "done":
            expected_returncode = 0
            expected_state = ""
        else:
            expected_returncode = 1
            expected_state = f": {task_error}"

        expected_output = f"""Requested clearing of cluster snapshot [{tag}]
{task_state}{expected_state}
start: {start_time}
end: {end_time}
"""
        assert res.returncode == expected_returncode
        assert res.stdout == expected_output


def test_cluster_clearsnapshot_requires_tag(nodetool):
    check_nodetool_fails_with(
            nodetool,
            ("cluster", "clearsnapshot"),
            {"expected_requests": []},
            ["error processing arguments: Missing required parameter \"tag\""])


def test_cluster_clearsnapshot_table(nodetool):
    tag = "snapshot_name"
    task_id = "2c4a3e5f"
    expected_requests = [
        expected_request(
            "DELETE",
            "/storage_service/tablets/snapshots",
            params={"tag": tag, "keyspace": "ks1", "table": "tbl1"},
            response=task_id)
    ]
    res = nodetool("cluster", "clearsnapshot", "-t", tag, "ks1", "tbl1", "--nowait", expected_requests=expected_requests)
    assert res.stdout.startswith(f"Requested clearing of table ks1.tbl1 of cluster snapshot [{tag}]\n")
    assert task_id in res.stdout


def test_cluster_clearsnapshot_keyspace_without_table(nodetool):
    check_nodetool_fails_with(
            nodetool,
            ("cluster", "clearsnapshot", "-t", "snapshot_name", "ks1"),
            {"expected_requests": []},
            ["error processing arguments: keyspace and table must be given together"])


def test_cluster_listsnapshots(nodetool):
    res = nodetool("cluster", "listsnapshots", expected_requests=[
        expected_request("GET", "/storage_service/tablets/snapshots", response=[
            {"tag": "snap1", "created_at": 1795687200,
             "tables": [{"keyspace": "ks1", "table": "tbl1"}, {"keyspace": "ks1", "table": "table2"}]},
            {"tag": "snapshot2", "created_at": 1795737599,
             "tables": [{"keyspace": "keyspace2", "table": "tbl1"}]},
            {"tag": "snap3", "created_at": 1795737600, "tables": []},
            ]),
        ])

    expected_output =\
"""Snapshot name Created at           Keyspace name Table name
snap1         2026-11-26T10:00:00Z ks1           tbl1      
snap1         2026-11-26T10:00:00Z ks1           table2    
snapshot2     2026-11-26T23:59:59Z keyspace2     tbl1      
snap3         2026-11-27T00:00:00Z                         
"""
    assert res.stdout == expected_output


def test_cluster_listsnapshots_no_snapshots(nodetool):
    res = nodetool("cluster", "listsnapshots", expected_requests=[
        expected_request("GET", "/storage_service/tablets/snapshots", response=[]),
        ])
    assert res.stdout == "There are no cluster snapshots\n"


def test_listsnapshots(nodetool):
    # The creation and expiration times are optional: the expiration time is
    # reported only for snapshots taken with a ttl, and neither is reported for
    # snapshots whose manifest does not record them.
    res = nodetool("listsnapshots", expected_requests=[
        expected_request("GET", "/storage_service/snapshots", response=[
            {"key": "1698236289867", "value": [{"ks": "ks1", "cf": "tbl1", "total": 45056, "live": 45056,
                                                "created_at": 1698236289, "expires_at": 1698322689},
                                               {"ks": "ks1", "cf": "tbl2", "total": 40956, "live": 18944,
                                                "created_at": 1698236289}]},
            {"key": "1698236070745", "value": [{"ks": "ks1", "cf": "tbl1", "total": 35056, "live": 0},
                                               {"ks": "ks1", "cf": "tbl2", "total": 20956, "live": 0}]},
            ]),
        ])

    expected_output =\
"""Snapshot Details: 
Snapshot name Keyspace name Column family name True size Size on disk Creation time        Expiration time     
1698236289867 ks1           tbl1               44 KiB    44 KiB       2023-10-25T12:18:09Z 2023-10-26T12:18:09Z
1698236289867 ks1           tbl2               18.50 KiB 40 KiB       2023-10-25T12:18:09Z                     
1698236070745 ks1           tbl1               0 bytes   34.23 KiB                                             
1698236070745 ks1           tbl2               0 bytes   20.46 KiB                                             

Total TrueDiskSpaceUsed: 62.50 KiB

"""
    assert res.stdout == expected_output


def test_listsnapshots_no_snapshots(nodetool):
    res = nodetool("listsnapshots", expected_requests=[
        expected_request("GET", "/storage_service/snapshots", response=[]),
        ])
    assert res.stdout == "There are no snapshots\n"


def check_snapshot_out(res, tag, ktlist, skip_flush, ttl):
    """Check that the output of nodetool snapshot contains the expected messages"""

    if len(ktlist) == 0:
        keyspaces = "all keyspaces"
    else:
        keyspaces = ", ?".join(ktlist)

    pattern = re.compile("Requested creating snapshot\\(s\\)"
                         f" for \\[{keyspaces}\\]"
                         f" with snapshot name \\[(.+)\\]"
                         f" and options \\{{skipFlush={str(skip_flush).lower()}, ttl={ttl}\\}}")

    print(res)
    print(pattern)

    lines = res.split("\n")
    assert len(lines) == 3

    match = pattern.fullmatch(lines[0])
    assert match
    actual_tag = match.group(1)
    if type(tag) is int:
        # The tag is a timestamp in millis.
        # Allow for 30s worth of divergence between actual and expected tag value.
        assert abs(int(actual_tag) - tag) <= 30000
    else:
        # The tag was provided by the user, we expect an exact match
        assert actual_tag == tag

    assert lines[1] == f"Snapshot directory: {actual_tag}"
    assert lines[2] == ''


def test_snapshot_keyspace(nodetool):
    tag = "my_snapshot"

    res = nodetool("snapshot", "--tag", tag, "ks1", expected_requests=[
        expected_request("POST", "/storage_service/snapshots",
                         params={"tag": tag, "sf": "false", "ttl": "0", "kn": "ks1"})
    ])
    check_snapshot_out(res.stdout, tag, ["ks1"], False, "0")

    res = nodetool("snapshot", "--tag", tag, "ks1", "ks2", expected_requests=[
        expected_request("POST", "/storage_service/snapshots",
                         params={"tag": tag, "sf": "false", "ttl": "0", "kn": "ks1,ks2"})
    ])
    check_snapshot_out(res.stdout, tag, ["ks1", "ks2"], False, "0")


@pytest.mark.parametrize("option_name", ("-cf", "--column-family", "--table"))
def test_snapshot_keyspace_with_table(nodetool, option_name):
    tag = "my_snapshot"

    res = nodetool("snapshot", "--tag", tag, "ks1", option_name, "tbl", expected_requests=[
        expected_request("POST", "/storage_service/snapshots",
                         params={"tag": tag, "sf": "false", "ttl": "0", "kn": "ks1", "cf": "tbl"})
    ])
    check_snapshot_out(res.stdout, tag, ["ks1"], False, "0")

    res = nodetool("snapshot", "--tag", tag, "ks1", option_name, "tbl1,tbl2", expected_requests=[
        expected_request("POST", "/storage_service/snapshots",
                         params={"tag": tag, "sf": "false", "ttl": "0", "kn": "ks1", "cf": "tbl1,tbl2"})
    ])
    check_snapshot_out(res.stdout, tag, ["ks1"], False, "0")


class kn_param(NamedTuple):
    args: tuple[str]
    kn: str
    cf: str
    snapshot_keyspaces: list[str]


@pytest.mark.parametrize("param", (
    kn_param(("ks1.tbl1",), "ks1", "tbl1", ["ks1.tbl1"]),
    kn_param(("ks1.tbl1", "ks1.tbl2"), "ks1.tbl1,ks1.tbl2", "", ["ks1.tbl1", "ks1.tbl2"]),
    kn_param(("ks1.tbl1", "ks2.tbl2"), "ks1.tbl1,ks2.tbl2", "", ["ks1.tbl1", "ks2.tbl2"]),
    kn_param(("ks1.1/tbl1",), "ks1.1", "tbl1", ["ks1.1/tbl1"]),
    kn_param(("ks1.1/tbl1", "ks1.2/tbl2"), "ks1.1/tbl1,ks1.2/tbl2", "", ["ks1.1/tbl1", "ks1.2/tbl2"]),
    kn_param(("--kt-list", "ks1.1/tbl1",), "ks1.1", "tbl1", ["ks1.1/tbl1"]),
    kn_param(("--kt-list", "ks1.1/tbl1,ks1.2/tbl2"), "ks1.1/tbl1,ks1.2/tbl2", "",
             ["ks1.1/tbl1", "ks1.2/tbl2"]),
))
def test_snapshot_keyspace_table_single_arg(nodetool, param):
    tag = "my_snapshot"

    req_params = {"tag": tag, "sf": "false", "ttl": "0", "kn": param.kn}
    if param.cf:
        req_params["cf"] = param.cf

    res = nodetool("snapshot", "--tag", tag, *param.args, expected_requests=[
        expected_request("POST", "/storage_service/snapshots", params=req_params)
    ])
    check_snapshot_out(res.stdout, tag, param.snapshot_keyspaces, False, "0")


@pytest.mark.parametrize("option_name", ("-kt", "--kt-list", "-kc", "--kc.list"))
def test_snapshot_ktlist(nodetool, option_name):
    tag = "my_snapshot"

    res = nodetool("snapshot", "--tag", tag, option_name, "ks1.tbl1", expected_requests=[
        expected_request("POST", "/storage_service/snapshots",
                         params={"tag": tag, "sf": "false", "ttl": "0", "kn": "ks1", "cf": "tbl1"})
    ])
    check_snapshot_out(res.stdout, tag, ["ks1.tbl1"], False, "0")

    res = nodetool("snapshot", "--tag", tag, option_name, "ks1.tbl1,ks2.tbl2", expected_requests=[
        expected_request("POST", "/storage_service/snapshots",
                         params={"tag": tag, "sf": "false", "ttl": "0", "kn": "ks1.tbl1,ks2.tbl2"})
    ])
    check_snapshot_out(res.stdout, tag, ["ks1.tbl1", "ks2.tbl2"], False, "0")

    res = nodetool("snapshot", "--tag", tag, option_name, "ks1,ks2", expected_requests=[
        expected_request("POST", "/storage_service/snapshots",
                         params={"tag": tag, "sf": "false", "ttl": "0", "kn": "ks1,ks2"})
    ])
    check_snapshot_out(res.stdout, tag, ["ks1" ,"ks2"], False, "0")


@pytest.mark.parametrize("tag", [None, "my_snapshot_tag"])
@pytest.mark.parametrize("ktlist", [
    {},
    {"ks": ["ks.tbl1"]},
    {"ks": ["ks1.tbl1", "ks2.tbl2"]},
    {"ks": ["ks1"], "tbl": ["tbl1"]},
    {"ks": ["ks1"], "tbl": ["tbl1", "tbl2"]},
    {"ks": ["ks1", "ks2"], "tbl": []},
])
def test_snapshot_options_matrix(nodetool, tag, ktlist):
  for skip_flush in [False, True]:
    for ttl in ["1", "1s", "1S", "1m", "1M", "1h", "1H", "1d", "1D"]:
        cmd = ["snapshot"]
        params = {}

        if tag is None:
            cur_tag = int(time.time() * 1000)
            params["tag"] = approximate_value(value=cur_tag, delta=99999).to_json()
        else:
            cur_tag = tag
            cmd += ["--tag", cur_tag]
            params["tag"] = cur_tag

        if skip_flush:
            cmd.append("--skip-flush")

        if ttl:
            cmd += ["--ttl", ttl]

        params["sf"] = str(skip_flush).lower()
        params["ttl"] = ttl

        if ktlist:
            if "tbl" in ktlist:
                if len(ktlist["tbl"]) > 0:
                    keyspaces = ktlist["ks"]
                    cmd += ["--table", ",".join(ktlist["tbl"])]
                    cmd += keyspaces
                    params["kn"] = keyspaces[0]
                    params["cf"] = ",".join(ktlist["tbl"])
                else:
                    keyspaces = ktlist["ks"]
                    cmd += keyspaces
                    params["kn"] = ",".join(keyspaces)
            else:
                keyspaces = ktlist["ks"]
                cmd += ["-kt", ",".join(keyspaces)]
                if len(keyspaces) == 1:
                    ks, tbl = keyspaces[0].split(".")
                    params["kn"] = ks
                    params["cf"] = tbl
                elif len(keyspaces) > 1:
                    params["kn"] = ",".join(keyspaces)
        else:
            keyspaces = []

        res = nodetool(*cmd, expected_requests=[
            expected_request("POST", "/storage_service/snapshots", params=params)
        ])

        check_snapshot_out(res.stdout, cur_tag, keyspaces, skip_flush, ttl)


def test_snapshot_multiple_keyspace_with_table(nodetool):
    check_nodetool_fails_with(
            nodetool,
            ("snapshot", "--table", "tbl1", "ks1", "ks2"),
            {"expected_requests": []},
            ["error processing arguments: when specifying the table for the snapshot,"
             " you must specify one and only one keyspace"])


def test_snapshot_table_with_ktlist(nodetool):
    check_nodetool_fails_with(
            nodetool,
            ("snapshot", "--table", "tbl1", "-kt", "ks1.tbl1"),
            {"expected_requests": []},
            ["error processing arguments: when specifying the keyspace-table list for a snapshot,"
             " you should not specify table(s)"])


def test_snapshot_keyspace_with_ktlist(nodetool):
    check_nodetool_fails_with(
            nodetool,
            ("snapshot", "-kt", "ks1.tbl1", "ks1"),
            {"expected_requests": []},
            ["error processing arguments: when specifying the keyspace-table list for a snapshot,"
             " you should not specify keyspace(s)"])


def test_snapshot_keyspace_with_tables(nodetool):
    check_nodetool_fails_with(
            nodetool,
            ("snapshot", "--table", "tbl1", "-cf", "tbl2", "ks1"),
            {"expected_requests": []},
            ["error: option '--table' cannot be specified more than once"])


def test_cluster_snapshot_tables(nodetool):
    res = nodetool("cluster", "snapshot", "--tag", "ss", "--tables", "ks1:tbl1,tbl2", "--tables", "ks2", expected_requests=[
        expected_request("POST", "/storage_service/tablets/snapshots", params={"tag": "ss"},
                         body={"tables": [{"keyspace": "ks1", "table": "tbl1"},
                                          {"keyspace": "ks1", "table": "tbl2"},
                                          {"keyspace": "ks2"}]})
    ])
    assert "Requested cluster snapshot(s) for [ks1:tbl1,tbl2, ks2] with snapshot name [ss]" in res.stdout


@pytest.mark.parametrize("command", [("snapshot",), ("backup", "--location", "dc1,s3.us-east-2.amazonaws.com,bucket")])
@pytest.mark.parametrize("args,error", [
    (("--tables", "ks1", "--table", "tbl1"), "--tables cannot be combined with --table or a list of keyspaces"),
    (("--tables", "ks1:tbl1", "--keyspaces", "ks2"), "--tables cannot be combined with --table or a list of keyspaces"),
    (("--tables", ":tbl1"), "Invalid 'tables' argument: :tbl1: the keyspace is empty"),
    (("--tables", "ks1:tbl1,"), "Invalid 'tables' argument: ks1:tbl1,: a table name is empty"),
    (("--tables", "ks1:"), "Invalid 'tables' argument: ks1:: no table after ':'"),
])
def test_cluster_snapshot_and_backup_bad_tables(nodetool, command, args, error):
    check_nodetool_fails_with(
            nodetool,
            ("cluster",) + command + args,
            {"expected_requests": []},
            [f"error processing arguments: {error}"])
