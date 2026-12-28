# Copyright 2024-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#


import pytest
from test.nodetool.rest_api_mock import expected_request
from test.nodetool.utils import check_nodetool_fails_with


def test_upgradesstables_all_one_keyspace(nodetool):
    nodetool("upgradesstables", expected_requests=[
        expected_request("GET", "/storage_service/keyspaces", response=["ks1"], multiple=expected_request.MULTIPLE),
        expected_request(
            "GET",
            "/storage_service/keyspace_upgrade_sstables/ks1",
            params={"include_outdated_sstable_version": "true", "include_outdated_schema_version": "true", "include_outdated_features": "true"},
            response=0),
        ])


def test_upgradesstables_all_two_keyspace(nodetool):
    nodetool("upgradesstables", expected_requests=[
        expected_request("GET", "/storage_service/keyspaces", response=["ks1", "ks2"],
                         multiple=expected_request.MULTIPLE),
        expected_request(
            "GET",
            "/storage_service/keyspace_upgrade_sstables/ks1",
            params={"include_outdated_sstable_version": "true", "include_outdated_schema_version": "true", "include_outdated_features": "true"},
            response=0),
        expected_request(
            "GET",
            "/storage_service/keyspace_upgrade_sstables/ks2",
            params={"include_outdated_sstable_version": "true", "include_outdated_schema_version": "true", "include_outdated_features": "true"},
            response=0),
        ])


def test_upgradesstables_keyspace(nodetool):
    nodetool("upgradesstables", "ks1", expected_requests=[
        expected_request("GET", "/storage_service/keyspaces", response=["ks1", "ks2"],
                         multiple=expected_request.MULTIPLE),
        expected_request(
            "GET",
            "/storage_service/keyspace_upgrade_sstables/ks1",
            params={"include_outdated_sstable_version": "true", "include_outdated_schema_version": "true", "include_outdated_features": "true"},
            response=0),
        ])


def test_upgradesstables_one_table(nodetool):
    nodetool("upgradesstables", "ks1", "tbl1", expected_requests=[
        expected_request("GET", "/storage_service/keyspaces", response=["ks1", "ks2"],
                         multiple=expected_request.MULTIPLE),
        expected_request(
            "GET",
            "/storage_service/keyspace_upgrade_sstables/ks1",
            params={"include_outdated_sstable_version": "true", "include_outdated_schema_version": "true", "include_outdated_features": "true", "cf": "tbl1"},
            response=0),
        ])


def test_upgradesstables_two_tables(nodetool):
    nodetool("upgradesstables", "ks1", "tbl1", "tbl2", expected_requests=[
        expected_request("GET", "/storage_service/keyspaces", response=["ks1", "ks2"],
                         multiple=expected_request.MULTIPLE),
        expected_request(
            "GET",
            "/storage_service/keyspace_upgrade_sstables/ks1",
            params={"include_outdated_sstable_version": "true", "include_outdated_schema_version": "true", "include_outdated_features": "true", "cf": "tbl1,tbl2"},
            response=0),
        ])


@pytest.mark.parametrize("jobs", ["-j", "--jobs"])
def test_upgradesstables_jobs(nodetool, jobs):
    nodetool("upgradesstables", "ks1", jobs, "2", expected_requests=[
        expected_request("GET", "/storage_service/keyspaces", response=["ks1", "ks2"],
                         multiple=expected_request.MULTIPLE),
        expected_request(
            "GET",
            "/storage_service/keyspace_upgrade_sstables/ks1",
            params={"include_outdated_sstable_version": "true", "include_outdated_schema_version": "true", "include_outdated_features": "true"},
            response=0),
        ])


@pytest.mark.parametrize("include_all", ["-a", "--include-all-sstables"])
def test_upgradesstables_include_all(nodetool, include_all):
    nodetool("upgradesstables", "ks1", include_all, expected_requests=[
        expected_request("GET", "/storage_service/keyspaces", response=["ks1", "ks2"],
                         multiple=expected_request.MULTIPLE),
        expected_request(
            "GET",
            "/storage_service/keyspace_upgrade_sstables/ks1",
            params={},
            response=0),
        ])


@pytest.mark.parametrize("flags,params", [
    (("--sstable-version",), {"include_outdated_sstable_version": "true"}),
    (("--schema-version",), {"include_outdated_schema_version": "true"}),
    (("--sstable-feature",), {"include_outdated_features": "true"}),
    (("--sstable-version", "--schema-version"), {"include_outdated_sstable_version": "true", "include_outdated_schema_version": "true"}),
    (("--schema-version", "--sstable-feature"), {"include_outdated_schema_version": "true", "include_outdated_features": "true"}),
])
def test_upgradesstables_outdated(nodetool, flags, params):
    nodetool("upgradesstables", "ks1", *flags, expected_requests=[
        expected_request("GET", "/storage_service/keyspaces", response=["ks1", "ks2"],
                         multiple=expected_request.MULTIPLE),
        expected_request(
            "GET",
            "/storage_service/keyspace_upgrade_sstables/ks1",
            params=params,
            response=0),
        ])


@pytest.mark.parametrize("flag", ["--sstable-version", "--schema-version", "--sstable-feature"])
def test_upgradesstables_include_all_conflicts(nodetool, flag):
    check_nodetool_fails_with(
            nodetool,
            ("upgradesstables", "ks1", "-a", flag),
            {"expected_requests": []},
            ["error processing arguments: --include-all-sstables cannot be combined with --sstable-version, --schema-version or --sstable-feature"])
