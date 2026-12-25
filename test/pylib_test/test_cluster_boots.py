#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Tests for the table of clusters, server starts and tests of each ClusterSpec that ends a run."""

import json
import pathlib

import pytest

from test.pylib_test._cluster_harness import run_with_cluster_fixtures


@pytest.mark.parametrize("options", [(), ("-p", "xdist", "-n2", "--dist=loadfile")], ids=["one process", "xdist"])
def test_counts_of_each_spec(tmp_path: pathlib.Path, options: tuple[str, ...]) -> None:
    """A shared cluster is counted once and each test that ran on it is, but not one that was skipped or takes no cluster.

    With xdist the table adds up the counts of the workers: here each has one of the two files.
    """
    module = """\
        import pytest

        from test.cluster.cluster_specs import ThreeNodes, use_cluster

        class SharedNodes(ThreeNodes):
            scope = "module"

        @use_cluster(SharedNodes)
        async def test_{0}1(manager): pass

        @use_cluster(SharedNodes)
        async def test_{0}2(manager):
            await manager.servers_add(1)

        @use_cluster(SharedNodes)
        @pytest.mark.skip
        async def test_{0}_skipped(manager): pass

        async def test_{0}_own(manager): pass

        def test_{0}_no_cluster(): pass
        """
    run = run_with_cluster_fixtures(tmp_path, *options, test_a=module.format("a"), test_b=module.format("b"))

    assert ("2 workers" in run.output) == bool(options)
    [path] = (tmp_path / "testlog").glob("cluster_boots_*.json")
    assert json.loads(path.read_text()) == [
        {"spec": "test_a.SharedNodes", "mode": "dev", "clusters": 1, "server_starts": 4, "tests": 2},
        {"spec": "test_b.SharedNodes", "mode": "dev", "clusters": 1, "server_starts": 4, "tests": 2},
        {"spec": "test.cluster.cluster_specs.EmptyCluster", "mode": "dev", "clusters": 2, "server_starts": 0, "tests": 2},
    ]
    assert "       1             4      2  test_a.SharedNodes (dev)" in run.output.splitlines()
