#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

# Tests of tablet split of `mu` sstables, which splits them without rewriting
# them (see sstable::split_in_place()), and of the scylla sstable tool on the
# sstables it produces: they share all components but Data.db and Scylla.db with
# the sstable they were split off, and the data_subrange subcomponent of
# Scylla.db tells which part of them they own.

from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.tablets import get_tablet_count
from test.pylib.util import wait_for
from test.cluster.util import new_test_keyspace

import glob
import json
import logging
import os
import random
import subprocess
import time

import pytest

logger = logging.getLogger(__name__)


def run_scylla_sstable(scylla_path, node_workdir, operation, sstables, *args):
    """Runs `scylla sstable <operation>` on `sstables`, and returns its parsed JSON output."""
    out = subprocess.check_output([scylla_path, "sstable", operation,
                                   "--scylla-yaml-file", os.path.join(node_workdir, "conf", "scylla.yaml"),
                                   *args, *sstables],
                                  stderr=subprocess.PIPE)
    return json.loads(out)["sstables"]


@pytest.mark.parametrize("compression", ["LZ4Compressor", ""])
async def test_split_in_place_and_scylla_sstable(manager: ScyllaClusterManager, compression: str):
    server = await manager.server_add(config={
        'sstable_format': 'mu',
        'tablet_load_stats_refresh_interval_in_seconds': 1,
    }, cmdline=[
        '--target-tablet-size-in-bytes', '16384',
        '--logger-log-level', 'compaction=debug',
    ])
    cql = manager.get_cql()
    # Two rounds of split, so sstables split off other split sstables are
    # split again.
    tablet_count = 4
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int, ck int, v text, PRIMARY KEY (pk, ck))"
                            f" WITH compression = {{'sstable_compression': '{compression}'}}"
                            f" AND tablets = {{'max_tablet_count': {tablet_count}}}")
        await manager.api.disable_autocompaction(server.ip_addr, ks, 'test')
        await manager.disable_tablet_balancing()

        rng = random.Random(1)
        n_partitions = 200
        n_rows = 10
        stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, ck, v) VALUES (?, ?, ?)")
        for pk in range(n_partitions):
            for ck in range(n_rows):
                await cql.run_async(stmt, [pk, ck, ''.join(rng.choice('0123456789abcdef') for _ in range(100))])
        await manager.api.keyspace_flush(server.ip_addr, ks, 'test')

        log = await manager.server_open_log(server.server_id)
        mark = await log.mark()
        await manager.enable_tablet_balancing()

        async def split_done():
            return await get_tablet_count(manager, server, ks, 'test') == tablet_count or None
        await wait_for(split_done, time.time() + 120)
        await log.wait_for(r"Split .* in place into", from_mark=mark)

        rows = await cql.run_async(f"SELECT pk, ck FROM {ks}.test")
        assert sorted((r.pk, r.ck) for r in rows) == [(pk, ck) for pk in range(n_partitions) for ck in range(n_rows)]

        scylla_path = await manager.server_get_exe(server.server_id)
        node_workdir = await manager.server_get_workdir(server.server_id)
        table_dir = glob.glob(os.path.join(node_workdir, "data", ks, "test-*"))[0]
        sstables = [f for f in glob.glob(os.path.join(table_dir, "*-Data.db"))
                    if os.path.exists(f.removesuffix("Data.db") + "TOC.txt")]
        assert len(sstables) >= tablet_count

        # dump-scylla-metadata: every sstable was split off the flushed one.
        metadata = run_scylla_sstable(scylla_path, node_workdir, "dump-scylla-metadata", sstables)
        subranges = {}
        for sst, m in metadata.items():
            assert "data_subrange" in m, f"{sst} has no data_subrange: {m}"
            subrange = m["data_subrange"]
            assert subrange["data_file_base"] % 4096 == 0
            assert subrange["estimated_partition_count"] > 0
            assert m["incompatible_features"][0] & 1, f"{sst} doesn't have the data_subrange incompatible feature"
            subranges[sst] = subrange

        # dump-data: each sstable has the partitions of its subrange, and
        # together they have all the data, once.
        data = run_scylla_sstable(scylla_path, node_workdir, "dump-data", sstables)
        seen = []
        for sst, partitions in data.items():
            keys = [p["key"]["value"] for p in partitions]
            assert keys, f"{sst} is empty"
            assert keys[0] == subranges[sst]["first_key"]
            assert keys[-1] == subranges[sst]["last_key"]
            for p in partitions:
                assert len(p["clustering_elements"]) == n_rows
            seen += [int(k) for k in keys]
        assert sorted(seen) == list(range(n_partitions))

        # validate-checksums: the checksums of the chunks of the sstables apply,
        # and so does the digest, if there's one.
        checksums = run_scylla_sstable(scylla_path, node_workdir, "validate-checksums", sstables)
        for sst, res in checksums.items():
            assert res["valid"], f"{sst}: {res}"
            assert res["has_checksums"]
            assert res["has_digest"] == os.path.exists(sst.removesuffix("Data.db") + "Digest.crc32"), f"{sst}: {res}"

        # validate: the sstables are well-formed.
        validation = run_scylla_sstable(scylla_path, node_workdir, "validate", sstables)
        for sst, res in validation.items():
            assert res["valid"], f"{sst}: {res}"
