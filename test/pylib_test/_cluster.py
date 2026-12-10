#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import logging
import pathlib
from typing import Any

from test.pylib.scylla_cluster import ScyllaCluster


def make_cluster(vardir: pathlib.Path, cluster_config_options: dict[str, Any] | None = None) -> ScyllaCluster:
    """Create a cluster for tests that never start Scylla."""

    return ScyllaCluster(
        test_name="pylib_test",
        logger=logging.getLogger(__name__),
        vardir=vardir,
        mode="dev",
        cmdline_options=[],
        cmdline_options_override=[],
        config_options={},
        append_env={},
        scylla_exe="/nonexistent/scylla",
        cluster_config_options=cluster_config_options,
    )
