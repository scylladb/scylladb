#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""The ClusterSpecs of the tests that use the fixtures of test/cqlpy."""

from test import cluster_specs
from test.pylib.cluster_spec import use_cluster

# use_cluster is here for a test to import it along with its ClusterSpec.
__all__ = ["ClockNode", "CqlpyNode", "OwnNode", "use_cluster"]


class CqlpyNode(cluster_specs.SharedNode):
    """The server that these tests share, unless they ask for another one."""

    cmdline_options = [
        "--rf-rack-valid-keyspaces=1",
        "--enable-tablets=true",
        "--tablets-initial-scale-factor=1",
    ]


class ClockNode(CqlpyNode):
    """One server shared by the tests that move its clocks."""


class OwnNode(cluster_specs.OwnNode):
    """One server for a single test."""

    cmdline_options = CqlpyNode.cmdline_options
