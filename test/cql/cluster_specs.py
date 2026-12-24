#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""The ClusterSpecs of test/cql."""

from test.cluster_specs import SharedNode, use_cluster

# use_cluster is here for a test to import it along with its ClusterSpec.
__all__ = ["CqlNode", "use_cluster"]


class CqlNode(SharedNode):
    """The server that the tests of test/cql share."""

    # Required for cdc_compact_storage_test.cql.
    cmdline_options = ["--enable-create-table-with-compact-storage=true"]
