# Copyright 2021-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# The fixtures of these tests are in fixtures.py, which test/conftest.py loads
# for the tests of every directory.

from test.cqlpy.cluster_specs import CqlpyNode, use_cluster

# The tests of test/cqlpy and of this directory share a server.
pytestmark = use_cluster(CqlpyNode)
