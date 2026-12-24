#
# Copyright (C) 2022-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

# The fixtures of these tests are in fixtures.py, which test/conftest.py loads
# for the tests of every directory.

from test.cluster.cluster_specs import EmptyCluster, use_cluster

# A test of test/cluster gets a new cluster without servers, unless it asks for another one.
pytestmark = use_cluster(EmptyCluster)
