#
# Copyright (C) 2025-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

# The fixtures of these tests are in fixtures.py, which test/conftest.py loads
# for the tests of every directory.

from test.cql.cluster_specs import CqlNode, use_cluster

pytestmark = use_cluster(CqlNode)
