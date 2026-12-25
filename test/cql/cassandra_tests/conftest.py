#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import pytest

from test.cqlpy.cluster_specs import CqlpyNode, use_cluster

# Here and not in each file, which stays close to the Cassandra test that it was translated from.
pytestmark = [use_cluster(CqlpyNode), pytest.mark.usefixtures("cql_test_connection"), pytest.mark.cql_api]
