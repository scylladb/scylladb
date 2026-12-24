# Copyright 2020-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# The fixtures of these tests are in fixtures.py, which test/conftest.py loads
# for the tests of every directory.

import pytest

from test.cqlpy.cluster_specs import CqlpyNode, use_cluster

pytestmark = [use_cluster(CqlpyNode), pytest.mark.usefixtures("cql_test_connection"), pytest.mark.cql_api]
