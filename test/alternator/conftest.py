# Copyright 2019-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# The fixtures of these tests are in fixtures.py, which test/conftest.py loads
# for the tests of every directory.

import pytest

from test.alternator.cluster_specs import AlternatorNode, use_cluster

pytestmark = [use_cluster(AlternatorNode), pytest.mark.usefixtures("dynamodb_test_connection"), pytest.mark.alternator_api]
