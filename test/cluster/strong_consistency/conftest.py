#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import pytest


@pytest.fixture
def slow(build_mode: str) -> int:
    """How many times longer the steps of a scenario take: only debug needs that.
    scale_timeout is for timeouts, and stretches them in every mode.
    """
    return 4 if build_mode == "debug" else 1
