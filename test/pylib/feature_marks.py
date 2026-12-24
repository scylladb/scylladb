#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Mark each test with the feature that test/features.yaml gives its file."""

import pathlib
from fnmatch import fnmatchcase
from functools import cache

import pytest
import yaml

from test import TEST_DIR


@cache
def load_features() -> dict[str, list[str]]:
    return yaml.safe_load((TEST_DIR / "features.yaml").read_text(encoding="utf-8"))


def specificity(pattern: str) -> int:
    return len(pattern.replace("*", ""))


def matches(features: dict[str, list[str]], path: str) -> list[tuple[str, str]]:
    """The (pattern, feature) pairs that match a path relative to test/, the most specific first."""
    found = [(pattern, feature) for feature, patterns in features.items() for pattern in patterns if fnmatchcase(path, pattern)]
    return sorted(found, key=lambda match: specificity(match[0]), reverse=True)


def pytest_collectstart(collector: pytest.Collector) -> None:
    # The file and not its tests: C++ and CQL files are marked in the same way as
    # Python modules, and the mark is there before -m selects the tests.
    if isinstance(collector, pytest.File) and collector.path.is_relative_to(TEST_DIR):
        # test/pylib_test/test_feature_marks.py checks that no test file is without a feature.
        for _, feature in matches(load_features(), collector.path.relative_to(TEST_DIR).as_posix())[:1]:
            collector.add_marker(feature)
