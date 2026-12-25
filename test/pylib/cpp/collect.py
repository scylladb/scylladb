#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Collect the C++ test files of every directory, next to the other tests there."""

from __future__ import annotations

from typing import TYPE_CHECKING

from test.pylib.cpp import settings
from test.pylib.cpp.boost import BoostTestFile
from test.pylib.cpp.unit import UnitTestFile

if TYPE_CHECKING:
    import pathlib

    import pytest

    from test.pylib.cpp.base import CppFile


def pytest_collect_file(file_path: pathlib.Path, parent: pytest.Collector) -> CppFile | None:
    key = settings.key_of(file_path)
    if not key or not file_path.name.endswith("_test.cc") or key.partition("/")[0] in settings.NOT_COLLECTED:
        return None
    return (UnitTestFile if key in settings.UNIT_TESTS else BoostTestFile).from_parent(parent=parent, path=file_path)
