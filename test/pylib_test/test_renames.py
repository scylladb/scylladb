#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Tests for test/renames.csv, the old and the new path of each test file that moved to the directory of its feature."""

import csv

from test import TEST_DIR, TOP_SRC_DIR


def test_moved_files_are_where_the_map_says() -> None:
    """The map carries the history of tests over the move, so a wrong path would lose it unnoticed."""

    with (TEST_DIR / "renames.csv").open(newline="", encoding="utf-8") as f:
        renames = [(row["old"], row["new"]) for row in csv.DictReader(f)]

    assert not [new for _, new in renames if not (TOP_SRC_DIR / new).is_file()], "no such files, although test/renames.csv has them as new"
    assert not [old for old, _ in renames if (TOP_SRC_DIR / old).exists()], "these files exist, although test/renames.csv has them as old"
    for paths in zip(*renames):
        assert len(set(paths)) == len(paths), "a path is twice in a column of test/renames.csv"
