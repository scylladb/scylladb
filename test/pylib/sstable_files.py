#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""Helpers for tests that look at the sstable files in a data directory."""

import glob
import itertools
import os

# The names of the Data component: Data.db in the native format, and
# Data.parquet in a Parquet Data file (version `mu_parquet`).
DATA_COMPONENTS = ("Data.db", "Data.parquet")


def is_data_file(path: str) -> bool:
    """Whether `path` names the Data component of an sstable, in either format."""
    return path.endswith(tuple('-' + c for c in DATA_COMPONENTS))


def glob_data_files(directory: str, sstable_pattern: str = '*') -> list[str]:
    """The Data components in `directory` of the sstables whose names, without
    the component, match `sstable_pattern`, e.g. `me-*-big`. Both arguments
    may be glob patterns.

    A glob of `*-Data.*` instead would also match the names of other files,
    such as `...-Data.db.decompressed`.
    """
    return list(itertools.chain.from_iterable(
        glob.glob(os.path.join(directory, f"{sstable_pattern}-{c}")) for c in DATA_COMPONENTS))


def glob_live_data_files(directory: str, sstable_pattern: str = '*') -> list[str]:
    """Like glob_data_files(), but only of live sstables, see glob_live_sstable_files()."""
    return [f for f in glob_data_files(directory, sstable_pattern) if os.path.exists(sstable_toc_path(f))]


def sstable_prefix(component_path: str) -> str:
    """The path of the given component without the component name, e.g.
    `<dir>/me-3gou_0fvw_4r94g2h8nw60b8ly4c-big-`. Appending `*` gives a glob
    of all the files of the sstable."""
    dirname, basename = os.path.split(component_path)
    return os.path.join(dirname, basename.rsplit('-', 1)[0] + '-')


def sstable_toc_path(component_path: str) -> str:
    """The path of the TOC.txt of the sstable that the given component belongs to.

    Component file names look like `<version>-<generation>-<format>-<component>`,
    e.g. `me-3gou_0fvw_4r94g2h8nw60b8ly4c-big-Data.db`.
    """
    return sstable_prefix(component_path) + 'TOC.txt'


def glob_live_sstable_files(pattern: str) -> list[str]:
    """The files matching `pattern` that belong to live sstables, i.e. sstables
    with a TOC.txt.

    An atomic deletion (of the inputs of a compaction, of the sstables of a
    cleaned up tablet, of a truncated table, etc.) renames the TOC.txt of each
    sstable to TOC.txt.tmp before it returns. The other files of the sstable
    are removed later, in the background, once the last reference to the
    sstable is dropped. Until then, a glob of the data directory still finds
    them.
    """
    return [f for f in glob.glob(pattern) if os.path.exists(sstable_toc_path(f))]
