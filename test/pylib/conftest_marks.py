#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Apply the pytestmark of a conftest.py to the tests under its directory.

pytest reads pytestmark only in test modules and classes, and ignores it in a
conftest.py.  This plugin puts the marks on the directory's collector.  So the
marks of a test, its class, its module and a closer conftest.py win over them,
as a module's marks win over those of its directory.
"""

import pytest

_MARKED = pytest.StashKey[bool]()


def pytest_collectstart(collector: pytest.Collector) -> None:
    # A file's directories, before its tests are generated: their conftest.py
    # files are loaded by then, since the directories collected the file.
    if not isinstance(collector, pytest.File):
        return
    for node in collector.iter_parents():
        if isinstance(node, pytest.Directory) and not node.stash.get(_MARKED, False):
            node.stash[_MARKED] = True
            conftest = node.config.pluginmanager.get_plugin(str(node.path / "conftest.py"))
            marks = getattr(conftest, "pytestmark", [])
            for mark in marks if isinstance(marks, list) else [marks]:
                # As pytest reads a module's pytestmark: a MarkDecorator or a Mark.
                mark = getattr(mark, "mark", mark)
                if not isinstance(mark, pytest.Mark):
                    raise TypeError(f"{node.path / 'conftest.py'}: got {mark!r} instead of Mark")
                node.own_markers.append(mark)
                node.keywords[mark.name] = mark
