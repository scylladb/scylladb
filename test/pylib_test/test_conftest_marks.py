#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Tests for the conftest_marks plugin: the pytestmark of a conftest.py marks the tests under its directory."""

import pytest

pytest_plugins = ["pytester"]


@pytest.fixture
def tree(pytester: pytest.Pytester) -> pytest.Pytester:
    """Tests in outer/, outer/inner/ and nested/deeper/, under conftest.py files that set pytestmark, and in plain/, whose conftest.py does not.

    The conftest.py over nested/deeper/ is in nested/, a directory with no test files of its own.
    """
    pytester.makeini("[pytest]\nasyncio_default_fixture_loop_scope = function\nmarkers =\n    outer\n    shape\n")
    pytester.makepyfile(**{
        "outer/conftest.py": "import pytest\n\npytestmark = [pytest.mark.outer, pytest.mark.shape('outer')]\n",
        "outer/inner/conftest.py": "import pytest\n\npytestmark = pytest.mark.shape('inner')\n",
        "plain/conftest.py": "",
        "nested/conftest.py": "import pytest\n\npytestmark = pytest.mark.shape('nested')\n",
        "nested/deeper/test_deeper.py": "def test_deeper(): pass\n",
        "outer/test_outer.py": "import pytest\n\n"
                               "def test_outer(): pass\n\n"
                               "@pytest.mark.shape('function')\ndef test_function_mark(): pass\n\n"
                               "@pytest.mark.shape('class')\nclass TestClass:\n    def test_class_mark(self): pass\n",
        "outer/test_module_mark.py": "import pytest\n\npytestmark = pytest.mark.shape('module')\n\n"
                                     "def test_module_mark(): pass\n",
        "outer/inner/test_inner.py": "def test_inner(): pass\n",
        "plain/test_plain.py": "def test_plain(): pass\n",
    })
    return pytester


def test_marks_select_the_tests_under_the_directory(tree: pytest.Pytester) -> None:
    """-m selects by a conftest.py's marks: all the tests under its directory, in subdirectories too, and no other."""

    result = tree.inline_run("-p", "test.pylib.conftest_marks", "-m", "outer")
    passed, skipped, failed = result.listoutcomes()
    assert sorted(report.nodeid.split("::")[-1] for report in passed) == [
        "test_class_mark", "test_function_mark", "test_inner", "test_module_mark", "test_outer"]
    assert (skipped, failed) == ([], [])


def test_marks_closer_to_the_test_win(tree: pytest.Pytester) -> None:
    """A test's closest mark of a name is its own, its class's, its module's, then its closest conftest.py's; a conftest.py's mark is there once."""

    result = tree.inline_run("-p", "test.pylib.conftest_marks")
    [finish] = result.getcalls("pytest_collection_finish")

    def shape(item: pytest.Item) -> str | None:
        mark = item.get_closest_marker("shape")
        return mark.args[0] if mark else None

    assert {item.name: shape(item) for item in finish.session.items} == {
        "test_outer": "outer",
        "test_function_mark": "function",
        "test_class_mark": "class",
        "test_module_mark": "module",
        "test_inner": "inner",
        "test_deeper": "nested",
        "test_plain": None,
    }

    # Once each, however many files are under the directory.
    assert {item.name: len(list(item.iter_markers("outer"))) for item in finish.session.items} == {
        "test_outer": 1, "test_function_mark": 1, "test_class_mark": 1, "test_module_mark": 1, "test_inner": 1,
        "test_deeper": 0, "test_plain": 0}


def test_marks_are_there_when_tests_are_generated(tree: pytest.Pytester) -> None:
    """pytest_generate_tests sees a conftest.py's marks, so they can parametrize the tests under its directory."""

    tree.makeconftest("""
        def pytest_generate_tests(metafunc):
            mark = metafunc.definition.get_closest_marker("shape")
            metafunc.parametrize("shape", [mark.args[0] if mark else "none"])
        """)
    tree.makepyfile(**{"outer/test_outer.py": "def test_outer(shape): pass\n",
                       "outer/test_module_mark.py": "", "outer/inner/test_inner.py": "def test_inner(shape): pass\n",
                       "nested/deeper/test_deeper.py": "def test_deeper(shape): pass\n",
                       "plain/test_plain.py": "def test_plain(shape): pass\n"})
    result = tree.inline_run("-p", "test.pylib.conftest_marks")
    passed, skipped, failed = result.listoutcomes()
    assert sorted(report.nodeid.split("::")[-1] for report in passed) == [
        "test_deeper[nested]", "test_inner[inner]", "test_outer[outer]", "test_plain[none]"]
    assert (skipped, failed) == ([], [])


def test_marks_of_the_rootdir_conftest_reach_every_test(tree: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    """The pytestmark of the rootdir's conftest.py marks the tests of every directory under it and its own, unless a closer mark wins."""

    # pytest loads this conftest.py before it takes the markers from the tree's ini file, so it would check them against test/pytest.ini.
    monkeypatch.setattr(pytest.mark, "_config", None)
    tree.makeconftest("import pytest\n\npytestmark = pytest.mark.shape('root')\n")
    tree.makepyfile(test_top="def test_top(): pass\n")
    result = tree.inline_run("-p", "test.pylib.conftest_marks")
    [finish] = result.getcalls("pytest_collection_finish")

    assert {item.name: [mark.args[0] for mark in item.iter_markers("shape")] for item in finish.session.items} == {
        "test_top": ["root"],
        "test_plain": ["root"],
        "test_deeper": ["nested", "root"],
        "test_outer": ["outer", "root"],
        "test_function_mark": ["function", "outer", "root"],
        "test_class_mark": ["class", "outer", "root"],
        "test_module_mark": ["module", "outer", "root"],
        "test_inner": ["inner", "outer", "root"],
    }


def test_mark_object_marks_as_its_decorator_does(pytester: pytest.Pytester) -> None:
    """A conftest.py's pytestmark takes a Mark as well as a MarkDecorator, as a module's does."""

    pytester.makeini("[pytest]\nasyncio_default_fixture_loop_scope = function\nmarkers =\n    shape\n")
    pytester.makepyfile(**{
        "raw/conftest.py": "import pytest\n\npytestmark = pytest.mark.shape('raw').mark\n",
        "raw/test_raw.py": "def test_raw(): pass\n",
        "plain/test_plain.py": "def test_plain(): pass\n",
    })
    result = pytester.inline_run("-p", "test.pylib.conftest_marks", "-m", "shape")
    passed, skipped, failed = result.listoutcomes()
    assert ([report.nodeid.split("::")[-1] for report in passed], skipped, failed) == (["test_raw"], [], [])

    [finish] = result.getcalls("pytest_collection_finish")
    assert [(item.name, "shape" in item.keywords) for item in finish.session.items] == [("test_raw", True)]
