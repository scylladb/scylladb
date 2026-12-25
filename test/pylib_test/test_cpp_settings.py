#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Tests for the settings of the C++ tests, and for what becomes of a test file that they disable.

A ``file::test`` argument in a file that is disabled in every requested mode
is dropped before pytest sees it: pytest would exit 4 ("found no collectors")
for it, while a plain file argument just collects nothing."""

import argparse
import importlib.util
import pathlib
import sys
from types import SimpleNamespace

import pytest

from test import TEST_DIR, TOP_SRC_DIR
from test.pylib.cpp import settings
from test.pylib.cpp.base import CppFile
from test.pylib.cpp.boost import BoostTestFile
from test.pylib.cpp.collect import pytest_collect_file
from test.pylib.cpp.unit import UnitTestFile
from test.pylib.runner import drop_disabled_tests


@pytest.fixture
def tree(tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch) -> pathlib.Path:
    """Stands in for test/, with three test files in unit/, of which SKIP_MODES names two."""

    monkeypatch.setattr(settings, "TEST_DIR", tmp_path)
    monkeypatch.setattr(settings, "SKIP_MODES", {"unit/a_test": {"dev"}, "unit/dbg_test": {"debug", "coverage"}})
    (tmp_path / "unit").mkdir()
    for name in ("a_test.cc", "b_test.cc", "dbg_test.cc"):
        (tmp_path / "unit" / name).touch()
    return tmp_path


def test_settings_name_existing_files() -> None:
    """A setting of a test that was renamed or removed would be ignored in silence."""

    keys = [*settings.CUSTOM_ARGS, *settings.NO_PARALLEL_CASES, *settings.RUN_FIRST, *settings.NO_COMPACTION_GROUPS, *settings.SKIP_MODES, *settings.UNIT_TESTS]
    assert [key for key in keys if not (TEST_DIR / f"{key}.cc").is_file()] == []
    assert [directory for directory in settings.NOT_COLLECTED if not (TEST_DIR / directory).is_dir()] == []


@pytest.mark.parametrize(("file", "collector"), [
    ("tablets/a_test.cc", BoostTestFile),
    (f"{min(settings.UNIT_TESTS)}.cc", UnitTestFile),
    ("tablets/a.cc", None),
    ("tablets/a_test.py", None),
    ("manual/a_test.cc", None),
    ("../a_test.cc", None),
])
def test_collector_of_a_file(file: str, collector: type[CppFile] | None, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(CppFile, "from_parent", classmethod(lambda cls, parent, path: cls))
    assert pytest_collect_file((TEST_DIR / file).resolve(), parent=None) is collector


@pytest.mark.parametrize(("argument", "skipped"), [
    ("tablets", True),
    ("tablets/a_test.cc", False),
    (".", False),
])
def test_file_that_is_not_built(argument: str, skipped: bool) -> None:
    """It is skipped in a run of its directory only: a run of all the tests must not lose it unnoticed."""

    class NotBuilt(SimpleNamespace):
        is_built = CppFile.is_built

        @property
        def exe_path(self) -> pathlib.Path:
            raise FileNotFoundError

        def list_test_cases(self) -> list[str]:
            return [self.exe_path.name]

    file = NotBuilt(path=TEST_DIR / "tablets/a_test.cc", settings_key="tablets/a_test",
                    config=SimpleNamespace(getoption=lambda name: False),
                    session=SimpleNamespace(isinitpath=lambda path: path == TEST_DIR / argument))
    with pytest.raises(pytest.skip.Exception if skipped else FileNotFoundError):
        list(CppFile.collect(file))


@pytest.mark.parametrize(("file", "modes", "dropped"), [
    ("a_test.cc", ["dev"], True),
    ("a_test.cc", ["custom_exe"], True),
    ("a_test.cc", ["release"], False),
    ("a_test.cc", ["dev", "release"], False),  # enabled in one of the modes
    ("dbg_test.cc", ["debug", "coverage"], True),
    ("dbg_test.cc", ["debug", "sanitize"], False),
    ("b_test.cc", ["dev"], False),  # not in the settings
    ("b_test.cc", ["custom_exe"], True),  # which has no C++ tests
])
def test_drop_disabled_tests(tree: pathlib.Path, file: str, modes: list[str], dropped: bool,
                             capsys: pytest.CaptureFixture[str]) -> None:
    arg = f"{tree / 'unit' / file}::test_x"
    assert drop_disabled_tests([arg], modes) == ([] if dropped else [arg])
    assert (f"skipping {arg}: disabled in {', '.join(modes)} mode" in capsys.readouterr().err) == dropped


def test_drop_disabled_tests_keeps_other_arguments(tree: pathlib.Path, monkeypatch: pytest.MonkeyPatch) -> None:
    a, b = str(tree / "unit" / "a_test.cc"), str(tree / "unit" / "b_test.cc")
    # Every node ID form in a disabled file goes; the rest keeps its order.
    args = [f"{a}::test_x", f"{b}::test_y", f"{a}::suite/test_x", a, f"{b}::test_z"]
    assert drop_disabled_tests(args, ["dev"]) == [f"{b}::test_y", a, f"{b}::test_z"]
    # A path relative to the current directory.
    monkeypatch.chdir(tree / "unit")
    assert drop_disabled_tests(["a_test.cc::test_x", "../unit/a_test.cc::test_x"], ["dev"]) == []
    # A missing file is left for pytest to report, even if its stem is disabled.
    assert drop_disabled_tests([f"{a[:-3]}::test_x"], ["dev"]) == [f"{a[:-3]}::test_x"]
    # A file outside test/ has no settings.
    monkeypatch.setattr(settings, "TEST_DIR", TEST_DIR)
    assert drop_disabled_tests([f"{a}::test_x"], ["dev"]) == [f"{a}::test_x"]


def test_run_pytest_returns_5_when_every_named_test_is_dropped(tree: pathlib.Path,
                                                               monkeypatch: pytest.MonkeyPatch) -> None:
    # test.py is a script next to the test/ package, so it is loaded by path;
    # its dataclasses look the module up in sys.modules.
    spec = importlib.util.spec_from_file_location("test_py", TOP_SRC_DIR / "test.py")
    test_py = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, "test_py", test_py)
    spec.loader.exec_module(test_py)
    options = argparse.Namespace(tmpdir=str(tree), name=[f"{tree / 'unit' / 'a_test.cc'}::test_x"],
                                 keep_duplicates=True, modes=["dev"])
    # Returns before building the pytest command line, which would otherwise run the whole test/ directory.
    assert test_py.run_pytest(options) == pytest.ExitCode.NO_TESTS_COLLECTED
