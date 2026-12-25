#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Tests for the feature_marks plugin and its data, test/features.yaml."""

import pathlib

import pytest

from test import TEST_DIR
from test.pylib import feature_marks
from test.pylib.feature_marks import load_features, matches, specificity

pytest_plugins = ["pytester"]

FEATURES = {
    "core": ["cluster/*"],
    "tablets": ["cluster/test_tablet*"],
    "repair": ["cluster/test_tablet_repair*", "cluster/sub/*"],
}


def collected_files(config: pytest.Config) -> list[pathlib.Path]:
    """The files under test/ that pytest collects, those that it collects only if they are named included."""
    globs = [*config.getini("python_files"), "*_test.cc", "*_test.cql"]
    files = (path.relative_to(TEST_DIR) for glob in globs for path in TEST_DIR.rglob(glob))
    # Not a virtual environment such as test/.venv.
    return sorted({path for path in files if not any(part.startswith(".") for part in path.parts)})


def test_every_test_file_has_one_feature(pytestconfig: pytest.Config) -> None:
    without, ambiguous, used = [], [], set()
    for path in collected_files(pytestconfig):
        found = matches(load_features(), path.as_posix())
        if not found:
            without.append(str(path))
            continue
        used.add(found[0][0])
        best = [match for match in found if specificity(match[0]) == specificity(found[0][0])]
        if len(best) > 1:
            ambiguous.append(f"{path}: {best}")
    assert not without, "add these files to test/features.yaml"
    assert not ambiguous, "equally specific patterns in test/features.yaml"

    # A typo here would leave the file to its directory's catch-all pattern.
    unused = [pattern for patterns in load_features().values() for pattern in patterns if pattern not in used]
    assert not unused, "these patterns in test/features.yaml give no file its feature"


def test_every_feature_has_a_marker(pytestconfig: pytest.Config) -> None:
    registered = {line.split(":")[0] for line in pytestconfig.getini("markers") if "feature marker" in line}
    assert set(load_features()) == registered


@pytest.fixture
def tree(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> pytest.Pytester:
    monkeypatch.setattr(feature_marks, "TEST_DIR", pytester.path)
    monkeypatch.setattr(feature_marks, "load_features", lambda: FEATURES)
    pytester.makeini("[pytest]\nstrict_markers = true\nasyncio_default_fixture_loop_scope = function\n"
                     "markers =\n    core\n    tablets\n    repair\n")
    pytester.makepyfile(**{
        name: "def test(): pass\n"
        for name in ("cluster/test_other", "cluster/test_tablets", "cluster/test_tablet_repair", "cluster/sub/test_tablets_too",
                     "elsewhere/test_unmapped")
    })
    return pytester


def test_most_specific_pattern_marks_the_tests(tree: pytest.Pytester) -> None:
    result = tree.inline_run("-p", "test.pylib.feature_marks", "--import-mode=importlib")
    [finish] = result.getcalls("pytest_collection_finish")
    assert {item.path.stem: [mark.name for mark in item.iter_markers()] for item in finish.session.items} == {
        "test_other": ["core"],
        "test_tablets": ["tablets"],
        "test_tablet_repair": ["repair"],
        "test_tablets_too": ["repair"],
        "test_unmapped": [],
    }


def test_marker_selects_the_tests(tree: pytest.Pytester) -> None:
    result = tree.inline_run("-p", "test.pylib.feature_marks", "--import-mode=importlib", "-m", "tablets")
    passed, skipped, failed = result.listoutcomes()
    assert [report.nodeid for report in passed] == ["cluster/test_tablets.py::test"]
    assert (skipped, failed) == ([], [])


def test_unknown_feature_fails(tree: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(feature_marks, "load_features", lambda: {"tabletz": ["cluster/*"]})
    result = tree.runpytest_inprocess("-p", "test.pylib.feature_marks", "--import-mode=importlib")
    assert result.ret != pytest.ExitCode.OK
    result.stdout.fnmatch_lines(["*'tabletz' not found in `markers` configuration option*"])
