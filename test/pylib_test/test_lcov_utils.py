#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""Tests for merging lcov traces produced by different binaries."""

import asyncio
import os
import pathlib
import xml.etree.ElementTree as ET

import pytest

from test.pylib import coverage_utils
from test.pylib.coverage_utils import lcov_combine_traces
from test.pylib.lcov_utils import LcovFile, LcovRecord


def trace(fn_line: int) -> str:
    return (
        "SF:utils/managed_bytes.hh\n"
        f"FN:{fn_line},ctor\n"
        "FNDA:1,ctor\n"
        "DA:67,1\n"
        "DA:71,1\n"
        "end_of_record\n"
    )


def test_union_of_one_function_reported_at_different_lines(tmp_path: pathlib.Path) -> None:
    """A header compiled with and without the PCH can put a function's start on
    different lines; the merged trace must still list it once, or it cannot be
    loaded back."""
    paths = [tmp_path / f"{fn_line}.info" for fn_line in (67, 71)]
    for path, fn_line in zip(paths, (67, 71)):
        path.write_text(trace(fn_line))

    merged = LcovFile(paths[0]).union(LcovFile(paths[1]))
    merged.write(tmp_path / "merged.info")

    record = next(iter(LcovFile(tmp_path / "merged.info").records.values()))
    assert record.function_hits == {(67, "ctor"): 2}


def test_cobertura_report(tmp_path: pathlib.Path) -> None:
    """SonarQube takes the hits of every line and the covered/total branches of
    the lines that branch from the Cobertura report."""
    (tmp_path / "trace.info").write_text(
        "SF:utils/uuid.cc\n"
        "DA:3,0\n"
        "DA:5,2\n"
        "BRDA:5,0,0,2\n"
        "BRDA:5,0,1,-\n"
        "end_of_record\n"
    )
    LcovFile(tmp_path / "trace.info").write_cobertura(tmp_path / "coverage.xml")

    root = ET.parse(tmp_path / "coverage.xml").getroot()
    assert root.find("sources/source").text is None
    assert (root.get("lines-valid"), root.get("lines-covered"), root.get("branches-valid"), root.get("branches-covered")) == ("2", "1", "2", "1")
    [package] = root.iter("package")
    [cls] = root.iter("class")
    # The attributes and elements the Cobertura DTD requires.
    for element in (root, package, cls):
        assert (element.get("line-rate"), element.get("branch-rate"), element.get("complexity")) == ("0.5", "0.5", "0")
    assert root.get("timestamp")
    assert cls.find("methods") is not None
    assert cls.get("filename") == "utils/uuid.cc"
    assert [line.attrib for line in cls.iter("line")] == [
        {"number": "3", "hits": "0", "branch": "false"},
        {"number": "5", "hits": "2", "branch": "true", "condition-coverage": "50% (1/2)"},
    ]


async def test_combine_traces_in_worker_processes(tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """lcov_combine_traces merges in several rounds of worker processes; the
    result must hold the hits of every input, whether written or returned."""
    # Lowered from the production value, so 5 inputs take several workers.
    monkeypatch.setattr(coverage_utils, "LCOV_MERGE_MIN_FAN_IN", 2)
    paths = [tmp_path / f"{i}.info" for i in range(5)]
    for path in paths:
        path.write_text(trace(67))

    async def combine(**kwargs):
        return await lcov_combine_traces(lcovs = paths, files_per_chunk = 2,
                                         semaphore = asyncio.Semaphore(3), **kwargs)

    await combine(output_lcov = tmp_path / "merged.info")
    for merged in (LcovFile(tmp_path / "merged.info"), await combine()):
        record = next(iter(merged.records.values()))
        assert record.line_hits == {67: 5, 71: 5}
    assert not list(tmp_path.glob(".lcov_merge_*"))


# Stands in for llvm-profdata: a "profile" holds its binary ids, one per line, and
# merging concatenates them. A profile reading BAD can't be indexed.
FAKE_LLVM_PROFDATA = """#!/bin/bash
if [ "$1" = show ]; then echo "Binary IDs:"; sort -u "$3"; exit; fi
shift; inputs=()
while [ $# -gt 0 ]; do
    case "$1" in -o) out=$2; shift 2;; --sparse) shift;; *) inputs+=("$1"); shift;; esac
done
grep -qx BAD "${inputs[@]}" && exit 1
cat "${inputs[@]}" > "$out"
"""


async def test_merge_profiles_keeps_broken_raw_profiles(tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Profiles of one binary are merged into one; a raw profile that can't be indexed or has
    no binary ids is reported and kept, without stopping the others."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "llvm-profdata").write_text(FAKE_LLVM_PROFDATA)
    (bin_dir / "llvm-profdata").chmod(0o755)
    monkeypatch.setenv("PATH", f"{bin_dir}:{os.environ['PATH']}")
    raw = tmp_path / "raw"
    raw.mkdir()
    contents = {"a1": "aaa\n", "a2": "aaa\n", "b": "bbb\n", "empty": "", "bad": "BAD\n"}
    profiles = [raw / f"{name}.profraw" for name in contents]
    for path, content in zip(profiles, contents.values()):
        path.write_text(content)

    result = await coverage_utils.merge_profiles(profiles = [*profiles, profiles[0]], path_for_merged = raw,
                                                 clear_on_success = True, semaphore = asyncio.Semaphore(2))

    assert sorted(p.name for p in result.generated_profiles) == ["aaa.profdata", "bbb.profdata"]
    assert (raw / "aaa.profdata").read_text() == "aaa\naaa\n"  # a1 once, though given twice
    assert sorted(p.name for p in result.error_undeleted_files) == ["bad.profraw", "empty.profraw"]
    assert len(result.errors) == 2
    assert sorted(p.name for p in raw.iterdir()) == ["aaa.profdata", "bad.profraw", "bbb.profdata", "empty.profraw"]


RECORD = (
    "SF:utils/uuid.cc\n"
    "FN:3,f\n"
    "FNDA:2,f\n"
    "DA:3,2\n"
    "DA:5,0\n"
    "BRDA:5,0,0,2\n"
    "BRDA:5,0,1,-\n"
)


def test_parse_matches_add_line() -> None:
    """LcovRecord.parse is a fast path of add_line and must parse the same record."""
    expected = LcovRecord()
    for line in (RECORD + "end_of_record").splitlines():
        expected.add_line(line)
    assert vars(LcovRecord.parse(RECORD)) == vars(expected)


def test_load_union_matches_union(tmp_path: pathlib.Path) -> None:
    """load_union parses a repeated record once and scales its hits, which must equal
    the union of the loaded files: hits add up, an unknown branch (-) stays unknown.
    Only a whole end_of_record line ends a record, also without a final newline."""
    paths = [tmp_path / f"{i}.info" for i in range(3)]
    for path in paths:
        path.write_text(f"TN:\n{RECORD}end_of_record\nSF:test/end_of_record.cc\nDA:1,1\nend_of_record\n{trace(67)}".rstrip("\n"))
    expected = LcovFile(paths[0]).union(LcovFile(paths[1])).union(LcovFile(paths[2]))
    assert LcovFile().load_union(paths) == expected
    [record] = [r for r in expected.records.values() if r.source_file.name == "uuid.cc"]
    assert record.function_hits == {(3, "f"): 6}
    assert record.branch_hits == {(5, 0, 0): 6, (5, 0, 1): None}


def test_negative_counts_are_no_hits(tmp_path: pathlib.Path) -> None:
    """llvm-cov writes a counter expression that came out negative (racing increments
    lost) as 2^64-n. It must not count as a hit, nor cancel other traces' hits."""
    minus_one = 2**64 - 1
    (tmp_path / "trace.info").write_text(
        "SF:utils/uuid.cc\n"
        "FN:3,f\n"
        f"FNDA:{minus_one},f\n"
        f"DA:3,{minus_one}\n"
        "DA:5,7\n"
        f"DA:7,{2**40}\n"
        f"DA:9,{2**64 - 3}\n"
        f"BRDA:5,0,0,{minus_one}\n"
        "end_of_record\n"
    )
    for loaded in (LcovFile(tmp_path / "trace.info"), LcovFile().load_union([tmp_path / "trace.info"])):
        record = next(iter(loaded.records.values()))
        assert record.function_hits == {(3, "f"): 0}
        assert record.line_hits == {3: 0, 5: 7, 7: 2**40, 9: 0}
        assert record.branch_hits == {(5, 0, 0): 0}

    LcovFile(tmp_path / "trace.info").write_cobertura(tmp_path / "coverage.xml")
    hits = [line.get("hits") for line in ET.parse(tmp_path / "coverage.xml").getroot().iter("line")]
    assert hits == ["0", "7", str(2**31 - 1), "0"]
