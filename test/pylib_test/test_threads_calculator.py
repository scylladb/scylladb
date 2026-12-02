#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""test.py's default job count."""
import importlib.util
import pathlib
import sys

import pytest

_spec = importlib.util.spec_from_file_location("test_py", pathlib.Path(__file__).parents[2] / "test.py")
_test_py = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = _test_py  # dataclasses look the module up
_spec.loader.exec_module(_test_py)
ThreadsCalculator = _test_py.ThreadsCalculator
GB = 1e9


@pytest.mark.parametrize("logical, physical, mem, is_debug, is_sanitize, expected", [
    (32, 16, 125 * GB, True, False, 19),    # 32-thread spider, debug: 1.2 jobs per core
    (32, 16, 125 * GB, False, False, 32),   # same, dev/release: one job per CPU
    (24, 24, 160 * GB, True, False, 24),    # no SMT: capped at the logical CPU count
    (16, 8, 30 * GB, True, False, 7),       # memory binds: (30 - 5) // 3.5
    (16, 8, 30 * GB, False, True, 5),       # sanitize needs 1.4x the memory: 25 // 4.2
    (16, 8, 4 * GB, False, False, 1),       # never below one job
])
def test_compute_jobs(logical, physical, mem, is_debug, is_sanitize, expected):
    assert ThreadsCalculator.compute_jobs(logical, physical, mem, is_debug, is_sanitize) == expected


def test_threads_multiplier_scales_the_result():
    assert ThreadsCalculator.compute_jobs(32, 16, 125 * GB, False, False, threads_multiplier=0.5) == 16


def test_sanitize_is_not_debug():
    calc = ThreadsCalculator(["sanitize"])
    assert (calc.is_debug, calc.is_sanitize) == (False, True)
    assert ThreadsCalculator(["dev", "debug"]).is_debug


def test_physical_cores_of_this_host():
    cpus = _test_py.os.sched_getaffinity(0)
    assert 1 <= ThreadsCalculator.count_physical_cores(cpus) <= len(cpus)
