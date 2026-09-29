#!/usr/bin/env python3
# -*- coding: utf-8 -*-
#
# Copyright (C) 2015-present ScyllaDB
#
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

from __future__ import annotations

import os
import pathlib
import subprocess
import sys


def _ensure_running_under_uv() -> None:
    """Re-exec test.py under `uv run --locked`, so the whole process (not
    just some packages spliced onto sys.path) runs inside a venv synced
    from test/pyproject.toml / test/uv.lock, instead of test.py depending
    on whatever happens to be frozen into the toolchain image.

    `--locked` makes `uv run` fail loudly instead of silently re-resolving
    if test/pyproject.toml and test/uv.lock have drifted apart. `uv run`
    also re-syncs the venv in place before running if the lockfile changed
    since the last run, so bumping a pin there takes effect immediately,
    with no toolchain image rebuild required.

    The venv lives under build/test-dependencies, keyed by the ABI of the
    interpreter `uv` will actually run it with (per test/pyproject.toml's
    requires-python, not necessarily the interpreter currently running this
    function), so `rm -rf build` wipes it along with everything else, and
    different checkouts (potentially on different Python versions) never
    share (or clobber) each other's packages.

    Set DISABLE_VENV=1 to skip all of this and run test.py directly under
    whatever Python/environment invoked it -- e.g. to use a specific
    interpreter, a manually-managed venv, or a debugger, or when `uv` isn't
    available. Dependencies are then whatever's already importable; nothing
    installs or syncs them. The re-exec sets DISABLE_VENV=1 itself, so the
    same variable doubles as the guard that makes this run exactly once per
    process tree rather than looping.
    """
    if os.environ.get("DISABLE_VENV"):
        return

    top_src_dir = pathlib.Path(__file__).resolve().parent
    # The rest of test.py (and the test harness under test/) assumes it runs
    # from the repo root -- e.g. path_to() in test/__init__.py builds
    # "build/{mode}/..." relative to the cwd. Every current caller (ninja,
    # dbuild) already invokes "./test.py" from the root, but chdir here too
    # so a run started from elsewhere (or via a symlink) behaves the same
    # way instead of failing later on a missing relative path.
    os.chdir(top_src_dir)
    os.environ["UV_PROJECT"] = str(top_src_dir / "test")
    # Ask uv which interpreter it will use to satisfy test/pyproject.toml's
    # requires-python, rather than assuming it matches the one running this
    # function -- they can differ, e.g. the system's default "python3" is
    # older than what the project requires and uv fetches/uses a newer one.
    resolved_python = subprocess.check_output(["uv", "python", "find"], text=True).strip()
    soabi = subprocess.check_output(
        [resolved_python, "-c", "import sysconfig; print(sysconfig.get_config_var('SOABI'))"],
        text=True).strip()
    venv_dir = top_src_dir / "build" / "test-dependencies" / soabi

    os.environ["DISABLE_VENV"] = "1"
    os.environ["UV_PROJECT_ENVIRONMENT"] = str(venv_dir)
    # Given a .py path, `uv run` runs it with the synced venv's own interpreter
    # (__file__ is already absolute), so no explicit "python3" is needed.
    os.execvp("uv", ["uv", "run", "--locked", "--quiet", __file__, *sys.argv[1:]])


if __name__ == "__main__":
    _ensure_running_under_uv()

import argparse
import asyncio
import dataclasses
import math
import shlex
import textwrap
from bisect import insort
from random import randint

import pytest

import colorama
import itertools
import logging
import multiprocessing
import os
import resource
import time

import humanfriendly
import treelib

from scripts import coverage
from test import ALL_MODES, BUILD_DIR, HOST_ID, TOP_SRC_DIR, path_to, use_traditional_build, DEBUG_MODES, SANITIZE_MODE
from test.pylib import coverage_utils, lcov_utils
from test.pylib.runner import drop_disabled_tests
from test.pylib.util import LogPrefixAdapter, get_configured_modes, palette

launch_time = time.monotonic()

class ThreadsCalculator:
    """
    The ThreadsCalculator class calculates the number of jobs that can be run concurrently based on system
    memory and CPU constraints. It allows resource reservation and configurable parameters for
    flexible job scheduling in various modes, such as `debug`.
    """

    def __init__(self,
                 modes: list[str],
                 threads_multiplier: float = 1.0,
                 min_system_memory_reserve: float = 5e9,
                 max_system_memory_reserve: float = 8e9,
                 system_memory_reserve_fraction = 16,
                 max_test_memory: float = 5e9,
                 test_memory_fraction: float = 8.0,
                 debug_cpus_per_test_job=1.7,
                 sanitize_test_memory_multiplier: float = 1.4,
                 sanitize_cpus_per_test_job: float = 1.0,
                 non_debug_cpus_per_test_job: float =1.0,
                 non_debug_max_test_memory: float = 4e9
                 ):
        sys_mem = int(os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES"))
        system_memory_reserve = int(min(
            max(sys_mem / system_memory_reserve_fraction, min_system_memory_reserve),
            max_system_memory_reserve,
        ))
        available_mem = max(0, sys_mem - system_memory_reserve)
        is_debug = set(DEBUG_MODES) & set(modes)
        test_mem = min(
            sys_mem / test_memory_fraction,
            max_test_memory if is_debug else non_debug_max_test_memory,
        )
        # Sanitize is optimized, so a test needs no more CPU than in dev, only
        # some extra memory for the sanitizers. When it is run together with a
        # debug mode, the more demanding debug settings win.
        is_sanitize = SANITIZE_MODE in modes
        if is_debug:
            self.cpus_per_test_job = debug_cpus_per_test_job
        elif is_sanitize:
            test_mem *= sanitize_test_memory_multiplier
            self.cpus_per_test_job = sanitize_cpus_per_test_job
        else:
            self.cpus_per_test_job = non_debug_cpus_per_test_job
        self.default_num_jobs_mem = max(1, int(available_mem // test_mem))
        self.threadt_multiplier = threads_multiplier

    def get_number_of_threads(self, nr_cpus: int) -> int:
        default_num_jobs_cpu = max(1, math.ceil(nr_cpus / self.cpus_per_test_job))
        return int(min(self.default_num_jobs_mem, default_num_jobs_cpu) * self.threadt_multiplier)



def parse_cmd_line() -> argparse.Namespace:
    """ Print usage and process command line options. """
    parser = argparse.ArgumentParser(description='Scylla test runner', formatter_class=argparse.RawTextHelpFormatter)

    name_help = textwrap.dedent("""\
        Can be empty. List of test names or path to test files, to look for.
        
        provide the path to the test file for execution or path to the directory
        to narrow you can use function name 'test/boost/aggregate_fcts_test.cc::test_aggregate_avg'
        """)

    parser.add_argument(
        "name",
        nargs="*",
        action="store",
        help=name_help,
    )
    parser.add_argument("--tmpdir", action="store", default=str(TOP_SRC_DIR / "testlog"),
                        help="Path to temporary test data and log files.  The data is further segregated per build mode.")
    parser.add_argument("--gather-metrics", action=argparse.BooleanOptionalAction, default=True)
    parser.add_argument("--max-failures", type=int, default=0,
                        help="Maximum number of failures to tolerate before cancelling rest of tests.")
    parser.add_argument('--mode', choices=ALL_MODES, action="append", dest="modes",
                        help="Run only tests for given build mode(s)")
    parser.add_argument('--repeat', action="store", default="1", type=int,
                        help="number of times to repeat test execution")
    parser.add_argument('--timeout', action="store", default="3600", type=int,
                        help="timeout value for single test execution")
    parser.add_argument('--session-timeout', action="store", default="24000", type=int,
                        help="timeout value for test.py/pytest session execution")
    parser.add_argument('--verbose', '-v', action='store_true', default=False,
                        help='Verbose reporting')
    parser.add_argument('--quiet', '-q', action='store_true', default=False,
                        help='Quiet reporting')
    parser.add_argument('--dynamic-scheduler', action=argparse.BooleanOptionalAction, default=False,
                        help="Start a test only when its CPU and memory fit the machine. Test costs come "
                             "from <tmpdir>/profile.json, learned from earlier runs; without a profile the "
                             "scheduler starts from built-in estimates and learns during the run. The pool "
                             "starts at --jobs workers, by default one per CPU, and grows and shrinks with "
                             "the load. --no-dynamic-scheduler restores the fixed-size worksteal scheduling.")
    threads = parser.add_mutually_exclusive_group(required=False)
    threads.add_argument('--jobs', '-j', action="store", type=int,
                        help="Number of jobs to use for running the tests")
    threads.add_argument('--threads-multiplier', type=float, default=1.0,
                         dest="threads_multiplier", action="store",
                         help="Multiplier for the number of threads to use for running the tests. Default is) 1.0, "
                              "which means no change. Use a value less than 1.0 to reduce the number of threads, or a"
                              "value greater than 1.0 to increase the number of threads. "
                              "Ignored with --dynamic-scheduler.")
    parser.add_argument('--save-log-on-success', "-s", default=False,
                        dest="save_log_on_success", action="store_true",
                        help="Save test log output on success and skip cleanup before the run.")
    parser.add_argument('--list', dest="list_tests", action="store_true", default=False,
                        help="Print list of tests instead of executing them")
    parser.add_argument('--skip',
                        dest="skip_patterns", action="append",
                        help="Skip tests which match the provided pattern")
    parser.add_argument('--no-parallel-cases', dest="parallel_cases", action="store_false", default=True,
                        help="Do not run individual test cases in parallel")
    parser.add_argument('--cpus', action="store",
                        help="Run the tests on those CPUs only (in taskset"
                        " acceptable format). Consider using --jobs too")
    parser.add_argument('--log-level', action="store",
                        help="Log level for Python logging module. The log "
                        "is in {tmpdir}/test.py.log. Default: INFO",
                        default="INFO",
                        choices=["CRITICAL", "ERROR", "WARNING", "INFO",
                                 "DEBUG"],
                        dest="log_level")
    parser.add_argument('-k', metavar="EXPRESSION", action="store",
                        help="Only run tests which match the given substring expression. An expression is a Python evaluable expression where all names are "
                        "substring-matched against test names and their parent classes. Example: -k 'test_method or test_other' matches all test functions and "
                        "classes whose name contains 'test_method' or 'test_other', while -k 'not test_method' matches those that don't contain 'test_method' "
                        "in their names. -k 'not test_method and not test_other' will eliminate the matches. Additionally keywords are matched to classes and "
                        "functions containing extra names in their 'extra_keyword_matches' set, as well as functions which have names assigned directly to "
                        "them. The matching is case-insensitive.")
    parser.add_argument('--markers', action='store', metavar='MARKEXPR',
                        help="Only run tests that match the given mark expression. The syntax is the same "
                             "as in pytest, for example: --markers 'mark1 and not mark2'. The parameter "
                             "is only supported by python tests for now, other tests ignore it. "
                             "By default, the marker filter is not applied and all tests will be run without exception."
                             "To exclude e.g. slow tests you can write --markers 'not slow'.")
    parser.add_argument('--coverage', action = 'store_true', default = False,
                        help="When running code instrumented with coverage support"
                             "Will route the profiles to `tmpdir`/mode/coverage/`suite` and post process them in order to generate "
                             "lcov file per suite, lcov file per mode, and an lcov file for the entire run, "
                             "The lcov files can eventually be used for generating coverage reports")
    parser.add_argument("--coverage-mode",action = 'append', type = str, dest = "coverage_modes",
                        help = "Collect and process coverage only for the modes specified. implies: --coverage, default: All built modes")
    parser.add_argument("--coverage-report", action = 'store_true',
                        help = "Also generate an html coverage report (scripts/coverage.py) for every mode coverage "
                               "is collected for. Implies: --coverage")
    parser.add_argument("--coverage-keep-raw",action = 'store_true',
                        help = "Do not delete llvm raw profiles when processing coverage reports.")
    parser.add_argument("--coverage-keep-indexed",action = 'store_true',
                        help = "Do not delete llvm indexed profiles when processing coverage reports.")
    parser.add_argument("--coverage-keep-lcovs",action = 'store_true',
                        help = "Do not delete intermediate lcov traces when processing coverage reports.")
    parser.add_argument("--artifacts_dir_url", action='store', type=str, default=None, dest="artifacts_dir_url",
                        help="Provide the URL to artifacts directory to generate the link to failed tests directory "
                             "with logs")
    parser.add_argument('--manual-execution', action='store_true', default=False,
                        help='Let me manually run the test executable at the moment this script would run it')
    parser.add_argument('--byte-limit', action="store", default=randint(0, 2000), type=int,
                        help="Specific byte limit for failure injection (random by default)")
    parser.add_argument('--skip-internet-dependent-tests', action="store_true",
                        help="Skip tests which depend on artifacts from the internet.")
    parser.add_argument('--keep-duplicates', action='store_true', default=False,
                        help="Do not deduplicate test arguments.")
    parser.add_argument("--pytest-arg", action='store', type=str,
                        default=None, dest="pytest_arg",
                        help="Additional command line arguments to pass to pytest, for example ./test.py --pytest-arg=\"-v -x\"")
    parser.add_argument('--exe-path', default=False,
                     dest="exe_path", action="store",
                     help="Path to the executable to run. Not working with `mode`")
    parser.add_argument('--exe-url', default=False,
                     dest="exe_url", action="store",
                     help="URL of a relocatable server or unified package to download and run, "
                          "or a shortcut: `latest` / `master:latest` / `branch-2026.3:latest` for a branch's "
                          "latest build, `release:2026.1` / `release:2026.1.9` for a release. Not working with `mode`")
    scylla_additional_options = parser.add_argument_group('Additional options for Scylla tests')
    scylla_additional_options.add_argument('--extra-scylla-cmdline-options', action="store", default="", type=str,
                                           help="Passing extra scylla cmdline options for all tests. Options should be space separated:"
                                                "'--logger-log-level raft=trace --default-log-level error'")

    boost_group = parser.add_argument_group('boost suite options')
    boost_group.add_argument('--random-seed', action="store",
                             help="Random number generator seed to be used by boost tests")

    args = parser.parse_args()

    if args.skip_patterns and args.k:
        parser.error(palette.fail('arguments --skip and -k are mutually exclusive, please use only one of them'))

    if args.exe_path or args.exe_url:
        if args.modes:
            parser.error(palette.fail('arguments --exe-path/--exe-url and --mode are mutually exclusive, please use only one of them'))
        # The executable under test is given explicitly, so no configured
        # build is required; the pytest runner derives the "custom_exe" mode
        # from the executable options.
        args.modes = []
    elif not args.modes:
        try:
            args.modes = get_configured_modes()
        except Exception:
            print(palette.fail("Failed to read output of `ninja mode_list`: please run ./configure.py first"))
            raise

    if not args.jobs:
        if not args.cpus:
            nr_cpus = multiprocessing.cpu_count()
        else:
            nr_cpus = int(subprocess.check_output(
                ['taskset', '-c', args.cpus, 'python3', '-c',
                 'import os; print(len(os.sched_getaffinity(0)))']))
        if args.dynamic_scheduler:
            # One worker per CPU to start with; the dynamic scheduler adds workers while every
            # one of them is busy and the machine has CPU and memory to spare, up to three per
            # CPU, and drains idle ones.  It sizes the pool itself, so --threads-multiplier
            # does not apply.
            args.jobs = nr_cpus
        else:
            args.jobs = ThreadsCalculator(args.modes, args.threads_multiplier).get_number_of_threads(nr_cpus)

    if args.coverage_report:
        args.coverage = True
    if not args.coverage_modes and args.coverage:
        args.coverage_modes = list(args.modes)
        if not args.coverage_modes:
            args.coverage = False
    elif args.coverage_modes:
        missing_coverage_modes = set(args.coverage_modes).difference(set(args.modes))
        if len(missing_coverage_modes) > 0:
            raise RuntimeError(f"The following modes weren't built or ran (using the '--mode' option): {missing_coverage_modes}")
        args.coverage = True

    args.tmpdir = os.path.abspath(args.tmpdir)

    return args


# TODO: Remove _CollectionArgument and _deduplicate_test_args once we update
# to pytest 9.x, which fixes argument deduplication:
# https://github.com/pytest-dev/pytest/issues/12083
@dataclasses.dataclass(frozen=True, order=True)
class _CollectionArgument:
    """Resolved collection argument for deduplication.

    A version-independent subset of pytest's CollectionArgument that
    includes the fields needed for normalization (parametrization and
    original_index were added in pytest 9.0).

    ``a in b`` means ``b`` subsumes (contains) ``a``.  Adapted from
    pytest 9.0.3 ``_pytest.main.is_collection_argument_subsumed_by``.
    """
    path: pathlib.Path
    parts: tuple[str, ...]
    parametrization: str
    original_index: int

    def __contains__(self, other: _CollectionArgument) -> bool:
        if self.path != other.path:
            return not self.parts and other.path.is_relative_to(self.path)
        if len(self.parts) > len(other.parts) or other.parts[:len(self.parts)] != self.parts:
            return False
        return not self.parametrization or self.parametrization == other.parametrization


def _deduplicate_test_args(args: list[str]) -> list[str]:
    """Remove duplicate and subsumed test arguments.

    Resolves and normalizes CLI test arguments, then applies the normalization
    algorithm from pytest 9.0.3 to remove exact duplicates and arguments whose
    paths are contained within another argument's path.
    For example, ``["test/cql", "test/cql/lua_test.cql"]`` becomes ``["test/cql"]``.
    """
    if not args:
        return args
    invocation_path = pathlib.Path.cwd()
    resolved_sorted: list[_CollectionArgument] = []
    unresolved_indices: set[int] = set()
    for i, arg in enumerate(args):
        # Adapted from pytest 9.0.3 _pytest.main.resolve_collection_argument.
        base, squacket, rest = arg.partition("[")
        strpath, *parts = base.split("::")
        fspath = pathlib.Path(os.path.abspath(invocation_path / strpath))
        if not fspath.exists():
            # Keep unresolved args — let pytest report the error.
            unresolved_indices.add(i)
            continue
        insort(resolved_sorted, _CollectionArgument(
            path=fspath,
            parts=tuple(parts),
            parametrization=squacket + rest,
            original_index=i,
        ))

    # Normalize: remove duplicates and subsumed arguments using an O(n log n)
    # sort-based algorithm adapted from pytest 9.0.3.
    normalized = resolved_sorted[:1]
    for ca in resolved_sorted[1:]:
        if ca not in normalized[-1]:
            normalized.append(ca)

    kept_indices = {ca.original_index for ca in normalized} | unresolved_indices
    return [arg for i, arg in enumerate(args) if i in kept_indices]


def run_pytest(options: argparse.Namespace) -> int:
    # When tests are executed in parallel on different hosts, we need to distinguish results from them.
    # So HOST_ID needed to not overwrite results from different hosts during Jenkins will copy to one directory.

    temp_dir = pathlib.Path(options.tmpdir).absolute()

    report_dir =  temp_dir / 'report'
    junit_output_file = report_dir / f'pytest_cpp_{HOST_ID}.xml'
    files_to_run = options.name if options.keep_duplicates else _deduplicate_test_args(options.name)
    # runner.py treats a custom executable as the "custom_exe" mode.
    files_to_run = drop_disabled_tests(files_to_run, options.modes or ["custom_exe"])
    if options.name and not files_to_run:
        return pytest.ExitCode.NO_TESTS_COLLECTED
    files_to_run = files_to_run or [str(TOP_SRC_DIR / 'test/')]
    args = [
        '--color=yes',
        f'--repeat={options.repeat}',
        *[f'--mode={mode}' for mode in options.modes],
    ]
    if options.list_tests:
        args.extend(['--collect-only', '--quiet', '--no-header'])
    else:
        args.extend([
            f'--junit-xml={junit_output_file}',
            "-rf",
            f'-n{options.jobs}',
            f'--tmpdir={temp_dir}',
            f'--maxfail={options.max_failures}',
            f'--alluredir={report_dir / f"allure_{HOST_ID}"}',
            f'--dist=worksteal',
        ])
    if options.verbose:
        args.append('-v')
    if options.keep_duplicates:
        args.append('--keep-duplicates')
    if options.quiet:
        args.append('--quiet')
        args.extend(['-p','no:sugar'])
    if options.pytest_arg:
        # If pytest_arg is provided, it should be a string with arguments to pass to pytest
        args.extend(shlex.split(options.pytest_arg))
    if options.random_seed:
        args.append(f'--random-seed={options.random_seed}')
    if options.gather_metrics:
        args.append('--gather-metrics')
    if options.dynamic_scheduler:
        args.append('--dynamic-scheduler')
    else:
        args.append('--no-dynamic-scheduler')
    if options.coverage:
        args.append('--coverage')
        args.extend(f'--coverage-mode={mode}' for mode in options.coverage_modes)
    if options.artifacts_dir_url:
        args.append(f'--artifacts_dir_url={options.artifacts_dir_url}')
    if options.timeout:
        args.append(f'--timeout={options.timeout}')
    if options.session_timeout:
        args.append(f'--session-timeout={options.session_timeout}')
    if options.skip_patterns:
        args.append(f'-k={" and ".join([f"not {pattern}" for pattern in options.skip_patterns])}')
    if options.k:
        args.append(f'-k={options.k}')
    if options.extra_scylla_cmdline_options:
        args.append(f'--extra-scylla-cmdline-options={options.extra_scylla_cmdline_options}')
    if options.exe_path:
        args.append(f'--exe-path={options.exe_path}')
    if options.exe_url:
        args.append(f'--exe-url={options.exe_url}')
    if not options.save_log_on_success:
        args.append('--allure-no-capture')
    else:
        args.append('--save-log-on-success')
    if options.markers:
        args.append(f'-m={options.markers}')
    if options.log_level:
        args.append(f'--log-level={options.log_level}')
    args.extend(files_to_run)
    exit_code = pytest.main(args=args)

    rusage = resource.getrusage(resource.RUSAGE_CHILDREN)
    cpu_used = rusage.ru_stime + rusage.ru_utime
    cpu_available = (time.monotonic() - launch_time) * multiprocessing.cpu_count()
    print(f"CPU utilization: {cpu_used / cpu_available * 100:.1f}%")

    return exit_code


async def main() -> int:

    options = parse_cmd_line()

    if options.list_tests:
        return run_pytest(options)

    try:
        logging.info('running all tests')
        # Run pytest in the default thread pool executor so the event loop stays
        # responsive (e.g. signal handlers continue to work while pytest runs).
        loop = asyncio.get_running_loop()
        exit_code = await loop.run_in_executor(None, run_pytest, options)
        logging.info('after running all tests')
    except asyncio.CancelledError:
        print('\ntests cancelled by signal')
        return 1
    except Exception as e:
        print(palette.fail(e))
        raise
    if exit_code == 5:
        print(palette.fail("No tests were collected. Please check the test names and modes you provided, as well as"
                           "the test markers if you used the '--markers' option."
                           "Alternatively you can check with --list option if there any errors."))
    if options.coverage_report:
        for mode in options.coverage_modes:
            def suite_build_dir(suite: str) -> str:
                # path_to() takes the path of a file: the cmake build puts the mode
                # directory between the suite's directory and the file name.
                return os.path.dirname(path_to(mode, "test", suite, "combined_tests"))
            coverage.generate_coverage_report(
                str(coverage_utils.coverage_dir(pathlib.Path(options.tmpdir) / mode)),
                path_to(mode, "test"),
                suite_build_dir = suite_build_dir,
            )

    if options.coverage:
        await process_coverage(options)

    # Note: failure codes must be in the ranges 0-124, 126-127,
    #       to cooperate with git bisect's expectations
    return exit_code


async def process_coverage(options):
    total_processing_time = time.time()
    logger = LogPrefixAdapter(logging.getLogger("coverage"), {'prefix' : 'coverage'})
    modes_for_coverage = options.coverage_modes
    # use about 75% of the machine's processing power.
    concurrency = max(int(multiprocessing.cpu_count() * 0.75), 1)
    logger.info(f"Processing coverage information for modes: {modes_for_coverage}, using {concurrency} cpus")
    semaphore = asyncio.Semaphore(concurrency)
    paths_for_id_search = [path_to(mode, p) for mode, p in itertools.product(modes_for_coverage, ["scylla", "seastar"])]
    for mode in modes_for_coverage:
        if use_traditional_build():
            paths_for_id_search.append(path_to(mode, "test"))
        else: # cmake puts the mode directory below each suite's directory
            paths_for_id_search.extend(BUILD_DIR.glob(f"test/*/{ALL_MODES[mode]}"))
    logger.info("Getting binary ids for coverage conversion...")
    files_to_ids_map = await coverage_utils.get_binary_ids_map(paths = paths_for_id_search,
                                                               filter = coverage_utils.PROFILED_ELF_TYPES,
                                                               semaphore = semaphore,
                                                               logger = logger)
    logger.debug(f"Binary ids map is: {files_to_ids_map}")
    logger.info("Done getting binary ids for coverage conversion")
    sources_to_exclude = [line for line in open("coverage_excludes.txt", 'r').read().split('\n') if line and not line.startswith('#')]

    # The retired TestSuite registry used to hand out the suites that ran; the
    # pytest runner instead writes per-suite raw profiles to
    # `<tmpdir>/<mode>/coverage/<suite>/*.profraw`, so discover them from disk.
    ran_suites = []
    for mode in modes_for_coverage:
        coverage_root = coverage_utils.coverage_dir(pathlib.Path(options.tmpdir) / mode)
        if not coverage_root.is_dir():
            continue
        for suite_dir in sorted(p for p in coverage_root.iterdir() if p.is_dir()):
            ran_suites.append((suite_dir.name, mode, suite_dir))

    def pathsize(path : pathlib.Path):
        if path.is_file():
            return os.path.getsize(path)
        elif path.is_dir():
            return sum([os.path.getsize(f) for f in path.glob("**/*") if f.is_file()])
        else:
            return 0
    class Stats:
        def __init__(self, name = "", size = 0, time = 0) -> None:
            self.name = name
            self.size = size
            self.time = time
        def __add__(self, other):
            return Stats(self.name,
                         size = self.size + other.size,
                         time = self.time + other.time)
        def __str__(self):
            name = f"{self.name} - " if self.name else ""
            fields = []
            if self.size:
                fields.append(f"size: {humanfriendly.format_size(self.size)}")
            if self.time:
                fields.append(f"time: {humanfriendly.format_timespan(self.time)}")
            fields = ', '.join(fields)
            return f"{name}{fields}"
        @property
        def asstring(self):
            return str(self)

    # a nested map of: mode -> suite -> unified_coverage_file
    suits_trace_files = {}
    stats = treelib.Tree()

    RAW_PROFILE_STATS = "raw profiles"
    INDEXED_PROFILE_STATS = "indexed profiles"
    LCOV_CONVERSION_STATS = "lcov conversion"
    LCOV_SUITES_MEREGE_STATS = "lcov per suite merge"
    LCOV_MODES_MERGE_STATS = "lcov merge for mode"
    LCOV_MERGE_ALL_STATS = "lcov merge all stats"
    ROOT_NODE = stats.create_node(tag = time.time(),
                                  identifier = "root",
                                  data = Stats("Coverage Processing Stats", 0, 0))

    for name, mode, coverage_path in ran_suites:
        # 1. Transform every suite raw profiles into indexed profiles
        raw_profiles = list(coverage_path.glob("*.profraw"))
        if len(raw_profiles) == 0:
            logger.warning(f"Couldn't find any raw profiles for suite '{name}' in mode '{mode}' ({coverage_path}):\n\t"
                "1. The binaries are killed instead of terminating which bypasses profile dump.\n\t"
                "2. The suite tempres with the LLVM_PROFILE_FILE which causes the profile to be dumped\n\t"
                "   to somewhere else.")
            continue
        mode_stats = stats.get_node(mode)
        if not mode_stats:
            mode_stats = stats.create_node(tag = time.time(),
                                           identifier = mode,
                                           parent = ROOT_NODE,
                                           data = Stats(f"{mode} mode processing stats", 0, 0))

        raw_stats_node = stats.get_node(mode_stats.identifier + RAW_PROFILE_STATS)
        if not raw_stats_node:
            raw_stats_node = stats.create_node(tag = time.time(),
                                               identifier = mode_stats.identifier + RAW_PROFILE_STATS,
                                               parent = mode_stats,
                                               data = Stats(RAW_PROFILE_STATS, 0, 0))
        stat = stats.create_node(tag = time.time(),
                                 identifier = raw_stats_node.identifier + name,
                                 parent = raw_stats_node,
                                 data = Stats(name, pathsize(coverage_path), 0))
        raw_stats_node.data += stat.data
        mode_stats.data.time += stat.data.time
        mode_stats.data.size = max(mode_stats.data.size, raw_stats_node.data.size)


        logger.info(f"{name}: Converting raw profiles into indexed profiles - {stat.data}.")
        start_time = time.time()
        merge_result = await coverage_utils.merge_profiles(profiles = raw_profiles,
                                            path_for_merged = coverage_path,
                                            clear_on_success = (not options.coverage_keep_raw),
                                            semaphore = semaphore,
                                            logger = logger)
        indexed_stats_node = stats.get_node(mode_stats.identifier +INDEXED_PROFILE_STATS)
        if not indexed_stats_node:
            indexed_stats_node = stats.create_node(tag = time.time(),
                                                   identifier = mode_stats.identifier +INDEXED_PROFILE_STATS,
                                                   parent = mode_stats,
                                                   data = Stats(INDEXED_PROFILE_STATS, 0, 0))
        stat = stats.create_node(tag = time.time(),
                                 identifier = indexed_stats_node.identifier + name,
                                 parent = indexed_stats_node,
                                 data = Stats(name, pathsize(coverage_path), time.time() - start_time))
        indexed_stats_node.data += stat.data
        mode_stats.data.time += stat.data.time
        mode_stats.data.size = max(mode_stats.data.size, indexed_stats_node.data.size)

        logger.info(f"{name}: Done converting raw profiles into indexed profiles - {humanfriendly.format_timespan(stat.data.time)}.")

        # 2. Transform every indexed profile into an lcov trace file,
        #    after this step, the dependency upon the build artifacts
        #    ends and processing of the files can be done using the source
        #    code only.

        logger.info(f"{name}: Converting indexed profiles into lcov trace files.")
        start_time = time.time()
        if len(merge_result.errors) > 0:
            raise RuntimeError(merge_result.errors)
        await coverage_utils.profdata_to_lcov(profiles = merge_result.generated_profiles,
                                              excludes = sources_to_exclude,
                                              known_file_ids = files_to_ids_map,
                                              clear_on_success = (not options.coverage_keep_indexed),
                                              semaphore = semaphore,
                                              logger = logger
                                              )
        lcov_conversion_stats_node = stats.get_node(mode_stats.identifier + LCOV_CONVERSION_STATS)
        if not lcov_conversion_stats_node:
            lcov_conversion_stats_node = stats.create_node(tag = time.time(),
                                                           identifier = mode_stats.identifier + LCOV_CONVERSION_STATS,
                                                           parent = mode_stats,
                                                           data = Stats(LCOV_CONVERSION_STATS, 0, 0))
        stat = stats.create_node(tag = time.time(),
                                 identifier = lcov_conversion_stats_node.identifier + name,
                                 parent = lcov_conversion_stats_node,
                                 data = Stats(name, pathsize(coverage_path), time.time() - start_time))
        lcov_conversion_stats_node.data += stat.data
        mode_stats.data.time += stat.data.time
        mode_stats.data.size = max(mode_stats.data.size, lcov_conversion_stats_node.data.size)

        logger.info(f"{name}: Done converting indexed profiles into lcov trace files - {humanfriendly.format_timespan(stat.data.time)}.")

        # 3. combine all tracefiles
        logger.info(f"{name} in mode {mode}: Combinig lcov trace files.")
        start_time = time.time()
        trace_files = list(coverage_path.glob("**/*.info"))
        target_trace_file = coverage_path / (name + ".info")
        if len(trace_files) == 0: # No coverage data, can skip
            logger.warning(f"{name} in mode  {mode}: No coverage tracefiles found")
            continue
        elif len(trace_files) == 1: # No need to merge, we can just rename the file
            trace_files[0].rename(str(target_trace_file))
        else:
            await coverage_utils.lcov_combine_traces(lcovs = trace_files,
                                                     output_lcov = target_trace_file,
                                                     clear_on_success = (not options.coverage_keep_lcovs),
                                                     files_per_chunk = 10,
                                                     semaphore = semaphore,
                                                     logger = logger)
        lcov_merge_stats_node = stats.get_node(mode_stats.identifier + LCOV_SUITES_MEREGE_STATS)
        if not lcov_merge_stats_node:
            lcov_merge_stats_node = stats.create_node(tag = time.time(),
                                                      identifier = mode_stats.identifier + LCOV_SUITES_MEREGE_STATS,
                                                      parent = mode_stats,
                                                      data = Stats(LCOV_SUITES_MEREGE_STATS, 0, 0))
        stat = stats.create_node(tag = time.time(),
                                 identifier = lcov_merge_stats_node.identifier + name,
                                 parent = lcov_merge_stats_node,
                                 data = Stats(name, pathsize(coverage_path), time.time() - start_time))
        lcov_merge_stats_node.data += stat.data
        mode_stats.data.time += stat.data.time
        mode_stats.data.size = max(mode_stats.data.size, lcov_merge_stats_node.data.size)

        suits_trace_files.setdefault(mode, {})[name] = target_trace_file
        logger.info(f"{name}: Done combinig lcov trace files - {humanfriendly.format_timespan(stat.data.time)}")

    #4. combine the suite lcovs into per mode trace files
    modes_trace_files  = {}
    for mode, suite_traces in suits_trace_files.items():

        target_trace_file = coverage_utils.coverage_dir(pathlib.Path(options.tmpdir) / mode) / f"{mode}_coverage.info"
        start_time = time.time()
        logger.info(f"Consolidating trace files for mode {mode}.")
        await coverage_utils.lcov_combine_traces(lcovs = suite_traces.values(),
                                                 output_lcov = target_trace_file,
                                                 clear_on_success = False,
                                                 files_per_chunk = 10,
                                                 semaphore = semaphore,
                                                 logger = logger)
        mode_stats = stats[mode]
        stat = stats.create_node(tag = time.time(),
                                 identifier = mode_stats.identifier + LCOV_MODES_MERGE_STATS,
                                 parent = mode_stats,
                                 data = Stats(LCOV_MODES_MERGE_STATS, None, time.time() - start_time))
        mode_stats.data.time += stat.data.time
        ROOT_NODE.data.size += mode_stats.data.size
        modes_trace_files[mode] = target_trace_file
        logger.info(f"Done consolidating trace files for mode {mode} - time: {humanfriendly.format_timespan(stat.data.time)}.")
    #5. create one consolidated file with all trace information
    if not modes_trace_files:
        logger.warning("No coverage trace files were produced, skipping the reports.")
        return
    logger.info(f"Consolidating all trace files for this run.")
    start_time = time.time()
    target_trace_file = pathlib.Path(options.tmpdir) / "test_coverage.info"
    await coverage_utils.lcov_combine_traces(lcovs = modes_trace_files.values(),
                                             output_lcov = target_trace_file,
                                             clear_on_success = False,
                                             files_per_chunk = 10,
                                             semaphore = semaphore,
                                             logger = logger)
    stats.create_node(tag = time.time(),
                      identifier = LCOV_MERGE_ALL_STATS,
                      parent = ROOT_NODE,
                      data = Stats(LCOV_MERGE_ALL_STATS, None, time.time() - start_time))
    logger.info(f"Done consolidating all trace files for this run - time: {humanfriendly.format_timespan(time.time() - start_time)}.")

    logger.info(f"Creating textual report.")
    proc = await asyncio.create_subprocess_shell(f"lcov --summary --rc lcov_branch_coverage=1 {options.tmpdir}/test_coverage.info 2>/dev/null > {options.tmpdir}/test_coverage_report.txt")
    await proc.wait()
    with open(pathlib.Path(options.tmpdir) /"test_coverage_report.txt") as f:
        summary = f.readlines()
    proc = await asyncio.create_subprocess_shell(f"lcov --list --rc lcov_branch_coverage=1 {options.tmpdir}/test_coverage.info  2>/dev/null >> {options.tmpdir}/test_coverage_report.txt")
    await proc.wait()
    logger.info(f"Done creating textual report. ({options.tmpdir}/test_coverage_report.txt)")

    cobertura_report = pathlib.Path(options.tmpdir) / "test_coverage.cobertura.xml"
    lcov_utils.LcovFile(target_trace_file).write_cobertura(cobertura_report)
    logger.info(f"Done creating the Cobertura report for SonarQube. ({cobertura_report})")
    total_processing_time = time.time() - total_processing_time
    ROOT_NODE.data.time = total_processing_time

    stats_str ="\n" + stats.show(stdout=False,
                                 data_property="asstring")
    summary = ["\n" + l for l in summary]
    logger.info(stats_str)
    logger.info("".join(summary))


if __name__ == "__main__":
    colorama.init()
    # gh-16583: ignore the inherited client host's ScyllaDB environment,
    # since it may break the tests
    if "SCYLLA_CONF" in os.environ:
        del os.environ["SCYLLA_CONF"]
    if "SCYLLA_HOME" in os.environ:
        del os.environ["SCYLLA_HOME"]

    if sys.version_info < (3, 14):
        print("Python 3.14 or newer is required to run this program")
        sys.exit(-1)
    sys.exit(asyncio.run(main()))
