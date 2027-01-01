#
# Copyright (C) 2025-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

# This file must only import the Python standard library: test.py and the
# test/*/run scripts import test.pylib.uv_venv - and therefore this file -
# before they re-run themselves in the venv that has the test dependencies.

import hashlib
import socket
import time
import os
from pathlib import Path

__all__ = ["ALL_MODES", "BUILD_DIR", "DEBUG_AND_SANITIZE_MODES", "DEBUG_MODES", "HOST_ID", "SANITIZE_MODE", "TEST_DIR", "TEST_RUNNER",
           "TOP_SRC_DIR", "asan_options", "llvm_profile_env", "path_to", "ubsan_options", "use_traditional_build"]


TEST_RUNNER = os.environ.get("SCYLLA_TEST_RUNNER", "pytest")

TOP_SRC_DIR = Path(__file__).parent.parent  # ScyllaDB's source code root directory
TEST_DIR = TOP_SRC_DIR / "test"
BUILD_DIR = TOP_SRC_DIR / "build"

ALL_MODES = {
    "debug": "Debug",
    'release': "RelWithDebInfo",
    "dev": "Dev",
    "sanitize": "Sanitize",
    "coverage": "Coverage",
}

# Unoptimized builds: tests need much longer timeouts and smaller workloads there.
DEBUG_MODES = {"debug", "coverage"}
# Sanitize is built with -O2, so it runs almost as fast as dev and is not a debug
# mode: it gets dev-sized workloads and runs the tests that the debug modes skip.
# It still carries the sanitizers' overhead and the DEBUG define, so use
# DEBUG_AND_SANITIZE_MODES for things that depend on those:
# - Deadlines: how long to wait for a node to start or stop, for a log line, for
#   a test executable to finish. The wait ends as soon as the awaited thing
#   happens, so a passing test never spends the deadline and the debug value
#   costs sanitize nothing. Only a failing test pays for it, by being reported
#   later. A deadline that is too short costs a spurious failure, and the
#   sanitizers' overhead is uneven, so sanitize keeps the debug value rather
#   than a tuned one.
# - Things the binary decides with #ifdef DEBUG, such as default timeouts.
# Do not use it for a time that a test waits out in full, or for a workload
# size: those make every run slower, and sanitize gets the dev value there.
SANITIZE_MODE = "sanitize"
DEBUG_AND_SANITIZE_MODES = DEBUG_MODES | {SANITIZE_MODE}
MODES_TIMEOUT_FACTOR = {"release": 1, "sanitize": 2.5, "debug": 3, "dev": 2, "coverage": 3}

HOST_ID = os.environ.get("SCYLLA_TEST_HOST_ID")
if HOST_ID is None:
    HOST_ID = hashlib.sha3_224((socket.gethostname() + str(time.time())).encode("utf-8")).hexdigest()[:5]
    os.environ["SCYLLA_TEST_HOST_ID"] = HOST_ID


def ubsan_options(inherit: bool = False) -> str:
    """UBSAN_OPTIONS for running a sanitizer-enabled Scylla or Scylla-based tool.

    With inherit=True, a UBSAN_OPTIONS already present in the environment is
    appended; sanitizer options are last-wins, so it overrides what is set here.
    """

    opts = [
        "halt_on_error=1",
        "abort_on_error=1",
        f"suppressions={TOP_SRC_DIR / 'ubsan-suppressions.supp'}",
    ]
    if inherit:
        opts.append(os.getenv("UBSAN_OPTIONS"))
    return ":".join(filter(None, opts))


def asan_options(inherit: bool = False) -> str:
    """ASAN_OPTIONS for running a sanitizer-enabled Scylla or Scylla-based tool.

    See ubsan_options() for inherit.

    abort_on_error + disable_coredump make a sanitizer failure dump a core, which
    is the only way to inspect corrupted allocator state after the fact.
    detect_stack_use_after_return makes ASAN relocate frames onto its own "fake
    stack" so that a frame touched after it returns is caught; keep in mind that
    it also means the address of a local no longer identifies the stack the code
    is running on (see cql3/util.cc).
    """

    opts = [
        "disable_coredump=0",
        "abort_on_error=1",
        "detect_stack_use_after_return=1",
        # 16 MB instead of ASAN's 256 MB default: still catches a recent use after
        # free, at a fraction of the memory when many debug nodes run at once.
        "quarantine_size_mb=16",
        # 10 frames instead of ASAN's default 30 for the stack recorded at every
        # allocation and free: cheaper to unwind and store, at the cost of
        # shorter "allocated by" / "freed by" stacks in reports.
        "malloc_context_size=10",
    ]
    if inherit:
        opts.append(os.getenv("ASAN_OPTIONS"))
    return ":".join(filter(None, opts))


def use_traditional_build() -> bool:
    """Is this a configure.py build tree, rather than a cmake one?

    cmake places build.ninja in build/, traditional is in ./.  We choose to
    test for traditional, not cmake, because IDEs may invoke cmake to learn
    the configuration and generate false positives.
    """

    return TOP_SRC_DIR.joinpath("build.ninja").exists()


def llvm_profile_env() -> dict[str, str]:
    """Where an instrumented Scylla or Scylla-based tool should write its coverage profile.

    For processes started with an explicit environment, which would otherwise
    drop the routing test.py puts in ours and dump default.profraw into the
    working directory.
    """

    value = os.environ.get("LLVM_PROFILE_FILE")
    return {"LLVM_PROFILE_FILE": value} if value is not None else {}


def path_to(mode: str, *components: str) -> str:
    """Resolve path to built executable."""

    if not use_traditional_build():
        *dir_components, basename = components
        return str(BUILD_DIR.joinpath(*dir_components, ALL_MODES[mode], basename))
    return str(BUILD_DIR.joinpath(mode, *components))
