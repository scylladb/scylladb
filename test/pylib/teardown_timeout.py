#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Keep the per-test timeout running through the teardown of a failed test.

pytest-timeout cancels its timer as soon as a phase fails (in its
pytest_exception_interact hook), and so does pytest's own faulthandler_timeout,
so a teardown that hangs after a failure, e.g. on a stuck driver, has no
timeout at all and hangs the whole run (SCYLLADB-7289).  This plugin arms
faulthandler's watchdog with the test's pytest-timeout timeout (its timeout
marker, or --timeout) for such a teardown: on expiry it dumps every thread's
stack to stderr and exits the worker, even when the main thread is blocked.
"""

import faulthandler
import os
import sys

import pytest
import pytest_timeout

_FAILED_KEY = pytest.StashKey[bool]()
_STDERR_KEY = pytest.StashKey[int]()


def pytest_configure(config: pytest.Config) -> None:
    # stderr as it is now: output capture later points fd 2 elsewhere, and
    # an xdist worker's sys.stderr has no file descriptor.
    config.stash[_STDERR_KEY] = os.dup(sys.__stderr__.fileno())


def pytest_unconfigure(config: pytest.Config) -> None:
    os.close(config.stash[_STDERR_KEY])


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item: pytest.Item, call: pytest.CallInfo):
    outcome = yield
    if outcome.get_result().failed:
        item.stash[_FAILED_KEY] = True


@pytest.hookimpl(wrapper=True)
def pytest_runtest_teardown(item: pytest.Item, nextitem: pytest.Item | None):
    timeout = None
    if item.stash.get(_FAILED_KEY, False) and item.config.pluginmanager.hasplugin("timeout"):
        settings = pytest_timeout._get_item_settings(item)
        # With func_only, pytest-timeout does not time fixtures at all.
        if not settings.func_only:
            timeout = settings.timeout
    # Like pytest-timeout itself, take only a positive timeout as enabled.
    armed = timeout is not None and timeout > 0
    if armed:
        faulthandler.dump_traceback_later(timeout, file=item.config.stash[_STDERR_KEY], exit=True)
    try:
        return (yield)
    finally:
        if armed:
            faulthandler.cancel_dump_traceback_later()
