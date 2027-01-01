#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Tests for the teardown_timeout plugin (SCYLLADB-7289).

Uses pytester to run a session in a subprocess, with a short --timeout, where
a failed test's teardown blocks forever.
"""

import os
import pathlib
import textwrap

import pytest

pytest_plugins = ["pytester"]

_REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]

# The teardown keeps blocking after it is interrupted, as a teardown stuck on
# a hung driver would.
_HANGING_TEARDOWN = textwrap.dedent("""\
    import threading
    import pytest

    @pytest.fixture
    def stuck_teardown():
        yield
        event = threading.Event()
        while True:
            try:
                event.wait()
            except BaseException:
                pass

    def test_fails(stuck_teardown):
        assert False
""")


def _run(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch, *args: str, timeout: float | None = None) -> pytest.RunResult:
    # The inner session runs in a temporary directory, so it can only import
    # test.pylib if the repository root is on the path.
    monkeypatch.setenv("PYTHONPATH", os.pathsep.join(filter(None, [str(_REPO_ROOT), os.environ.get("PYTHONPATH")])))
    return pytester.runpytest_subprocess("-p", "no:cacheprovider", "--timeout=1", *args, timeout=timeout)


def test_without_plugin_failed_teardown_hangs(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    pytester.makepyfile(test_suite=_HANGING_TEARDOWN)
    with pytest.raises(pytester.TimeoutExpired):
        _run(pytester, monkeypatch, timeout=10)


@pytest.mark.parametrize("xdist_args", [(), ("-p", "xdist", "-n", "1")], ids=["no_xdist", "xdist"])
def test_failed_teardown_is_timed_out(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch, xdist_args: tuple[str, ...]) -> None:
    # test.py runs every test in an xdist worker, whose stdout is /dev/null.
    pytester.makepyfile(test_suite=_HANGING_TEARDOWN)
    result = _run(pytester, monkeypatch, "-p", "test.pylib.teardown_timeout", *xdist_args, timeout=60)
    assert result.ret != 0
    # The stacks of all threads are dumped, the blocked main thread's included.
    output = result.outlines + result.errlines
    assert any("Timeout" in line for line in output)
    assert any("in stuck_teardown" in line for line in output)


def test_failed_teardown_uses_marker_timeout(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    # A @pytest.mark.timeout on the test overrides --timeout, as it does for
    # pytest-timeout's own timer: here only the marker enables the watchdog.
    pytester.makepyfile(test_suite=_HANGING_TEARDOWN.replace("def test_fails", "@pytest.mark.timeout(1)\ndef test_fails"))
    result = _run(pytester, monkeypatch, "-p", "test.pylib.teardown_timeout", "--timeout=0", timeout=60)
    assert result.ret != 0
    output = result.outlines + result.errlines
    assert any("in stuck_teardown" in line for line in output)


def test_failed_teardown_respects_func_only(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    # With func_only, pytest-timeout leaves fixtures untimed, so a teardown
    # slower than the timeout must still be allowed to finish.
    pytester.makepyfile(test_suite=textwrap.dedent("""\
        import time
        import pytest

        @pytest.fixture
        def slow_teardown():
            yield
            time.sleep(2)

        @pytest.mark.timeout(1, func_only=True)
        def test_fails(slow_teardown):
            assert False
    """))
    result = _run(pytester, monkeypatch, "-p", "test.pylib.teardown_timeout", timeout=60)
    result.assert_outcomes(failed=1)
    assert not any("Timeout" in line for line in result.outlines + result.errlines)
