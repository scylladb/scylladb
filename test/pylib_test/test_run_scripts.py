#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Tests for how test/cqlpy/run and the other run scripts select the tests that they run."""

import json
import subprocess
import sys

import pytest

from test import TEST_DIR


@pytest.mark.parametrize(("args", "marker", "expected"), [
    (["cql/test_x.py", "-v"], "cql_api", ["-m", "(not tier2) and cql_api", "cql/test_x.py", "-v"]),
    (["-m", "lwt or mv", "-k", "a and b"], "cql_api", ["-m", "(lwt or mv) and cql_api", "-k", "a and b"]),
    (["-m", ""], "cql_api", ["-m", "cql_api"]),
    (["-m=lwt"], None, ["-m", "lwt"]),
    ([], None, ["-m", "not tier2"]),
], ids=["default", "expression", "empty expression", "expression without marker", "nothing"])
def test_marker_is_added_to_the_expression_of_the_user(args: list[str], marker: str | None, expected: list[str]) -> None:
    # In its own process, because run.py replaces the signal handlers of the one that imports it.
    code = "import json, run, sys; print(json.dumps(run._prepare_pytest_args(*json.loads(sys.argv[1]))))"
    out = subprocess.check_output([sys.executable, "-c", code, json.dumps([args, marker])], cwd=TEST_DIR / "cqlpy", text=True)
    assert json.loads(out.splitlines()[0]) == expected
