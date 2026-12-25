#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Counts what a run boots for each ClusterSpec and build mode, to tell how much sharing clusters saves.

test.pylib.cluster_plugin does the counting.  An xdist worker sends its counts when it ends, so those of
a worker that died are missing.  The run ends with a table, which is also in cluster_boots_{HOST_ID}.json.
"""

import json
import pathlib
from collections import Counter

import pytest
from _pytest.terminal import TerminalReporter

from test import HOST_ID
from test.pylib.cluster_spec import ClusterSpec

# Clusters built, starts of their servers, restarts by the tests included, and tests that ran on them.
WHAT = "clusters", "server_starts", "tests"

COUNTS_KEY = pytest.StashKey[Counter[tuple[str, str, str]]]()


def count_boots(config: pytest.Config, spec: type[ClusterSpec], build_mode: str, what: str, n: int = 1) -> None:
    config.stash.setdefault(COUNTS_KEY, Counter())[f"{spec.__module__}.{spec.__qualname__}", build_mode, what] += n


def pytest_sessionfinish(session: pytest.Session) -> None:
    if hasattr(session.config, "workeroutput"):
        session.config.workeroutput["cluster_boots"] = [[*key, n] for key, n in session.config.stash.get(COUNTS_KEY, {}).items()]


# optionalhook: a session with -p no:xdist does not have this hook.
@pytest.hookimpl(optionalhook=True)
def pytest_testnodedown(node) -> None:
    counts = node.config.stash.setdefault(COUNTS_KEY, Counter())
    for *key, n in getattr(node, "workeroutput", {}).get("cluster_boots", []):
        counts[tuple(key)] += n


def pytest_terminal_summary(terminalreporter: TerminalReporter, config: pytest.Config) -> None:
    if not (counts := config.stash.get(COUNTS_KEY, None)):
        return
    rows = [{"spec": spec, "mode": mode} | {what: counts[spec, mode, what] for what in WHAT}
            for spec, mode in sorted({key[:2] for key in counts})]
    rows.sort(key=lambda row: -row["server_starts"])
    pathlib.Path(config.getoption("--tmpdir"), f"cluster_boots_{HOST_ID}.json").write_text(json.dumps(rows, indent=1))

    terminalreporter.write_sep("-", "clusters")
    terminalreporter.write_line(f"{"clusters":>8} {"server starts":>13} {"tests":>6}  ClusterSpec")
    for row in rows:
        terminalreporter.write_line(f"{row["clusters"]:8} {row["server_starts"]:13} {row["tests"]:6}  {row["spec"]} ({row["mode"]})")
