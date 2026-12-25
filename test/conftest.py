#
# Copyright (C) 2024-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import _pytest
import allure
import pytest
from test import TEST_RUNNER
from test.pylib.connect_options import add_cql_connection_options, add_host_option, add_s3_options
from test.pylib.report_plugin import ReportPlugin
from test.pylib.skip_reason_plugin import SkipReasonPlugin
from test.pylib.skip_types import SkipType


# TODO: remove test.pylib.xdist_stop (and its test) once a pytest-xdist release
# with pytest-dev/pytest-xdist#1395 is pinned in test/pyproject.toml.
pytest_plugins = ["test.pylib.conftest_marks", "test.pylib.feature_marks", "test.pylib.xdist_stop"]

def dynamic_scope() -> _pytest.scope._ScopeName:
    """Dynamic scope for fixtures which rely on a current test.py suite/test.

    Even though test.py not running tests anymore, there is some logic still there that requires module scope.
    When using runpy runner, all custom logic should be disabled and scope should be session.
    """
    if TEST_RUNNER == "runpy":
        return "session"
    return "module"


if TEST_RUNNER == "runpy":
    @pytest.fixture(scope="session")
    def scylla_cluster() -> None:
        return None

    # The run scripts test a server that they started or that somebody else did.  The C++ tests
    # don't use one, and their collector needs test.pylib.runner.
    collect_ignore_glob = ["*_test.cc"]
else:
    pytest_plugins += ["test.pylib.runner", "test.cluster.fixtures", "test.cql.fixtures"]

# The fixtures of the tests: loaded here and not in a directory's conftest.py, so that a test can use them in any directory.
# They must not be autouse, and a name must mean one thing in all of them.  Those above need the runner.
pytest_plugins += ["test.cqlpy.fixtures", "test.alternator.fixtures", "test.rest_api.fixtures"]


def pytest_addoption(parser: pytest.Parser) -> None:
    # In the root conftest so it is registered in every pytest session (incl. runpy).
    parser.addoption('--artifacts_dir_url', action='store', type=str, default=None, dest='artifacts_dir_url',
                     help='URL to the artifacts directory, used to generate links to failed tests log folders')

    # Here too, because the fixtures of several directories read them.
    add_host_option(parser)
    add_cql_connection_options(parser)
    add_s3_options(parser)


def pytest_configure(config: pytest.Config) -> None:
    config.pluginmanager.register(ReportPlugin())

    def _allure_report(skip_type: str, reason: str) -> None:
        """Enrich Allure reports with skip type metadata."""
        allure.dynamic.tag(f"skip_type:{skip_type}")
        allure.dynamic.label("skip_type", skip_type)

    config.pluginmanager.register(SkipReasonPlugin(SkipType, report_callback=_allure_report))
