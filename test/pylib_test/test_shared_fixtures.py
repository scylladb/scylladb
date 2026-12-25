#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Tests for the fixtures that test/conftest.py loads for the tests of every directory."""

import pytest


def test_shared_fixtures_have_one_definition_and_wait_to_be_asked(request: pytest.FixtureRequest) -> None:
    """Of two plugins' fixtures with one name the last one loaded would win everywhere, and an autouse one would apply to every test."""

    manager = request.session._fixturemanager
    shared = {name: [f"{definition.func.__module__}:{name}" for definition in definitions
                     if definition.baseid == "" and definition.func.__module__.startswith("test.")]
              for name, definitions in manager._arg2fixturedefs.items()}
    assert {"cql", "dynamodb", "rest_api", "manager", "keyspace"} <= {name for name, places in shared.items() if places}

    assert not [places for places in shared.values() if len(places) > 1]
    assert not [place for name in manager._nodeid_autousenames[""] for place in shared.get(name, []) if ".fixtures:" in place]
