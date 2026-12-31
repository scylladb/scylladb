#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

from test.pylib.random_events import INJECTIONS, RANDOM_EVENTS, add_config_options


def test_error_injections_of_both_are_kept() -> None:
    config = {'a': 1, 'b': 1, INJECTIONS: ['x']}
    extra = {'b': 2, INJECTIONS: [{'name': 'y', 'value': '3'}]}

    assert add_config_options(config, extra) == {'a': 1, 'b': 2, INJECTIONS: ['x', {'name': 'y', 'value': '3'}]}
    assert config[INJECTIONS] == ['x']


def test_error_injections_of_one() -> None:
    assert add_config_options({'a': 1}, {INJECTIONS: ['x']}) == {'a': 1, INJECTIONS: ['x']}
    assert add_config_options({INJECTIONS: ['x']}, {'a': 1}) == {'a': 1, INJECTIONS: ['x']}


def test_all_events_together() -> None:
    config = {}
    for event in RANDOM_EVENTS.values():
        config = add_config_options(config, event)

    assert {injection['name'] for injection in config[INJECTIONS]} == {
        'group0_random_leader_changes', 'tablet_allocator_shuffle'}
