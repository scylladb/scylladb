#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""The events that the "--random-events" option can add to every test.

Some bugs are exposed only when something unusual happens in the middle of
an operation, for example when a tablet migrates or when group0 gets a new
leader. These events rarely happen in a short test, unless it asks for
them. This option makes them happen in tests that didn't ask for them.
See "Running tests with random events" in docs/dev/testing.md.
"""

from typing import Any

INJECTIONS = 'error_injections_at_startup'

# The Scylla configuration that causes each kind of event.
RANDOM_EVENTS: dict[str, dict[str, Any]] = {
    # On average once in 10 seconds, the leader of group0 (which is also the
    # topology coordinator) passes the leadership to another node.
    'leader-changes': {
        INJECTIONS: [{'name': 'group0_random_leader_changes', 'value': '10000'}],
    },
    # In a quarter of the time, the load balancer migrates tablets even if
    # the load is balanced. It knows about new tables only after it refreshes
    # its statistics, by default once a minute, which is too long for a test.
    'tablet-migrations': {
        INJECTIONS: [{'name': 'tablet_allocator_shuffle', 'value': '25'}],
        'tablet_load_stats_refresh_interval_in_seconds': 1,
    },
}


def add_config_options(config: dict[str, Any], extra: dict[str, Any]) -> dict[str, Any]:
    """Return `config` with the options of `extra`, which win if both have
    the same option. Only the error injections of both are kept."""
    result = config | extra
    if config.get(INJECTIONS) and extra.get(INJECTIONS):
        result[INJECTIONS] = config[INJECTIONS] + extra[INJECTIONS]
    return result
