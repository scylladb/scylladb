#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""The ClusterSpecs of test/alternator."""

from test.cluster_specs import SharedNode, use_cluster

# use_cluster is here for a test to import it along with its ClusterSpec.
__all__ = ["AlternatorNode", "use_cluster"]


class AlternatorNode(SharedNode):
    """The server that the tests of test/alternator share under test.py."""

    cmdline_options = [
        "--logger-log-level=alternator-auth=trace",
        "--logger-log-level=alternator-conditions=trace",
        "--logger-log-level=alternator-executor=trace",
        "--logger-log-level=alternator-serialization=trace",
        "--logger-log-level=alternator-server=trace",
        "--logger-log-level=alternator-executor=trace",
        "--logger-log-level=alternator_controller=trace",
        "--logger-log-level=alternator_ttl=trace",
        "--logger-log-level=paxos=trace",
        "--tablet-load-stats-refresh-interval-in-seconds=1",
        "--tablets-initial-scale-factor=1",
    ]
    config_options = {
        "alternator_port": 8000,
        "query_tombstone_page_limit": 1000,
        "alternator_write_isolation": "only_rmw_uses_lwt",
        "alternator_enforce_authorization": True,
        "alternator_timeout_in_ms": 30000,
        "alternator_ttl_period_in_seconds": 0.5,
        "alternator_streams_time_window_s": 0,
        "tablets_mode_for_new_keyspaces": "enabled",
    }
