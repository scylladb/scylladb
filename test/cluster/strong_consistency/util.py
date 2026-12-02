#
# Copyright (C) 2025-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Helpers shared by the strongly-consistent table tests."""

import logging
import time

import pytest
from cassandra.policies import FallthroughRetryPolicy
from cassandra.query import SimpleStatement

from test.cluster.strong_consistency.config import SC_CMDLINE
from test.pylib.internal_types import ServerInfo
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import Host, wait_for

logger = logging.getLogger(__name__)

# The SC loggers at debug level, as config.SC_CMDLINE.
DEFAULT_CMDLINE = SC_CMDLINE


async def wait_for_leader(manager: ScyllaClusterManager, s: ServerInfo, group_id: str,
                          expected_host_id: str | None = None, timeout: float = 60):
    """Wait until `s` reports a leader for `group_id` - with `expected_host_id`, until it
    reports that one.

    current_leader() on a follower is the last leader it heard from, so a replica that a
    migration has just removed keeps being reported until the follower's election timeout
    fires. A caller that knows which node has to end up leading must wait that window out
    instead of asserting on the first reading.
    """
    async def get_leader_host_id():
        result = await manager.api.get_raft_leader(s.ip_addr, group_id)
        return result if expected_host_id is None or result == expected_host_id else None
    label = f"group {group_id} to be led by {expected_host_id}" if expected_host_id else f"a leader of group {group_id}"
    return await wait_for(get_leader_host_id, time.time() + timeout, label=label)

async def get_table_raft_group_id(manager: ScyllaClusterManager, ks: str, table: str):
    table_id = await manager.get_table_id(ks, table)
    rows = await manager.get_cql().run_async(f"SELECT raft_group_id FROM system.tablets where table_id = {table_id}")
    return str(rows[0].raft_group_id)

async def expect_retry_before_timeout(manager: ScyllaClusterManager, server: ServerInfo, query: str,
                                      error: type[Exception], retries_metric: str, reason: str, scale_timeout,
                                      host: Host | None = None, consistency_level=None) -> None:
    """Expect `query` to be retried on `server` with `reason`, and then to fail with `error`.
    The timeout starts at 10ms to keep the test fast, and doubles while the request
    times out before it gets to retry."""
    async def retries() -> float:
        metrics = await manager.metrics.query(server.ip_addr)
        return metrics.get(retries_metric, {'reason': reason}) or 0

    # One request per attempt: by default the driver may retry a read timeout.
    no_retry = FallthroughRetryPolicy()
    timeout_ms = scale_timeout(10)
    while timeout_ms <= scale_timeout(5000):
        retries_before = await retries()
        statement = SimpleStatement(f"{query} USING TIMEOUT {timeout_ms}ms", consistency_level=consistency_level,
                                    retry_policy=no_retry)
        with pytest.raises(error):
            await manager.get_cql().run_async(statement, host=host)
        if await retries() > retries_before:
            return
        timeout_ms *= 2
    pytest.fail(f"no {reason} retry counted on {server}")


async def collect_all_raft_state(cql, host):
    state = {}
    # vote_term and snapshot_idx are regular columns and the table has no
    # clustering key, so there is exactly one row per group.
    rows = await cql.run_async(f"SELECT shard, group_id, vote_term, snapshot_idx FROM system.raft_groups", host=host)
    logger.info(f"Collected raft state from host {host}:")
    for row in rows:
        assert str(row.group_id) not in state, f"Duplicate raft state for group {row.group_id} shard {row.shard}"
        state[str(row.group_id)] = (row.shard, row.vote_term, row.snapshot_idx)
    return state
