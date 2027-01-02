# Copyright (C) 2027-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

"""
Makes the Python driver's wait for schema agreement shorter.

After each schema change, the driver waits until all the nodes have the same
schema version. It reads the versions from system.peers of one node. This node
learns the versions of the other nodes by gossip, which has a round only once a
second, although the other nodes usually have the new schema after a few
milliseconds. So each schema change in a test with several nodes took about a
second.

Here the driver asks each node for its own version, in system.local. This
replaces one internal function of the driver, but otherwise uses only public
functions. It works with both Scylla's driver and DataStax's. Whenever it can't
ask all the nodes, the driver waits as it does without it.

This is temporary: when the tests use a version of the driver that fixes
https://github.com/scylladb/python-driver/issues/453, delete this file.
"""

import logging
import time

from cassandra.cluster import ControlConnection, Session
from cassandra.query import SimpleStatement

# How long to ask the nodes, before waiting as the driver does without this.
MAX_TIME = 1.0
PERIOD = 0.01

logger = logging.getLogger(__name__)

# DataStax's driver has only the public function. In Scylla's driver, it is
# deprecated, and the driver itself uses the internal one.
_METHOD = '_wait_for_schema_agreement' if hasattr(ControlConnection, '_wait_for_schema_agreement') else 'wait_for_schema_agreement'
_driver_wait_for_schema_agreement = getattr(ControlConnection, _METHOD)


def _schema_versions(session: Session, hosts: set, timeout: float) -> set:
    """Asks each of these nodes for its schema version"""
    query = SimpleStatement("SELECT schema_version FROM system.local WHERE key = 'local'")
    futures = [session.execute_async(query, host=host, timeout=timeout) for host in hosts]
    rows = [future.result().one() for future in futures]
    # What a row is depends on the row_factory of the session.
    return {row['schema_version'] if isinstance(row, dict) else row[0] for row in rows}


def _find_session(cluster) -> tuple[Session, set] | None:
    """A session that is connected to all the nodes that are up, and these nodes

    There may be none, for example because a node was restarted and the driver
    didn't connect to it again yet. In a cluster of one node there is nothing to
    wait for, so None is returned and the node isn't asked. A test that looks at
    everything that its session receives would also see the answer.
    """
    if len(cluster.metadata.all_hosts()) < 2:
        return None
    up = {host for host in cluster.metadata.all_hosts() if host.is_up is not False}
    for session in list(cluster.sessions):
        if up and not session.is_shutdown and up <= {pool.host for pool in session.get_pools() if not pool.is_shutdown}:
            return session, up
    return None


def _wait_for_schema_agreement(self, connection=None, preloaded_results=None, wait_time=None):
    max_time = wait_time if wait_time is not None else self._cluster.max_schema_agreement_wait
    deadline = time.time() + min(max_time, MAX_TIME)
    try:
        while (remaining := deadline - time.time()) > 0 and (found := _find_session(self._cluster)):
            if len(_schema_versions(*found, remaining)) == 1:
                return True
            time.sleep(PERIOD)
    except Exception as e:
        # For example, a node is down, and the driver doesn't know it yet.
        logger.debug('Failed to ask all the nodes for their schema versions: %s', e)
    return _driver_wait_for_schema_agreement(self, connection=connection, preloaded_results=preloaded_results, wait_time=wait_time)


def make_schema_agreement_faster() -> None:
    setattr(ControlConnection, _METHOD, _wait_for_schema_agreement)
