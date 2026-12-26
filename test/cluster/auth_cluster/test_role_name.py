#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import pytest
from cassandra.protocol import InvalidRequest

from test.cluster.auth_cluster import extra_scylla_config_options as auth_config
from test.pylib.scylla_cluster_manager import ScyllaClusterManager


async def test_existing_role_with_forbidden_name(manager: ScyllaClusterManager) -> None:
    """An application which runs CREATE ROLE IF NOT EXISTS at every start must
    still work after an upgrade, also if its role has a name which is refused now.
    """
    server = await manager.server_add(config=auth_config)
    cql = manager.get_cql()
    # CQL can't create such a role. The auth cache loads the added row in the restart.
    await cql.run_async("INSERT INTO system.roles (role, can_login, is_superuser) VALUES ('a/b', false, false)")
    await manager.server_restart(server.server_id)
    cql, _ = await manager.get_ready_cql([server])

    await cql.run_async('CREATE ROLE IF NOT EXISTS "a/b"')
    await cql.run_async('DROP ROLE "a/b"')
    with pytest.raises(InvalidRequest, match="may not contain"):
        await cql.run_async('CREATE ROLE IF NOT EXISTS "a/b"')
