# Copyright 2025-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

import asyncio
from pathlib import Path

import pytest
from cassandra.protocol import InvalidRequest
from test.cluster.util import new_test_keyspace, new_test_table
from test.pylib.util import wait_for


async def test_config_live_updates(manager):
    config = {
        "maintenance_socket": "ignore"  # bring back the default value
    }
    server = await manager.server_add(config=config)
    server_log = await manager.server_open_log(server.server_id)

    await manager.server_update_config(server.server_id, "uninitialized_connections_semaphore_cpu_concurrency", 16)
    await server_log.wait_for("Updating uninitialized_connections_semaphore_cpu_concurrency from 8 to 16 due to config update")


async def test_vector_store_uri_update_during_refresh(manager, tmp_path):
    """Changing the URIs while the old ones' clients are created (slow with a big truststore) must not crash.
    Reproduces SCYLLADB-7625."""
    truststore = tmp_path / "truststore.pem"
    ca_cert = Path(__file__).parent.parent / "resource" / "certs" / "cacert.pem"
    padding = b"#" * 79 + b"\n"
    truststore.write_bytes(padding * (48 * 1024 * 1024 // len(padding)) + ca_cert.read_bytes())
    server = await manager.server_add(config={"vector_store_encryption_options": {"truststore": str(truststore)}})
    log = await manager.server_open_log(server.server_id)
    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as ks, \
            new_test_table(manager, ks, "pk int PRIMARY KEY, v vector<float, 3>") as table:
        await cql.run_async(f"CREATE CUSTOM INDEX idx ON {table}(v) USING 'vector_index'")

        connections = {"old": 0, "new": 0}

        async def listen(name):
            def on_connect(reader, writer):
                connections[name] += 1
                writer.close()
            return await asyncio.start_server(on_connect, "0.0.0.0", 0)

        async def set_uris(listener):
            port = listener.sockets[0].getsockname()[1]
            uris = ",".join(f"https://127.0.1.{i}:{port}" for i in range(1, 9))
            await cql.run_async(f"UPDATE system.config SET value = '{uris}' WHERE name = 'vector_store_primary_uri'")

        async with await listen("old") as old, await listen("new") as new:
            await set_uris(old)
            await set_uris(new)
            # Several requests, so that both shards get some, and their allocations reuse any memory that was freed.
            query = f"SELECT pk FROM {table} ORDER BY v ANN OF [0.1, 0.2, 0.3] LIMIT 1"
            results = await asyncio.gather(*[cql.run_async(query) for _ in range(6)], return_exceptions=True)

        # The listeners close every connection, so the requests fail after they tried all the nodes.
        for result in results:
            assert isinstance(result, InvalidRequest) and "Vector Store service is unavailable" in str(result)

        assert connections["new"] > 0
        assert connections["old"] == 0
        assert not await log.grep("Vector Store Client refresh task failed")


@pytest.mark.parametrize("https_first", [False, True])
async def test_vector_store_http_nodes_work_without_truststore(manager, tmp_path, https_first):
    """If the truststore can't be read, only the HTTPS nodes in the list are unusable."""
    connected = asyncio.Event()

    def on_connect(reader, writer):
        connected.set()
        writer.close()

    async with await asyncio.start_server(on_connect, "127.0.0.1", 0) as http:
        uris = [f"http://127.0.0.1:{http.sockets[0].getsockname()[1]}", "https://127.0.0.2:1"]
        await manager.server_add(config={
            "vector_store_primary_uri": ",".join(reversed(uris) if https_first else uris),
            "vector_store_encryption_options": {"truststore": str(tmp_path / "missing.pem")}})
        cql = manager.get_cql()
        async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as ks, \
                new_test_table(manager, ks, "pk int PRIMARY KEY, v vector<float, 3>") as table:
            await cql.run_async(f"CREATE CUSTOM INDEX idx ON {table}(v) USING 'vector_index'")
            # The listener closes the connection, so the request fails after reaching it.
            with pytest.raises(InvalidRequest, match="Vector Store service is unavailable"):
                await cql.run_async(f"SELECT pk FROM {table} ORDER BY v ANN OF [0.1, 0.2, 0.3] LIMIT 1")
            assert connected.is_set()
