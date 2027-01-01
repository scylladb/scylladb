# Copyright (C) 2025-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
from test.pylib.scylla_cluster_manager import ScyllaClusterManager

import asyncio
from datetime import datetime, timedelta
import aiohttp
import pytest
import logging
import time

from test.pylib.rest_client import HTTPError

logger = logging.getLogger(__name__)

async def test_rest_api_on_startup(request, manager: ScyllaClusterManager, scale_timeout):

    host = None
    stop_loop = False

    # Asynchronously keep sending a REST API request in a loop.
    # This lets us verify that the server doesn't crash when it is
    # started or restarted while requests are ongoing.
    async def test_rest_api():
        timeout = scale_timeout(60) # seconds
        start_time = time.time()

        while True:
            if time.time() - start_time > timeout:
                raise TimeoutError

            try:
                logger.info(f"Sending raft_topology/reload request")
                result = await manager.api.client.post("/storage_service/raft_topology/reload", host=host)
                logger.info(f"Received result {result}")
                if stop_loop:
                    return
            except Exception as ex:
                # Some errors are expected, for example:
                # - Initially, `host=None`, so `manager.api.client.post` fails
                # - Scylla returns 404 until the `/storage_service/raft_topology/reload` endpoint exists
                # - aiohttp raises ClientConnectorError when it cannot connect
                # This is okay. The important point is that ScyllaDB does not crash,
                # so the final request should succeed.
                pass

            # Avoid spamming requests to prevent log flooding.
            # One request per millisecond should be sufficient to expose issues.
            await asyncio.sleep(0.001)

    fut = asyncio.create_task(test_rest_api())
    logger.info("Starting server")
    server = await manager.server_add()
    host = server.ip_addr

    logger.info("Restarting server")
    await manager.server_restart(server.server_id)

    logger.info("Stopping the loop")
    stop_loop = True
    await fut


@pytest.mark.parametrize("method, resource", [
    ("GET", "/service_levels/count_connections"),
    ("GET", "/storage_service/natural_endpoints/v2/system?cf=local&key_component=local"),
    ("POST", "/storage_service/tablets/snapshots?tag=t&keyspace=no_such_keyspace"),
], ids=["count_connections", "natural_endpoints_v2", "cluster_snapshot"])
async def test_rest_api_during_shutdown(manager: ScyllaClusterManager, method: str, resource: str):
    """REST requests sent while the node shuts down may fail, but must not crash it.
       These endpoints used to stay registered after the services they use were destroyed. Reproduces SCYLLADB-7748.
       Each has its own node, as requests to the others make it less likely to hit the short window."""
    server = await manager.server_add()
    client = manager.api.client
    send = client.get if method == "GET" else client.post
    # Check that the request reaches its handler.
    if method == "GET":
        await send(resource, host=server.ip_addr)
    else:
        with pytest.raises(HTTPError) as error:
            await send(resource, host=server.ip_addr)
        assert "no_such_keyspace" in error.value.message

    stopped = False

    async def send_requests():
        while not stopped:
            try:
                await send(resource, host=server.ip_addr)
            except (HTTPError, OSError, aiohttp.ClientError):
                await asyncio.sleep(0.001)

    # The services are gone only for the last milliseconds before the REST server stops,
    # so use several connections to have a request in this window.
    tasks = [asyncio.create_task(send_requests()) for _ in range(8)]
    try:
        # Raises if the node exits with a non-zero exit code.
        await manager.server_stop_gracefully(server.server_id)
    finally:
        stopped = True
        await asyncio.gather(*tasks)
