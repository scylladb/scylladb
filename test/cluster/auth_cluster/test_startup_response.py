#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import pytest
import logging
import sys
import asyncio
import socketserver
import tempfile
import threading
import concurrent.futures
import time
from unittest import mock
from cassandra.cluster import Cluster, DefaultConnection, NoHostAvailable
from cassandra import connection
from cassandra.auth import PlainTextAuthProvider
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.driver_utils import safe_driver_shutdown
from test.pylib.util import wait_for
from test.cluster.auth_cluster import extra_scylla_config_options as auth_config

async def test_startup_no_auth_response(manager: ScyllaClusterManager, build_mode):
    """
    Test behavior when client hangs on startup auth response.
    This is stressing uninitialized_connections_semaphore_cpu_concurrency
    switching between CPU and Network states (1 or 0 semaphore units taken
    per connection).
    Test is probabilistic in the sense that it triggers bug reliably
    only with sufficient `num_connections` but empirically this number
    is tested to be very low.
    """
    server = await manager.server_add(config=auth_config)

    # Define a custom connection class that hangs on startup response
    class NoOpConnection(DefaultConnection):
        def _handle_startup_response(self, startup_response):
            pass

    auth_provider = PlainTextAuthProvider(username='cassandra', password='cassandra')

    connections_observed = False
    num_connections = 100
    timeout = 360

    def attempt_bad_connection():
        c = Cluster([server.ip_addr], port=9042, auth_provider=auth_provider, connect_timeout=timeout, connection_class=NoOpConnection)
        try:
            logging.info("Attempting bad connection")
            c.connect()
            pytest.fail("Should not connect")
        except Exception:
            # We expect failure or timeout
            pass
        finally:
            safe_driver_shutdown(c)

    def attempt_good_connection():
        nonlocal connections_observed
        c = Cluster([server.ip_addr], port=9042, auth_provider=auth_provider, connect_timeout=timeout/3)
        try:
            logging.info("Attempting good connection")
            session = c.connect()
            logging.info("Performing SELECT(*) FROM system.clients")
            res = session.execute("SELECT COUNT(*) FROM system.clients WHERE connection_stage = 'AUTHENTICATING' ALLOW FILTERING;")
            count = res.one()[0]
            logging.info(f"Observed {count} AUTHENTICATING connections...")
            if count >= num_connections/2:
                connections_observed = True
        finally:
            safe_driver_shutdown(c)

    loop = asyncio.get_running_loop()

    logging.info("Attempting concurrent connections with custom hanging connection class...")
    executor = concurrent.futures.ThreadPoolExecutor(max_workers=num_connections + 1)

    async def verify_loop():
        logging.info("Verifying server availability concurrently...")
        start_time = time.time()
        while time.time() - start_time < timeout:
            logging.info(f"Good connection attempt at delta {time.time() - start_time:.2f}s")
            try:
                await loop.run_in_executor(executor, attempt_good_connection)
            except Exception as e:
                logging.info(f"Good connection attempt failed: {e}")
            if connections_observed:
                break
            await asyncio.sleep(0.1)
        logging.info("Verification loop completed")

    good_future = asyncio.create_task(verify_loop())
    bad_futures = [loop.run_in_executor(executor, attempt_bad_connection) for _ in range(num_connections)]

    await good_future
    executor.shutdown(wait=False, cancel_futures=True)
    assert connections_observed


@pytest.mark.skip_mode(mode="release", reason="error injection is disabled in release mode")
async def test_login_with_silent_saslauthd(manager: ScyllaClusterManager):
    """A login must fail, and release its connection to saslauthd, when
    saslauthd accepts the connection and doesn't answer.
    Reproduces SCYLLADB-7759."""
    answer = True
    open_connections = []

    class Saslauthd(socketserver.StreamRequestHandler):
        def handle(self):
            open_connections.append(self)
            self.request.recv(4096)
            if answer:
                self.request.sendall(b"\0\2OK")
            else:
                self.request.recv(1)  # returns when ScyllaDB closes the connection
            open_connections.remove(self)

    # A socket path is limited to 107 characters, so don't use tmp_path.
    with tempfile.TemporaryDirectory() as socket_dir:
        socket_path = f"{socket_dir}/mux"
        saslauthd = socketserver.ThreadingUnixStreamServer(socket_path, Saslauthd)
        saslauthd.daemon_threads = True
        # A thread, because connecting the driver in server_add() blocks the event loop.
        threading.Thread(target=saslauthd.serve_forever, daemon=True).start()
        server = await manager.server_add(config={
            **auth_config,
            "authenticator": "com.scylladb.auth.SaslauthdAuthenticator",
            "saslauthd_socket_path": socket_path,
            "error_injections_at_startup": [{"name": "saslauthd_timeout_ms", "value": "2000"}],
        })

        def login():
            auth_provider = PlainTextAuthProvider(username="cassandra", password="cassandra")
            c = Cluster([server.ip_addr], auth_provider=auth_provider, connect_timeout=60)
            try:
                c.connect()
            finally:
                safe_driver_shutdown(c)

        async def connections_closed():
            return not open_connections or None

        await asyncio.to_thread(login)

        answer = False
        with pytest.raises(NoHostAvailable, match="saslauthd did not answer"):
            await asyncio.to_thread(login)
        await wait_for(connections_closed, time.time() + 60)

        answer = True
        await asyncio.to_thread(login)
        saslauthd.shutdown()
        saslauthd.server_close()
