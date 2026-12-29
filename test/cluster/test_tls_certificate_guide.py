#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""
Tests that docs/operating-scylla/security/generate-certificate.rst, the guide
for making self-signed TLS certificates, works as written. The configuration,
the commands and the log messages are read from the guide itself.
"""

import logging
import re
import shutil
import socket
import ssl
import subprocess
import textwrap
from pathlib import Path

from cassandra.cluster import Cluster

from test import TOP_SRC_DIR
from test.pylib.driver_utils import safe_driver_shutdown
from test.pylib.scylla_cluster_manager import ScyllaClusterManager

logger = logging.getLogger(__name__)

GUIDE = TOP_SRC_DIR / "docs/operating-scylla/security/generate-certificate.rst"
EXAMPLE_NAME = "db.foo.bar"
EXAMPLE_IP = "192.0.2.10"
TLS_PORT = 9142


def code_blocks(language: str) -> list[str]:
    """Return the contents of the guide's code blocks in the given language."""
    blocks = re.findall(rf"^\.\. code-block:: {language}\n\n((?:(?:   .*)?\n)+)", GUIDE.read_text(encoding="utf-8"), re.MULTILINE)
    return [textwrap.dedent(block).strip() for block in blocks]


def run_in(directory: Path, *commands: str) -> None:
    """Run shell commands in the given directory and check that they succeed."""
    for command in commands:
        logger.info("Running %s", command)
        subprocess.run(command, shell=True, check=True, cwd=directory)


def test_certificate_guide_template() -> None:
    """
    Filling in the placeholders of the guide's configuration template gives its example configuration.

    Reproduces SCYLLADB-7860.
    """
    template, example = code_blocks("cfg")
    for placeholder, value in {
        "<hostname>": "db",
        "<domain>": "foo.bar",
        "<country code>": "SE",
        "<state>": "Stockholm",
        "<locality/city>": "Stockholm",
        "<organization, usually domain>": "foo.bar",
        "<email>": "postmaster@foo.bar",
        "<node IP address>": EXAMPLE_IP,
    }.items():
        assert placeholder in template
        template = template.replace(placeholder, value)
    assert template == example


async def test_certificate_guide(manager: ScyllaClusterManager, tmp_path: Path) -> None:
    """
    Certificates made by following the guide work for client-to-node and node-to-node TLS.

    One node uses the RSA key from the guide's commands, the other the ECDSA key
    that the guide gives as an alternative. The client checks the name of each
    node and, like Go clients, does not accept it from CN.

    Reproduces SCYLLADB-7860.
    """
    _, config = code_blocks("cfg")
    make_ca_key, make_ca, make_rsa_key, make_request, sign = code_blocks("shell")
    [make_ecdsa_key] = re.findall(r"``(openssl ecparam .*)``", GUIDE.read_text(encoding="utf-8"))

    ca_dir = tmp_path / "ca"
    ca_dir.mkdir()
    (ca_dir / "db.cfg").write_text(config)
    run_in(ca_dir, make_ca_key, make_ca)

    servers = await manager.servers_add(2, start=False, auto_rack_dc="dc1")
    for server, make_key in zip(servers, [make_rsa_key, make_ecdsa_key]):
        node_dir = tmp_path / server.ip_addr
        shutil.copytree(ca_dir, node_dir)
        (node_dir / "db.cfg").write_text(config.replace(EXAMPLE_IP, server.ip_addr))
        run_in(node_dir, make_key, make_request, sign)

        encryption_options = {
            "certificate": f"{node_dir}/db.crt",
            "keyfile": f"{node_dir}/db.key",
            "truststore": f"{node_dir}/cadb.pem",
            "require_client_auth": True,
        }
        await manager.server_update_config(server.server_id, config_options={
            "server_encryption_options": encryption_options | {"internode_encryption": "all"},
            "client_encryption_options": encryption_options | {"enabled": True},
            # The manager's driver connects without TLS, so it needs the plain ports.
            "native_transport_port": 9042,
            "native_shard_aware_transport_port": 19042,
            "native_transport_port_ssl": TLS_PORT,
            "native_shard_aware_transport_port_ssl": 19142,
        })
        await manager.server_start(server.server_id)

    ssl_context = ssl.create_default_context(cafile=ca_dir / "cadb.pem")
    ssl_context.hostname_checks_common_name = False
    client_dir = tmp_path / servers[0].ip_addr
    ssl_context.load_cert_chain(client_dir / "db.crt", client_dir / "db.key")

    for server in servers:
        logger.info("Connecting to %s as %s", server.ip_addr, EXAMPLE_NAME)
        with socket.create_connection((server.ip_addr, TLS_PORT)) as sock:
            with ssl_context.wrap_socket(sock, server_hostname=EXAMPLE_NAME) as tls_sock:
                assert tls_sock.getpeercert()["subjectAltName"] == (("DNS", EXAMPLE_NAME), ("IP Address", server.ip_addr))

    logger.info("Connecting the driver, which reaches both nodes by IP address")
    cluster = Cluster([servers[0].ip_addr], port=TLS_PORT, ssl_context=ssl_context,
                      # With an ssl_context, the driver picks the plain shard-aware port.
                      shard_aware_options={"disable_shardaware_port": True})
    try:
        cluster.connect(wait_for_all_pools=True)
        assert {host.address for host in cluster.metadata.all_hosts() if host.is_up} == {server.ip_addr for server in servers}
    finally:
        safe_driver_shutdown(cluster)

    for server in servers:
        log = await manager.server_open_log(server.server_id)
        for message in code_blocks("console"):
            logger.info("Looking for the documented log message on %s: %s", server.ip_addr, message)
            assert await log.grep(re.escape(message.replace(EXAMPLE_IP, server.ip_addr)))
