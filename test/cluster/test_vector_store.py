#
# Copyright (C) 2025-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import logging
import ssl
import subprocess
from contextlib import asynccontextmanager, contextmanager

import pytest
from cassandra.protocol import InvalidRequest

from test.cluster.dtest.tools.sslkeygen import create_self_signed_x509_certificate
from test.cluster.util import new_test_keyspace, new_test_table
from test.cqlpy.vector_store_mock import VectorStoreMock
from test.pylib.scylla_cluster_manager import ScyllaClusterManager

logger = logging.getLogger(__name__)


# Regression test for SCYLLADB-81.
# 
# Unlike regular secondary indexes, vector indexes do not use materialized views
# in their implementation, therefore they do not need the keyspace
# to be rf-rack-valid in order to function properly.
# 
# In this test, we check that creating a vector index without
# rf_rack_valid_keyspaces being set is possible.
async def test_vector_store_can_be_created_without_rf_rack_valid(manager: ScyllaClusterManager):
    # Explicitly disable the rf_rack_valid_keyspaces option.
    config = {"rf_rack_valid_keyspaces": False}
    srv = await manager.server_add(config=config)
    cql, _ = await manager.get_ready_cql([srv])

    # Explicitly create a keyspace with tablets.
    await cql.run_async("CREATE KEYSPACE ks WITH replication = "
                        "{'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                        "AND tablets = {'enabled': true}")
    
    await cql.run_async("CREATE TABLE ks.t (pk int PRIMARY KEY, v vector<float, 3>)")

    # Creating a vector store index should succeed.
    await cql.run_async("CREATE CUSTOM INDEX ON ks.t(v) USING 'vector_index'")


@contextmanager
def https_vector_store(cert: str, key: str):
    ssl_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ssl_context.load_cert_chain(cert, key)
    vector_store = VectorStoreMock()
    vector_store.set_next_ann_response(200, '{"primary_keys":{"pk":[]},"similarity_scores":[]}')
    vector_store.start("127.0.0.1", ssl_context)
    try:
        yield vector_store
    finally:
        vector_store.stop()


@asynccontextmanager
async def table_with_vector_index(manager: ScyllaClusterManager, vector_store: VectorStoreMock, cert: str):
    """A table with a vector index, on a node which trusts the certificate and has the vector store's IP address in its URI."""
    # A handshake which is slow on a busy machine mustn't time out.
    server = await manager.server_add(config={"vector_store_primary_uri": f"https://127.0.0.1:{vector_store.port}",
                                              "vector_store_encryption_options": {"truststore": cert},
                                              "vector_store_unreachable_node_detection_time_in_ms": 60000}, cmdline=["--smp=1"])
    cql, _ = await manager.get_ready_cql([server])
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as ks, \
            new_test_table(manager, ks, "pk int PRIMARY KEY, v vector<float, 3>") as table:
        await cql.run_async(f"CREATE CUSTOM INDEX ON {table}(v) USING 'vector_index'")
        yield cql, table


# Reproduces SCYLLADB-7312: a trusted certificate which names no IP address was accepted.
async def test_https_vector_store_certificate_without_ip_address_is_rejected(manager: ScyllaClusterManager, tmp_path):
    cert, key = create_self_signed_x509_certificate(tmp_path, cname="other.example")
    with https_vector_store(cert, key) as vector_store:
        async with table_with_vector_index(manager, vector_store, cert) as (cql, table):
            with pytest.raises(InvalidRequest, match="Vector Store service is unavailable"):
                await cql.run_async(f"SELECT pk FROM {table} ORDER BY v ANN OF [0.1, 0.2, 0.3] LIMIT 1")
            assert not vector_store.ann_requests
            assert not vector_store.status_requests


# Reproduces SCYLLADB-7312: a trusted certificate of another IP address was accepted.
async def test_https_vector_store_certificate_with_other_ip_address_is_rejected(manager: ScyllaClusterManager, tmp_path):
    cert, key = create_self_signed_x509_certificate(tmp_path, cname="other.example", ip_list=["127.0.0.2"])
    with https_vector_store(cert, key) as vector_store:
        async with table_with_vector_index(manager, vector_store, cert) as (cql, table):
            with pytest.raises(InvalidRequest, match="Vector Store service is unavailable"):
                await cql.run_async(f"SELECT pk FROM {table} ORDER BY v ANN OF [0.1, 0.2, 0.3] LIMIT 1")
            assert not vector_store.ann_requests
            assert not vector_store.status_requests


# The check for SCYLLADB-7312 must not refuse a valid certificate, also if the address isn't the first one in it.
async def test_https_vector_store_certificate_with_matching_ip_address_is_accepted(manager: ScyllaClusterManager, tmp_path):
    cert, key = create_self_signed_x509_certificate(tmp_path, cname="other.example", ip_list=["127.0.0.2", "127.0.0.1"])
    with https_vector_store(cert, key) as vector_store:
        async with table_with_vector_index(manager, vector_store, cert) as (cql, table):
            await cql.run_async(f"SELECT pk FROM {table} ORDER BY v ANN OF [0.1, 0.2, 0.3] LIMIT 1")
            assert vector_store.ann_requests


# A trusted certificate with a malformed IP address must also make the vector store unavailable, not fail the query with an internal error.
async def test_https_vector_store_certificate_with_malformed_ip_address_is_rejected(manager: ScyllaClusterManager, tmp_path):
    cert, key = str(tmp_path / "scylla.crt"), str(tmp_path / "scylla.key")
    # An iPAddress entry with the 9 characters of "127.0.0.1" instead of its 4 bytes.
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "30", "-subj", "/CN=other.example",
                    "-addext", f"subjectAltName=DER:300b8709{b'127.0.0.1'.hex()}", "-keyout", key, "-out", cert], check=True, capture_output=True)
    with https_vector_store(cert, key) as vector_store:
        async with table_with_vector_index(manager, vector_store, cert) as (cql, table):
            with pytest.raises(InvalidRequest, match="Vector Store service is unavailable"):
                await cql.run_async(f"SELECT pk FROM {table} ORDER BY v ANN OF [0.1, 0.2, 0.3] LIMIT 1")
            assert not vector_store.ann_requests
            assert not vector_store.status_requests
