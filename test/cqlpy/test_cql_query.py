# -*- coding: utf-8 -*-
# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

#############################################################################
# Tests for various CQL statements, converted from test/boost/cql_query_test.cc.
#############################################################################

from contextlib import contextmanager, nullcontext
from datetime import datetime
from decimal import Decimal
import json
import math
import re
import struct
import time
import uuid
from uuid import UUID

from cassandra import ConsistencyLevel, InvalidRequest, ReadFailure, Unauthorized
from cassandra.concurrent import execute_concurrent_with_args
import cassandra.cqltypes
from cassandra.protocol import ConfigurationException, RESULT_KIND_SCHEMA_CHANGE, ResultMessage, SyntaxException
from cassandra.query import PreparedStatement, SimpleStatement, UNSET_VALUE
from cassandra.util import Date, Duration, Time
import pytest

from test.pylib.driver_utils import cql_literal

from . import nodetool
from .nodetool import flush, no_autocompaction_context
from .util import (
    ScyllaMetrics, assert_server_error, config_value_context, is_scylla, new_aggregate, new_cql, new_function, new_session, new_test_keyspace,
    new_test_table, new_type, new_user, unique_name,
)


def test_create_keyspace_statement(cql):
    ks = unique_name()
    cql.execute(f"create keyspace {ks} with replication = {{ 'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1 }};")
    try:
        assert list(cql.execute(f"SELECT keyspace_name FROM system_schema.keyspaces WHERE keyspace_name = '{ks}'")) == [(ks,)]
    finally:
        cql.execute(f"DROP KEYSPACE {ks}")


def table_exists(cql, keyspace, table):
    return len(list(cql.execute(
        f"SELECT table_name FROM system_schema.tables WHERE keyspace_name = '{keyspace}' AND table_name = '{table}'"))) == 1


def test_create_table_statement(cql, test_keyspace):
    users = unique_name()
    cf = unique_name()
    cql.execute(f"create table {test_keyspace}.{users} (user_name varchar PRIMARY KEY, birth_year bigint);")
    try:
        assert table_exists(cql, test_keyspace, users)
        cql.execute(f"create table {test_keyspace}.{cf} (id int primary key, m map<int, int>, s set<text>, l list<uuid>);")
        try:
            assert table_exists(cql, test_keyspace, cf)
        finally:
            cql.execute(f"DROP TABLE {test_keyspace}.{cf}")
    finally:
        cql.execute(f"DROP TABLE {test_keyspace}.{users}")


def test_create_table_with_id_statement(cql, test_keyspace, scylla_only):
    tbl = f"{test_keyspace}.{unique_name()}"
    tbl2 = f"{test_keyspace}.{unique_name()}"
    cql.execute(f"CREATE TABLE {tbl} (a int, b int, PRIMARY KEY (a))")
    ks, name = tbl.split(".")
    id = cql.execute(f"SELECT id FROM system_schema.tables WHERE keyspace_name = '{ks}' AND table_name = '{name}'").one().id
    cql.execute(f"DROP TABLE {tbl}")
    with pytest.raises(InvalidRequest):
        cql.execute(f"SELECT * FROM {tbl}")
    cql.execute(f"CREATE TABLE {tbl} (a int, b int, PRIMARY KEY (a)) WITH id='{id}'")
    try:
        assert list(cql.execute(f"SELECT * FROM {tbl}")) == []
        with pytest.raises(InvalidRequest):
            cql.execute(f"CREATE TABLE {tbl2} (a int, b int, PRIMARY KEY (a)) WITH id='{id}'")
        with pytest.raises(ConfigurationException):
            cql.execute(f"CREATE TABLE {tbl2} (a int, b int, PRIMARY KEY (a)) WITH id='55'")
        with pytest.raises(ConfigurationException):
            cql.execute(f"ALTER TABLE {tbl} WITH id='f2a8c099-e723-48cb-8cd9-53e647a011a3'")
    finally:
        cql.execute(f"DROP TABLE {tbl}")


# The key of the single row in system_schema.scylla_clusters
# (schema_tables::CLUSTER_CONFIG_SINGLETON_KEY).
cluster_configs_query = "SELECT configs FROM system_schema.scylla_clusters WHERE cluster_name = 'cluster'"


# The cluster-scope config overrides (ALTER CLUSTER) are global state of the
# shared test server. Runs the test with none stored, such as those of the
# cluster's initial config, and restores the ones stored before when done.
@contextmanager
def cluster_config_cleanup(cql):
    row = cql.execute(cluster_configs_query).one()
    saved = dict(row.configs or {}) if row else {}
    try:
        for name in saved:
            cql.execute(f"ALTER CLUSTER WITH {name} = null")
        yield
    finally:
        cql.execute("ALTER CLUSTER WITH auto_repair_enabled = null")
        for name, value in saved.items():
            cql.execute(f"ALTER CLUSTER WITH {name} = {cql_literal(value)}")


# Returns the configs column of each row returned by the query, as dicts
# (None for a null/empty configs map).
def fetch_configs(cql, query):
    return [dict(row.configs) if row.configs is not None else None for row in cql.execute(query)]


def test_alter_cluster_with_persists_cluster_config_override(cql, scylla_only):
    with cluster_config_cleanup(cql):
        cql.execute("ALTER CLUSTER WITH auto_repair_enabled = true")

        assert fetch_configs(cql, cluster_configs_query) == [{'auto_repair_enabled': 'true'}]

        # The string literal 'null' is a value, not the removal keyword: for a boolean
        # option it is rejected as an invalid value and the stored override stays intact.
        with pytest.raises(InvalidRequest):
            cql.execute("ALTER CLUSTER WITH auto_repair_enabled = 'null'")

        cql.execute("ALTER CLUSTER WITH auto_repair_enabled = null")

        assert fetch_configs(cql, cluster_configs_query) == []


# A fresh keyspace per test, so keyspace-scope overrides don't leak.
def new_config_test_keyspace(cql):
    return new_test_keyspace(cql, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}")


def keyspace_configs_query(ks):
    return f"SELECT configs FROM system_schema.scylla_keyspaces WHERE keyspace_name = '{ks}'"


def table_configs_query(ks, table):
    return f"SELECT configs FROM system_schema.scylla_tables WHERE keyspace_name = '{ks}' AND table_name = '{table}'"


# The CQL BOOLEAN token is case-insensitive but case-preserving, so `= TRUE` reaches the
# registry as "TRUE". Every scope must accept it and persist the canonical lowercase form,
# so that consumers can compare the stored text without re-normalizing it.
def test_cluster_config_boolean_value_is_case_insensitive_and_stored_canonically(cql, scylla_only):
    with new_config_test_keyspace(cql) as ks, cluster_config_cleanup(cql):
        cql.execute(f"CREATE TABLE {ks}.tbl (pk int PRIMARY KEY)")

        cql.execute("ALTER CLUSTER WITH auto_repair_enabled = TRUE")
        assert fetch_configs(cql, cluster_configs_query) == [{'auto_repair_enabled': 'true'}]

        cql.execute(f"ALTER KEYSPACE {ks} WITH auto_repair_enabled = False")
        assert fetch_configs(cql, keyspace_configs_query(ks)) == [{'auto_repair_enabled': 'false'}]

        cql.execute(f"ALTER TABLE {ks}.tbl WITH auto_repair_enabled = TrUe")
        assert fetch_configs(cql, table_configs_query(ks, 'tbl')) == [{'auto_repair_enabled': 'true'}]

        # NULL removal stays case-insensitive too.
        cql.execute(f"ALTER TABLE {ks}.tbl WITH auto_repair_enabled = NULL")
        assert fetch_configs(cql, table_configs_query(ks, 'tbl')) == [None]


# The grammar accepts `<ident> = <mapLiteral>` for any property name, so a map value must
# surface as a CQL error rather than escaping as std::bad_variant_access (which the client
# would see as a generic ServerError).
def test_cluster_config_rejects_map_value_with_cql_error(cql, scylla_only):
    with new_config_test_keyspace(cql) as ks:
        cql.execute(f"CREATE TABLE {ks}.tbl (pk int PRIMARY KEY)")

        with pytest.raises(SyntaxException):
            cql.execute(f"ALTER TABLE {ks}.tbl WITH auto_repair_enabled = {{'a': 'b'}}")
        with pytest.raises(SyntaxException):
            cql.execute(f"ALTER KEYSPACE {ks} WITH auto_repair_enabled = {{'a': 'b'}}")
        with pytest.raises(SyntaxException):
            cql.execute(f"CREATE TABLE {ks}.tbl2 (pk int PRIMARY KEY) WITH auto_repair_enabled = {{'a': 'b'}}")


# A non-boolean value for a boolean-typed option must be rejected at every scope.
def test_cluster_config_rejects_invalid_boolean_value(cql, scylla_only):
    with new_config_test_keyspace(cql) as ks, cluster_config_cleanup(cql):
        cql.execute(f"CREATE TABLE {ks}.tbl (pk int PRIMARY KEY)")

        with pytest.raises(InvalidRequest):
            cql.execute("ALTER CLUSTER WITH auto_repair_enabled = 'yes'")
        with pytest.raises(ConfigurationException):
            cql.execute(f"ALTER KEYSPACE {ks} WITH auto_repair_enabled = 'yes'")
        with pytest.raises(ConfigurationException):
            cql.execute(f"ALTER TABLE {ks}.tbl WITH auto_repair_enabled = 'yes'")


# auto_repair_threshold_in_seconds must be 0 or positive at every scope; 0 itself is accepted.
def test_cluster_config_rejects_negative_auto_repair_threshold(cql, scylla_only):
    with new_config_test_keyspace(cql) as ks, cluster_config_cleanup(cql):
        cql.execute(f"CREATE TABLE {ks}.tbl (pk int PRIMARY KEY)")

        with pytest.raises(InvalidRequest, match="between 0 and"):
            cql.execute("ALTER CLUSTER WITH auto_repair_threshold_in_seconds = -5")
        with pytest.raises(ConfigurationException, match="between 0 and"):
            cql.execute(f"ALTER KEYSPACE {ks} WITH auto_repair_threshold_in_seconds = -5")
        with pytest.raises(ConfigurationException, match="between 0 and"):
            cql.execute(f"ALTER TABLE {ks}.tbl WITH auto_repair_threshold_in_seconds = -5")

        cql.execute("ALTER CLUSTER WITH auto_repair_threshold_in_seconds = 0")
        cql.execute("ALTER CLUSTER WITH auto_repair_threshold_in_seconds = null")
        cql.execute(f"ALTER KEYSPACE {ks} WITH auto_repair_threshold_in_seconds = 0")
        cql.execute(f"ALTER TABLE {ks}.tbl WITH auto_repair_threshold_in_seconds = 0")


# `= NULL` removes a stored override; the string literal `= 'null'` is an ordinary value.
# propertyValue renders both as the text "null", so only the parser's null-keyword flag
# tells them apart - without it a quoted 'null' would silently erase the override at the
# table and keyspace scopes instead of being rejected as an invalid boolean (ALTER CLUSTER
# goes through configPropertyValue and has always distinguished the two).
def test_cluster_config_quoted_null_is_a_value_not_the_removal_keyword(cql, scylla_only):
    with new_config_test_keyspace(cql) as ks:
        keyspace_configs = keyspace_configs_query(ks)
        table_configs = table_configs_query(ks, 'tbl')

        cql.execute(f"CREATE TABLE {ks}.tbl (pk int PRIMARY KEY)")
        cql.execute(f"ALTER KEYSPACE {ks} WITH auto_repair_enabled = true")
        cql.execute(f"ALTER TABLE {ks}.tbl WITH auto_repair_enabled = true")

        with pytest.raises(ConfigurationException):
            cql.execute(f"ALTER KEYSPACE {ks} WITH auto_repair_enabled = 'null'")
        with pytest.raises(ConfigurationException):
            cql.execute(f"ALTER TABLE {ks}.tbl WITH auto_repair_enabled = 'null'")
        with pytest.raises(ConfigurationException):
            cql.execute(f"CREATE TABLE {ks}.tbl2 (pk int PRIMARY KEY) WITH auto_repair_enabled = 'null'")

        # The rejected statements left both overrides in place.
        assert fetch_configs(cql, keyspace_configs) == [{'auto_repair_enabled': 'true'}]
        assert fetch_configs(cql, table_configs) == [{'auto_repair_enabled': 'true'}]

        # The bare keyword still removes.
        cql.execute(f"ALTER TABLE {ks}.tbl WITH auto_repair_enabled = null")
        assert fetch_configs(cql, table_configs) == [None]
        assert fetch_configs(cql, keyspace_configs) == [{'auto_repair_enabled': 'true'}]


# CREATE TABLE ... WITH <config_key> = ... must persist the override, not accept it and
# silently drop it. cf_prop_defs::validate() allow-lists registry keys for every statement
# that uses cf_prop_defs, but only ALTER TABLE used to write them, so DESCRIBE output
# (which folds the effective value into CREATE TABLE) could not be replayed without losing
# every table-scope override.
def test_create_table_persists_cluster_config_property(cql, scylla_only):
    with new_config_test_keyspace(cql) as ks:
        cql.execute(f"CREATE TABLE {ks}.tbl (pk int PRIMARY KEY) WITH auto_repair_enabled = TRUE")

        # Stored in the out-of-band configs column, canonicalized to lowercase.
        assert list(cql.execute(f"SELECT configs['auto_repair_enabled'] FROM system_schema.scylla_tables "
                                f"WHERE keyspace_name = '{ks}' AND table_name = 'tbl'")) == [('true',)]

        # A table created without the property stores nothing.
        cql.execute(f"CREATE TABLE {ks}.plain (pk int PRIMARY KEY)")
        assert list(cql.execute(f"SELECT configs['auto_repair_enabled'] FROM system_schema.scylla_tables "
                                f"WHERE keyspace_name = '{ks}' AND table_name = 'plain'")) == [(None,)]


# Regression test for the superuser check on node-oriented ALTER statements: it must be
# awaited, not resolved with a blocking future::get(). With authentication enabled and the
# permissions cache disabled, has_superuser() returns a non-ready future, so a blocking get()
# outside a seastar::thread would abort the node. Exercises both the superuser-allowed path
# (default cassandra user) and the non-superuser-rejected path.
# cqlpy's Scylla already runs with PasswordAuthenticator and CassandraAuthorizer; the
# permissions cache is disabled here via the live-updatable permissions_validity_in_ms.
def test_alter_cluster_superuser_check_is_async_with_auth_enabled(cql, scylla_only):
    with config_value_context(cql, 'permissions_validity_in_ms', '0'), cluster_config_cleanup(cql):
        # Default logged-in user is a superuser: allowed, and must not crash on the async
        # has_superuser() lookup.
        cql.execute("ALTER CLUSTER WITH auto_repair_enabled = true")

        # A non-superuser is rejected with Unauthorized (also via the async path).
        with new_user(cql) as username:
            with new_session(cql, username) as user_session:
                with pytest.raises(Unauthorized):
                    user_session.execute("ALTER CLUSTER WITH auto_repair_enabled = false")


def test_alter_schema_with_persists_scope_configs(cql, scylla_only):
    with new_config_test_keyspace(cql) as ks:
        cql.execute(f"CREATE TABLE {ks}.tbl (pk int PRIMARY KEY, v int)")

        cql.execute(f"ALTER KEYSPACE {ks} WITH auto_repair_enabled = true")
        cql.execute(f"ALTER TABLE {ks}.tbl WITH auto_repair_enabled = false")

        assert fetch_configs(cql, keyspace_configs_query(ks)) == [{'auto_repair_enabled': 'true'}]
        assert fetch_configs(cql, table_configs_query(ks, 'tbl')) == [{'auto_repair_enabled': 'false'}]

        cql.execute(f"ALTER TABLE {ks}.tbl WITH auto_repair_enabled = null")

        assert fetch_configs(cql, keyspace_configs_query(ks)) == [{'auto_repair_enabled': 'true'}]
        assert fetch_configs(cql, table_configs_query(ks, 'tbl')) == [None]


# The create_statement of a single-row DESCRIBE result.
def describe_create_statement(cql, query):
    rows = list(cql.execute(query))
    assert len(rows) == 1
    assert rows[0].create_statement is not None
    return rows[0].create_statement


def test_describe_schema_with_inherited_auto_repair_scope_config(cql, scylla_only):
    with new_config_test_keyspace(cql) as ks, cluster_config_cleanup(cql):
        cql.execute(f"CREATE TABLE {ks}.tbl (pk int PRIMARY KEY)")
        cql.execute("ALTER CLUSTER WITH auto_repair_enabled = true")

        # A live property is emitted only for what is stored at the described object's own
        # scope: nothing is stored at the keyspace or table yet, so the option appears as a
        # commented-out property carrying the effective value, with a trailing provenance
        # comment. The terminating ';' sits on its own line so the trailing comment lexes.
        keyspace_desc = describe_create_statement(cql, f"DESCRIBE ONLY KEYSPACE {ks}")
        assert "\n    AND auto_repair_enabled" not in keyspace_desc
        assert "\n    -- AND auto_repair_enabled = true  -- from cluster (keyspace=NULL, cluster=true)\n;" in keyspace_desc
        assert keyspace_desc.endswith(';')

        table_desc = describe_create_statement(cql, f"DESCRIBE TABLE {ks}.tbl")
        assert "\n    AND auto_repair_enabled" not in table_desc
        assert "\n    -- AND auto_repair_enabled = true  -- from cluster (table=NULL, keyspace=NULL, cluster=true)\n;" in table_desc
        assert table_desc.endswith(';')

        # WITH INTERNALS output is pure replayable CQL: no comment block, and no property
        # either - nothing is stored at table scope, and the cluster-scope override is
        # carried by the ALTER CLUSTER block of DESC SCHEMA instead.
        internals_desc = describe_create_statement(cql, f"DESCRIBE TABLE {ks}.tbl WITH INTERNALS")
        assert "auto_repair_enabled" not in internals_desc

        cql.execute(f"ALTER KEYSPACE {ks} WITH auto_repair_enabled = false")
        keyspace_desc = describe_create_statement(cql, f"DESCRIBE ONLY KEYSPACE {ks}")
        # Now stored at the keyspace itself: live property, annotated with the chain.
        assert "\n    AND auto_repair_enabled = false  -- from keyspace (keyspace=false, cluster=true)\n;" in keyspace_desc
        assert "-- AND auto_repair_enabled" not in keyspace_desc

        table_desc = describe_create_statement(cql, f"DESCRIBE TABLE {ks}.tbl")
        # The table only inherits the keyspace override: commented-out property.
        assert "\n    AND auto_repair_enabled" not in table_desc
        assert "\n    -- AND auto_repair_enabled = false  -- from keyspace (table=NULL, keyspace=false, cluster=true)\n;" in table_desc

        cql.execute(f"ALTER TABLE {ks}.tbl WITH auto_repair_enabled = true")
        table_desc = describe_create_statement(cql, f"DESCRIBE TABLE {ks}.tbl")
        # Now stored at the table itself: live property, annotated with the chain.
        assert ";\n AND auto_repair_enabled" not in table_desc
        assert "\n    AND auto_repair_enabled = true  -- from table (table=true, keyspace=false, cluster=true)\n;" in table_desc
        assert "-- AND auto_repair_enabled" not in table_desc

        # WITH INTERNALS keeps the stored override as a property, still without comments.
        internals_desc = describe_create_statement(cql, f"DESCRIBE TABLE {ks}.tbl WITH INTERNALS")
        assert "auto_repair_enabled = true" in internals_desc
        assert "-- AND auto_repair_enabled" not in internals_desc
        assert "-- from" not in internals_desc

        cql.execute(f"ALTER TABLE {ks}.tbl WITH auto_repair_enabled = null")
        table_desc = describe_create_statement(cql, f"DESCRIBE TABLE {ks}.tbl")
        assert "\n    AND auto_repair_enabled" not in table_desc
        assert "\n    -- AND auto_repair_enabled = false  -- from keyspace (table=NULL, keyspace=false, cluster=true)\n;" in table_desc

        cql.execute(f"ALTER KEYSPACE {ks} WITH auto_repair_enabled = null")
        keyspace_desc = describe_create_statement(cql, f"DESCRIBE ONLY KEYSPACE {ks}")
        assert "\n    AND auto_repair_enabled" not in keyspace_desc
        assert "\n    -- AND auto_repair_enabled = true  -- from cluster (keyspace=NULL, cluster=true)\n;" in keyspace_desc

        table_desc = describe_create_statement(cql, f"DESCRIBE TABLE {ks}.tbl")
        assert "\n    AND auto_repair_enabled" not in table_desc
        assert "\n    -- AND auto_repair_enabled = true  -- from cluster (table=NULL, keyspace=NULL, cluster=true)\n;" in table_desc


# All create_statement cells of a multi-row describe (e.g. DESC SCHEMA), in row order.
def describe_create_statements(cql, query):
    return [row.create_statement for row in cql.execute(query) if row.create_statement is not None]


# The DESC SCHEMA cluster-config block: stored cluster-scope overrides are emitted in all
# tiers - the executable slot is stored-only, so without this block a schema dump would
# silently lose cluster scope. The plain tier leads with it and annotates each statement
# with a trailing provenance comment (and so keeps a final newline, which the COMMENT lexer
# token requires); WITH INTERNALS stays pure CQL and emits it after all keyspaces, leading
# the block of config rows.
def test_describe_schema_emits_cluster_config_block(cql, scylla_only):
    with new_config_test_keyspace(cql) as ks, cluster_config_cleanup(cql):
        cql.execute(f"CREATE TABLE {ks}.tbl (pk int PRIMARY KEY)")

        # Nothing stored at cluster scope: no cluster block at all.
        for stmt in describe_create_statements(cql, "DESCRIBE SCHEMA"):
            assert "ALTER CLUSTER" not in stmt

        cql.execute("ALTER CLUSTER WITH auto_repair_enabled = false")

        schema_stmts = describe_create_statements(cql, "DESCRIBE SCHEMA")
        assert schema_stmts
        assert schema_stmts[0] == "ALTER CLUSTER WITH auto_repair_enabled = false;  -- from cluster (cluster=false)\n"

        internals_rows = [(row.keyspace_name, row.type, row.name, row.create_statement)
                          for row in cql.execute("DESCRIBE SCHEMA WITH INTERNALS")]
        cluster_rows = [i for i, row in enumerate(internals_rows) if row[1] == "cluster_config"]
        assert len(cluster_rows) == 1
        assert internals_rows[cluster_rows[0]] == (None, "cluster_config", "cluster", "ALTER CLUSTER WITH auto_repair_enabled = false;")
        assert all(row[1] not in ("keyspace", "table") for row in internals_rows[cluster_rows[0]:])


# A cluster-scope option that a schema statement needs is not config a restore may apply late
# or skip: CREATE KEYSPACE with object storage fails without object_storage_endpoints. DESC
# SCHEMA WITH INTERNALS takes it out of the cluster_config row and leads the dump with it, in
# a schema_prerequisite row. The plain tier keeps one cluster block, which leads already.
def test_describe_schema_with_internals_leads_with_schema_prerequisites(cql, scylla_only):
    endpoints = '[{"name":"store","type":"gs","uri":"default","credentials_file":"none"}]'
    with new_config_test_keyspace(cql) as ks, cluster_config_cleanup(cql):
        cql.execute(f"CREATE TABLE {ks}.tbl (pk int PRIMARY KEY)")
        cql.execute("ALTER CLUSTER WITH auto_repair_enabled = false")
        cql.execute(f"ALTER CLUSTER WITH object_storage_endpoints = '{endpoints}'")
        try:
            plain = describe_create_statements(cql, "DESCRIBE SCHEMA")[0]
            assert "ALTER CLUSTER WITH auto_repair_enabled = false;" in plain
            assert f"ALTER CLUSTER WITH object_storage_endpoints = '{endpoints}';" in plain

            rows = [(row.keyspace_name, row.type, row.name, row.create_statement)
                    for row in cql.execute("DESCRIBE SCHEMA WITH INTERNALS")]
            assert rows[0] == (None, "schema_prerequisite", "cluster", f"ALTER CLUSTER WITH object_storage_endpoints = '{endpoints}';")
            assert [row for row in rows if row[1] == "cluster_config"] == [
                (None, "cluster_config", "cluster", "ALTER CLUSTER WITH auto_repair_enabled = false;")]
            assert [row[1] for row in rows].count("schema_prerequisite") == 1

            # With no other cluster option stored there is no cluster_config row.
            cql.execute("ALTER CLUSTER WITH auto_repair_enabled = null")
            types = [row.type for row in cql.execute("DESCRIBE SCHEMA WITH INTERNALS")]
            assert types[0] == "schema_prerequisite" and "cluster_config" not in types
        finally:
            cql.execute("ALTER CLUSTER WITH object_storage_endpoints = null")


# DESC SCHEMA WITH INTERNALS emits the config overrides stored at keyspace and table scope
# as standalone keyspace_config and table_config rows, not as properties of the CREATE
# statements, so a restore tool can tell config from schema by the type column alone. Like
# every other row, their name is a single identifier: the keyspace or the table. The rows
# form one block, led by the cluster row and following all keyspaces, since they ALTER the
# objects the CREATE statements create. The per-keyspace and per-table describes keep the
# overrides as properties of the CREATE statements.
def test_describe_schema_with_internals_emits_config_rows(cql, scylla_only):
    config_types = ("cluster_config", "keyspace_config", "table_config")
    def describe(query):
        return [(row.keyspace_name, row.type, row.name, row.create_statement) for row in cql.execute(query)]
    # All config rows must follow all keyspace and table rows.
    def assert_config_rows_trail_schema(rows):
        config_indexes = [i for i, row in enumerate(rows) if row[1] in config_types]
        schema_indexes = [i for i, row in enumerate(rows) if row[1] in ("keyspace", "table")]
        assert config_indexes and schema_indexes
        assert max(schema_indexes) < min(config_indexes)
        assert config_indexes == list(range(min(config_indexes), max(config_indexes) + 1))

    with new_config_test_keyspace(cql) as ks, cluster_config_cleanup(cql), new_user(cql):
        cql.execute(f"CREATE TABLE {ks}.tbl (pk int PRIMARY KEY)")
        cql.execute(f'CREATE TABLE {ks}."Quoted" (pk int PRIMARY KEY)')
        cql.execute(f"CREATE TABLE {ks}.inheriting (pk int PRIMARY KEY)")
        cql.execute("ALTER CLUSTER WITH auto_repair_enabled = true")
        cql.execute(f"ALTER KEYSPACE {ks} WITH auto_repair_enabled = false")
        cql.execute(f"ALTER TABLE {ks}.tbl WITH auto_repair_enabled = true")
        cql.execute(f'ALTER TABLE {ks}."Quoted" WITH auto_repair_enabled = true')

        rows = describe("DESCRIBE SCHEMA WITH INTERNALS")

        # The config rows precede the auth and service level rows, which come last.
        auth_types = ("role", "grant_role", "grant_permission", "service_level", "service_level_attachment")
        auth_indexes = [i for i, row in enumerate(rows) if row[1] in auth_types]
        assert auth_indexes
        assert max(i for i, row in enumerate(rows) if row[1] in config_types) < min(auth_indexes)
        assert auth_indexes == list(range(min(auth_indexes), len(rows)))

        # No config inside the CREATE statements.
        for row in rows:
            if row[1] in ("keyspace", "table"):
                assert "auto_repair_enabled" not in row[3], row

        config_rows = [row for row in rows if row[1] in config_types]
        assert config_rows[0] == (None, "cluster_config", "cluster", "ALTER CLUSTER WITH auto_repair_enabled = true;")
        ks_config_rows = [
            (ks, "keyspace_config", ks, f"ALTER KEYSPACE {ks} WITH auto_repair_enabled = false;"),
            (ks, "table_config", '"Quoted"', f'ALTER TABLE {ks}."Quoted" WITH auto_repair_enabled = true;'),
            (ks, "table_config", "tbl", f"ALTER TABLE {ks}.tbl WITH auto_repair_enabled = true;"),
        ]
        assert [row for row in config_rows if row[0] == ks] == ks_config_rows
        assert_config_rows_trail_schema(rows)

        # The per-keyspace and per-table describes emit no config rows: they keep the
        # overrides stored at each object as properties of its CREATE statement.
        def assert_inline(rows, expected):
            assert [row[1:3] for row in rows] == [row_type_and_name for row_type_and_name, _ in expected]
            for row, (_, option) in zip(rows, expected):
                if option is None:
                    assert "auto_repair_enabled" not in row[3], row
                else:
                    assert option in row[3], row
                assert "-- AND" not in row[3] and "-- from" not in row[3], row
        ks_rows = describe(f"DESCRIBE KEYSPACE {ks} WITH INTERNALS")
        assert not [row for row in ks_rows if row[1] in config_types]
        assert_inline([row for row in ks_rows if row[1] in ("keyspace", "table")], [
            (("keyspace", ks), "auto_repair_enabled = false"),
            (("table", '"Quoted"'), "auto_repair_enabled = true"),
            (("table", "inheriting"), None),
            (("table", "tbl"), "auto_repair_enabled = true"),
        ])
        assert_inline(describe(f"DESCRIBE ONLY KEYSPACE {ks} WITH INTERNALS"), [(("keyspace", ks), "auto_repair_enabled = false")])
        assert_inline(describe(f"DESCRIBE TABLE {ks}.tbl WITH INTERNALS"), [(("table", "tbl"), "auto_repair_enabled = true")])
        assert_inline(describe(f"DESCRIBE TABLE {ks}.inheriting WITH INTERNALS"), [(("table", "inheriting"), None)])

        # Each config statement replays line by line.
        cql.execute(f"ALTER KEYSPACE {ks} WITH auto_repair_enabled = null")
        cql.execute(f'ALTER TABLE {ks}."Quoted" WITH auto_repair_enabled = null')
        for row in ks_config_rows:
            for statement in row[3].splitlines():
                cql.execute(statement)
        assert fetch_configs(cql, keyspace_configs_query(ks)) == [{'auto_repair_enabled': 'false'}]
        assert fetch_configs(cql, table_configs_query(ks, 'Quoted')) == [{'auto_repair_enabled': 'true'}]


# Only DESC SCHEMA WITH INTERNALS emits config rows. Every other form of DESCRIBE that
# describes a keyspace or a table, with or without INTERNALS, keeps the overrides as
# properties of the CREATE statements: live properties for stored overrides and
# commented-out properties for inherited values, both with the provenance trailer, in the
# plain tier, and only the stored overrides, bare, under INTERNALS.
def test_describe_keeps_config_inline_except_schema_with_internals(cql, scylla_only):
    config_types = ("cluster_config", "keyspace_config", "table_config")
    def describe(query):
        return [(row.keyspace_name, row.type, row.name, row.create_statement) for row in cql.execute(query)]
    def schema_rows(rows, ks):
        return {(row[1], row[2]): row[3] for row in rows if row[0] == ks and row[1] in ("keyspace", "table")}

    with new_config_test_keyspace(cql) as ks, cluster_config_cleanup(cql):
        cql.execute(f"CREATE TABLE {ks}.tbl (pk int PRIMARY KEY)")
        cql.execute(f"CREATE TABLE {ks}.inheriting (pk int PRIMARY KEY)")
        cql.execute("ALTER CLUSTER WITH auto_repair_enabled = true")
        cql.execute(f"ALTER KEYSPACE {ks} WITH auto_repair_enabled = false")
        cql.execute(f"ALTER TABLE {ks}.tbl WITH auto_repair_enabled = true")

        plain = {
            ("keyspace", ks): "\n    AND auto_repair_enabled = false  -- from keyspace (keyspace=false, cluster=true)\n;",
            ("table", "tbl"): "\n    AND auto_repair_enabled = true  -- from table (table=true, keyspace=false, cluster=true)\n;",
            ("table", "inheriting"): "\n    -- AND auto_repair_enabled = false  -- from keyspace (table=NULL, keyspace=false, cluster=true)\n;",
        }
        internals = {
            ("keyspace", ks): "auto_repair_enabled = false",
            ("table", "tbl"): "auto_repair_enabled = true",
            ("table", "inheriting"): None,
        }
        def check(query, expected_objects, with_internals, cluster_row=False):
            rows = describe(query)
            if cluster_row:
                assert rows[0] == (None, "cluster_config", "cluster",
                                   "ALTER CLUSTER WITH auto_repair_enabled = true;  -- from cluster (cluster=true)\n"), query
                rows = rows[1:]
            assert not [row for row in rows if row[1] in config_types], query
            described = schema_rows(rows, ks)
            assert sorted(described) == sorted(expected_objects), query
            for obj in expected_objects:
                stmt = described[obj]
                if with_internals:
                    if internals[obj] is None:
                        assert "auto_repair_enabled" not in stmt, (query, obj)
                    else:
                        assert internals[obj] in stmt, (query, obj)
                    assert "-- AND" not in stmt and "-- from" not in stmt, (query, obj)
                else:
                    assert plain[obj] in stmt, (query, obj)

        everything = list(plain)
        for internals_suffix, with_internals in (("", False), (" WITH INTERNALS", True)):
            check(f"DESCRIBE KEYSPACE {ks}{internals_suffix}", everything, with_internals)
            check(f"DESCRIBE ONLY KEYSPACE {ks}{internals_suffix}", [("keyspace", ks)], with_internals)
            check(f"DESCRIBE TABLE {ks}.tbl{internals_suffix}", [("table", "tbl")], with_internals)
            check(f"DESCRIBE TABLE {ks}.inheriting{internals_suffix}", [("table", "inheriting")], with_internals)
            # The generic DESCRIBE <name> forms.
            check(f"DESCRIBE {ks}{internals_suffix}", everything, with_internals)
            check(f"DESCRIBE {ks}.tbl{internals_suffix}", [("table", "tbl")], with_internals)
            check(f"DESCRIBE {ks}.inheriting{internals_suffix}", [("table", "inheriting")], with_internals)
        # The plain-tier schema dump: the cluster row leads, the rest stays inline.
        check("DESCRIBE SCHEMA", everything, False, cluster_row=True)


# A CDC log table is described as an informational comment, never as a replayable
# statement, so a direct DESCRIBE of it keeps its config overrides inline in the
# commented-out statement, also WITH INTERNALS, and emits no config row.
def test_describe_cdc_log_table_keeps_config_inline(cql, scylla_only):
    with new_config_test_keyspace(cql) as ks:
        cql.execute(f"CREATE TABLE {ks}.tbl (pk int PRIMARY KEY, v int) WITH cdc = {{'enabled': true}}")
        log = f"{ks}.tbl_scylla_cdc_log"
        cql.execute(f"ALTER TABLE {log} WITH auto_repair_enabled = true")

        rows = list(cql.execute(f"DESCRIBE TABLE {log}"))
        assert [(row.type, row.name) for row in rows] == [("table", "tbl_scylla_cdc_log")]
        assert rows[0].create_statement.startswith("/* Do NOT execute this statement!")
        assert "\n    AND auto_repair_enabled = true  -- from table (table=true, keyspace=NULL, " in rows[0].create_statement

        rows = list(cql.execute(f"DESCRIBE TABLE {log} WITH INTERNALS"))
        assert [(row.type, row.name) for row in rows] == [("table", "tbl_scylla_cdc_log")]
        assert rows[0].create_statement.startswith("/* Do NOT execute this statement!")
        assert "auto_repair_enabled = true" in rows[0].create_statement
        assert "-- from" not in rows[0].create_statement

# Every emitted create_statement must replay verbatim as a single request, comment lines
# included. This is what moving the terminating ';' to its own line buys: the CQL COMMENT
# lexer token needs a newline terminator, so a trailing comment with no final newline
# fails to parse.
def test_describe_config_output_replays_verbatim(cql, scylla_only):
    with new_config_test_keyspace(cql) as ks, cluster_config_cleanup(cql):
        cql.execute(f"CREATE TABLE {ks}.tbl (pk int PRIMARY KEY)")
        cql.execute("ALTER CLUSTER WITH auto_repair_enabled = false")
        cql.execute(f"ALTER TABLE {ks}.tbl WITH auto_repair_enabled = true")

        table_desc = describe_create_statement(cql, f"DESCRIBE TABLE {ks}.tbl")
        assert "\n    AND auto_repair_enabled = true  -- from table (table=true, keyspace=NULL, cluster=false)\n;" in table_desc

        cql.execute(f"DROP TABLE {ks}.tbl")
        cql.execute(table_desc)

        # The replayed CREATE stored the table-scope override again.
        assert list(cql.execute(f"SELECT configs['auto_repair_enabled'] FROM system_schema.scylla_tables "
                                f"WHERE keyspace_name = '{ks}' AND table_name = 'tbl'")) == [('true',)]


# Changes cluster-scope configuration with ALTER CLUSTER while active, and
# restores the original stored cluster-scope value (or its absence) at exit,
# so that the cluster-wide state doesn't leak into other tests.
@contextmanager
def cluster_config_context(cql, option, value):
    rows = list(cql.execute("SELECT configs FROM system_schema.scylla_clusters"))
    original = None
    if rows and rows[0].configs:
        original = rows[0].configs.get(option)
    cql.execute(f"ALTER CLUSTER WITH {option} = {value}")
    try:
        yield
    finally:
        cql.execute(f"ALTER CLUSTER WITH {option} = {original if original is not None else 'null'}")


# The commented-out property is a real, executable property behind its comment marker:
# replaying the describe output as-is stores nothing at the described scope (inheritance
# is preserved), while erasing just the leading "-- " pins the effective value there.
def test_describe_config_uncomment_pins_inherited_value(cql, this_dc, scylla_only):
    with new_test_keyspace(cql, f"WITH replication = {{'class': 'NetworkTopologyStrategy', '{this_dc}': 1}}") as ks:
        table_name = unique_name()
        table = f"{ks}.{table_name}"
        cql.execute(f"CREATE TABLE {table} (pk int PRIMARY KEY)")
        try:
            with cluster_config_context(cql, "auto_repair_enabled", "true"):
                table_desc = describe_create_statement(cql, f"DESCRIBE TABLE {table}")
                commented = "\n    -- AND auto_repair_enabled = true  -- from cluster (table=NULL, keyspace=NULL, cluster=true)"
                pos = table_desc.find(commented)
                assert pos != -1

                # Replaying as-is keeps the table purely inheriting: no stored override.
                cql.execute(f"DROP TABLE {table}")
                cql.execute(table_desc)
                rows = list(cql.execute(f"SELECT configs FROM system_schema.scylla_tables "
                                        f"WHERE keyspace_name = '{ks}' AND table_name = '{table_name}'"))
                assert len(rows) == 1 and not rows[0].configs

                # Erasing the comment marker turns the line into a live property; the trailing
                # provenance stays a valid inline comment. Replaying now pins the value.
                commented_marker = "\n    -- AND"
                pinned_desc = table_desc[:pos] + "\n    AND" + table_desc[pos + len(commented_marker):]
                cql.execute(f"DROP TABLE {table}")
                cql.execute(pinned_desc)
                rows = list(cql.execute(f"SELECT configs['auto_repair_enabled'] FROM system_schema.scylla_tables "
                                        f"WHERE keyspace_name = '{ks}' AND table_name = '{table_name}'"))
                assert [tuple(r) for r in rows] == [("true",)]
        finally:
            cql.execute(f"DROP TABLE IF EXISTS {table}")


TWCS_1_MINUTE = ("compaction = {'class': 'TimeWindowCompactionStrategy', "
                 "'compaction_window_size': '1', 'compaction_window_unit': 'MINUTES'}")

def test_create_twcs_table_no_ttl(cql, test_keyspace, scylla_only):
    tbl = f"{test_keyspace}.{unique_name()}"
    tbl2 = f"{test_keyspace}.{unique_name()}"
    tbl3 = f"{test_keyspace}.{unique_name()}"
    try:
        # Create a TWCS table with no TTL defined
        with config_value_context(cql, 'restrict_twcs_without_default_ttl', 'warn'):
            cql.execute(f"CREATE TABLE {tbl} (a int, b int, PRIMARY KEY (a)) WITH {TWCS_1_MINUTE}")
            # Ensure ALTER TABLE works
            cql.execute(f"ALTER TABLE {tbl} WITH default_time_to_live=60")
            # LiveUpdate and enforce TTL to be defined
            cql.execute("UPDATE system.config SET value='true' WHERE name='restrict_twcs_without_default_ttl'")
            # default_time_to_live option is required
            with pytest.raises(ConfigurationException):
                cql.execute(f"CREATE TABLE {tbl2} (a int, b int, PRIMARY KEY (a)) WITH {TWCS_1_MINUTE}")
            cql.execute(f"CREATE TABLE {tbl2} (a int, b int, PRIMARY KEY (a)) WITH {TWCS_1_MINUTE} AND default_time_to_live=60")
            # default_time_to_live option must not be set to 0.
            with pytest.raises(ConfigurationException):
                cql.execute(f"ALTER TABLE {tbl} WITH default_time_to_live=0")
            # LiveUpdate and disable the check, then try table creation again
            cql.execute("UPDATE system.config SET value='false' WHERE name='restrict_twcs_without_default_ttl'")
            cql.execute(f"CREATE TABLE {tbl3} (a int, b int, PRIMARY KEY (a)) WITH {TWCS_1_MINUTE}")
            # LiveUpdate back, and ensure that unrelated CQL requests are able to get through
            cql.execute("UPDATE system.config SET value='true' WHERE name='restrict_twcs_without_default_ttl'")
            cql.execute(f"ALTER TABLE {tbl3} WITH gc_grace_seconds=0")
    finally:
        for t in [tbl, tbl2, tbl3]:
            cql.execute(f"DROP TABLE IF EXISTS {t}")


TWCS_1_HOUR = ("compaction = {'class': 'TimeWindowCompactionStrategy', "
               "'compaction_window_size': '1', 'compaction_window_unit': 'HOURS'}")

def test_twcs_max_window(cql, test_keyspace, scylla_only):
    tbl = f"{test_keyspace}.{unique_name()}"
    tbl2 = f"{test_keyspace}.{unique_name()}"
    try:
        # Hardcode restriction to max 10 windows
        with config_value_context(cql, 'twcs_max_window_count', '10'):
            # Creating a TWCS table with a large number of windows/buckets should fail
            with pytest.raises(ConfigurationException):
                cql.execute(f"CREATE TABLE {tbl} (a int, b int, PRIMARY KEY (a)) WITH {TWCS_1_HOUR} AND default_time_to_live=86400")
            # However the creation of a table within bounds should succeed
            cql.execute(f"CREATE TABLE {tbl} (a int, b int, PRIMARY KEY (a)) WITH {TWCS_1_HOUR} AND default_time_to_live=36000")
            # LiveUpdate - Disable check. Use the largest default_time_to_live
            # Scylla accepts (max_ttl, 20 years), which is way beyond 10 windows.
            cql.execute("UPDATE system.config SET value='0' WHERE name='twcs_max_window_count'")
            cql.execute(f"CREATE TABLE {tbl2} (a int, b int, PRIMARY KEY (a)) WITH {TWCS_1_HOUR} AND default_time_to_live={max_ttl}")
    finally:
        for t in [tbl, tbl2]:
            cql.execute(f"DROP TABLE IF EXISTS {t}")


def test_twcs_restrictions_mixed(cql, test_keyspace, scylla_only):
    tables = {i: f"{test_keyspace}.{unique_name()}" for i in range(1, 13)}
    def set_max_windows(n):
        cql.execute(f"UPDATE system.config SET value='{n}' WHERE name='twcs_max_window_count'")
    twcs = "{'class': 'TimeWindowCompactionStrategy'}"
    ics = "{'class': 'IncrementalCompactionStrategy'}"
    try:
        # Hardcode restriction to max 10 windows
        with config_value_context(cql, 'twcs_max_window_count', '10'):
            # Scenario 1: STCS->TWCS with no TTL defined
            cql.execute(f"CREATE TABLE {tables[1]} (a int PRIMARY KEY, b int)")
            cql.execute(f"ALTER TABLE {tables[1]} WITH compaction = {twcs}")

            # Scenario 2: STCS->TWCS with small TTL. Note: TWCS default window size is 1 day (86400s)
            cql.execute(f"CREATE TABLE {tables[2]} (a int PRIMARY KEY, b int) WITH default_time_to_live = 60")
            cql.execute(f"ALTER TABLE {tables[2]} WITH compaction = {twcs}")

            # Scenario 3: STCS->TWCS with large TTL value
            cql.execute(f"CREATE TABLE {tables[3]} (a int PRIMARY KEY, b int) WITH default_time_to_live = 8640000")
            with pytest.raises(ConfigurationException):
                cql.execute(f"ALTER TABLE {tables[3]} WITH compaction = {twcs}")

            # Scenario 4: TWCS table with small to large TTL
            cql.execute(f"CREATE TABLE {tables[4]} (a int PRIMARY KEY, b int) WITH compaction = {twcs} AND default_time_to_live = 60")
            with pytest.raises(ConfigurationException):
                cql.execute(f"ALTER TABLE {tables[4]} WITH default_time_to_live = 86400000")

            # Scenario 5: No TTL TWCS to large TTL and then small TTL
            cql.execute(f"CREATE TABLE {tables[5]} (a int PRIMARY KEY, b int) WITH compaction = {twcs}")
            with pytest.raises(ConfigurationException):
                cql.execute(f"ALTER TABLE {tables[5]} WITH default_time_to_live = 86400000")
            cql.execute(f"ALTER TABLE {tables[5]} WITH default_time_to_live = 60")

            # Scenario 6: twcs_max_window_count LiveUpdate - Decrease TTL
            set_max_windows(0)
            cql.execute(f"CREATE TABLE {tables[6]} (a int PRIMARY KEY, b int) WITH compaction = {twcs} AND default_time_to_live = 86400000")
            set_max_windows(50)
            cql.execute(f"ALTER TABLE {tables[6]} WITH default_time_to_live = 60")

            # Scenario 7: twcs_max_window_count LiveUpdate - Switch CompactionStrategy
            set_max_windows(0)
            cql.execute(f"CREATE TABLE {tables[7]} (a int PRIMARY KEY, b int) WITH compaction = {twcs} AND default_time_to_live = 86400000")
            set_max_windows(50)
            cql.execute(f"ALTER TABLE {tables[7]} WITH compaction = {ics}")

            # Scenario 8: No TTL TWCS table to ICS
            cql.execute(f"CREATE TABLE {tables[8]} (a int PRIMARY KEY, b int) WITH compaction = {twcs}")
            cql.execute(f"ALTER TABLE {tables[8]} WITH compaction = {ics}")

            # Scenario 9: Large TTL TWCS table, modify attribute other than compaction and default_time_to_live
            set_max_windows(0)
            cql.execute(f"CREATE TABLE {tables[9]} (a int PRIMARY KEY, b int) WITH compaction = {twcs} AND default_time_to_live = 86400000")
            set_max_windows(50)
            cql.execute(f"ALTER TABLE {tables[9]} WITH gc_grace_seconds = 0")

            # Scenario 10: Large TTL ICS table, fail to switch to TWCS with no TTL
            cql.execute(f"CREATE TABLE {tables[10]} (a int PRIMARY KEY, b int) WITH default_time_to_live = 8640000")
            with pytest.raises(ConfigurationException):
                cql.execute(f"ALTER TABLE {tables[10]} WITH compaction = {twcs}")
            cql.execute(f"ALTER TABLE {tables[10]} WITH compaction = {twcs} AND default_time_to_live = 0")

            # Scenario 11: Ensure default_time_to_live updates reference existing table properties
            cql.execute(f"CREATE TABLE {tables[11]} (a int PRIMARY KEY, b int) WITH compaction = "
                        "{'class': 'TimeWindowCompactionStrategy', 'compaction_window_size': '1', "
                        "'compaction_window_unit': 'MINUTES'} AND default_time_to_live=3000")
            with pytest.raises(ConfigurationException):
                cql.execute(f"ALTER TABLE {tables[11]} WITH default_time_to_live=3600")
            cql.execute(f"ALTER TABLE {tables[11]} WITH compaction = {{'class': 'TimeWindowCompactionStrategy', "
                        "'compaction_window_size': '2', 'compaction_window_unit': 'MINUTES'}")
            cql.execute(f"ALTER TABLE {tables[11]} WITH default_time_to_live=3600")

            # Scenario 12: Ensure that window sizes <= 0 are forbidden
            with pytest.raises(ConfigurationException):
                cql.execute(f"CREATE TABLE {tables[12]} (a int PRIMARY KEY, b int) WITH compaction = "
                            "{'class': 'TimeWindowCompactionStrategy', 'compaction_window_size': '0'}")
            with pytest.raises(ConfigurationException):
                cql.execute(f"CREATE TABLE {tables[12]} (a int PRIMARY KEY, b int) WITH compaction = "
                            "{'class': 'TimeWindowCompactionStrategy', 'compaction_window_size': -65535}")
            cql.execute(f"CREATE TABLE {tables[12]} (a int PRIMARY KEY, b int) WITH compaction = "
                        "{'class': 'TimeWindowCompactionStrategy', 'compaction_window_size': 1}")
            with pytest.raises(ConfigurationException):
                cql.execute(f"ALTER TABLE {tables[12]} WITH compaction = {{'class': 'TimeWindowCompactionStrategy', "
                            "'compaction_window_size': 0}")
    finally:
        for t in tables.values():
            cql.execute(f"DROP TABLE IF EXISTS {t}")


def test_drop_table_with_si_and_mv(cql, this_dc):
    ks = unique_name()
    cql.execute(f"CREATE KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', '{this_dc}': 1}}")
    try:
        tbl = f"{ks}.tbl"
        cql.execute(f"CREATE TABLE {tbl} (a int, b int, c float, PRIMARY KEY (a))")
        cql.execute(f"CREATE INDEX idx1 ON {tbl} (b)")
        cql.execute(f"CREATE INDEX idx2 ON {tbl} (c)")
        cql.execute(f"CREATE MATERIALIZED VIEW {ks}.tbl_view AS SELECT a, c FROM {tbl} WHERE c IS NOT NULL AND a IS NOT NULL PRIMARY KEY (c, a)")
        # dropping a table with materialized views is prohibited
        with pytest.raises(InvalidRequest):
            cql.execute(f"DROP TABLE {tbl}")
        cql.execute(f"DROP MATERIALIZED VIEW {ks}.tbl_view")
        # dropping a table with secondary indexes is fine
        cql.execute(f"DROP TABLE {tbl}")

        cql.execute(f"CREATE TABLE {tbl} (a int, b int, c float, PRIMARY KEY (a))")
        cql.execute(f"CREATE INDEX idx1 ON {tbl} (b)")
        cql.execute(f"CREATE INDEX idx2 ON {tbl} (c)")
        cql.execute(f"CREATE MATERIALIZED VIEW {ks}.tbl_view AS SELECT a, c FROM {tbl} WHERE c IS NOT NULL AND a IS NOT NULL PRIMARY KEY (c, a)")
        # dropping whole keyspace with MV and SI is fine too
        cql.execute(f"DROP KEYSPACE {ks}")
    finally:
        cql.execute(f"DROP KEYSPACE IF EXISTS {ks}")


# The Python driver refuses to send invalid UTF-8 in a text value. This
# fixture monkey-patches the driver's text serializer so that a string
# containing "surrogateescape"-wrapped bytes is sent as those raw bytes,
# allowing tests to bind invalid UTF-8 to text values (including inside
# collections and tuples). See also test_validation.py.
@pytest.fixture
def raw_utf8_serialization(monkeypatch):
    def serialize(ustr, protocol_version):
        return ustr.encode('utf-8', errors='surrogateescape')
    monkeypatch.setattr(cassandra.cqltypes.UTF8Type, 'serialize', staticmethod(serialize))

# A single byte 0xAD - a UTF-8 continuation byte, which is invalid as the
# first byte of a UTF-8 sequence - wrapped so it can be bound using the
# raw_utf8_serialization fixture.
bad_utf8_string = b'\xad'.decode('utf-8', errors='surrogateescape')
# The error message on invalid UTF-8: Scylla prints "Validation failed -
# non-UTF8 character in a UTF8 string", Cassandra prints "String didn't
# validate.". See also test_validation.py.
bad_utf8_error = re.compile('validat', re.IGNORECASE)

def test_list_elements_validation(cql, test_keyspace, raw_utf8_serialization):
    with new_test_table(cql, test_keyspace, "a int, b list<date>, PRIMARY KEY (a)") as tbl:
        with pytest.raises(InvalidRequest):
            cql.execute(f"INSERT INTO {tbl} (a, b) VALUES(1, ['definitely not a date value'])")
        cql.execute(f"INSERT INTO {tbl} (a, b) VALUES(1, ['2015-05-03'])")
    with new_test_table(cql, test_keyspace, "a int, b list<text>, PRIMARY KEY (a)") as tbl2:
        stmt = cql.prepare(f"INSERT INTO {tbl2} (a, b) VALUES(?, ?)")
        with pytest.raises(InvalidRequest, match=bad_utf8_error):
            cql.execute(stmt, [1, [bad_utf8_string]])
        cql.execute(stmt, [1, ["proper utf8 string"]])


def test_set_elements_validation(cql, test_keyspace, raw_utf8_serialization):
    with new_test_table(cql, test_keyspace, "a int, b set<date>, PRIMARY KEY (a)") as tbl:
        with pytest.raises(InvalidRequest):
            cql.execute(f"INSERT INTO {tbl} (a, b) VALUES(1, {{'definitely not a date value'}})")
        cql.execute(f"INSERT INTO {tbl} (a, b) VALUES(1, {{'2015-05-03'}})")
    with new_test_table(cql, test_keyspace, "a int, b set<text>, PRIMARY KEY (a)") as tbl2:
        stmt = cql.prepare(f"INSERT INTO {tbl2} (a, b) VALUES(?, ?)")
        with pytest.raises(InvalidRequest, match=bad_utf8_error):
            cql.execute(stmt, [1, {bad_utf8_string}])
        cql.execute(stmt, [1, {"proper utf8 string"}])


def test_map_elements_validation(cql, test_keyspace, raw_utf8_serialization):
    with new_test_table(cql, test_keyspace, "a int, b map<date, date>, PRIMARY KEY (a)") as tbl:
        def test_inline(value, should_throw):
            cql1 = f"INSERT INTO {tbl} (a, b) VALUES(1, {{'2010-10-10' : '{value}'}})"
            cql2 = f"INSERT INTO {tbl} (a, b) VALUES(1, {{'{value}' : '2010-10-10'}})"
            if should_throw:
                with pytest.raises(InvalidRequest):
                    cql.execute(cql1)
                with pytest.raises(InvalidRequest):
                    cql.execute(cql2)
            else:
                cql.execute(cql1)
                cql.execute(cql2)
        test_inline("definitely not a date value", True)
        test_inline("2015-05-03", False)
    with new_test_table(cql, test_keyspace, "a int, b map<text, text>, PRIMARY KEY (a)") as tbl2:
        stmt = cql.prepare(f"INSERT INTO {tbl2} (a, b) VALUES(?, ?)")
        def test_bind(value, should_throw):
            for m in [{value: "foo"}, {"foo": value}]:
                if should_throw:
                    with pytest.raises(InvalidRequest, match=bad_utf8_error):
                        cql.execute(stmt, [1, m])
                else:
                    cql.execute(stmt, [1, m])
        test_bind(bad_utf8_string, True)
        test_bind("proper utf8 string", False)


def test_in_clause_validation(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p1 int, c1 int, r1 date, PRIMARY KEY (p1, c1, r1)") as tbl:
        with pytest.raises(InvalidRequest):
            cql.execute(f"SELECT r1 FROM {tbl} WHERE (c1,r1) IN ((1, 'definitely not a date value')) ALLOW FILTERING")
        cql.execute(f"SELECT r1 FROM {tbl} WHERE (c1,r1) IN ((1, '2015-05-03')) ALLOW FILTERING")

# Like test_in_clause_validation, but with invalid UTF-8 in a bound IN list.
# Cassandra 6 reports this as a server error (an unhandled MarshalException)
# instead of an invalid request (CASSANDRA-21902), which Cassandra 5 didn't do.
def test_in_clause_validation_bind_utf8(cql, test_keyspace, raw_utf8_serialization, cassandra_6_bug):
    with new_test_table(cql, test_keyspace, "p1 int, c1 int, r1 text, PRIMARY KEY (p1, c1, r1)") as tbl2:
        stmt = cql.prepare(f"SELECT r1 FROM {tbl2} WHERE (c1,r1) IN ? ALLOW FILTERING")
        with pytest.raises(InvalidRequest, match=bad_utf8_error):
            cql.execute(stmt, [[(2, bad_utf8_string)]])
        cql.execute(stmt, [[(2, "proper utf8 string")]])


# This test is Scylla-only because it checks Scylla's default limits on the
# size of the cartesian product of IN restrictions. Cassandra has a similar
# guardrail (in_select_cartesian_product_fail_threshold), but it is disabled
# by default.
def test_in_clause_cartesian_product_limits(cql, test_keyspace, scylla_only):
    # These limits are the defaults of max_partition_key_restrictions_per_query
    # and max_clustering_key_restrictions_per_query (100). Scylla reports
    # exceeding them as a generic server error (the C++ test just expects
    # std::runtime_error), which older drivers wrap in NoHostAvailable.
    with new_test_table(cql, test_keyspace, "pk1 int, pk2 int, PRIMARY KEY ((pk1, pk2))") as tab1:
        # 100 partitions, should pass
        cql.execute(f"SELECT * FROM {tab1} WHERE pk1 IN (0, 1, 2, 3, 4, 5, 6, 7, 8, 9)"
                    "                           AND pk2 IN (0, 1, 2, 3, 4, 5, 6, 7, 8, 9)")
        # 110 partitions, should fail
        with assert_server_error(match="is greater than maximum 100"):
            cql.execute(f"SELECT * FROM {tab1} WHERE pk1 IN (0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10)"
                        "                          AND pk2 IN (0, 1, 2, 3, 4, 5, 6, 7, 8, 9)")

    with new_test_table(cql, test_keyspace, "pk1 int, ck1 int, ck2 int, PRIMARY KEY (pk1, ck1, ck2)") as tab2:
        # 100 clustering rows, should pass
        cql.execute(f"SELECT * FROM {tab2} WHERE pk1 = 1"
                    "                          AND ck1 IN (0, 1, 2, 3, 4, 5, 6, 7, 8, 9)"
                    "                          AND ck2 IN (0, 1, 2, 3, 4, 5, 6, 7, 8, 9)")
        # 110 clustering rows, should fail
        with assert_server_error(match="is greater than maximum 100"):
            cql.execute(f"SELECT * FROM {tab2} WHERE pk1 = 1"
                        "                           AND ck1 IN (0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10)"
                        "                           AND ck2 IN (0, 1, 2, 3, 4, 5, 6, 7, 8, 9)")

    def make_tuple(count):
        return "(" + ",".join(str(i) for i in range(count)) + ")"
    with new_test_table(cql, test_keyspace, "pk1 int, ck1 int, PRIMARY KEY (pk1, ck1)") as tab3:
        # tuple with 100 keys, should pass
        cql.execute(f"SELECT * FROM {tab3} WHERE pk1 IN {make_tuple(100)}")
        cql.execute(f"SELECT * FROM {tab3} WHERE pk1 = 1 AND ck1 IN {make_tuple(100)}")
        # tuple with 101 keys, should fail
        with assert_server_error(match="is greater than maximum 100"):
            cql.execute(f"SELECT * FROM {tab3} WHERE pk1 IN {make_tuple(101)}")
        with assert_server_error(match="is greater than maximum 100"):
            cql.execute(f"SELECT * FROM {tab3} WHERE pk1 = 3 AND ck1 IN {make_tuple(101)}")


def test_tuple_elements_validation(cql, test_keyspace, raw_utf8_serialization):
    with new_test_table(cql, test_keyspace, "a int, b tuple<int, date>, PRIMARY KEY (a)") as tbl:
        with pytest.raises(InvalidRequest):
            cql.execute(f"INSERT INTO {tbl} (a, b) VALUES(1, (1, 'definitely not a date value'))")
        cql.execute(f"INSERT INTO {tbl} (a, b) VALUES(1, (1, '2015-05-03'))")
    with new_test_table(cql, test_keyspace, "a int, b tuple<int, text>, PRIMARY KEY (a)") as tbl2:
        stmt = cql.prepare(f"INSERT INTO {tbl2} (a, b) VALUES(?, ?)")
        with pytest.raises(InvalidRequest, match=bad_utf8_error):
            cql.execute(stmt, [1, (2, bad_utf8_string)])
        cql.execute(stmt, [1, (2, "proper utf8 string")])


def test_vector_elements_validation(cql, test_keyspace, raw_utf8_serialization):
    with new_test_table(cql, test_keyspace, "a int, b vector<date, 1>, PRIMARY KEY (a)") as tbl:
        with pytest.raises(InvalidRequest):
            cql.execute(f"INSERT INTO {tbl} (a, b) VALUES(1, ['definitely not a date value'])")
        cql.execute(f"INSERT INTO {tbl} (a, b) VALUES(1, ['2015-05-03'])")
    with new_test_table(cql, test_keyspace, "a int, b vector<text, 1>, PRIMARY KEY (a)") as tbl2:
        stmt = cql.prepare(f"INSERT INTO {tbl2} (a, b) VALUES(?, ?)")
        with pytest.raises(InvalidRequest, match=bad_utf8_error):
            cql.execute(stmt, [1, [bad_utf8_string]])
        cql.execute(stmt, [1, ["proper utf8 string"]])


# Reproduces #4209
# Bind variables inside a collection literal (e.g., [(?,9999)]) are a Scylla
# extension - Cassandra rejects them with "bind variables are not supported
# inside collection literals".
def test_list_of_tuples_with_bound_var(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, c1 list<frozen<tuple<int,int>>>") as cf:
        cql.prepare(f"update {cf} SET c1 = c1 + [(?,9999)] where pk = 999")


# Bind variables inside a collection literal (e.g., [997, ?]) are a Scylla
# extension - Cassandra rejects them with "bind variables are not supported
# inside collection literals".
def test_bound_var_in_collection_literal(cql, test_keyspace, monkeypatch, scylla_only):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, c1 list<int>") as list_t, \
         new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, c1 set<int>") as set_t, \
         new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, c1 map<int, int>") as map_t:
        insert_list = cql.prepare(f"insert into {list_t} (pk, c1) values (112, [997, ?])")
        insert_set = cql.prepare(f"insert into {set_t} (pk, c1) values (112, {{997, ?}})")
        insert_map_key = cql.prepare(f"insert into {map_t} (pk, c1) values (112, {{997: 112, ?: 112}})")
        insert_map_value = cql.prepare(f"insert into {map_t} (pk, c1) values (112, {{997: 112, 112: ?}})")
        with pytest.raises(SyntaxException):
            cql.prepare(f"insert into {map_t} (pk, c1) values (112, {{997: 112, ?}})")

        for stmt in [insert_list, insert_set, insert_map_key, insert_map_value]:
            # Null value is not allowed as a collections element
            with pytest.raises(InvalidRequest):
                cql.execute(stmt, [None])

            # Check if types mismatch is detected: send a 2-byte smallint
            # where a 4-byte int is expected. The driver serializes according
            # to the prepared metadata, so we override the int serializer.
            with monkeypatch.context() as m:
                m.setattr(cassandra.cqltypes.Int32Type, 'serialize',
                          staticmethod(lambda val, protocol_version: struct.pack('>h', val)))
                with pytest.raises(InvalidRequest):
                    cql.execute(stmt, [1])

            with pytest.raises(InvalidRequest):
                cql.execute(stmt, [UNSET_VALUE])

            # Inserting a valid value has to be successful
            cql.execute(stmt, [2])


# The number of distinct values in a list is limited. Test the limit.
def test_list_append_limit(cql, test_keyspace, scylla_only):
    # utils::UUID_gen::SUBMICRO_LIMIT
    SUBMICRO_LIMIT = 1 << 17
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, l list<int>") as t:
        value_list = ",".join(["0"] * (SUBMICRO_LIMIT + 1))
        with pytest.raises(InvalidRequest):
            cql.execute(f"UPDATE {t} SET l = l + [{value_list}] WHERE pk = 0")


def test_insert_statement(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p1 varchar, c1 int, r1 int, PRIMARY KEY (p1, c1)") as cf:
        cql.execute(f"insert into {cf} (p1, c1, r1) values ('key1', 1, 100)")
        assert list(cql.execute(f"select r1 from {cf} where p1 = 'key1' and c1 = 1")) == [(100,)]
        cql.execute(f"update {cf} set r1 = 66 where p1 = 'key1' and c1 = 1")
        assert list(cql.execute(f"select r1 from {cf} where p1 = 'key1' and c1 = 1")) == [(66,)]


def test_select_statement(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p1 varchar, c1 int, c2 int, r1 int, PRIMARY KEY (p1, c1, c2)") as cf:
        cql.execute(f"insert into {cf} (p1, c1, c2, r1) values ('key1', 1, 2, 3)")
        cql.execute(f"insert into {cf} (p1, c1, c2, r1) values ('key2', 1, 2, 13)")
        cql.execute(f"insert into {cf} (p1, c1, c2, r1) values ('key3', 1, 2, 23)")
        # Test wildcard
        assert list(cql.execute(f"select * from {cf} where p1 = 'key1' and c2 = 2 and c1 = 1")) == [('key1', 1, 2, 3)]
        # Test with only regular column
        assert list(cql.execute(f"select r1 from {cf} where p1 = 'key1' and c2 = 2 and c1 = 1")) == [(3,)]
        # Test full partition range, singular clustering range
        assert sorted(cql.execute(f"select * from {cf} where c1 = 1 and c2 = 2 allow filtering")) == [
            ('key1', 1, 2, 3), ('key2', 1, 2, 13), ('key3', 1, 2, 23)]


def test_cassandra_stress_like_write_and_read(cql, test_keyspace):
    values = [
        "8f75da6b3dcec90c8a404fb9a5f6b0621e62d39c69ba5758e5f41b78311fbb26cc7a",
        "a8761a2127160003033a8f4f3d1069b7833ebe24ef56b3beee728c2b686ca516fa51",
        "583449ce81bfebc2e1a695eb59aad5fcc74d6d7311fc6197b10693e1a161ca2e1c64",
        "62bcb1dbc0ff953abc703bcb63ea954f437064c0c45366799658bd6b91d0f92908d7",
        "222fcbe31ffa1e689540e1499b87fa3f9c781065fccd10e4772b4c7039c2efd0fb27",
    ]
    with new_test_table(cql, test_keyspace, '"KEY" blob PRIMARY KEY, "C0" blob, "C1" blob, "C2" blob, "C3" blob, "C4" blob') as cf:
        keys = [f"0xdeadbeefcafebabe{suffix:02d}" for suffix in range(10)]
        # The C++ test issues the writes (and then the reads) in parallel
        futures = [cql.execute_async(
            f'UPDATE {cf} SET "C0" = 0x{values[0]}, "C1" = 0x{values[1]}, "C2" = 0x{values[2]}, '
            f'"C3" = 0x{values[3]}, "C4" = 0x{values[4]} WHERE "KEY"={key}') for key in keys]
        for f in futures:
            f.result()
        futures = [cql.execute_async(f'select "C0", "C1", "C2", "C3", "C4" from {cf} where "KEY" = {key}') for key in keys]
        for f in futures:
            assert list(f.result()) == [tuple(bytes.fromhex(v) for v in values)]


def test_range_queries(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "k blob, c0 blob, c1 blob, v blob, PRIMARY KEY (k, c0, c1)") as cf:
        for v, c0, c1 in [(1, 1, 1), (2, 1, 2), (3, 1, 3), (4, 2, 2), (5, 2, 3), (6, 2, 4), (7, 3, 4), (8, 3, 5)]:
            cql.execute(f"update {cf} set v = 0x{v:02x} where k = 0x00 and c0 = 0x{c0:02x} and c1 = 0x{c1:02x}")
        def check(where, expected):
            assert list(cql.execute(f"select v from {cf} where k = 0x00{where}")) == [(bytes([v]),) for v in expected]
        check("", [1, 2, 3, 4, 5, 6, 7, 8])
        check(" and c0 = 0x02 allow filtering", [4, 5, 6])
        check(" and c0 > 0x02 allow filtering", [7, 8])
        check(" and c0 >= 0x02 allow filtering", [4, 5, 6, 7, 8])
        check(" and c0 >= 0x02 and c0 < 0x03 allow filtering", [4, 5, 6])
        check(" and c0 > 0x02 and c0 <= 0x03 allow filtering", [7, 8])
        check(" and c0 >= 0x02 and c0 <= 0x02 allow filtering", [4, 5, 6])
        check(" and c0 < 0x02 allow filtering", [1, 2, 3])
        check(" and c0 = 0x02 and c1 > 0x02 allow filtering", [5, 6])
        check(" and c0 = 0x02 and c1 >= 0x02 and c1 <= 0x02 allow filtering", [4])


def test_ordering_of_composites_with_variable_length_components(cql, test_keyspace):
    # We need more than one clustering column so that the single-element tuple format optimisation doesn't kick in
    with new_test_table(cql, test_keyspace, "k blob, c0 blob, c1 blob, v blob, PRIMARY KEY (k, c0, c1)") as cf:
        cql.execute(f"update {cf} set v = 0x01 where k = 0x00 and c0 = 0x0001 and c1 = 0x00")
        cql.execute(f"update {cf} set v = 0x02 where k = 0x00 and c0 = 0x03 and c1 = 0x00")
        cql.execute(f"update {cf} set v = 0x03 where k = 0x00 and c0 = 0x035555 and c1 = 0x00")
        cql.execute(f"update {cf} set v = 0x04 where k = 0x00 and c0 = 0x05 and c1 = 0x00")
        assert list(cql.execute(f"select v from {cf} where k = 0x00 allow filtering")) == [
            (b'\x01',), (b'\x02',), (b'\x03',), (b'\x04',)]


def test_query_with_static_columns(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "k blob, c blob, v blob, s1 blob static, s2 blob static, primary key (k, c)") as cf:
        cql.execute(f"update {cf} set s1 = 0x01 where k = 0x00")
        cql.execute(f"update {cf} set v = 0x02 where k = 0x00 and c = 0x01")
        cql.execute(f"update {cf} set v = 0x03 where k = 0x00 and c = 0x02")
        assert list(cql.execute(f"select s1, v from {cf}")) == [(b'\x01', b'\x02'), (b'\x01', b'\x03')]
        assert list(cql.execute(f"select s1 from {cf}")) == [(b'\x01',), (b'\x01',)]
        assert list(cql.execute(f"select s1 from {cf} limit 1")) == [(b'\x01',)]
        assert list(cql.execute(f"select s1, v from {cf} limit 1")) == [(b'\x01', b'\x02')]
        cql.execute(f"update {cf} set v = null where k = 0x00 and c = 0x02")
        assert list(cql.execute(f"select s1 from {cf}")) == [(b'\x01',)]
        cql.execute(f"insert into {cf} (k, c) values (0x00, 0x02)")
        assert list(cql.execute(f"select s1 from {cf}")) == [(b'\x01',), (b'\x01',)]
        # Try 'in' restriction out
        assert list(cql.execute(f"select s1, v from {cf} where k = 0x00 and c in (0x01, 0x02)")) == [
            (b'\x01', b'\x02'), (b'\x01', None)]
        # Verify that limit is respected for multiple clustering ranges and that static columns
        # are populated when limit kicks in.
        assert list(cql.execute(f"select s1, v from {cf} where k = 0x00 and c in (0x01, 0x02) limit 1")) == [
            (b'\x01', b'\x02')]


def test_insert_without_clustering_key(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "k blob, v blob, primary key (k)") as cf:
        cql.execute(f"insert into {cf} (k) values (0x01)")
        assert list(cql.execute(f"select * from {cf}")) == [(b'\x01', None)]
        assert list(cql.execute(f"select k from {cf}")) == [(b'\x01',)]


def test_limit_is_respected_across_partitions(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "k blob, c blob, v blob, s1 blob static, primary key (k, c)") as cf:
        cql.execute(f"update {cf} set s1 = 0x01 where k = 0x01")
        cql.execute(f"update {cf} set s1 = 0x02 where k = 0x02")
        # Determine partition order
        keys = [row.k for row in cql.execute(f"select k from {cf}")]
        assert len(keys) == 2
        k1, k2 = keys
        # Note that s1 happens to have the same value as k in every partition
        assert list(cql.execute(f"select s1 from {cf} limit 1")) == [(k1,)]
        assert list(cql.execute(f"select s1 from {cf} limit 2")) == [(k1,), (k2,)]
        cql.execute(f"update {cf} set s1 = null where k = 0x{k1.hex()}")
        assert list(cql.execute(f"select s1 from {cf} limit 1")) == [(k2,)]
        cql.execute(f"update {cf} set s1 = null where k = 0x{k2.hex()}")
        assert list(cql.execute(f"select s1 from {cf} limit 1")) == []


def test_partitions_have_consistent_ordering_in_range_query(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "k blob, v int, primary key (k)") as cf:
        cql.execute("begin unlogged batch \n" +
                    "".join(f"  insert into {cf} (k, v) values (0x0{i}, 0); \n" for i in range(1, 7)) +
                    "apply batch;")
        # Determine partition order
        keys = [row.k for row in cql.execute(f"select k from {cf}")]
        assert len(keys) == 6
        for limit in range(1, 7):
            assert list(cql.execute(f"select k from {cf} limit {limit}")) == [(k,) for k in keys[:limit]]


def test_partition_range_queries_with_bounds(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "k blob, v int, primary key (k)") as cf:
        cql.execute("begin unlogged batch \n" +
                    "".join(f"  insert into {cf} (k, v) values (0x0{i}, 0); \n" for i in range(1, 6)) +
                    "apply batch;")
        # Determine partition order
        rows = list(cql.execute(f"select k, token(k) from {cf}"))
        keys = [r[0] for r in rows]
        tokens = [r[1] for r in rows]
        assert len(keys) == 5
        def check(where, expected):
            assert list(cql.execute(f"select k from {cf} where {where}")) == [(k,) for k in expected]
        check(f"token(k) > {tokens[1]}", keys[2:5])
        check(f"token(k) >= {tokens[1]}", keys[1:5])
        check(f"token(k) > {tokens[1]} and token(k) < {tokens[4]}", keys[2:4])
        check(f"token(k) < {tokens[3]}", keys[0:3])
        check(f"token(k) = {tokens[3]}", [keys[3]])
        check(f"token(k) < {tokens[3]} and token(k) > {tokens[3]}", [])
        check(f"token(k) >= {tokens[4]} and token(k) <= {tokens[2]}", [])
        min_token = -2**63
        check(f"token(k) > {min_token} and token (k) < {min_token}", keys)


def test_deletion_scenarios(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "k blob, c blob, v blob, primary key (k, c)") as cf:
        def select_v():
            return list(cql.execute(f"select v from {cf}"))
        cql.execute(f"insert into {cf} (k, c, v) values (0x00, 0x05, 0x01) using timestamp 1")
        assert select_v() == [(b'\x01',)]
        cql.execute(f"update {cf} using timestamp 2 set v = null where k = 0x00 and c = 0x05")
        assert select_v() == [(None,)]
        # same tampstamp, dead cell wins
        cql.execute(f"update {cf} using timestamp 2 set v = 0x02 where k = 0x00 and c = 0x05")
        assert select_v() == [(None,)]
        cql.execute(f"update {cf} using timestamp 3 set v = 0x02 where k = 0x00 and c = 0x05")
        assert select_v() == [(b'\x02',)]
        # same timestamp, greater value wins
        cql.execute(f"update {cf} using timestamp 3 set v = 0x03 where k = 0x00 and c = 0x05")
        assert select_v() == [(b'\x03',)]
        # same tampstamp, delete whole row, delete should win
        cql.execute(f"delete from {cf} using timestamp 3 where k = 0x00 and c = 0x05")
        assert select_v() == []
        # same timestamp, update should be shadowed by range tombstone
        cql.execute(f"update {cf} using timestamp 3 set v = 0x04 where k = 0x00 and c = 0x05")
        assert select_v() == []
        cql.execute(f"update {cf} using timestamp 4 set v = 0x04 where k = 0x00 and c = 0x05")
        assert select_v() == [(b'\x04',)]
        # deleting an orphan cell (row is considered as deleted) yields no row
        cql.execute(f"update {cf} using timestamp 5 set v = null where k = 0x00 and c = 0x05")
        assert select_v() == []


def test_range_deletion_scenarios(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int, c int, v text, primary key (p, c)") as cf:
        for i in range(10):
            cql.execute(f"insert into {cf} (p, c, v) values (1, {i}, 'abc')")

        cql.execute(f"delete from {cf} where p = 1 and c <= 3")
        cql.execute(f"delete from {cf} where p = 1 and c >= 8")

        cql.execute(f"delete from {cf} where p = 1 and c >= 0 and c <= 5")
        assert len(list(cql.execute(f"select * from {cf}"))) == 2
        cql.execute(f"delete from {cf} where p = 1 and c > 3 and c < 10")
        assert len(list(cql.execute(f"select * from {cf}"))) == 0

        cql.execute(f"insert into {cf} (p, c, v) values (1, 1, '1')")
        cql.execute(f"insert into {cf} (p, c, v) values (1, 3, '3')")
        cql.execute(f"delete from {cf} where p = 1 and c >= 2 and c <= 3")
        cql.execute(f"insert into {cf} (p, c, v) values (1, 2, '2')")
        assert len(list(cql.execute(f"select * from {cf}"))) == 2
        cql.execute(f"delete from {cf} where p = 1 and c >= 2 and c <= 3")
        assert list(cql.execute(f"select * from {cf}")) == [(1, 1, '1')]


# Cassandra supports range deletions on COMPACT STORAGE tables, but Scylla
# doesn't, and rejects them (see also testBatchRangeDelete in
# cassandra_tests/validation/operations/compact_storage_test.py).
@pytest.mark.xfail(reason="issue #12471")
def test_range_deletion_scenarios_with_compact_storage(cql, test_keyspace, compact_storage):
    with new_test_table(cql, test_keyspace, "p int, c int, v text, primary key (p, c)", "with compact storage") as table:
        for where, remaining in [("c <= 3", range(4, 10)),
                                 ("c >= 2", range(0, 2)),
                                 ("c > 0 and c <= 3", [0, 4, 5, 6, 7, 8, 9]),
                                 ("c >= 0 and c < 3", range(3, 10)),
                                 ("c > 0 and c < 3", [0, 3, 4, 5, 6, 7, 8, 9]),
                                 ("c >= 1 and c <= 3", [0, 4, 5, 6, 7, 8, 9])]:
            for i in range(10):
                cql.execute(f"insert into {table} (p, c, v) values (1, {i}, 'abc')")
            cql.execute(f"delete from {table} where p = 1 and {where}")
            assert [r.c for r in cql.execute(f"select c from {table} where p = 1")] == list(remaining)


def test_map_insert_update(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p1 varchar primary key, map1 map<int, int>") as table:
        def check(expected):
            assert list(cql.execute(f"select map1 from {table} where p1 = 'key1'")) == [(expected,)]
        cql.execute(f"insert into {table} (p1, map1) values ('key1', {{ 1001: 2001 }})")
        check({1001: 2001})
        cql.execute(f"update {table} set map1[1002] = 2002 where p1 = 'key1'")
        check({1001: 2001, 1002: 2002})
        # overwrite an element
        cql.execute(f"update {table} set map1[1001] = 3001 where p1 = 'key1'")
        check({1001: 3001, 1002: 2002})
        # overwrite whole map
        cql.execute(f"update {table} set map1 = {{1003: 4003}} where p1 = 'key1'")
        check({1003: 4003})
        # overwrite whole map, but bad syntax
        with pytest.raises(InvalidRequest):
            cql.execute(f"update {table} set map1 = {{1003, 4003}} where p1 = 'key1'")
        # overwrite whole map
        cql.execute(f"update {table} set map1 = {{1001: 5001, 1002: 5002, 1003: 5003}} where p1 = 'key1'")
        check({1001: 5001, 1002: 5002, 1003: 5003})
        # discard some keys
        cql.execute(f"update {table} set map1 = map1 - {{1001, 1003, 1005}} where p1 = 'key1'")
        check({1002: 5002})
        assert list(cql.execute(f"select * from {table} where p1 = 'key1'")) == [('key1', {1002: 5002})]
        # overwrite an element
        cql.execute(f"update {table} set map1[1009] = 5009 where p1 = 'key1'")
        # delete a key
        cql.execute(f"delete map1[1002] from {table} where p1 = 'key1'")
        check({1009: 5009})
        cql.execute(f"insert into {table} (p1, map1) values ('key1', null)")
        # An empty non-frozen map is returned as null
        check(None)


def test_set_insert_update(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p1 varchar primary key, set1 set<int>") as table:
        def check(expected):
            assert list(cql.execute(f"select set1 from {table} where p1 = 'key1'")) == [(expected,)]
        cql.execute(f"insert into {table} (p1, set1) values ('key1', {{ 1001 }})")
        check({1001})
        cql.execute(f"update {table} set set1 = set1 + {{ 1002 }} where p1 = 'key1'")
        check({1001, 1002})
        # overwrite an element
        cql.execute(f"update {table} set set1 = set1 + {{ 1001 }} where p1 = 'key1'")
        check({1001, 1002})
        # overwrite entire set
        cql.execute(f"update {table} set set1 = {{ 1007, 1019 }} where p1 = 'key1'")
        check({1007, 1019})
        # discard keys
        cql.execute(f"update {table} set set1 = set1 - {{ 1007, 1008 }} where p1 = 'key1'")
        check({1019})
        assert list(cql.execute(f"select * from {table} where p1 = 'key1'")) == [('key1', {1019})]
        cql.execute(f"update {table} set set1 = set1 + {{ 1009 }} where p1 = 'key1'")
        cql.execute(f"delete set1[1019] from {table} where p1 = 'key1'")
        check({1009})
        cql.execute(f"insert into {table} (p1, set1) values ('key1', null)")
        check(None)
        cql.execute(f"insert into {table} (p1, set1) values ('key1', {{}})")
        # Empty non-frozen set is indistinguishable from NULL
        check(None)


def test_list_insert_update(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p1 varchar primary key, list1 list<int>") as table:
        def check(expected):
            assert list(cql.execute(f"select list1 from {table} where p1 = 'key1'")) == [(expected,)]
        cql.execute(f"insert into {table} (p1, list1) values ('key1', [ 1001 ])")
        check([1001])
        cql.execute(f"update {table} set list1 = [ 1002, 1003 ] where p1 = 'key1'")
        check([1002, 1003])
        cql.execute(f"update {table} set list1[1] = 2003 where p1 = 'key1'")
        check([1002, 2003])
        cql.execute(f"update {table} set list1 = list1 - [1002, 2004] where p1 = 'key1'")
        check([2003])
        assert list(cql.execute(f"select * from {table} where p1 = 'key1'")) == [('key1', [2003])]
        cql.execute(f"update {table} set list1 = [2008, 2009, 2010] where p1 = 'key1'")
        cql.execute(f"delete list1[1] from {table} where p1 = 'key1'")
        check([2008, 2010])
        cql.execute(f"update {table} set list1 = list1 + [2012, 2019] where p1 = 'key1'")
        check([2008, 2010, 2012, 2019])
        cql.execute(f"update {table} set list1 = [2001, 2002] + list1 where p1 = 'key1'")
        check([2001, 2002, 2008, 2010, 2012, 2019])
        cql.execute(f"insert into {table} (p1, list1) values ('key1', null)")
        check(None)
        cql.execute(f"insert into {table} (p1, list1) values ('key1', [])")
        # Empty non-frozen list is indistinguishable from NULL
        check(None)


def test_writetime_and_ttl(cql, test_keyspace):
    the_timestamp = 123456789
    with new_test_table(cql, test_keyspace, "p1 varchar primary key, i int, fc frozen<set<int>>, c set<int>") as table:
        cql.execute(f"insert into {table} (p1, i) values ('key1', 1) using timestamp {the_timestamp}")
        assert list(cql.execute(f"select writetime(i) from {table} where p1 in ('key1')")) == [(the_timestamp,)]
        ts1 = the_timestamp + 1
        cql.execute(f"UPDATE {table} USING TIMESTAMP {ts1} SET fc = {{1}}, c = {{2}} WHERE p1 = 'key1'")
        assert list(cql.execute(f"SELECT writetime(fc) FROM {table}")) == [(ts1,)]


# writetime() of a non-frozen collection is not allowed. Cassandra allows it,
# but returns an array of timestamps where you can't tell which belongs to
# which element, which we consider a Cassandra bug - see CASSANDRA-21240 and
# test_writetime_ttl_whole_collection_forbidden in
# test_select_collection_element.py.
def test_writetime_non_frozen_collection(cql, test_keyspace, cassandra_bug):
    with new_test_table(cql, test_keyspace, "p1 varchar primary key, c set<int>") as table:
        cql.execute(f"UPDATE {table} SET c = {{2}} WHERE p1 = 'key1'")
        with pytest.raises(InvalidRequest):
            cql.execute(f"SELECT writetime(c) FROM {table}")


# max_ttl in Scylla is 20 years (gc_clock.hh)
max_ttl = 20 * 365 * 24 * 60 * 60


def test_time_overflow_with_default_ttl(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p1 varchar primary key, i int", f"with default_time_to_live = {max_ttl}") as table:
        def verify(value, bypass_cache):
            bypass = "bypass cache" if bypass_cache else ""
            assert list(cql.execute(f"select i from {table} where p1 = 'key1' {bypass}")) == [(value,)]
        cql.execute(f"insert into {table} (p1, i) values ('key1', 1)")
        verify(1, False)
        verify(1, True)
        cql.execute(f"update {table} set i = 2 where p1 = 'key1'")
        verify(2, True)
        verify(2, False)


def test_time_overflow_using_ttl(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p1 varchar primary key, i int") as table:
        def verify(key, value, bypass_cache):
            bypass = "bypass cache" if bypass_cache else ""
            assert list(cql.execute(f"select i from {table} where p1 = '{key}' {bypass}")) == [(value,)]
        cql.execute(f"insert into {table} (p1, i) values ('key1', 1) using ttl {max_ttl}")
        verify('key1', 1, False)
        verify('key1', 1, True)
        cql.execute(f"insert into {table} (p1, i) values ('key2', 0)")
        cql.execute(f"update {table} using ttl {max_ttl} set i = 2 where p1 = 'key2'")
        verify('key2', 2, False)
        verify('key1', 1, False)
        verify('key1', 1, True)


def test_batch(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p1 varchar, c1 int, r1 int, PRIMARY KEY (p1, c1)") as table:
        cql.execute(f"""begin unlogged batch
              insert into {table} (p1, c1, r1) values ('key1', 1, 100);
              insert into {table} (p1, c1, r1) values ('key1', 2, 200);
            apply batch;""")
        assert list(cql.execute(f"select r1 from {table} where p1 = 'key1' and c1 = 1")) == [(100,)]
        assert list(cql.execute(f"select r1 from {table} where p1 = 'key1' and c1 = 2")) == [(200,)]


def test_tuples(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "id int primary key, t tuple<int, bigint, text>") as table:
        cql.execute(f"insert into {table} (id, t) values (1, (1001, 2001, 'abc1'))")
        assert list(cql.execute(f"select t from {table} where id = 1")) == [((1001, 2001, 'abc1'),)]
    with new_test_table(cql, test_keyspace, "p1 int PRIMARY KEY, r1 tuple<int, bigint, text>") as table:
        cql.execute(f"insert into {table} (p1, r1) values (1, (1, 2, 'abc'))")
        assert list(cql.execute(f"select * from {table} where p1 = 1")) == [(1, (1, 2, 'abc'))]


def test_vectors(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "id int primary key, v vector<int, 3>") as table:
        cql.execute(f"insert into {table} (id, v) values (1, [1001, 2001, 3001])")
        assert list(cql.execute(f"select v from {table} where id = 1")) == [([1001, 2001, 3001],)]
    with new_test_table(cql, test_keyspace, "p1 int PRIMARY KEY, r1 vector<int, 3>") as table:
        cql.execute(f"insert into {table} (p1, r1) values (1, [1, 2, 3])")
        assert list(cql.execute(f"select * from {table} where p1 = 1")) == [(1, [1, 2, 3])]


def test_vectors_variable_length_elements(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "id int PRIMARY KEY, v vector<text, 2>") as table:
        cql.execute(f"INSERT INTO {table} (id, v) VALUES (1, ['abc', ''])")
        assert list(cql.execute(f"SELECT * FROM {table}")) == [(1, ['abc', ''])]
    with new_test_table(cql, test_keyspace, "id int PRIMARY KEY, v vector<list<int>, 2>") as table:
        cql.execute(f"INSERT INTO {table} (id, v) VALUES (1, [[1, 2], [3, 4, 5]])")
        assert list(cql.execute(f"SELECT * FROM {table}")) == [(1, [[1, 2], [3, 4, 5]])]
    with new_test_table(cql, test_keyspace, "id int PRIMARY KEY, v vector<tuple<int, text>, 2>") as table:
        cql.execute(f"INSERT INTO {table} (id, v) VALUES (1, [(123, 'abc'), (456, '')])")
        assert list(cql.execute(f"SELECT * FROM {table}")) == [(1, [(123, 'abc'), (456, '')])]


# Since durations don't have a well-defined ordering on their semantic value,
# a number of restrictions exist on their use.
def test_duration_restrictions(cql, test_keyspace):
    # Some of the error messages are different in Cassandra, so
    # cassandra_message, if given, is the message expected on Cassandra.
    def validate_request_failure(request, expected_message, cassandra_message=None):
        if cassandra_message and not is_scylla(cql):
            expected_message = cassandra_message
        with pytest.raises(InvalidRequest, match=re.escape(expected_message)):
            cql.execute(request)

    # Disallow "direct" use of durations in ordered collection types to avoid
    # user confusion when their ordering doesn't match expectations.
    my_type = f"{test_keyspace}.{unique_name()}"
    validate_request_failure(f"create type {my_type} (a set<duration>)",
        "Durations are not allowed inside sets: set<duration>")
    validate_request_failure(f"create type {my_type} (a map<duration, int>)",
        "Durations are not allowed as map keys: map<duration, int>")

    # Disallow any type referring to a duration from being used in a primary
    # key of a table or a materialized view.
    my_table = f"{test_keyspace}.{unique_name()}"
    validate_request_failure(f"create table {my_table} (direct_key duration PRIMARY KEY)",
        "duration type is not supported for PRIMARY KEY part direct_key",
        "duration type is not supported for PRIMARY KEY column 'direct_key'")
    validate_request_failure(f"create table {my_table} (collection_key frozen<list<duration>> PRIMARY KEY)",
        "duration type is not supported for PRIMARY KEY part collection_key",
        "duration type is not supported for PRIMARY KEY column 'collection_key'")
    with new_type(cql, test_keyspace, "(span duration)") as my_type0:
        validate_request_failure(f"create table {my_table} (udt_key frozen<{my_type0}> PRIMARY KEY)",
            "duration type is not supported for PRIMARY KEY part udt_key",
            "duration type is not supported for PRIMARY KEY column 'udt_key'")
    validate_request_failure(f"create table {my_table} (tuple_key tuple<int, duration, int> PRIMARY KEY)",
        "duration type is not supported for PRIMARY KEY part tuple_key",
        "duration type is not supported for PRIMARY KEY column 'tuple_key'")
    validate_request_failure(f"create table {my_table} (a int, b duration, PRIMARY KEY ((a), b)) WITH CLUSTERING ORDER BY (b DESC)",
        "duration type is not supported for PRIMARY KEY part b",
        "duration type is not supported for PRIMARY KEY column 'b'")
    with new_test_table(cql, test_keyspace, "key int PRIMARY KEY, name text, span duration") as my_table0:
        my_mv = f"{test_keyspace}.{unique_name()}"
        validate_request_failure(f"create materialized view {my_mv} as select * from {my_table0} primary key (key, span)",
            "Cannot use Duration column 'span' in PRIMARY KEY of materialized view",
            "duration type is not supported for PRIMARY KEY column 'span'")

        # Disallow creating secondary indexes on durations.
        validate_request_failure(f"create index {unique_name()} on {my_table0} (span)",
            "Secondary indexes are not supported on duration columns")

        # Disallow slice-based restrictions and conditions on durations.
        #
        # Note that multi-column restrictions are only supported on clustering
        # columns (which cannot be `duration`) and that multi-column conditions
        # are not supported in the grammar.
        validate_request_failure(f"select * from {my_table0} where key = 0 and span < 3d",
            "Duration type is unordered for span",
            "Slice restrictions are not supported on duration columns")
        validate_request_failure(f"update {my_table0} set name = 'joe' where key = 0 if span >= 5m",
            "Duration type is unordered for span",
            "Slice conditions ( >= ) are not supported on durations")


def test_select_multiple_ranges(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p1 varchar, r1 int, PRIMARY KEY (p1)") as table:
        cql.execute(f"""begin unlogged batch
              insert into {table} (p1, r1) values ('key1', 100);
              insert into {table} (p1, r1) values ('key2', 200);
            apply batch;""")
        assert sorted(cql.execute(f"select r1 from {table} where p1 in ('key1', 'key2')")) == [(100,), (200,)]


def test_validate_keyspace(cql):
    # Keyspace name too long (schema::NAME_LENGTH is 192)
    keyspace_name = 'k' * 193
    with pytest.raises(InvalidRequest):
        cql.execute(f"create keyspace {keyspace_name} with replication = {{ 'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1 }}")
    with pytest.raises(SyntaxException):
        cql.execute("create keyspace ks3-1 with replication = { 'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1 }")
    with pytest.raises(SyntaxException):
        cql.execute(f"create keyspace {unique_name()} with rreplication = {{ 'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1 }}")
    with pytest.raises(InvalidRequest, match="not user-modifiable"):
        cql.execute("create keyspace SyStEm with replication = { 'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1 }")


# In Scylla, a replication strategy class is not mandatory - it defaults to
# NetworkTopologyStrategy (see docs/cql/ddl.rst). Cassandra requires it
# ("Missing replication strategy class"), so this test is Scylla-only.
def test_keyspace_default_replication_class(cql, scylla_only):
    with new_test_keyspace(cql, "with replication = { 'replication_factor' : 1 }") as ks:
        assert cql.execute(f"SELECT replication FROM system_schema.keyspaces WHERE keyspace_name = '{ks}'").one().replication['class'] == 'org.apache.cassandra.locator.NetworkTopologyStrategy'


def test_validate_table(cql, test_keyspace):
    # Table name too long. Scylla's limit is 192 characters (schema::NAME_LENGTH)
    # but Cassandra's is 222 (see also test_name.py), and Cassandra reports
    # this error as a ConfigurationException.
    table_name = 't' * ((192 if is_scylla(cql) else 222) + 1)
    with pytest.raises((InvalidRequest, ConfigurationException)):
        cql.execute(f"create table {test_keyspace}.{table_name} (foo text PRIMARY KEY, bar text)")
    tb = f"{test_keyspace}.{unique_name()}"
    with pytest.raises(InvalidRequest):
        cql.execute(f"create table {tb} (foo text PRIMARY KEY, foo text)")
    with pytest.raises(SyntaxException):
        cql.execute(f"create table {test_keyspace}.tb-1 (foo text PRIMARY KEY, bar text)")
    with pytest.raises(InvalidRequest):
        cql.execute(f"create table {tb} (foo text, bar text)")
    with pytest.raises(InvalidRequest):
        cql.execute(f"create table {tb} (foo text PRIMARY KEY, bar text PRIMARY KEY)")
    with pytest.raises(SyntaxException):
        cql.execute(f"create table {tb} (foo text PRIMARY KEY, bar text) with commment = 'aaaa'")
    with pytest.raises(ConfigurationException):
        cql.execute(f"create table {tb} (foo text PRIMARY KEY, bar text) with min_index_interval = -1")
    with pytest.raises(ConfigurationException):
        cql.execute(f"create table {tb} (foo text PRIMARY KEY, bar text) with min_index_interval = 1024 and max_index_interval = 128")


def get_sstable_compression(cql, table):
    ks, cf = table.split('.')
    return cql.execute(f"SELECT compression FROM system_schema.tables WHERE keyspace_name = '{ks}' AND table_name = '{cf}'").one().compression


# This test is Scylla-only: it uses the old "sstable_compression" option name,
# which current Cassandra no longer supports (it switched to "class", which
# Scylla doesn't support yet - #8948), checks how Scylla stores the options in
# system_schema.tables, and reads Scylla's system.config. The portable part,
# that "compression = { }" disables compression, is checked on both by
# test_sstable_compression.py::test_empty_compression_disables_compression.
def test_table_compression(cql, test_keyspace, scylla_only):
    # Compression disabled with an empty sstable_compression class: the
    # compression options map doesn't have a sstable_compression class.
    with new_test_table(cql, test_keyspace, "foo text PRIMARY KEY, bar text", "with compression = { 'sstable_compression' : '' }") as tb5:
        assert 'sstable_compression' not in get_sstable_compression(cql, tb5)

    tb2 = f"{test_keyspace}.{unique_name()}"
    # An unknown compressor class is rejected. Scylla currently reports it
    # as a generic server error (std::runtime_error thrown from
    # sstables/compressor.cc), which older drivers wrap in NoHostAvailable,
    # so we only check that the request fails with the expected message.
    with pytest.raises(Exception, match="Unknown sstable_compression: LossyCompressor"):
        cql.execute(f"create table {tb2} (foo text PRIMARY KEY, bar text) with compression = {{ 'sstable_compression' : 'LossyCompressor' }}")
    with pytest.raises(ConfigurationException):
        cql.execute(f"create table {tb2} (foo text PRIMARY KEY, bar text) with compression = {{ 'sstable_compression' : 'LZ4Compressor', 'chunk_length_kb' : -1 }}")
    with pytest.raises(ConfigurationException):
        cql.execute(f"create table {tb2} (foo text PRIMARY KEY, bar text) with compression = {{ 'sstable_compression' : 'LZ4Compressor', 'chunk_length_kb' : 3 }}")

    with new_test_table(cql, test_keyspace, "foo text PRIMARY KEY, bar text",
            "with compression = { 'sstable_compression' : 'LZ4Compressor', 'chunk_length_kb' : 2 }") as tb2:
        compression = get_sstable_compression(cql, tb2)
        assert compression['sstable_compression'] == 'org.apache.cassandra.io.compress.LZ4Compressor'
        assert compression['chunk_length_in_kb'] == '2'
    with new_test_table(cql, test_keyspace, "foo text PRIMARY KEY, bar text",
            "with compression = { 'sstable_compression' : 'DeflateCompressor' }") as tb3:
        assert get_sstable_compression(cql, tb3)['sstable_compression'] == 'org.apache.cassandra.io.compress.DeflateCompressor'
    with new_test_table(cql, test_keyspace, "foo text PRIMARY KEY, bar text",
            "with compression = { 'sstable_compression' : 'org.apache.cassandra.io.compress.DeflateCompressor' }") as tb4:
        assert get_sstable_compression(cql, tb4)['sstable_compression'] == 'org.apache.cassandra.io.compress.DeflateCompressor'
    # Default compression comes from the sstable_compression_user_table_options
    # config. (The C++ test also accounted for the sstable_compression_dicts
    # cluster feature, which may downgrade a dictionary compressor to its
    # non-dictionary variant; it is enabled in a normal cluster.)
    with new_test_table(cql, test_keyspace, "foo text PRIMARY KEY, bar text") as tb6:
        default = json.loads(cql.execute("SELECT value FROM system.config WHERE name = 'sstable_compression_user_table_options'").one().value)
        strip_prefix = lambda name: name.removeprefix('org.apache.cassandra.io.compress.')
        assert strip_prefix(get_sstable_compression(cql, tb6)['sstable_compression']) == strip_prefix(default['sstable_compression'])


def test_types(cql, test_keyspace):
    with new_test_table(cql, test_keyspace,
            "a ascii PRIMARY KEY, b bigint, c blob, d boolean, e double, f float, g inet, h int, i text, "
            "j timestamp, k timeuuid, l uuid, m varchar, n varint, o decimal, p tinyint, q smallint, "
            "r date, s time, u duration") as table:
        cql.execute(f"""INSERT INTO {table} (a, b, c, d, e, f, g, h, i, j, k, l, m, n, o, p, q, r, s, u) VALUES (
            'ascii',
            123456789,
            0xdeadbeef,
            true,
            3.14,
            3.14,
            '127.0.0.1',
            3,
            'zażółć gęślą jaźń',
            '2001-10-18 14:15:55.134+0000',
            d2177dd0-eaa2-11de-a572-001b779c76e3,
            d2177dd0-eaa2-11de-a572-001b779c76e3,
            'varchar',
            123,
            1.23,
            3,
            3,
            '1970-01-02',
            '00:00:00.000000001',
            1y2mo3w4d5h6m7s8ms9us10ns
            )""")

        float_3_14 = struct.unpack('f', struct.pack('f', 3.14))[0]
        ts = datetime(2001, 10, 18, 14, 15, 55, 134000)
        uuid = UUID('d2177dd0-eaa2-11de-a572-001b779c76e3')
        ns = 1
        us = 1000 * ns
        ms = 1000 * us
        s = 1000 * ms
        m = 60 * s
        h = 60 * m
        assert list(cql.execute(f"SELECT * FROM {table} WHERE a = 'ascii'")) == [(
            'ascii', 123456789, b'\xde\xad\xbe\xef', True, 3.14, float_3_14, '127.0.0.1', 3,
            'zażółć gęślą jaźń', ts, uuid, uuid, 'varchar', 123, Decimal('1.23'), 3, 3,
            Date(1), Time(1),
            Duration(1 * 12 + 2, 3 * 7 + 4, 5 * h + 6 * m + 7 * s + 8 * ms + 9 * us + 10 * ns))]

        cql.execute(f"""INSERT INTO {table} (a, b, c, d, e, f, g, h, i, j, k, l, m, n, o, p, q, r, s, u) VALUES (
            blobAsAscii(asciiAsBlob('ascii2')),
            blobAsBigint(bigintAsBlob(123456789)),
            bigintAsBlob(12),
            blobAsBoolean(booleanAsBlob(true)),
            blobAsDouble(doubleAsBlob(3.14)),
            blobAsFloat(floatAsBlob(3.14)),
            blobAsInet(inetAsBlob('127.0.0.1')),
            blobAsInt(intAsBlob(3)),
            blobAsText(textAsBlob('zażółć gęślą jaźń')),
            blobAsTimestamp(timestampAsBlob('2001-10-18 14:15:55.134+0000')),
            blobAsTimeuuid(timeuuidAsBlob(d2177dd0-eaa2-11de-a572-001b779c76e3)),
            blobAsUuid(uuidAsBlob(d2177dd0-eaa2-11de-a572-001b779c76e3)),
            blobAsVarchar(varcharAsBlob('varchar')), blobAsVarint(varintAsBlob(123)),
            blobAsDecimal(decimalAsBlob(1.23)),
            blobAsTinyint(tinyintAsBlob(3)),
            blobAsSmallint(smallintAsBlob(3)),
            blobAsDate(dateAsBlob('1970-01-02')),
            blobAsTime(timeAsBlob('00:00:00.000000001')),
            blobAsDuration(durationAsBlob(10y9mo8w7d6h5m4s3ms2us1ns))
            )""")
        assert list(cql.execute(f"SELECT * FROM {table} WHERE a = 'ascii2'")) == [(
            'ascii2', 123456789, bytes.fromhex('000000000000000c'), True, 3.14, float_3_14, '127.0.0.1', 3,
            'zażółć gęślą jaźń', ts, uuid, uuid, 'varchar', 123, Decimal('1.23'), 3, 3,
            Date(1), Time(1),
            Duration(10 * 12 + 9, 8 * 7 + 7, 6 * h + 5 * m + 4 * s + 3 * ms + 2 * us + 1 * ns))]


def test_order_by(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p1 int, c1 int, c2 int, r1 int, r2 int, PRIMARY KEY(p1, c1, c2)") as table:
        def check(where_and_order, expected):
            # ORDER BY with IN on the partition key cannot be paged, so disable
            # paging for all queries here.
            stmt = SimpleStatement(f"select c1, c2, r1 from {table} where {where_and_order}", fetch_size=None)
            assert list(cql.execute(stmt)) == expected

        cql.execute(f"insert into {table} (p1, c1, c2, r1) values (0, 1, 2, 3)")
        cql.execute(f"insert into {table} (p1, c1, c2, r1) values (0, 2, 1, 0)")

        check("p1 = 0 order by c1 asc", [(1, 2, 3), (2, 1, 0)])
        check("p1 = 0 order by c1 desc", [(2, 1, 0), (1, 2, 3)])

        cql.execute(f"insert into {table} (p1, c1, c2, r1) values (0, 1, 1, 4)")
        cql.execute(f"insert into {table} (p1, c1, c2, r1) values (0, 2, 2, 5)")
        check("p1 = 0 order by c1 desc, c2 desc", [(2, 2, 5), (2, 1, 0), (1, 2, 3), (1, 1, 4)])

        cql.execute(f"insert into {table} (p1, c1, c2, r1) values (1, 1, 0, 6)")
        cql.execute(f"insert into {table} (p1, c1, c2, r1) values (1, 2, 3, 7)")

        check("p1 in (0, 1) order by c1 desc, c2 desc",
            [(2, 3, 7), (2, 2, 5), (2, 1, 0), (1, 2, 3), (1, 1, 4), (1, 0, 6)])
        check("p1 in (0, 1) order by c1 asc, c2 asc",
            [(1, 0, 6), (1, 1, 4), (1, 2, 3), (2, 1, 0), (2, 2, 5), (2, 3, 7)])
        check("p1 in (0, 1) and c1 < 2 order by c1 desc, c2 desc limit 1", [(1, 2, 3)])
        check("p1 in (0, 1) and c1 >= 2 order by c1 asc, c2 asc limit 1", [(2, 1, 0)])
        check("p1 in (0, 1) order by c1 desc, c2 desc limit 1", [(2, 3, 7)])
        check("p1 in (0, 1) order by c1 asc, c2 asc limit 1", [(1, 0, 6)])
        check("p1 = 0 and c1 > 1 order by c1 desc, c2 desc", [(2, 2, 5), (2, 1, 0)])
        check("p1 = 0 and c1 >= 2 order by c1 desc, c2 desc", [(2, 2, 5), (2, 1, 0)])
        check("p1 = 0 and c1 >= 2 order by c1 desc, c2 desc limit 1", [(2, 2, 5)])
        check("p1 = 0 order by c1 desc, c2 desc limit 1", [(2, 2, 5)])
        check("p1 = 0 and c1 > 1 order by c1 asc, c2 asc", [(2, 1, 0), (2, 2, 5)])
        check("p1 = 0 and c1 >= 2 order by c1 asc, c2 asc", [(2, 1, 0), (2, 2, 5)])
        check("p1 = 0 and c1 >= 2 order by c1 asc, c2 asc limit 1", [(2, 1, 0)])
        check("p1 = 0 order by c1 asc, c2 asc limit 1", [(1, 1, 4)])


# Like test_order_by, ORDER BY with IN on the partition key, but in a query
# that needs filtering. All the rows from the different partitions must be
# sorted together, also when there is a LIMIT: it must return the first rows
# in the requested order, not the first rows read. Reproduces #10443.
def test_order_by_with_filtering(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'p1 int, c1 int, c2 int, r1 int, PRIMARY KEY(p1, c1, c2)') as table:
        def check(where_and_order, expected):
            # ORDER BY with IN on the partition key cannot be paged, so disable
            # paging for all queries here.
            stmt = SimpleStatement(f'select c1, c2, r1 from {table} where {where_and_order} allow filtering', fetch_size=None)
            assert list(cql.execute(stmt)) == expected
        for p1, c1, c2, r1 in [(0, 1, 2, 3), (0, 2, 1, 0), (0, 1, 1, 4), (0, 2, 2, 5), (1, 1, 0, 6), (1, 2, 3, 7)]:
            cql.execute(f'insert into {table} (p1, c1, c2, r1) values ({p1}, {c1}, {c2}, {r1})')
        check('p1 in (0, 1) and r1 > 0 order by c1 desc, c2 desc',
            [(2, 3, 7), (2, 2, 5), (1, 2, 3), (1, 1, 4), (1, 0, 6)])
        check('p1 in (0, 1) and r1 > 0 order by c1 asc, c2 asc',
            [(1, 0, 6), (1, 1, 4), (1, 2, 3), (2, 2, 5), (2, 3, 7)])
        check('p1 in (0, 1) and r1 > 0 order by c1 desc, c2 desc limit 2',
            [(2, 3, 7), (2, 2, 5)])
        check('p1 in (0, 1) and r1 > 0 order by c1 asc, c2 asc limit 2',
            [(1, 0, 6), (1, 1, 4)])
        # Sorting also works when the selected columns are not simply the
        # table's columns - with SELECT JSON (see also #8100) or a function
        # in the selection (see also #9435):
        stmt = SimpleStatement(f'select json c1, c2 from {table} where p1 in (0, 1) and r1 > 0 order by c1 desc, c2 desc limit 3 allow filtering', fetch_size=None)
        assert [r[0] for r in cql.execute(stmt)] == ['{"c1": 2, "c2": 3}', '{"c1": 2, "c2": 2}', '{"c1": 1, "c2": 2}']
        stmt = SimpleStatement(f'select c1, ttl(r1), c2 from {table} where p1 in (0, 1) and r1 > 0 order by c1 desc, c2 desc limit 3 allow filtering', fetch_size=None)
        assert list(cql.execute(stmt)) == [(2, None, 3), (2, None, 2), (1, None, 2)]
        # As usual for ORDER BY with IN, a paged query is not allowed:
        stmt = SimpleStatement(f'select c1, c2, r1 from {table} where p1 in (0, 1) and r1 > 0 order by c1 desc allow filtering', fetch_size=10)
        with pytest.raises(InvalidRequest, match='page'):
            cql.execute(stmt)

# ORDER BY with IN on the partition key, in a GROUP BY query: the groups from
# the different partitions must be sorted together, also when there is a
# LIMIT. Reproduces #13109.
def test_order_by_with_group_by(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'p1 int, c1 int, c2 int, r1 int, PRIMARY KEY(p1, c1, c2)') as table:
        def check(order_and_limit, expected):
            stmt = SimpleStatement(f'select p1, c1, count(*), max(r1) from {table} where p1 in (0, 1) group by p1, c1 {order_and_limit}', fetch_size=None)
            assert list(cql.execute(stmt)) == expected
        for p1, c1, c2, r1 in [(0, 1, 1, 1), (0, 1, 2, 2), (0, 3, 1, 3), (1, 2, 1, 4), (1, 4, 1, 5), (1, 4, 2, 6)]:
            cql.execute(f'insert into {table} (p1, c1, c2, r1) values ({p1}, {c1}, {c2}, {r1})')
        check('order by c1 desc', [(1, 4, 2, 6), (0, 3, 1, 3), (1, 2, 1, 4), (0, 1, 2, 2)])
        check('order by c1 asc', [(0, 1, 2, 2), (1, 2, 1, 4), (0, 3, 1, 3), (1, 4, 2, 6)])
        check('order by c1 desc limit 2', [(1, 4, 2, 6), (0, 3, 1, 3)])
        check('order by c1 asc limit 2', [(0, 1, 2, 2), (1, 2, 1, 4)])

# A query with IN on the partition key, ORDER BY and LIMIT, which needs
# filtering or is a GROUP BY query, must read all the rows of the partitions
# before it knows which are the first ones in the requested order. To not
# keep all of them in memory, whenever the rows read so far exceed twice
# LIMIT, Scylla sorts them and keeps only the first LIMIT of them. Check that
# the result is exactly the first LIMIT rows of the result without LIMIT -
# also with ties (rows from different partitions with the same c), so a
# smaller LIMIT gives a prefix of the result of a larger LIMIT. We check a
# plain query too, which is sorted by different code. On Scylla, we set a
# small internal page size, so the rows are read in many pages.
def test_order_by_limit(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'p int, c int, v int, PRIMARY KEY (p, c)') as table:
        for p in range(10):
            for c in range(3):
                cql.execute(f'insert into {table} (p, c, v) values ({p}, {c}, 1)')
        def query(what, where, order, suffix):
            stmt = SimpleStatement(f'select {what} from {table} where p in ({", ".join(str(p) for p in range(10))}) {where} order by c {order} {suffix}', fetch_size=None)
            return [tuple(r) for r in cql.execute(stmt)]
        small_pages = config_value_context(cql, 'select_internal_page_size', '5') if is_scylla(cql) else nullcontext()
        with small_pages:
            for what, where, suffix in [('p, c', '', ''), ('p, c', 'and v = 1', 'allow filtering'), ('p, c, count(*)', 'group by p, c', '')]:
                for order in ['asc', 'desc']:
                    full = query(what, where, order, suffix)
                    assert [r[1] for r in full] == sorted([c for p in range(10) for c in range(3)], reverse=(order == 'desc'))
                    for limit in range(1, len(full) + 1):
                        assert query(what, where, order, f'limit {limit} {suffix}') == full[:limit]

# A query with IN on the partition key, ORDER BY, LIMIT and ALLOW FILTERING
# reads all the rows of the partitions, but returns only LIMIT of them. Check
# that the filtered_rows_matched_total metric still counts all the rows which
# matched the filter, not just the returned ones - otherwise, the rows dropped
# by the LIMIT would be counted in filtered_rows_dropped_total as dropped by
# the filter. We set a small internal page size, so that the rows read so far
# are trimmed to the LIMIT several times.
def test_order_by_limit_filtering_metrics(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'p int, c int, v int, PRIMARY KEY (p, c)') as table:
        for p in range(10):
            for c in range(3):
                cql.execute(f'insert into {table} (p, c, v) values ({p}, {c}, 1)')
        stmt = SimpleStatement(f'select p, c from {table} where p in ({", ".join(str(p) for p in range(10))}) and v = 1 order by c limit 2 allow filtering', fetch_size=None)
        with config_value_context(cql, 'select_internal_page_size', '5'):
            before = ScyllaMetrics.query(cql)
            assert [r.c for r in cql.execute(stmt)] == [0, 0]
            after = ScyllaMetrics.query(cql)
        def delta(name):
            return (after.get(name) or 0) - (before.get(name) or 0)
        # Check that all 30 rows were read, and all of them counted as matched.
        assert delta('scylla_cql_filtered_rows_read_total') == 30
        assert delta('scylla_cql_filtered_rows_matched_total') == 30

# CQL doesn't specify the order of "ties" - rows which are equal in all the
# ORDER BY columns - in a query with IN on the partition key. In Scylla, when
# the ORDER BY columns are all the clustering columns, so only rows of
# different partitions can be ties, the result of such a query ordered in one
# direction is exactly the reverse of its result ordered in the other
# direction, ties included. This isn't a guarantee - Cassandra orders ties by
# token in both directions, so its result in one direction isn't the reverse
# of the other, and both are correct (see #15099) - but it is Scylla's current
# behavior, which existing dtests expect, so this scylla_only test checks
# that it doesn't change by accident. What matters is whether the requested
# order is the clustering order or its reverse, so we check both a table with
# ascending and one with descending clustering order. We check a plain query,
# a query with filtering and a GROUP BY query, which are sorted by different
# code, and check that all of them order the ties in the same way. We use
# more than 16 rows, because for fewer rows, an unstable sort like
# std::sort() happens to be stable, so a smaller test wouldn't notice it.
@pytest.mark.parametrize('clustering_order', ['ASC', 'DESC'])
def test_order_by_ties(cql, test_keyspace, scylla_only, clustering_order):
    with new_test_table(cql, test_keyspace, 'p int, c int, v int, PRIMARY KEY (p, c)', f'WITH CLUSTERING ORDER BY (c {clustering_order})') as table:
        for p in range(10):
            for c in range(3):
                cql.execute(f'insert into {table} (p, c, v) values ({p}, {c}, 1)')
        def query(what, where, order, suffix):
            stmt = SimpleStatement(f'select {what} from {table} where p in ({", ".join(str(p) for p in range(10))}) {where} order by c {order} {suffix}', fetch_size=None)
            return [tuple(r) for r in cql.execute(stmt)]
        plain_asc = query('p, c', '', 'asc', '')
        assert [c for p, c in plain_asc] == [0] * 10 + [1] * 10 + [2] * 10
        for what, where, suffix in [('p, c', '', ''), ('p, c', 'and v = 1', 'allow filtering'), ('p, c, count(*)', 'group by p, c', '')]:
            asc = query(what, where, 'asc', suffix)
            desc = query(what, where, 'desc', suffix)
            assert [r[:2] for r in asc] == plain_asc
            assert desc == list(reversed(asc))


# When ORDER BY lists only some of the clustering columns, rows of the same
# partition can also be ties - rows equal in the ORDER BY columns. Check that
# a query with IN on the partition key, ordered this way, returns all the rows
# sorted in the requested direction. CQL doesn't specify the order of ties,
# so we don't check it. Note that in Scylla, unlike in test_order_by_ties,
# the result in one direction is not the reverse of the result in the other
# direction: in both directions, the tied rows of each partition are ordered
# by c2 ascending.
def test_order_by_prefix_ties(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'p int, c1 int, c2 int, PRIMARY KEY (p, c1, c2)') as table:
        all_rows = [(p, c1, c2) for p in range(3) for c1 in range(2) for c2 in range(3)]
        for p, c1, c2 in all_rows:
            cql.execute(f'insert into {table} (p, c1, c2) values ({p}, {c1}, {c2})')
        for order in ['asc', 'desc']:
            stmt = SimpleStatement(f'select p, c1, c2 from {table} where p in (0, 1, 2) order by c1 {order}', fetch_size=None)
            rows = [tuple(r) for r in cql.execute(stmt)]
            assert sorted(rows) == all_rows
            assert [r[1] for r in rows] == sorted([r[1] for r in all_rows], reverse=(order == 'desc'))

def test_order_by_validate(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p1 int, c1 int, c2 int, r1 int, r2 int, PRIMARY KEY(p1, c1, c2)") as table:
        with pytest.raises(InvalidRequest):
            cql.execute(f"select c2, r1 from {table} where p1 = 0 order by c desc")
        with pytest.raises(InvalidRequest):
            cql.execute(f"select c2, r1 from {table} where p1 = 0 order by c2 desc")
        with pytest.raises(InvalidRequest):
            cql.execute(f"select c2, r1 from {table} where p1 = 0 order by c1 desc, c2 asc")
        with pytest.raises(InvalidRequest):
            cql.execute(f"select c2, r1 from {table} order by c1 asc")


def test_multi_column_restrictions(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p1 int, c1 int, c2 int, c3 int, r1 int, PRIMARY KEY (p1, c1, c2, c3)") as table:
        r1 = 0
        for c1 in range(2):
            for c2 in range(2):
                for c3 in range(2):
                    cql.execute(f"insert into {table} (p1, c1, c2, c3, r1) values (0, {c1}, {c2}, {c3}, {r1})")
                    r1 += 1
        def check(where, expected):
            assert list(cql.execute(f"select r1 from {table} where p1 = 0 and {where}")) == [(x,) for x in expected]
        check("(c1, c2, c3) = (0, 1, 1)", [3])
        check("(c1, c2) = (0, 1)", [2, 3])
        check("(c1, c2, c3) in ((0, 1, 0), (1, 0, 1), (0, 1, 0))", [2, 5])
        check("(c1, c2) in ((0, 1), (1, 0), (0, 1))", [2, 3, 4, 5])
        check("(c1, c2, c3) >= (1, 0, 1)", [5, 6, 7])
        check("(c1, c2, c3) >= (0, 1, 1) and (c1, c2, c3) < (1, 1, 0)", [3, 4, 5])
        check("(c1, c2) >= (0, 1) and (c1, c2, c3) < (1, 0, 1)", [2, 3, 4])
        check("(c1, c2, c3) > (0, 1, 0) and (c1, c2) <= (0, 1)", [3])


def test_select_distinct(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p1 int, c1 int, r1 int, PRIMARY KEY (p1, c1)") as table:
        cql.execute(f"insert into {table} (p1, c1, r1) values (0, 0, 0)")
        cql.execute(f"insert into {table} (p1, c1, r1) values (1, 1, 1)")
        cql.execute(f"insert into {table} (p1, c1, r1) values (1, 1, 2)")
        cql.execute(f"insert into {table} (p1, c1, r1) values (2, 2, 2)")
        cql.execute(f"insert into {table} (p1, c1, r1) values (2, 3, 3)")
        assert sorted(cql.execute(f"select distinct p1 from {table}")) == [(0,), (1,), (2,)]
        assert sorted(cql.execute(f"select distinct p1 from {table} limit 3")) == [(0,), (1,), (2,)]

    with new_test_table(cql, test_keyspace, "p1 int, p2 int, c1 int, r1 int, PRIMARY KEY ((p1, p2), c1)") as table:
        for p in range(3):
            for c in range(2):
                cql.execute(f"insert into {table} (p1, p2, c1, r1) values ({p}, {p}, {c}, {c})")
        assert sorted(cql.execute(f"select distinct p1, p2 from {table}")) == [(0, 0), (1, 1), (2, 2)]
        assert sorted(cql.execute(f"select distinct p1, p2 from {table} limit 3")) == [(0, 0), (1, 1), (2, 2)]

    with new_test_table(cql, test_keyspace, "p1 int, r1 int, PRIMARY KEY (p1)") as table:
        cql.execute(f"insert into {table} (p1, r1) values (0, 0)")
        cql.execute(f"insert into {table} (p1, r1) values (1, 1)")
        cql.execute(f"insert into {table} (p1, r1) values (1, 2)")
        cql.execute(f"insert into {table} (p1, r1) values (2, 2)")
        assert sorted(cql.execute(f"select distinct p1 from {table}")) == [(0,), (1,), (2,)]

    with new_test_table(cql, test_keyspace, "p1 int, c1 int, s1 int static, r1 int, PRIMARY KEY (p1, c1)") as table:
        cql.execute(f"insert into {table} (p1, c1, s1, r1) values (0, 0, 0, 0)")
        cql.execute(f"insert into {table} (p1, c1, r1) values (0, 1, 1)")
        cql.execute(f"insert into {table} (p1, s1) values (2, 1)")
        cql.execute(f"insert into {table} (p1, s1) values (3, 2)")
        assert sorted(cql.execute(f"select distinct p1, s1 from {table}")) == [(0, 0), (2, 1), (3, 2)]


def test_select_distinct_with_where_clause(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "k int, a int, b int, PRIMARY KEY (k, a)") as table:
        for i in range(10):
            cql.execute(f"INSERT INTO {table} (k, a, b) VALUES ({i}, {i}, {i})")
            cql.execute(f"INSERT INTO {table} (k, a, b) VALUES ({i}, {i * 10}, {i * 10})")
        with pytest.raises(InvalidRequest):
            cql.execute(f"SELECT DISTINCT k FROM {table} WHERE a >= 80 ALLOW FILTERING")
        with pytest.raises(InvalidRequest):
            cql.execute(f"SELECT DISTINCT k FROM {table} WHERE k IN (1, 2, 3) AND a = 10")
        with pytest.raises(InvalidRequest):
            cql.execute(f"SELECT DISTINCT k FROM {table} WHERE b = 5")
        assert list(cql.execute(f"SELECT DISTINCT k FROM {table} WHERE k = 1")) == [(1,)]
        assert sorted(cql.execute(f"SELECT DISTINCT k FROM {table} WHERE k IN (5, 6, 7)")) == [(5,), (6,), (7,)]

    # static columns
    with new_test_table(cql, test_keyspace, "k int, a int, s int static, b int, PRIMARY KEY (k, a)") as table:
        for i in range(10):
            cql.execute(f"INSERT INTO {table} (k, a, b, s) VALUES ({i}, {i}, {i}, {i})")
            cql.execute(f"INSERT INTO {table} (k, a, b, s) VALUES ({i}, {i * 10}, {i * 10}, {i * 10})")
        assert list(cql.execute(f"SELECT DISTINCT s FROM {table} WHERE k = 5")) == [(50,)]
        assert sorted(cql.execute(f"SELECT DISTINCT s FROM {table} WHERE k IN (5, 6, 7)")) == [(50,), (60,), (70,)]


def test_batch_insert_statement(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p1 varchar, c1 int, r1 int, PRIMARY KEY (p1, c1)") as table:
        cql.execute(f"""BEGIN BATCH
insert into {table} (p1, c1, r1) values ('key1', 1, 100);
insert into {table} (p1, c1, r1) values ('key2', 2, 200);
APPLY BATCH;""")
        cql.execute(f"""BEGIN BATCH
update {table} set r1 = 66 where p1 = 'key1' and c1 = 1;
update {table} set r1 = 33 where p1 = 'key2' and c1 = 2;
APPLY BATCH;""")
        assert list(cql.execute(f"select r1 from {table} where p1 = 'key1' and c1 = 1")) == [(66,)]
        assert list(cql.execute(f"select r1 from {table} where p1 = 'key2' and c1 = 2")) == [(33,)]


# Regression test for SCYLLADB-2474: have_multiple_cfs misclassification in
# batch_statement::prepare(): the flag was assigned with = instead of |=, so a
# batch whose first and last sub-statements target the same table (e.g.
# [ta, tb, ta]) had the flag cleared on the last sub-statement and was
# misclassified as targeting a single table. A single-table batch is given a
# routing key (partition_key_bind_indices) computed from its first
# sub-statement, while a multi-table batch has no single partition key and must
# have none. The misclassification therefore makes the prepared statement
# advertise a bogus routing key.
def test_batch_multi_table_has_no_partition_key_bind_indices(cql, test_keyspace, scylla_only, monkeypatch):
    # The Python driver, when the server returns no partition key indexes
    # for a prepared statement, computes its own routing_key_indexes from
    # the bound column names, so we can't check routing_key_indexes. Instead,
    # capture the pk_indexes the server returned in the PREPARE response.
    captured_pk_indexes = []
    original_from_message = PreparedStatement.from_message
    def capturing_from_message(cls, query_id, column_metadata, pk_indexes, *args, **kwargs):
        captured_pk_indexes.append(pk_indexes)
        return original_from_message(query_id, column_metadata, pk_indexes, *args, **kwargs)
    monkeypatch.setattr(PreparedStatement, 'from_message', classmethod(capturing_from_message))
    def prepare_and_get_pk_indexes(query):
        captured_pk_indexes.clear()
        cql.prepare(query)
        assert len(captured_pk_indexes) == 1
        return captured_pk_indexes[0]

    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int") as ta, \
         new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int") as tb:
        # A multi-table batch whose first and last sub-statements target the
        # same table must not advertise a single routing key.
        assert not prepare_and_get_pk_indexes(
            "BEGIN BATCH "
            f"INSERT INTO {ta} (pk, v) VALUES (?, ?); "
            f"INSERT INTO {tb} (pk, v) VALUES (?, ?); "
            f"INSERT INTO {ta} (pk, v) VALUES (?, ?); "
            "APPLY BATCH")
        # A single-table batch, on the other hand, must keep its routing key.
        # This guards against the fix accidentally breaking the single-table
        # case.
        assert prepare_and_get_pk_indexes(
            "BEGIN BATCH "
            f"INSERT INTO {ta} (pk, v) VALUES (?, ?); "
            f"INSERT INTO {ta} (pk, v) VALUES (?, ?); "
            f"INSERT INTO {ta} (pk, v) VALUES (?, ?); "
            "APPLY BATCH")


def test_in_restriction(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p1 int, c1 int, r1 int, PRIMARY KEY (p1, c1)") as table:
        cql.execute(f"insert into {table} (p1, c1, r1) values (0, 0, 0)")
        cql.execute(f"insert into {table} (p1, c1, r1) values (1, 0, 1)")
        cql.execute(f"insert into {table} (p1, c1, r1) values (1, 1, 2)")
        cql.execute(f"insert into {table} (p1, c1, r1) values (1, 2, 3)")
        cql.execute(f"insert into {table} (p1, c1, r1) values (2, 3, 4)")
        assert list(cql.execute(f"select * from {table} where p1 in ()")) == []
        assert sorted(cql.execute(f"select r1 from {table} where p1 in (2, 0, 2, 1)")) == [(0,), (1,), (2,), (3,), (4,)]
        assert list(cql.execute(f"select r1 from {table} where p1 = 1 and c1 in ()")) == []
        assert list(cql.execute(f"select r1 from {table} where p1 = 1 and c1 in (2, 0, 2, 1)")) == [(1,), (2,), (3,)]
        assert list(cql.execute(f"select r1 from {table} where p1 = 1 and c1 in (2, 0, 2, 1) order by c1 desc")) == [(3,), (2,), (1,)]
        stmt = cql.prepare(f"select r1 from {table} where p1 in ?")
        assert sorted(cql.execute(stmt, [[2, 0, 2, 1]])) == [(0,), (1,), (2,), (3,), (4,)]

    with new_test_table(cql, test_keyspace, "p1 int, c1 int, r1 int, PRIMARY KEY (p1, c1, r1)") as table:
        cql.execute(f"insert into {table} (p1, c1, r1) values (0, 0, 0)")
        cql.execute(f"insert into {table} (p1, c1, r1) values (1, 0, 1)")
        cql.execute(f"insert into {table} (p1, c1, r1) values (1, 1, 2)")
        cql.execute(f"insert into {table} (p1, c1, r1) values (1, 2, 3)")
        cql.execute(f"insert into {table} (p1, c1, r1) values (2, 3, 4)")
        assert list(cql.execute(f"select r1 from {table} where (c1,r1) in ((0, 1),(1,2),(0,1),(1,2),(3,3)) allow filtering")) == [(1,), (2,)]
        stmt = cql.prepare(f"select r1 from {table} where (c1,r1) in ? allow filtering")
        assert list(cql.execute(stmt, [[(0, 1), (1, 2), (0, 1), (1, 2), (3, 3)]])) == [(1,), (2,)]


def test_compact_storage(cql, test_keyspace, compact_storage):
    with new_test_table(cql, test_keyspace, "p1 int, c1 int, r1 int, PRIMARY KEY (p1, c1)", "with compact storage") as table:
        cql.execute(f"insert into {table} (p1, c1, r1) values (1, 2, 3)")
        assert list(cql.execute(f"select r1 from {table} where p1 = 1 and c1 = 2")) == [(3,)]
        cql.execute(f"update {table} set r1 = 4 where p1 = 1 and c1 = 2")
        assert list(cql.execute(f"select r1 from {table} where p1 = 1 and c1 = 2")) == [(4,)]
        assert list(cql.execute(f"select * from {table} where p1 = 1")) == [(1, 2, 4)]
    with new_test_table(cql, test_keyspace, "p1 int, c1 int, PRIMARY KEY (p1, c1)", "with compact storage") as table:
        cql.execute(f"insert into {table} (p1, c1) values (1, 2)")
        assert list(cql.execute(f"select * from {table} where p1 = 1")) == [(1, 2)]
    with new_test_table(cql, test_keyspace, "p1 int, c1 int, c2 int, r1 int, PRIMARY KEY (p1, c1, c2)", "with compact storage") as table:
        cql.execute(f"insert into {table} (p1, c1, c2, r1) values (1, 2, 3, 4)")
        cql.execute(f"insert into {table} (p1, c1, r1) values (1, 2, 5)")
        cql.execute(f"insert into {table} (p1, c1, r1) values (1, 3, 6)")
        cql.execute(f"insert into {table} (p1, c1, c2, r1) values (1, 3, 5, 7)")
        cql.execute(f"insert into {table} (p1, c1, c2, r1) values (1, 3, blobasint(0x), 8)")
        # A missing c2 (null) sorts before an empty c2, which sorts before any
        # other value. Use intasblob() to distinguish null from empty values.
        def select():
            return list(cql.execute(f"select p1, c1, intasblob(c2), r1 from {table} where p1 = 1"))
        i = lambda v: struct.pack('>i', v)
        assert select() == [
            (1, 2, None, 5),
            (1, 2, i(3), 4),
            (1, 3, None, 6),
            (1, 3, b'', 8),
            (1, 3, i(5), 7),
        ]
        cql.execute(f"delete from {table} where p1 = 1 and c1 = 2")
        assert select() == [
            (1, 3, None, 6),
            (1, 3, b'', 8),
            (1, 3, i(5), 7),
        ]
        cql.execute(f"delete from {table} where p1 = 1 and c1 = 3 and c2 = 5")
        assert select() == [
            (1, 3, None, 6),
            (1, 3, b'', 8),
        ]
        cql.execute(f"delete from {table} where p1 = 1 and c1 = 3 and c2 = blobasint(0x)")
        assert select() == [
            (1, 3, None, 6),
        ]
    with new_test_table(cql, test_keyspace, "p1 int PRIMARY KEY, c1 int, c2 int", "with compact storage") as table:
        # In a compact storage table without clustering columns, a row with
        # just a key and no values can't exist. Scylla silently ignores an
        # insert of such a row, while Cassandra rejects it (with the odd
        # message "Some clustering keys are missing: column1", mentioning
        # Cassandra's hidden clustering column). Either way, nothing is written.
        try:
            cql.execute(f"insert into {table} (p1) values (1)")
        except InvalidRequest:
            pass
        assert list(cql.execute(f"select * from {table}")) == []


def test_collections_of_collections(cql, test_keyspace):
    # The driver returns frozen sets nested inside a set or used as map keys
    # as SortedSet objects; normalize them to frozensets for comparison.
    with new_test_table(cql, test_keyspace, "p1 int PRIMARY KEY, v set<frozen<set<int>>>") as table:
        def check(expected):
            rows = list(cql.execute(f"select v from {table} where p1 = 1"))
            assert len(rows) == 1
            assert {frozenset(s) for s in rows[0].v} == expected
        cql.execute(f"insert into {table} (p1, v) values (1, {{{{1, 2}}, {{3, 4}}, {{5, 6}}}})")
        check({frozenset({1, 2}), frozenset({3, 4}), frozenset({5, 6})})
        cql.execute(f"delete v[{{3, 4}}] from {table} where p1 = 1")
        check({frozenset({1, 2}), frozenset({5, 6})})
        cql.execute(f"update {table} set v = v - {{{{1, 2}}, {{5}}}} where p1 = 1")
        check({frozenset({5, 6})})
    with new_test_table(cql, test_keyspace, "p1 int PRIMARY KEY, v map<frozen<set<int>>, int>") as table:
        def check(expected):
            rows = list(cql.execute(f"select v from {table} where p1 = 1"))
            assert len(rows) == 1
            assert {frozenset(k): v for k, v in rows[0].v.items()} == expected
        cql.execute(f"insert into {table} (p1, v) values (1, {{{{1, 2}}: 7, {{3, 4}}: 8, {{5, 6}}: 9}})")
        check({frozenset({1, 2}): 7, frozenset({3, 4}): 8, frozenset({5, 6}): 9})
        cql.execute(f"delete v[{{3, 4}}] from {table} where p1 = 1")
        check({frozenset({1, 2}): 7, frozenset({5, 6}): 9})
        cql.execute(f"update {table} set v = v - {{{{1, 2}}, {{5}}}} where p1 = 1")
        check({frozenset({5, 6}): 9})


def test_result_order(cql, test_keyspace, compact_storage):
    with new_test_table(cql, test_keyspace, "p1 int, c1 text, r1 int, PRIMARY KEY (p1, c1)", "with compact storage") as table:
        cql.execute(f"insert into {table} (p1, c1, r1) values (1, 'z', 1)")
        cql.execute(f"insert into {table} (p1, c1, r1) values (1, 'bbbb', 2)")
        cql.execute(f"insert into {table} (p1, c1, r1) values (1, 'a', 3)")
        cql.execute(f"insert into {table} (p1, c1, r1) values (1, 'aaa', 4)")
        cql.execute(f"insert into {table} (p1, c1, r1) values (1, 'bb', 5)")
        cql.execute(f"insert into {table} (p1, c1, r1) values (1, 'cccc', 6)")
        assert list(cql.execute(f"select * from {table} where p1 = 1")) == [
            (1, 'a', 3),
            (1, 'aaa', 4),
            (1, 'bb', 5),
            (1, 'bbbb', 2),
            (1, 'cccc', 6),
            (1, 'z', 1),
        ]


def test_frozen_collections(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "a int, b int, c frozen<map<set<int>, list<int>>> static, d int, PRIMARY KEY (a, b)") as table:
        cql.execute(f"INSERT INTO {table} (a, b, c, d) VALUES (0, 0, {{}}, 0)")
        # An empty frozen map is a value, not null
        assert list(cql.execute(f"SELECT * FROM {table}")) == [(0, 0, {}, 0)]


def test_alter_table(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk1 int, c1 int, ck2 int, r1 int, r2 int, PRIMARY KEY (pk1, c1, ck2)") as table:
        ks, cf = table.split('.')
        cql.execute(f"insert into {table} (pk1, c1, ck2, r1, r2) values (1, 2, 3, 4, 5)")
        cql.execute(f"alter table {table} with comment = 'This is a comment.'")
        assert cql.execute(f"SELECT comment FROM system_schema.tables WHERE keyspace_name = '{ks}' AND table_name = '{cf}'").one().comment == 'This is a comment.'
        cql.execute(f"alter table {table} rename pk1 to p1 and ck2 to c2")
        assert list(cql.execute(f"select p1, c1, c2, r1, r2 from {table}")) == [(1, 2, 3, 4, 5)]
        cql.execute(f"alter table {table} add r1_2 int")
        cql.execute(f"insert into {table} (p1, c1, c2, r1_2) values (1, 2, 3, 6)")
        assert list(cql.execute(f"select * from {table}")) == [(1, 2, 3, 4, 6, 5)]
        cql.execute(f"alter table {table} drop r1")
        assert list(cql.execute(f"select * from {table}")) == [(1, 2, 3, 6, 5)]
        cql.execute(f"alter table {table} add r1 int")
        assert list(cql.execute(f"select * from {table}")) == [(1, 2, 3, None, 6, 5)]
        cql.execute(f"alter table {table} drop r2")
        cql.execute(f"alter table {table} add r2 int")
        assert list(cql.execute(f"select * from {table}")) == [(1, 2, 3, None, 6, None)]


# Scylla supports changing the type of a column to a compatible type, with
# ALTER TABLE ... ALTER ... TYPE (see docs/cql/ddl.rst). Cassandra removed
# this feature (CASSANDRA-12443), so this test is Scylla-only.
def test_alter_table_column_type(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "pk1 int, c1 int, ck2 int, r1 int, r2 int, PRIMARY KEY (pk1, c1, ck2)") as table:
        cql.execute(f"insert into {table} (pk1, c1, ck2, r1, r2) values (1, 2, 3, 4, 5)")
        cql.execute(f"alter table {table} alter r2 type blob")
        assert list(cql.execute(f"select * from {table}")) == [(1, 2, 3, 4, struct.pack('>i', 5))]
        cql.execute(f"insert into {table} (pk1, c1, ck2, r2) values (1, 2, 3, 0x1234567812345678)")
        blob = bytes.fromhex('1234567812345678')
        assert list(cql.execute(f"select * from {table}")) == [(1, 2, 3, 4, blob)]
        cql.execute(f"alter table {table} drop r2")
        cql.execute(f"alter table {table} add r2 int")
        assert list(cql.execute(f"select * from {table}")) == [(1, 2, 3, 4, None)]


def test_map_query(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "k int PRIMARY KEY, m map<text, int>") as table:
        cql.execute(f"insert into {table} (k, m) values (0, {{'v2': 1}})")
        assert list(cql.execute(f"select m from {table} where k = 0")) == [({'v2': 1},)]
        cql.execute(f"delete m['v2'] from {table} where k = 0")
        assert list(cql.execute(f"select m from {table} where k = 0")) == [(None,)]


def test_drop_table(cql, test_keyspace):
    tmp = f"{test_keyspace}.{unique_name()}"
    cql.execute(f"create table {tmp} (pk int, v int, PRIMARY KEY (pk))")
    cql.execute(f"drop columnfamily {tmp}")
    cql.execute(f"create table {tmp} (pk int, v int, PRIMARY KEY (pk))")
    cql.execute(f"drop columnfamily {tmp}")


def test_reversed_slice_with_empty_range_before_all_rows(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "a int, b int, c int, s1 int static, s2 int static, PRIMARY KEY (a, b)") as table:
        for i in range(16):
            cql.execute(f"INSERT INTO {table} (a, b, c, s1, s2) VALUES (99, {i}, {i}, 17, 42)")
        assert list(cql.execute(f"select * from {table} WHERE a = 99 and b < 0 ORDER BY b DESC limit 2")) == []
        assert len(list(cql.execute(f"select * from {table} WHERE a = 99 order by b desc"))) == 16
        assert len(list(cql.execute(f"select * from {table}"))) == 16


# Test that the sstable layer correctly handles reversed slices, in particular
# slices that read many clustering ranges, such that there is a large enough gap
# between the ranges for the reader to attempt to use the promoted index for
# skipping between them.
# For this reason, the test writes a large partition (10MB), then issues a
# reverse query which reads 4 singular clustering ranges from it. The ranges are
# constructed such that there is many clustering rows between them: roughly 20%
# which is ~2MB.
# See #6171
def test_reversed_slice_with_many_clustering_ranges(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "pk int, ck int, v text, PRIMARY KEY (pk, ck)") as table:
        stmt = cql.prepare(f"INSERT INTO {table} (pk, ck, v) VALUES (?, ?, ?)")
        pk = 0
        value = 'a' * 1024
        num_rows = 10 * 1024
        execute_concurrent_with_args(cql, stmt, [(pk, i, value) for i in range(num_rows)], concurrency=100)

        nodetool.flush(cql, table)

        selected_cks = [2 * (num_rows // 10), 4 * (num_rows // 10), 6 * (num_rows // 10), 8 * (num_rows // 10)]

        # Many singular ranges - to check that the right range is used for
        # determining the disk read-range upper bound.
        cks = ', '.join(str(ck) for ck in selected_cks)
        rows = list(cql.execute(f"SELECT * FROM {table} WHERE pk = {pk} and ck IN ({cks}) ORDER BY ck DESC BYPASS CACHE"))
        assert rows == [(pk, ck, value) for ck in reversed(selected_cks)]

        # A single wide range - to check that the right range bound is used for
        # determining the disk read-range upper bound.
        rows = list(cql.execute(f"SELECT * FROM {table} WHERE pk = {pk} and ck >= {selected_cks[0]} and ck <= {selected_cks[1]} ORDER BY ck DESC BYPASS CACHE"))
        assert rows == [(pk, ck, value) for ck in reversed(range(selected_cks[0], selected_cks[1] + 1))]


def test_query_with_range_tombstones(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int, ck int, v int, PRIMARY KEY (pk, ck)") as table:
        for i in [0, 2, 4, 5, 6]:
            cql.execute(f"INSERT INTO {table} (pk, ck, v) VALUES (0, {i}, {i})")
        cql.execute(f"DELETE FROM {table} WHERE pk = 0 AND ck >= 1 AND ck <= 3")
        cql.execute(f"DELETE FROM {table} WHERE pk = 0 AND ck > 4 AND ck <= 8")
        cql.execute(f"DELETE FROM {table} WHERE pk = 0 AND ck > 0 AND ck <= 1")
        assert list(cql.execute(f"SELECT v FROM {table} WHERE pk = 0 ORDER BY ck DESC")) == [(4,), (0,)]
        assert list(cql.execute(f"SELECT v FROM {table} WHERE pk = 0")) == [(0,), (4,)]


def test_alter_table_validation(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p1 int, c1 int, c2 int, r1 int, r2 set<int>, PRIMARY KEY (p1, c1, c2)") as table:
        cql.execute(f"alter table {table} drop r2")
        # A dropped column cannot be re-added with an incompatible type
        with pytest.raises(InvalidRequest):
            cql.execute(f"alter table {table} add r2 list<int>")
        with pytest.raises(InvalidRequest):
            cql.execute(f"alter table {table} add r2 set<text>")
        cql.execute(f"alter table {table} add r2 set<int>")
        # Non-primary-key columns cannot be renamed
        with pytest.raises(InvalidRequest):
            cql.execute(f"alter table {table} rename r2 to r3")
        # Column types cannot be altered to these incompatible types. Scylla
        # reports a ConfigurationException, while Cassandra, which doesn't
        # support altering column types at all, reports an InvalidRequest.
        with pytest.raises((ConfigurationException, InvalidRequest)):
            cql.execute(f"alter table {table} alter r1 type bigint")
        with pytest.raises((ConfigurationException, InvalidRequest)):
            cql.execute(f"alter table {table} alter r2 type map<int, int>")
        cql.execute(f"alter table {table} add r3 map<int, int>")
        cql.execute(f"alter table {table} add r4 set<text>")
        cql.execute(f"alter table {table} drop r3")
        cql.execute(f"alter table {table} drop r4")
        with pytest.raises(InvalidRequest):
            cql.execute(f"alter table {table} add r3 map<int, text>")
        with pytest.raises(InvalidRequest):
            cql.execute(f"alter table {table} add r4 set<int>")


# In Scylla, blob is compatible with any type, so a dropped column may be
# re-added with blob in place of its original type. Cassandra is stricter -
# it only allows re-adding a dropped column with a serialization-compatible
# type ("Cannot add a column 'r3' of type map<int, blob>, incompatible with
# previously dropped column 'r3' of type map<int, int>") - so this test is
# Scylla-only.
def test_alter_table_readd_dropped_column_as_blob(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p1 int, c1 int, c2 int, r3 map<int, int>, r4 set<text>, PRIMARY KEY (p1, c1, c2)") as table:
        cql.execute(f"alter table {table} drop r3")
        cql.execute(f"alter table {table} drop r4")
        cql.execute(f"alter table {table} add r3 map<int, blob>")
        cql.execute(f"alter table {table} add r4 set<blob>")


def test_pg_style_string_literal(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p1 text, PRIMARY KEY (p1)") as table:
        cql.execute(f"insert into {table} (p1) values ($$Apostrophe's$ $ not$ $ '' escaped$$)")
        cql.execute(f"insert into {table} (p1) values ($$$''valid$_$key$$)")
        cql.execute(f"insert into {table} (p1) values ('$normal$valid$$$$key$')")
        with pytest.raises(SyntaxException):
            cql.execute(f"insert into {table} (p1) values ($ $invalid$$)")
        with pytest.raises(SyntaxException):
            cql.execute(f"insert into {table} (p1) values ($$invalid$ $)")
        with pytest.raises(SyntaxException):
            cql.execute(f"insert into {table} (p1) values ($ $invalid$$$)")
        with pytest.raises(SyntaxException):
            cql.execute(f"insert into {table} (p1) values ($$ \n\n$invalid)")
        assert list(cql.execute(f"select * from {table}")) == [
            ("Apostrophe's$ $ not$ $ '' escaped",),
            ("$''valid$_$key",),
            ("$normal$valid$$$$key$",),
        ]


def test_long_text_value(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "id int PRIMARY KEY, v text, v2 varchar") as table:
        big_one = 'x' * 17324
        bigger_one = 'y' * 29123
        cql.execute(f"INSERT INTO {table} (id, v, v2) values (1, '{big_one}', '{big_one}')")
        cql.execute(f"INSERT INTO {table} (id, v, v2) values (2, '{bigger_one}', '{bigger_one}')")
        assert list(cql.execute(f"select v, v2 from {table} where id = 1")) == [(big_one, big_one)]
        assert list(cql.execute(f"select v, v2 from {table} where id = 2")) == [(bigger_one, bigger_one)]


def test_time_conversions(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "id timeuuid PRIMARY KEY, d date, ts timestamp") as table:
        cql.execute(f"INSERT INTO {table} (id, d, ts) VALUES (f4e30f80-6958-11e8-96d6-000000000000, '2017-06-11', '2018-06-05 00:00:00+0000')")
        rows = list(cql.execute(f"select todate(id), todate(ts), totimestamp(id), totimestamp(d), tounixtimestamp(id),"
                                f"tounixtimestamp(ts), tounixtimestamp(d), tounixtimestamp(totimestamp(todate(totimestamp(todate(id))))) from {table}"))
        assert rows == [(
            Date(0x4518),  # 2018-06-06
            Date(0x4517),  # 2018-06-05
            datetime(2018, 6, 6, 7, 12, 22, 136000),
            datetime(2017, 6, 11, 0, 0, 0),
            1528269142136,
            1528156800000,
            1497139200000,
            1528243200000,
        )]


# Corner-case test that checks for the paging code's preparedness for an empty
# range list.
def test_empty_partition_range_scan(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "a int, b int, c int, val int, PRIMARY KEY ((a,b),c)") as table:
        stmt = SimpleStatement(f"select * from {table} where token (a,b) > 1 and token(a,b) <= 1",
                               fetch_size=1, consistency_level=ConsistencyLevel.LOCAL_ONE)
        assert list(cql.execute(stmt)) == []


def test_allow_filtering_contains(cql, test_keyspace):
    with new_test_table(cql, test_keyspace,
            "p frozen<map<text, text>>, c1 frozen<list<int>>, c2 frozen<set<int>>, v map<text, text>, PRIMARY KEY(p, c1, c2)") as table:
        cql.execute(f"INSERT INTO {table} (p, c1, c2, v) VALUES ({{'a':'a'}}, [1,2,3], {{1, 5}}, {{'x':'xyz', 'y1':'abc'}})")
        cql.execute(f"INSERT INTO {table} (p, c1, c2, v) VALUES ({{'b':'b'}}, [2,3,4], {{3, 4}}, {{'d':'def', 'y1':'abc'}})")
        cql.execute(f"INSERT INTO {table} (p, c1, c2, v) VALUES ({{'c':'c'}}, [3,4,5], {{1, 2, 3}}, {{}})")

        assert list(cql.execute(f"SELECT p FROM {table} WHERE p CONTAINS KEY 'a' ALLOW FILTERING")) == [({'a': 'a'},)]
        assert list(cql.execute(f"SELECT c1 FROM {table} WHERE c1 CONTAINS 3 ALLOW FILTERING")) == [
            ([1, 2, 3],), ([2, 3, 4],), ([3, 4, 5],)]
        assert list(cql.execute(f"SELECT c2 FROM {table} WHERE c2 CONTAINS 1 ALLOW FILTERING")) == [
            ({1, 5},), ({1, 2, 3},)]
        assert list(cql.execute(f"SELECT v FROM {table} WHERE v CONTAINS KEY 'y1' ALLOW FILTERING")) == [
            ({'x': 'xyz', 'y1': 'abc'},), ({'d': 'def', 'y1': 'abc'},)]
        assert list(cql.execute(f"SELECT c2, v FROM {table} WHERE v CONTAINS KEY 'y1' AND c2 CONTAINS 5 ALLOW FILTERING")) == [
            ({1, 5}, {'x': 'xyz', 'y1': 'abc'})]


def test_in_restriction_on_not_last_partition_key(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "a int,b int,c int,d int,PRIMARY KEY ((a, b), c)") as table:
        for a, b, c, d in [(1, 1, 1, 100), (1, 1, 2, 200), (1, 1, 3, 300), (1, 2, 1, 300), (1, 3, 1, 1300), (1, 3, 2, 1400),
                           (2, 3, 2, 1400), (2, 1, 2, 1400), (2, 1, 3, 1300), (2, 2, 3, 1300), (3, 1, 3, 1300)]:
            cql.execute(f"INSERT INTO {table} (a,b,c,d) VALUES ({a},{b},{c},{d})")
        assert sorted(cql.execute(f"SELECT * FROM {table} WHERE a IN (1,2) AND b IN (2,3) AND c>=2 AND c<=3")) == sorted([
            (1, 3, 2, 1400), (2, 2, 3, 1300), (2, 3, 2, 1400)])
        assert sorted(cql.execute(f"SELECT * FROM {table} WHERE a IN (1,3) AND b=1 AND c>=2 AND c<=3")) == sorted([
            (1, 1, 2, 200), (1, 1, 3, 300), (3, 1, 3, 1300)])


def test_static_multi_cell_static_lists_with_ckey(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int, c int, slist list<int> static, v int, PRIMARY KEY (p, c)") as table:
        cql.execute(f"INSERT INTO {table} (p, c, slist, v) VALUES (1, 1, [1], 1)")
        select = f"SELECT slist, v FROM {table} WHERE p = 1 AND c = 1"

        cql.execute(f"UPDATE {table} SET slist[0] = 3, v = 3 WHERE p = 1 AND c = 1")
        assert list(cql.execute(select)) == [([3], 3)]

        cql.execute(f"UPDATE {table} SET slist = [4], v = 4 WHERE p = 1 AND c = 1")
        assert list(cql.execute(select)) == [([4], 4)]

        cql.execute(f"UPDATE {table} SET slist = [3] + slist , v = 5 WHERE p = 1 AND c = 1")
        assert list(cql.execute(select)) == [([3, 4], 5)]

        cql.execute(f"UPDATE {table} SET slist = slist + [5] , v = 6 WHERE p = 1 AND c = 1")
        assert list(cql.execute(select)) == [([3, 4, 5], 6)]

        cql.execute(f"DELETE slist[2] from {table} WHERE p = 1")
        assert list(cql.execute(select)) == [([3, 4], 6)]

        cql.execute(f"UPDATE {table} SET slist = slist - [4] , v = 7 WHERE p = 1 AND c = 1")
        assert list(cql.execute(select)) == [([3], 7)]


# A class to represent a single multi-column slice expression.
# The purpose of this class is to provide facilities for testing
# the multicolumn slice expression. The class uses an abstraction
# of integer tuples with predefined max values as a counting system
# with `digits` num of digits and base-1 as the maximum value.
#
# The table this class is designed to test is a table with exactly
# `digits` clustering columns of type int and at least one non-clustering
# column of type int.
# The non-clustering column should contain the conversion of the
# clustering key into an int according to base conversion rules where the
# last clustering key is the smallest digit.
# This conversion produces a mapping from int to the tuple space spanned
# by the clustering keys of the table (including prefix tuples).
#
# The test case represents a specific slice expression and utility functions to
# run and validate it.
# For a usage example see: test_select_with_mixed_order_table
class SliceTestcase:
    def __init__(self, base, digits, gt_range, gt_inclusive, lt_range, lt_inclusive):
        self.base = base
        self.digits = digits
        self.gt_range = gt_range
        self.gt_inclusive = gt_inclusive
        self.lt_range = lt_range
        self.lt_inclusive = lt_inclusive

    # The mapping of tuples is to integers between 0 and this value.
    @staticmethod
    def total_num_of_values(base, digits):
        return base ** digits

    # Generates the actual slice expression that can be embedded
    # into a CQL select query.
    def generate_cql_slice_expression(self, column_names):
        parts = []
        if self.gt_range:
            op = ">=" if self.gt_inclusive else ">"
            parts.append(f"({', '.join(column_names[:len(self.gt_range)])}) {op} ({', '.join(str(v) for v in self.gt_range)})")
        if self.lt_range:
            op = "<=" if self.lt_inclusive else "<"
            parts.append(f"({', '.join(column_names[:len(self.lt_range)])}) {op} ({', '.join(str(v) for v in self.lt_range)})")
        return " AND ".join(parts)

    # Maps a tuple of integers to an integer.
    @staticmethod
    def tuple_to_bound_val(base, digits, tup):
        ret = 0
        factor = base ** (digits - 1)
        for val in tup:
            ret += val * factor
            factor //= base
        return ret

    # Maps back from integer space to tuple space.
    # There can be more than one tuple mapped to the same int.
    # There will never be more than one tuple of a certain size
    # that is mapped to the same int.
    # For example: (1) and (1,0) will be mapped to the same integer,
    # but no other tuple of size 1 or 2 will be mapped to this int.
    @staticmethod
    def bound_val_to_tuple(base, digits, val, num_components=None):
        if num_components is None:
            num_components = digits
        tup = []
        factor = base ** (digits - 1)
        while len(tup) < num_components:
            tup.append(val // factor)
            val %= factor
            factor //= base
        return tup

    # Generates the expected results of a select statement with this slice.
    # The select statement is assumed to select only the non-clustering column.
    # `orderings` is a list of booleans, True meaning the corresponding
    # clustering column is in DESC order.
    def generate_results(self, orderings):
        base, digits = self.base, self.digits
        start_val = 0
        end_val = self.total_num_of_values(base, digits) - 1
        if self.gt_range:
            start_val = self.tuple_to_bound_val(base, digits, self.gt_range)
            if not self.gt_inclusive:
                start_val += base ** (digits - len(self.gt_range))
        if self.lt_range:
            end_val = self.tuple_to_bound_val(base, digits, self.lt_range)
            if not self.lt_inclusive:
                end_val -= 1
            else:
                end_val += base ** (digits - len(self.lt_range)) - 1

        def sort_key(val):
            tup = self.bound_val_to_tuple(base, digits, val)
            return tuple(-x if desc else x for x, desc in zip(tup, orderings))
        return sorted(range(start_val, end_val + 1), key=sort_key)


def test_select_with_mixed_order_table(cql, test_keyspace):
    base, digits = 5, 4
    column_names = ["b", "c", "d", "e"]
    with new_test_table(cql, test_keyspace, "a int, b int, c int,d int,e int,f int, PRIMARY KEY (a, b, c, d, e)",
                        "WITH CLUSTERING ORDER BY (b DESC, c ASC, d DESC,e ASC)") as table:
        # We convert the range 0-> max mapped integers to the mapped tuple,
        # this will create a table satisfying the SliceTestcase assumption.
        insert = cql.prepare(f"INSERT INTO {table} (a, b, c, d, e, f) VALUES (0, ?, ?, ?, ?, ?)")
        for i in range(SliceTestcase.total_num_of_values(base, digits)):
            tup = SliceTestcase.bound_val_to_tuple(base, digits, i)
            cql.execute(insert, [*tup, i])

        test_cases = []

        # generates all inclusiveness permutations for the specified bounds
        def generate_with_inclusiveness_permutations(gt_range, lt_range):
            if not gt_range or not lt_range:
                test_cases.append(SliceTestcase(base, digits, gt_range, False, lt_range, False))
                test_cases.append(SliceTestcase(base, digits, gt_range, True, lt_range, True))
            else:
                for i in range(4):
                    test_cases.append(SliceTestcase(base, digits, gt_range, bool(i & 1), lt_range, bool(i & 2)))

        # DESC, ASC, DESC, ASC
        ordering = [True, False, True, False]
        # no overlap in components equal num of components - (b,c,d,e) >/>= (0,1,2,3) and (b,c,d,e) </<= (1,2,3,4)
        generate_with_inclusiveness_permutations([0, 1, 2, 3], [1, 2, 3, 4])
        # overlap in components equal num of components - (b,c,d,e) >/>= (0,1,2,3) and (b,c,d,e) </<= (0,2,2,2)
        generate_with_inclusiveness_permutations([0, 1, 2, 3], [0, 2, 2, 2])
        # overlap in components equal num of components - (b,c,d,e) >/>= (0,1,2,3) and (b,c,d,e) </<= (0,1,2,2)
        generate_with_inclusiveness_permutations([0, 1, 2, 3], [0, 1, 2, 2])
        # no overlap less components in </<= expression - (b,c,d,e) >/>= (0,1,2,3) and (b,c) </<= (1,2)
        generate_with_inclusiveness_permutations([0, 1, 2, 3], [1, 2])
        # overlap in components for less components in </<= expression - (b,c,d,e) >/>= (0,1,2,3) and (b,c) </<= (0,2)
        generate_with_inclusiveness_permutations([0, 1, 2, 3], [0, 2])
        # lt side is a prefix of gt side </<= expression - (b,c,d,e) >/>= (0,1,2,3) and (b,c) </<= (0,1)
        generate_with_inclusiveness_permutations([0, 1, 2, 3], [0, 1])
        # gt side is a prefix of lt side </<= expression - (b,c,d,e) >/>= (0,1) and (b,c) </<= (0,1,2,3)
        generate_with_inclusiveness_permutations([0, 1], [0, 1, 2, 3])
        # no overlap less components in >/>= expression - (b,c) >/>= (0,1) and (b,c,d,e) </<= (1,2,3,4)
        generate_with_inclusiveness_permutations([0, 1], [1, 2, 3, 4])
        # overlap in components for less components in >/>= expression - (b,c) >/>= (0,1) and (b,c,d,e) </<= (0,2,3,4)
        generate_with_inclusiveness_permutations([0, 1], [0, 2, 3, 4])
        # one sided >/>= 1 expression - (b) >/>= (1)
        generate_with_inclusiveness_permutations([1], [])
        # one sided >/>= partial expression - (b,c) >/>= (0,1)
        generate_with_inclusiveness_permutations([0, 1], [])
        # one sided >/>= full expression - (b,c,d,e) >/>= (0,1,2,3)
        generate_with_inclusiveness_permutations([0, 1, 2, 3], [])
        # one sided </<= 1 expression - - (b) </<= (3)
        generate_with_inclusiveness_permutations([], [3])
        # one sided </<= partial expression - (b,c) </<= (3,4)
        generate_with_inclusiveness_permutations([], [3, 4])
        # one sided </<= full expression - (b,c,d,e) </<= (2,3,4,4)
        generate_with_inclusiveness_permutations([], [2, 3, 4, 4])
        # equality and empty - (b,c,d,e) >/>= (0,1,2,3) and (b,c,d,e) </<= (0,1,2,3)
        generate_with_inclusiveness_permutations([0, 1, 2, 3], [0, 1, 2, 3])

        for test_case in test_cases:
            query = f"SELECT f FROM {table} WHERE a=0 AND {test_case.generate_cql_slice_expression(column_names)}"
            assert [r.f for r in cql.execute(query)] == test_case.generate_results(ordering), query


# Test that, like cassandra, a varchar column is represented as a text column.
def test_describe_varchar(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "id int PRIMARY KEY, t text, v varchar") as table:
        ks, tbl = table.split('.')
        rows = list(cql.execute(f"select * from system_schema.columns where keyspace_name = '{ks}' and table_name = '{tbl}'"))
        # Scylla writes clustering_order in uppercase ("NONE"), Cassandra in
        # lowercase ("none"). Drivers accept both, so ignore the case.
        rows = [r._replace(clustering_order=r.clustering_order.upper()) for r in rows]
        assert rows == [
            (ks, tbl, 'id', 'NONE', b'id', 'partition_key', 0, 'int'),
            (ks, tbl, 't', 'NONE', b't', 'regular', -1, 'text'),
            (ks, tbl, 'v', 'NONE', b'v', 'regular', -1, 'text'),
        ]


def test_aggregate_and_simple_selection_together(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int, c int, v int, primary key(p, c)") as table:
        cql.execute(f"insert into {table} (p, c, v) values (1, 1, 11)")
        cql.execute(f"insert into {table} (p, c, v) values (1, 2, 12)")
        cql.execute(f"insert into {table} (p, c, v) values (1, 3, 13)")
        cql.execute(f"insert into {table} (p, c, v) values (2, 2, 22)")
        assert list(cql.execute(f"select c, avg(c) from {table}")) == [(1, 2)]
        assert list(cql.execute(f"select p, sum(v) from {table}")) == [(1, 58)]
        assert list(cql.execute(f"select p, count(c) from {table} group by p")) == [(1, 3), (2, 1)]


def test_alter_type_on_compact_storage_with_no_regular_columns_does_not_crash(cql, test_keyspace, scylla_only):
    with config_value_context(cql, 'enable_create_table_with_compact_storage', 'true'):
        with new_type(cql, test_keyspace, "(first text)") as typ:
            with new_test_table(cql, test_keyspace, f"pk int, ck frozen<{typ}>, primary key(pk, ck)", "with compact storage"):
                cql.execute(f"alter type {typ} add test_int int")


def test_rf_expand(cql, this_dc):
    simple = "org.apache.cassandra.locator.SimpleStrategy"
    network_topology = "org.apache.cassandra.locator.NetworkTopologyStrategy"

    def get_replication(ks):
        rows = list(cql.execute(f"SELECT replication FROM system_schema.keyspaces WHERE keyspace_name = '{ks}'"))
        assert len(rows) == 1
        return rows[0].replication

    def assert_replication_contains(ks, kvs):
        repl = get_replication(ks)
        for k, v in kvs.items():
            assert repl[k] == v

    # RF=3 on a single-node, single-rack cluster is only allowed for vnodes
    # keyspaces (cqlpy enables tablets and rf_rack_valid_keyspaces by default).
    vnodes = " AND tablets = {'enabled': false}" if is_scylla(cql) else ""

    # 'replication_factor' option should be translated to datacenter name for NetworkTopologyStrategy
    with new_test_keyspace(cql, f"WITH replication = {{'class': '{network_topology}', 'replication_factor': 3}}{vnodes}") as ks:
        assert_replication_contains(ks, {"class": network_topology, this_dc: "3"})

    with new_test_keyspace(cql, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 3}}{vnodes}") as ks:
        assert_replication_contains(ks, {"class": network_topology, this_dc: "3"})
        # The auto-expansion should not change existing replication factors.
        cql.execute(f"ALTER KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 2}}")
        assert_replication_contains(ks, {"class": network_topology, this_dc: "3"})

    with new_test_keyspace(cql, f"WITH replication = {{'class': 'SimpleStrategy', 'replication_factor': 3}}{vnodes}") as ks:
        assert_replication_contains(ks, {"class": simple, "replication_factor": "3"})
        # Should auto-expand when switching from SimpleStrategy to NetworkTopologyStrategy without additional options.
        cql.execute(f"ALTER KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy'}}")
        assert_replication_contains(ks, {"class": network_topology, this_dc: "3"})

    # Respect factors specified manually.
    with new_test_keyspace(cql, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 3, '{this_dc}': 2}}{vnodes}") as ks:
        assert_replication_contains(ks, {"class": network_topology, this_dc: "2"})


# Scylla reports an error when sum() overflows its result type. Cassandra
# silently wraps around and returns a wrong sum - a known Cassandra issue
# which was closed as "Won't Fix" (CASSANDRA-9674). So the following two
# tests are marked cassandra_bug.
def test_int_sum_overflow(cql, test_keyspace, cassandra_bug):
    with new_test_table(cql, test_keyspace, "pk text, ck text, val int, primary key(pk, ck)") as table:
        cql.execute(f"insert into {table} (pk, ck, val) values ('p1', 'c1', 2147483647)")
        cql.execute(f"insert into {table} (pk, ck, val) values ('p1', 'c2', 1)")
        sum_query = f"select sum(val) from {table}"
        with pytest.raises(InvalidRequest, match="overflow"):
            cql.execute(sum_query)

        cql.execute(f"insert into {table} (pk, ck, val) values ('p2', 'c1', -1)")
        assert list(cql.execute(sum_query)) == [(2147483647,)]

        cql.execute(f"insert into {table} (pk, ck, val) values ('p3', 'c1', 2147483647)")
        with pytest.raises(InvalidRequest, match="overflow"):
            cql.execute(sum_query)

        cql.execute(f"insert into {table} (pk, ck, val) values ('p3', 'c2', -2147483648)")
        assert list(cql.execute(sum_query)) == [(2147483646,)]


def test_bigint_sum_overflow(cql, test_keyspace, cassandra_bug):
    with new_test_table(cql, test_keyspace, "pk text, ck text, val bigint, primary key(pk, ck)") as table:
        cql.execute(f"insert into {table} (pk, ck, val) values ('p1', 'c1', 9223372036854775807)")
        cql.execute(f"insert into {table} (pk, ck, val) values ('p1', 'c2', 1)")
        sum_query = f"select sum(val) from {table}"
        with pytest.raises(InvalidRequest, match="overflow"):
            cql.execute(sum_query)

        cql.execute(f"insert into {table} (pk, ck, val) values ('p2', 'c1', -1)")
        assert list(cql.execute(sum_query)) == [(9223372036854775807,)]

        cql.execute(f"insert into {table} (pk, ck, val) values ('p3', 'c1', 9223372036854775807)")
        with pytest.raises(InvalidRequest, match="overflow"):
            cql.execute(sum_query)

        cql.execute(f"insert into {table} (pk, ck, val) values ('p3', 'c2', -9223372036854775808)")
        assert list(cql.execute(sum_query)) == [(9223372036854775806,)]


def test_bigint_sum(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk text, val bigint, primary key(pk)") as table:
        cql.execute(f"insert into {table} (pk, val) values ('x', 2147483647)")
        cql.execute(f"insert into {table} (pk, val) values ('y', 2147483647)")
        sum_query = f"select sum(val) from {table}"
        assert list(cql.execute(sum_query)) == [(4294967294,)]

        cql.execute(f"insert into {table} (pk, val) values ('z', -4294967295)")
        assert list(cql.execute(sum_query)) == [(-1,)]


def test_int_sum_with_cast(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk text, val int, primary key(pk)") as table:
        cql.execute(f"insert into {table} (pk, val) values ('a', 2147483647)")
        cql.execute(f"insert into {table} (pk, val) values ('b', 2147483647)")
        sum_as_bigint_query = f"select sum(cast(val as bigint)) from {table}"
        assert list(cql.execute(sum_as_bigint_query)) == [(4294967294,)]

        cql.execute(f"insert into {table} (pk, val) values ('a', -2147483648)")
        cql.execute(f"insert into {table} (pk, val) values ('b', -2147483647)")
        assert list(cql.execute(sum_as_bigint_query)) == [(-4294967295,)]


# Rounds a Python float to the nearest 32-bit float, like a C++ float literal.
def to_float32(x):
    return struct.unpack('f', struct.pack('f', x))[0]


def test_float_sum_overflow(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk text, val float, primary key(pk)") as table:
        sum_query = f"select sum(val) from {table}"
        # make sure we can sum close to the max value
        cql.execute(f"insert into {table} (pk, val) values ('a', 3.4028234e+38)")
        assert list(cql.execute(sum_query)) == [(to_float32(3.4028234e+38),)]
        # cause overflow
        cql.execute(f"insert into {table} (pk, val) values ('b', 1e+38)")
        assert list(cql.execute(sum_query)) == [(math.inf,)]
        # test maximum negative value
        cql.execute(f"insert into {table} (pk, val) values ('a', -3.4028234e+38)")
        assert list(cql.execute(sum_query)) == [(to_float32(-2.4028234e+38),)]
        # cause negative overflow
        cql.execute(f"insert into {table} (pk, val) values ('c', -2e+38)")
        assert list(cql.execute(sum_query)) == [(-math.inf,)]


def test_double_sum_overflow(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk text, val double, primary key(pk)") as table:
        sum_query = f"select sum(val) from {table}"
        # make sure we can sum close to the max value
        cql.execute(f"insert into {table} (pk, val) values ('a', 1.79769313486231570814527423732e+308)")
        assert list(cql.execute(sum_query)) == [(1.79769313486231570814527423732E308,)]
        # cause overflow
        cql.execute(f"insert into {table} (pk, val) values ('b', 0.5e+308)")
        assert list(cql.execute(sum_query)) == [(math.inf,)]
        # test maximum negative value
        cql.execute(f"insert into {table} (pk, val) values ('a', -1.79769313486231570814527423732e+308)")
        assert list(cql.execute(sum_query)) == [(-1.29769313486231570814527423732e+308,)]
        # cause negative overflow
        cql.execute(f"insert into {table} (pk, val) values ('c', -1e+308)")
        assert list(cql.execute(sum_query)) == [(-math.inf,)]


def test_int_avg(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk text, val int, primary key(pk)") as table:
        cql.execute(f"insert into {table} (pk, val) values ('a', 2147483647)")
        cql.execute(f"insert into {table} (pk, val) values ('b', 2147483647)")
        assert list(cql.execute(f"select avg(val) from {table}")) == [(2147483647,)]


def test_bigint_avg(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk text, val bigint, primary key(pk)") as table:
        cql.execute(f"insert into {table} (pk, val) values ('x', 9223372036854775807)")
        cql.execute(f"insert into {table} (pk, val) values ('y', 9223372036854775807)")
        assert list(cql.execute(f"select avg(val) from {table}")) == [(9223372036854775807,)]


# Changes all white space into a single space, for more robust comparison
# of DESCRIBE output.
def normalize_white_space(s):
    return re.sub(r'\s+', ' ', ' ' + s + ' ').replace(', ', ',')


def test_describe_simple_schema(cql, this_dc, scylla_only):
    cql_create_tables = {
        "cf": "CREATE TABLE {ks}.cf (\n"
              "    pk blob,\n"
              "    \"COL2\" blob,\n"
              "    col1 blob,\n"
              "    PRIMARY KEY (pk)\n"
              ") WITH bloom_filter_fp_chance = 0.01\n"
              "    AND caching = {{'keys': 'ALL', 'rows_per_partition': 'ALL'}}\n"
              "    AND comment = ''\n"
              "    AND compaction = {{'class': 'IncrementalCompactionStrategy'}}\n"
              "    AND compression = {{'sstable_compression': 'org.apache.cassandra.io.compress.LZ4Compressor'}}\n"
              "    AND crc_check_chance = 1\n"
              "    AND default_time_to_live = 0\n"
              "    AND gc_grace_seconds = 864000\n"
              "    AND max_index_interval = 2048\n"
              "    AND memtable_flush_period_in_ms = 0\n"
              "    AND min_index_interval = 128\n"
              "    AND speculative_retry = '99.0PERCENTILE'\n"
              "    AND paxos_grace_seconds = 43200\n"
              "    AND tombstone_gc = {{'mode': 'timeout', 'propagation_delay_in_seconds': '3600'}};\n",
        "cf1": "CREATE TABLE {ks}.cf1 (\n"
               "    pk blob,\n"
               "    ck blob,\n"
               "    col1 blob,\n"
               "    col2 blob,\n"
               "    PRIMARY KEY (pk, ck)\n"
               ") WITH CLUSTERING ORDER BY (ck ASC)\n"
               "    AND bloom_filter_fp_chance = 0.01\n"
               "    AND caching = {{'keys': 'ALL','rows_per_partition': 'ALL'}}\n"
               "    AND comment = ''\n"
               "    AND compaction = {{'class': 'IncrementalCompactionStrategy'}}\n"
               "    AND compression = {{'sstable_compression': 'org.apache.cassandra.io.compress.LZ4Compressor'}}\n"
               "    AND crc_check_chance = 1\n"
               "    AND default_time_to_live = 0\n"
               "    AND gc_grace_seconds = 864000\n"
               "    AND max_index_interval = 2048\n"
               "    AND memtable_flush_period_in_ms = 0\n"
               "    AND min_index_interval = 128\n"
               "    AND speculative_retry = '99.0PERCENTILE'\n"
               "    AND paxos_grace_seconds = 43200\n"
               "    AND tombstone_gc = {{'mode': 'timeout', 'propagation_delay_in_seconds': '3600'}};\n",
        "\"CF2\"": "CREATE TABLE {ks}.\"CF2\" (\n"
                 "    pk blob,\n"
                 "    \"CK\" blob,\n"
                 "    col1 blob,\n"
                 "    col2 blob,\n"
                 "    PRIMARY KEY (pk, \"CK\")\n"
                 ") WITH CLUSTERING ORDER BY (\"CK\" DESC)\n"
                 "    AND bloom_filter_fp_chance = 0.02\n"
                 "    AND caching = {{'keys': 'ALL', 'rows_per_partition': 'ALL'}}\n"
                 "    AND comment = ''\n"
                 "    AND compaction = {{'class': 'IncrementalCompactionStrategy'}}\n"
                 "    AND compression = {{'sstable_compression': 'org.apache.cassandra.io.compress.LZ4Compressor'}}\n"
                 "    AND crc_check_chance = 1\n"
                 "    AND default_time_to_live = 0\n"
                 "    AND gc_grace_seconds = 954000\n"
                 "    AND max_index_interval = 3048\n"
                 "    AND memtable_flush_period_in_ms = 60000\n"
                 "    AND min_index_interval = 128\n"
                 "    AND speculative_retry = '99.0PERCENTILE'\n"
                 "    AND paxos_grace_seconds = 43200\n"
                 "    AND tombstone_gc = {{'mode': 'timeout', 'propagation_delay_in_seconds': '3600'}};\n",
        "\"Cf3\"": "CREATE TABLE {ks}.\"Cf3\" (\n"
                 "    pk blob,\n"
                 "    pk2 blob,\n"
                 "    \"CK\" blob,\n"
                 "    col1 blob,\n"
                 "    col2 blob,\n"
                 "    PRIMARY KEY ((pk, pk2), \"CK\")\n"
                 ") WITH CLUSTERING ORDER BY (\"CK\" DESC)\n"
                 "    AND bloom_filter_fp_chance = 0.02\n"
                 "    AND caching = {{'keys': 'ALL', 'rows_per_partition': 'ALL'}}\n"
                 "    AND comment = ''\n"
                 "    AND compaction = {{'class': 'IncrementalCompactionStrategy'}}\n"
                 "    AND compression = {{'sstable_compression': 'org.apache.cassandra.io.compress.LZ4Compressor'}}\n"
                 "    AND crc_check_chance = 1\n"
                 "    AND default_time_to_live = 0\n"
                 "    AND gc_grace_seconds = 954000\n"
                 "    AND max_index_interval = 3048\n"
                 "    AND memtable_flush_period_in_ms = 60000\n"
                 "    AND min_index_interval = 128\n"
                 "    AND speculative_retry = '99.0PERCENTILE'\n"
                 "    AND paxos_grace_seconds = 43200\n"
                 "    AND tombstone_gc = {{'mode': 'timeout', 'propagation_delay_in_seconds': '3600'}};\n",
        "cf4": "CREATE TABLE {ks}.cf4 (\n"
               "    pk blob,\n"
               "    col1 blob,\n"
               "    col2 blob,\n"
               "    pn phone,\n"
               "    PRIMARY KEY (pk)\n"
               ") WITH "
               "     bloom_filter_fp_chance = 0.02\n"
               "    AND caching = {{'keys': 'ALL', 'rows_per_partition': 'ALL'}}\n"
               "    AND comment = ''\n"
               "    AND compaction = {{'class': 'IncrementalCompactionStrategy'}}\n"
               "    AND compression = {{'sstable_compression': 'org.apache.cassandra.io.compress.LZ4Compressor'}}\n"
               "    AND crc_check_chance = 1\n"
               "    AND default_time_to_live = 0\n"
               "    AND gc_grace_seconds = 954000\n"
               "    AND max_index_interval = 3048\n"
               "    AND memtable_flush_period_in_ms = 60000\n"
               "    AND min_index_interval = 128\n"
               "    AND speculative_retry = '99.0PERCENTILE'\n"
               "    AND paxos_grace_seconds = 43200\n"
               "    AND tombstone_gc = {{'mode': 'timeout', 'propagation_delay_in_seconds': '3600'}};\n",
    }
    with new_test_keyspace(cql, f"WITH replication = {{'class': 'NetworkTopologyStrategy', '{this_dc}': 1}}") as ks:
        with new_type(cql, ks, "(country_code int, number text)", name="phone"):
            for name, create in cql_create_tables.items():
                create = create.format(ks=ks)
                cql.execute(create)
                try:
                    desc = cql.execute(f"DESCRIBE TABLE {ks}.{name}").one().create_statement
                    assert normalize_white_space(desc) == normalize_white_space(create)
                finally:
                    cql.execute(f"DROP TABLE {ks}.{name}")


def test_describe_view_schema(cql, this_dc, scylla_only):
    # The C++ test used a keyspace named "KS", to check quoting of the
    # keyspace name in the DESCRIBE output. We use a similar mixed-case name.
    ks = '"KS' + unique_name() + '"'
    base_table = ("CREATE TABLE {ks}.\"cF\" (\n"
                  "    pk blob,\n"
                  "    pk1 blob,\n"
                  "    ck blob,\n"
                  "    ck1 blob,\n"
                  "    \"COL1\" blob,\n"
                  "    col2 blob,\n"
                  "    PRIMARY KEY ((pk, pk1), ck, ck1)\n"
                  ") WITH CLUSTERING ORDER BY (ck ASC, ck1 ASC)\n"
                  "    AND bloom_filter_fp_chance = 0.01\n"
                  "    AND caching = {{'keys': 'ALL', 'rows_per_partition': 'ALL'}}\n"
                  "    AND comment = ''\n"
                  "    AND compaction = {{'class': 'IncrementalCompactionStrategy'}}\n"
                  "    AND compression = {{'sstable_compression': 'org.apache.cassandra.io.compress.LZ4Compressor'}}\n"
                  "    AND crc_check_chance = 1\n"
                  "    AND default_time_to_live = 0\n"
                  "    AND gc_grace_seconds = 864000\n"
                  "    AND max_index_interval = 2048\n"
                  "    AND memtable_flush_period_in_ms = 0\n"
                  "    AND min_index_interval = 128\n"
                  "    AND speculative_retry = '99.0PERCENTILE'\n"
                  "    AND paxos_grace_seconds = 43200\n"
                  "    AND tombstone_gc = {{'mode': 'timeout', 'propagation_delay_in_seconds': '3600'}};\n").format(ks=ks)

    def index_statement(name, target):
        return (f"CREATE INDEX {name} ON {ks}.\"cF\"({target}) WITH bloom_filter_fp_chance = 0.01\n"
                "    AND caching = {'keys': 'ALL', 'rows_per_partition': 'ALL'}\n"
                "    AND comment = ''\n"
                "    AND compaction = {'class': 'IncrementalCompactionStrategy'}\n"
                "    AND compression = {'sstable_compression': 'org.apache.cassandra.io.compress.LZ4Compressor'}\n"
                "    AND crc_check_chance = 1\n"
                "    AND default_time_to_live = 0\n"
                "    AND gc_grace_seconds = 864000\n"
                "    AND max_index_interval = 2048\n"
                "    AND memtable_flush_period_in_ms = 0\n"
                "    AND min_index_interval = 128\n"
                "    AND speculative_retry = '99.0PERCENTILE'\n"
                "    AND scylla_tags = {'system:synchronous_view_updates': 'true'}\n"
                "    AND tombstone_gc = {'mode': 'timeout', 'propagation_delay_in_seconds': '3600'}\n"
                "    AND synchronous_updates = true;")

    # (object type for DESCRIBE, object name, create statement)
    cql_create_objects = [
        ("MATERIALIZED VIEW", "cf_view",
         f"CREATE MATERIALIZED VIEW {ks}.cf_view AS\n"
         "    SELECT \"COL1\", pk, pk1, ck1, ck\n"
         f"    FROM {ks}.\"cF\"\n"
         "    WHERE pk IS NOT null AND \"COL1\" IS NOT null AND pk1 IS NOT null AND ck1 IS NOT null AND ck IS NOT null\n"
         "    PRIMARY KEY (\"COL1\", pk, pk1, ck1, ck)\n"
         "    WITH CLUSTERING ORDER BY (pk ASC, pk1 ASC, ck1 ASC, ck ASC)\n"
         "    AND bloom_filter_fp_chance = 0.01\n"
         "    AND caching = {'keys': 'ALL', 'rows_per_partition': 'ALL'}\n"
         "    AND comment = ''\n"
         "    AND compaction = {'class': 'IncrementalCompactionStrategy'}\n"
         "    AND compression = {'sstable_compression': 'org.apache.cassandra.io.compress.LZ4Compressor'}\n"
         "    AND crc_check_chance = 1\n"
         "    AND default_time_to_live = 0\n"
         "    AND gc_grace_seconds = 864000\n"
         "    AND max_index_interval = 2048\n"
         "    AND memtable_flush_period_in_ms = 0\n"
         "    AND min_index_interval = 128\n"
         "    AND speculative_retry = '99.0PERCENTILE'\n"
         "    AND paxos_grace_seconds = 43200\n"
         "    AND tombstone_gc = {'mode': 'timeout', 'propagation_delay_in_seconds': '3600'};\n"),
        ("INDEX", "cf_index", index_statement("cf_index", "col2")),
        ("INDEX", "cf_index1", index_statement("cf_index1", "pk")),
        ("INDEX", "cf_index2", index_statement("cf_index2", "pk1")),
        ("INDEX", "cf_index3", index_statement("cf_index3", "ck1")),
        ("INDEX", "cf_index4", index_statement("cf_index4", "(pk, pk1),col2")),
    ]

    cql.execute(f"CREATE KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', '{this_dc}': 1}}")
    try:
        cql.execute(base_table)
        for kind, name, create in cql_create_objects:
            cql.execute(create)
            desc = cql.execute(f"DESCRIBE {kind} {ks}.{name}").one().create_statement
            assert normalize_white_space(desc) == normalize_white_space(create)

            base_desc = cql.execute(f"DESCRIBE TABLE {ks}.\"cF\"").one().create_statement
            assert normalize_white_space(base_desc) == normalize_white_space(base_table)
    finally:
        cql.execute(f"DROP KEYSPACE {ks}")


def cql_func_require_nofail(cql, table, fct, inp):
    return cql.execute(f"SELECT {fct}({inp}) FROM {table}")


def cql_func_require_throw(cql, table, exception, fct, inp):
    with pytest.raises(exception):
        cql.execute(f"SELECT {fct}({inp}) FROM {table}")


# Note that the bigint column "l" holds a number of milliseconds since the
# epoch - the same time as "t". Functions taking a timestamp also accept a
# bigint, interpreted this way.
@pytest.fixture(scope="module")
def time_uuid_fcts_table(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "id int primary key, t timestamp, l bigint, f float, u timeuuid, d date") as table:
        cql.execute(f"INSERT INTO {table} (id, t, l, f, u, d) VALUES "
                    "(1, 1579072460606, 1579072460606, 1579072460606, a66525e0-3766-11ea-8080-808080808080, '2020-01-13')")
        cql.execute(f"SELECT * FROM {table}")
        yield table


def test_basic_time_uuid_fcts(cql, time_uuid_fcts_table):
    table = time_uuid_fcts_table
    cql_func_require_nofail(cql, table, "currenttime", "")
    cql_func_require_nofail(cql, table, "currentdate", "")
    cql_func_require_nofail(cql, table, "now", "")
    cql_func_require_nofail(cql, table, "currenttimeuuid", "")
    cql_func_require_nofail(cql, table, "currenttimestamp", "")


def test_time_uuid_fcts_input_validation(cql, time_uuid_fcts_table):
    table = time_uuid_fcts_table

    def nofail(fct, inp):
        cql_func_require_nofail(cql, table, fct, inp)

    def throw(exception, fct, inp):
        cql_func_require_throw(cql, table, exception, fct, inp)

    # test timestamp arg
    def require_timestamp(fct):
        nofail(fct, "t")
        nofail(fct, "l")
        throw(InvalidRequest, fct, "f")
        throw(InvalidRequest, fct, "u")
        throw(InvalidRequest, fct, "d")

        throw(InvalidRequest, fct, "currenttime()")
        throw(InvalidRequest, fct, "currentdate()")
        throw(InvalidRequest, fct, "now()")
        throw(InvalidRequest, fct, "currenttimeuuid()")
        nofail(fct, "currenttimestamp()")

    require_timestamp("mintimeuuid")
    require_timestamp("maxtimeuuid")

    # test timeuuid or date arg
    def require_timeuuid_or_date(fct):
        throw(InvalidRequest, fct, "t")
        throw(InvalidRequest, fct, "l")
        throw(InvalidRequest, fct, "f")
        nofail(fct, "u")
        nofail(fct, "d")

        throw(InvalidRequest, fct, "currenttime()")
        nofail(fct, "currentdate()")
        nofail(fct, "now()")
        nofail(fct, "currenttimeuuid()")
        throw(InvalidRequest, fct, "currenttimestamp()")

    require_timeuuid_or_date("totimestamp")

    # test timestamp or timeuuid arg
    def require_timestamp_or_timeuuid(fct):
        nofail(fct, "t")
        nofail(fct, "l")
        throw(InvalidRequest, fct, "f")
        nofail(fct, "u")
        throw(InvalidRequest, fct, "d")

        throw(InvalidRequest, fct, "currenttime()")
        throw(InvalidRequest, fct, "currentdate()")
        nofail(fct, "now()")
        nofail(fct, "currenttimeuuid()")
        nofail(fct, "currenttimestamp()")

    require_timestamp_or_timeuuid("todate")

    # test timestamp, timeuuid, or date arg
    def require_timestamp_timeuuid_or_date(fct):
        nofail(fct, "t")
        nofail(fct, "l")
        throw(InvalidRequest, fct, "f")
        nofail(fct, "u")
        nofail(fct, "d")

        throw(InvalidRequest, fct, "currenttime()")
        nofail(fct, "currentdate()")
        nofail(fct, "now()")
        nofail(fct, "currenttimeuuid()")
        nofail(fct, "currenttimestamp()")

    require_timestamp_timeuuid_or_date("tounixtimestamp")


def test_time_uuid_fcts_result(cql, time_uuid_fcts_table):
    table = time_uuid_fcts_table

    def nofail(fct, inp):
        cql_func_require_nofail(cql, table, fct, inp)

    def throw(exception, fct, inp):
        cql_func_require_throw(cql, table, exception, fct, inp)

    # test timestamp arg
    def require_timestamp(fct):
        throw(InvalidRequest, fct, "mintimeuuid(t)")
        throw(InvalidRequest, fct, "maxtimeuuid(t)")
        nofail(fct, "totimestamp(u)")
        throw(InvalidRequest, fct, "todate(u)")
        nofail(fct, "tounixtimestamp(u)")

    require_timestamp("mintimeuuid")
    require_timestamp("maxtimeuuid")

    # test timeuuid or date arg
    def require_timeuuid_or_date(fct):
        nofail(fct, "mintimeuuid(t)")
        nofail(fct, "maxtimeuuid(t)")
        throw(InvalidRequest, fct, "totimestamp(u)")
        nofail(fct, "todate(u)")
        throw(InvalidRequest, fct, "tounixtimestamp(u)")

    require_timeuuid_or_date("totimestamp")

    # test timestamp or timeuuid arg ("todate"): the C++ test had no checks here.

    # test timestamp, timeuuid, or date arg
    def require_timestamp_timeuuid_or_date(fct):
        nofail(fct, "mintimeuuid(t)")
        nofail(fct, "maxtimeuuid(t)")
        nofail(fct, "totimestamp(u)")
        nofail(fct, "todate(u)")
        nofail(fct, "tounixtimestamp(u)")

    require_timestamp_timeuuid_or_date("tounixtimestamp")


# Cassandra 5 removed the deprecated functions dateof() and unixtimestampof()
# (CASSANDRA-18328), replaced by totimestamp() and tounixtimestamp(). Scylla
# still supports them, so the following two tests check them, like the above
# two tests check the other functions, only on Scylla.
def test_deprecated_time_uuid_fcts_input_validation(cql, time_uuid_fcts_table, scylla_only):
    table = time_uuid_fcts_table

    def nofail(fct, inp):
        cql_func_require_nofail(cql, table, fct, inp)

    def throw(exception, fct, inp):
        cql_func_require_throw(cql, table, exception, fct, inp)

    # test timeuuid arg
    def require_timeuuid(fct):
        throw(InvalidRequest, fct, "t")
        throw(InvalidRequest, fct, "l")
        throw(InvalidRequest, fct, "f")
        nofail(fct, "u")
        throw(InvalidRequest, fct, "d")

        throw(InvalidRequest, fct, "currenttime()")
        throw(InvalidRequest, fct, "currentdate()")
        nofail(fct, "now()")
        nofail(fct, "currenttimeuuid()")
        throw(InvalidRequest, fct, "currenttimestamp()")

    require_timeuuid("dateof")
    require_timeuuid("unixtimestampof")


def test_deprecated_time_uuid_fcts_result(cql, time_uuid_fcts_table, scylla_only):
    table = time_uuid_fcts_table

    def nofail(fct, inp):
        cql_func_require_nofail(cql, table, fct, inp)

    def throw(exception, fct, inp):
        cql_func_require_throw(cql, table, exception, fct, inp)

    # test timeuuid arg
    def require_timeuuid(fct):
        nofail(fct, "mintimeuuid(t)")
        nofail(fct, "maxtimeuuid(t)")
        throw(InvalidRequest, fct, "dateof(u)")
        throw(InvalidRequest, fct, "unixtimestampof(u)")
        throw(InvalidRequest, fct, "totimestamp(u)")
        throw(InvalidRequest, fct, "todate(u)")
        throw(InvalidRequest, fct, "tounixtimestamp(u)")

    require_timeuuid("dateof")
    require_timeuuid("unixtimestampof")

    # results of dateof() and unixtimestampof() as arguments of the other
    # functions
    for fct in ["mintimeuuid", "maxtimeuuid", "tounixtimestamp"]:
        nofail(fct, "dateof(u)")
        nofail(fct, "unixtimestampof(u)")
    throw(InvalidRequest, "totimestamp", "dateof(u)")
    throw(InvalidRequest, "totimestamp", "unixtimestampof(u)")


# Executes a prepared statement with SERIAL serial consistency (and the given
# consistency level), and checks its result rows, ignoring order.
def execute_prepared_serial(cql, query, params, expected_rows, cl=ConsistencyLevel.ONE):
    stmt = cql.prepare(query)
    bound = stmt.bind(params)
    bound.consistency_level = cl
    bound.serial_consistency_level = ConsistencyLevel.SERIAL
    rows = [tuple(r) for r in cql.execute(bound)]
    assert sorted(rows, key=repr) == sorted([tuple(r) for r in expected_rows], key=repr)


def test_null_value_tuple_floating_types_and_uuids(cql, test_keyspace):
    def test_for_single_type(typ, update_value):
        with new_test_table(cql, test_keyspace, f"k int PRIMARY KEY, test {typ}") as table:
            cql.execute(f"INSERT INTO {table} (k, test) VALUES (0, null)")
            # a list containing a single null value. When the condition is
            # true, Cassandra returns just the [applied] column, while
            # Scylla also returns the old value (docs/kb/lwt-differences.rst).
            execute_prepared_serial(cql, f"UPDATE {table} SET test={update_value} WHERE k=0 IF test IN ?",
                                    [[None]], [(True, None) if is_scylla(cql) else (True,)])

    test_for_single_type("double", "1.0")
    test_for_single_type("float", "1.0")
    test_for_single_type("uuid", str(uuid.uuid4()))
    test_for_single_type("timeuuid", "00000000-0000-1000-0000-000000000000")


# Scylla allows the LIKE operator in LWT conditions (IF). Cassandra doesn't -
# its grammar doesn't allow LIKE in IF conditions, so this test fails on
# Cassandra with a syntax error.
def test_like_parameter_marker(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, col text") as table:
        cql.execute(f"INSERT INTO  {table} (pk, col) VALUES (1, 'aaa')")
        cql.execute(f"INSERT INTO  {table} (pk, col) VALUES (2, 'bbb')")
        cql.execute(f"INSERT INTO  {table} (pk, col) VALUES (3, 'ccc')")

        query = f"UPDATE {table} SET col = ? WHERE pk = ? IF col LIKE ?"
        execute_prepared_serial(cql, query, ["err", 9, "e%"], [(False, None)])
        execute_prepared_serial(cql, query, ["err", 9, "e%"], [(False, None)])
        execute_prepared_serial(cql, query, ["chg", 1, "a%"], [(True, "aaa")])
        execute_prepared_serial(cql, query, ["err", 1, "a%"], [(False, "chg")])
        execute_prepared_serial(cql, query, ["chg", 2, "b%"], [(True, "bbb")])
        execute_prepared_serial(cql, query, ["err", 1, "a%"], [(False, "chg")])


def test_list_parameter_marker(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "k int PRIMARY KEY, v list<int>") as table:
        cql.execute(f"INSERT INTO  {table} (k, v) VALUES (1, [10, 20, 30])")

        query = f"UPDATE {table} SET v=:upd_v WHERE k=1 IF v[:i] in :v"
        execute_prepared_serial(cql, query, [[100, 200, 300], 1, [21, 22, 23]], [(False, [10, 20, 30])])
        # When the condition is true, Cassandra returns just the [applied]
        # column, while Scylla also returns the old value
        # (docs/kb/lwt-differences.rst).
        execute_prepared_serial(cql, query, [[100, 200, 300], 1, [20, 21, 22]],
                                [(True, [10, 20, 30]) if is_scylla(cql) else (True,)])


@pytest.fixture(scope="module")
def serial_consistency_table(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "a int, b int, primary key (a,b)") as table:
        cql.execute(f"INSERT INTO {table} (a, b) VALUES (1, 1)")
        cql.execute(f"INSERT INTO {table} (a, b) VALUES (1, 2)")
        cql.execute(f"INSERT INTO {table} (a, b) VALUES (2, 1)")
        cql.execute(f"INSERT INTO {table} (a, b) VALUES (2, 2)")
        yield table


def test_select_serial_consistency(cql, serial_consistency_table):
    table = serial_consistency_table
    execute_prepared_serial(cql, f"select * from {table} where a = 1", [], [(1, 1), (1, 2)], ConsistencyLevel.SERIAL)


# Cassandra (checked with Cassandra 5) allows SERIAL reads of multiple
# partitions - scans and multi-partition IN queries. Scylla only allows SERIAL
# reads of a single partition, and rejects these reads with "SERIAL/LOCAL_SERIAL
# consistency may only be requested for one partition at a time".
@pytest.mark.xfail(reason="Scylla doesn't support SERIAL reads of multiple partitions")
def test_select_serial_consistency_multi_partition(cql, serial_consistency_table):
    table = serial_consistency_table
    execute_prepared_serial(cql, f"select * from {table} allow filtering", [],
                            [(1, 1), (1, 2), (2, 1), (2, 2)], ConsistencyLevel.SERIAL)
    execute_prepared_serial(cql, f"select * from {table} where  b > 1 allow filtering", [],
                            [(1, 2), (2, 2)], ConsistencyLevel.SERIAL)
    execute_prepared_serial(cql, f"select * from {table} where  a in (1, 3)", [],
                            [(1, 1), (1, 2)], ConsistencyLevel.SERIAL)


def test_range_deletions_for_specific_column(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int, ck int, col text, PRIMARY KEY(pk, ck)") as table:
        cql.execute(f"INSERT INTO {table} (pk, ck, col) VALUES (1, 1, 'aaa')")
        cql.execute(f"INSERT INTO {table} (pk, ck, col) VALUES (1, 2, 'bbb')")
        cql.execute(f"INSERT INTO {table} (pk, ck, col) VALUES (1, 3, 'ccc')")

        with pytest.raises(InvalidRequest):
            cql.execute(f"DELETE col FROM {table} WHERE pk = 0 AND ck > 1 AND ck <= 3")


# Check that altering an unrelated table property doesn't reset default_time_to_live.
def test_alter_table_default_ttl_reset(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "a int, b int, PRIMARY KEY (a)", "WITH default_time_to_live=10") as table:
        ks, cf = table.split('.')
        def default_ttl():
            return cql.execute("SELECT default_time_to_live FROM system_schema.tables WHERE keyspace_name = %s AND table_name = %s",
                               (ks, cf)).one().default_time_to_live
        assert default_ttl() == 10
        cql.execute(f"ALTER TABLE {table} WITH gc_grace_seconds=0")
        assert default_ttl() == 10


def test_impossible_where(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, r int") as table:
        cql.execute(f"INSERT INTO {table} (p, r) VALUES (0, 0)")
        cql.execute(f"INSERT INTO {table} (p, r) VALUES (1, 10)")
        cql.execute(f"INSERT INTO {table} (p, r) VALUES (2, 20)")
        assert list(cql.execute(f"SELECT * FROM {table} WHERE r>10 AND r<10 ALLOW FILTERING")) == []
        assert list(cql.execute(f"SELECT * FROM {table} WHERE r>=10 AND r<=0 ALLOW FILTERING")) == []

    with new_test_table(cql, test_keyspace, "p int, c int, PRIMARY KEY(p, c)", "WITH CLUSTERING ORDER BY (c DESC)") as table:
        cql.execute(f"INSERT INTO {table} (p, c) VALUES (0, 0)")
        cql.execute(f"INSERT INTO {table} (p, c) VALUES (1, 10)")
        cql.execute(f"INSERT INTO {table} (p, c) VALUES (2, 20)")
        assert list(cql.execute(f"SELECT * FROM {table} WHERE c>10 AND c<10 ALLOW FILTERING")) == []
        assert list(cql.execute(f"SELECT * FROM {table} WHERE c>=10 AND c<=0 ALLOW FILTERING")) == []


# Check that unpaged queries in the statement scheduling group are subject to
# max_memory_for_unlimited_query_{soft,hard}_limit, while paged queries are not.
# NOTE: the original C++ test also ran the queries in the streaming and default
# scheduling groups (where unpaged queries are not limited); CQL requests always
# run in the statement scheduling group, so only that part is checked here.
def test_query_limit(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "pk int, ck int, v text, PRIMARY KEY (pk, ck)") as table:
        insert = cql.prepare(f"INSERT INTO {table} (pk, ck, v) VALUES (?, ?, ?)")
        pk = 0
        value = 'a' * 1024
        num_rows = 10
        for i in range(num_rows):
            cql.execute(insert, [pk, i, value])

        normal_rows = [(pk, ck, value) for ck in range(num_rows)]
        reversed_rows = list(reversed(normal_rows))

        with config_value_context(cql, 'max_memory_for_unlimited_query_soft_limit', '256'), \
                config_value_context(cql, 'max_memory_for_unlimited_query_hard_limit', '1024'):
            for is_paged in [True, False]:
                for is_reversed in [True, False]:
                    should_fail = not is_paged
                    select = SimpleStatement(f"SELECT * FROM {table} WHERE pk = {pk} ORDER BY ck {'DESC' if is_reversed else 'ASC'}",
                                             fetch_size=10000 if is_paged else None)
                    expected_rows = reversed_rows if is_reversed else normal_rows
                    # Even though we chose a large page size, for reversed queries we may
                    # still obtain multiple pages; the driver fetches them all for us.
                    if should_fail:
                        with pytest.raises(ReadFailure):
                            list(cql.execute(select))
                    else:
                        assert list(cql.execute(select)) == expected_rows

            # A full scan is limited the same way.
            for is_paged in [True, False]:
                select = SimpleStatement(f"SELECT * FROM {table}", fetch_size=10000 if is_paged else None)
                if is_paged:
                    assert list(cql.execute(select)) == normal_rows
                else:
                    with pytest.raises(ReadFailure):
                        list(cql.execute(select))


# test_query_limit above checks that an unpaged query fails if its result
# needs more memory than max_memory_for_unlimited_query_hard_limit. But Scylla
# reads some unpaged queries in internal pages of select_internal_page_size
# rows - queries which need filtering, and aggregation queries including
# GROUP BY - and checks the limit on each of these pages separately, not on
# the whole result, which it keeps in memory. Here the result is about 20 KB,
# the limit is 4 KB, and each internal page is about 2 KB. The plain query is
# rejected, as it should be, but the others succeed and return all the rows.
# Reproduces SCYLLADB-5480.
@pytest.mark.parametrize('what, where', [
    pytest.param('*', '', id='plain'),
    pytest.param('*', "WHERE v = '{v}' ALLOW FILTERING", id='filtering',
        marks=pytest.mark.xfail(reason='SCYLLADB-5480')),
    pytest.param('*', "WHERE p IN (0, 1) AND v = '{v}' ORDER BY c DESC ALLOW FILTERING", id='filtering_in_order_by',
        marks=pytest.mark.xfail(reason='SCYLLADB-5480')),
    pytest.param('p, c, v', 'WHERE p IN (0, 1) GROUP BY p, c ORDER BY c DESC', id='group_by',
        marks=pytest.mark.xfail(reason='SCYLLADB-5480')),
])
def test_query_limit_internal_paging(cql, test_keyspace, scylla_only, what, where):
    with new_test_table(cql, test_keyspace, 'p int, c int, v text, PRIMARY KEY (p, c)') as table:
        v = 'a' * 1024
        insert = cql.prepare(f'INSERT INTO {table} (p, c, v) VALUES (?, ?, ?)')
        for p in range(2):
            for c in range(10):
                cql.execute(insert, [p, c, v])
        select = SimpleStatement(f'SELECT {what} FROM {table} ' + where.format(v=v), fetch_size=None)
        with config_value_context(cql, 'select_internal_page_size', '2'), \
                config_value_context(cql, 'max_memory_for_unlimited_query_soft_limit', '4096'), \
                config_value_context(cql, 'max_memory_for_unlimited_query_hard_limit', '4096'):
            with pytest.raises(ReadFailure):
                list(cql.execute(select))


# BYPASS CACHE is a Scylla extension. Cassandra doesn't have a row cache
# (unless enabled per table), so its reads go to the sstables anyway.
def bypass_cache(cql):
    return " BYPASS CACHE" if is_scylla(cql) else ""


# Reproduces https://github.com/scylladb/scylla/issues/3552
# when clustering-key filtering is enabled in filter_sstable_for_reader.
# The C++ test flushed the memtables and cleared the row cache before reading;
# here we flush and read with BYPASS CACHE, so the reads go to the sstables.
# (The C++ test also forced sstable_format "me", which is the default.)
@pytest.mark.parametrize("compaction_strategy", ["LeveledCompactionStrategy", "TimeWindowCompactionStrategy"])
def test_clustering_filtering(cql, test_keyspace, compaction_strategy):
    with new_test_table(cql, test_keyspace, "pk text, ck int, v text, PRIMARY KEY(pk, ck)",
                        f"WITH COMPACTION = {{'class': '{compaction_strategy}'}}") as table:
        cql.execute(f"INSERT INTO {table} (pk, ck, v) VALUES ('a', 1, 'a1')")
        flush(cql, table)
        assert list(cql.execute(f"SELECT v FROM {table} WHERE pk='a' AND ck=0 ALLOW FILTERING{bypass_cache(cql)}")) == []
        assert list(cql.execute(f"SELECT v FROM {table}{bypass_cache(cql)}")) == [('a1',)]


@pytest.mark.parametrize("compaction_strategy", ["LeveledCompactionStrategy", "TimeWindowCompactionStrategy"])
def test_clustering_filtering_2(cql, test_keyspace, compaction_strategy):
    with new_test_table(cql, test_keyspace, "pk text, ck int, v text, PRIMARY KEY(pk, ck)",
                        f"WITH COMPACTION = {{'class': '{compaction_strategy}'}}") as table:
        cql.execute(f"INSERT INTO {table} (pk, ck, v) VALUES ('a', 1, 'a1')")
        cql.execute(f"INSERT INTO {table} (pk, ck, v) VALUES ('b', 2, 'b2')")
        flush(cql, table)
        assert list(cql.execute(f"SELECT v FROM {table} WHERE pk='a' AND ck=0 ALLOW FILTERING{bypass_cache(cql)}")) == []
        assert list(cql.execute(f"SELECT v FROM {table}{bypass_cache(cql)}")) == [('a1',), ('b2',)]


@pytest.mark.parametrize("compaction_strategy", ["LeveledCompactionStrategy", "TimeWindowCompactionStrategy"])
def test_clustering_filtering_3(cql, test_keyspace, compaction_strategy):
    with new_test_table(cql, test_keyspace, "pk text, ck int, v text, PRIMARY KEY(pk, ck)",
                        f"WITH COMPACTION = {{'class': '{compaction_strategy}'}}") as table:
        with no_autocompaction_context(cql, table):
            cql.execute(f"INSERT INTO {table} (pk, ck, v) VALUES ('a', 1, 'a1')")
            flush(cql, table)
            cql.execute(f"INSERT INTO {table} (pk, ck, v) VALUES ('b', 0, 'b0')")
            flush(cql, table)
            assert list(cql.execute(f"SELECT v FROM {table} WHERE pk='a' AND ck=0 ALLOW FILTERING{bypass_cache(cql)}")) == []
            assert list(cql.execute(f"SELECT v FROM {table}{bypass_cache(cql)}")) == [('a1',), ('b0',)]


def test_counter_column_added_into_non_counter_table(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int, ck int, PRIMARY KEY(pk, ck)") as table:
        with pytest.raises(ConfigurationException):
            cql.execute(f'ALTER TABLE {table} ADD "c" counter')


# Timestamps in nanoseconds (instead of microseconds) are too far in the future
# and should be rejected.
def test_invalid_using_timestamps(cql, test_keyspace, scylla_only):
    now_nano = time.time_ns()
    with new_test_table(cql, test_keyspace, "a int, b int, PRIMARY KEY (a)") as table:
        with pytest.raises(InvalidRequest):
            cql.execute(f"INSERT INTO {table} (a, b) VALUES (1, 1) USING TIMESTAMP {now_nano}")

        cql.execute(f"INSERT INTO {table} (a, b) VALUES (1, 1)")
        with pytest.raises(InvalidRequest):
            cql.execute(f"UPDATE {table} USING TIMESTAMP {now_nano} SET b = 10 WHERE a = 1")
        with pytest.raises(InvalidRequest):
            cql.execute(f"DELETE b FROM {table} USING TIMESTAMP {now_nano} WHERE a = 1")
        with pytest.raises(InvalidRequest):
            cql.execute(f"BEGIN BATCH USING TIMESTAMP {now_nano} INSERT INTO {table} (a, b) VALUES (2, 2); APPLY BATCH")


def test_twcs_non_optimal_query_path(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "pk int, ck int, v int, s int static, PRIMARY KEY (pk, ck)",
                        " WITH compaction = {"
                        "   'compaction_window_size': '1',"
                        "   'compaction_window_unit': 'MINUTES',"
                        "   'class': 'org.apache.cassandra.db.compaction.TimeWindowCompactionStrategy'"
                        "}") as table:
        cql.execute(f"INSERT INTO {table} (pk, ck, v) VALUES (0, 0, 0)")
        cql.execute(f"INSERT INTO {table} (pk, ck, v) VALUES (1, 0, 0)")
        cql.execute(f"INSERT INTO {table} (pk, ck, v) VALUES (0, 1, 0)")
        cql.execute(f"INSERT INTO {table} (pk, ck, v) VALUES (1, 1, 0)")

        flush(cql, table)

        # Not really testing anything, just ensure that we execute the non-optimal
        # sstable read path of TWCS tables too, allowing ASAN to shake out any memory
        # related bugs.
        # The non-optimal read path is triggered by having a static column, see
        # `sstables::time_series_sstable_set::create_single_key_sstable_reader()`.
        cql.execute(f"SELECT * FROM {table} WHERE pk = 0 BYPASS CACHE")


def test_twcs_optimal_query_path(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "pk int, ck int, v int, PRIMARY KEY (pk, ck)",
                        " WITH compaction = {"
                        "   'compaction_window_size': '1',"
                        "   'compaction_window_unit': 'MINUTES',"
                        "   'class': 'org.apache.cassandra.db.compaction.TimeWindowCompactionStrategy'"
                        "}") as table:
        cql.execute(f"INSERT INTO {table} (pk, ck, v) VALUES (0, 0, 0)")

        flush(cql, table)

        # Not really testing anything, just ensure that we execute the optimal
        # sstable read path of TWCS tables too, allowing ASAN to shake out any memory
        # related bugs.
        assert len(list(cql.execute(f"SELECT * FROM {table} WHERE pk = 0 BYPASS CACHE"))) == 1


# Check that unselected columns don't count towards the memory limit of
# unpaged queries: each row has a 100KB column, 20 rows in total (2MB),
# while the limit is 1MB, but we select only the (small) key columns.
# NOTE: the original C++ test also set the reader concurrency semaphore's
# available memory to the total memory and sanity-checked that it runs in
# the statement scheduling group; neither is reachable (or needed) here, as
# CQL requests always run in the statement scheduling group.
def test_query_unselected_columns(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "pk int, ck int, v text, PRIMARY KEY (pk, ck)") as table:
        num_rows = 20
        val = 'a' * (100 * 1024)
        insert = cql.prepare(f"INSERT INTO {table} (pk, ck, v) VALUES (0, ?, '{val}')")
        for ck in range(num_rows):
            cql.execute(insert, [ck])

        with config_value_context(cql, 'max_memory_for_unlimited_query_soft_limit', str(1024 * 1024)), \
                config_value_context(cql, 'max_memory_for_unlimited_query_hard_limit', str(1024 * 1024)):
            # Single partition scan
            assert len(list(cql.execute(SimpleStatement(f"SELECT pk, ck FROM {table} WHERE pk = 0", fetch_size=None)))) == num_rows
            # Full scan
            assert len(list(cql.execute(SimpleStatement(f"SELECT pk, ck FROM {table}", fetch_size=None)))) == num_rows


def test_user_based_sla_queries(cql, scylla_only):
    # Service level names are unique, but all start with "sl_" so they sort
    # after the pre-existing "driver" service level, and sl_1 < sl_2.
    prefix = f"sl_{unique_name()}"
    sl_1 = f"{prefix}_sl_1"
    sl_2 = f"{prefix}_sl_2"
    with new_user(cql) as tester:
        try:
            # test create service level with defaults
            cql.execute(f"CREATE SERVICE_LEVEL {sl_1}")
            assert list(cql.execute(f"LIST SERVICE_LEVEL {sl_1}")) == [(sl_1, None, None, 1000)]
            # create and alter service levels
            cql.execute(f"CREATE SERVICE_LEVEL {sl_2} WITH SHARES = 200")
            cql.execute(f"ALTER SERVICE_LEVEL {sl_1} WITH SHARES = 111")
            assert list(cql.execute("LIST ALL SERVICE_LEVELS")) == [
                ("driver", None, "batch", 200, "39.14%"),
                (sl_1, None, None, 111, "21.72%"),
                (sl_2, None, None, 200, "39.14%"),
            ]
            # drop service levels
            cql.execute(f"DROP SERVICE_LEVEL {sl_1}")
            assert list(cql.execute("LIST ALL SERVICE_LEVELS")) == [
                ("driver", None, "batch", 200, "50.00%"),
                (sl_2, None, None, 200, "50.00%"),
            ]

            # validate exceptions (illegal requests)
            with pytest.raises(InvalidRequest):
                cql.execute(f"DROP SERVICE_LEVEL {sl_1}")
            cql.execute(f"DROP SERVICE_LEVEL IF EXISTS {sl_1}")

            with pytest.raises(InvalidRequest):
                cql.execute(f"CREATE SERVICE_LEVEL {sl_2}")
            with pytest.raises(InvalidRequest):
                cql.execute(f"CREATE SERVICE_LEVEL {sl_2} WITH SHARES = 999")
            cql.execute(f"CREATE SERVICE_LEVEL IF NOT EXISTS {sl_2}")

            with pytest.raises(SyntaxException):
                cql.execute(f"CREATE SERVICE_LEVEL {sl_1} WITH SHARES = 0")
            with pytest.raises(SyntaxException):
                cql.execute(f"CREATE SERVICE_LEVEL {sl_1} WITH SHARES = 1001")

            # test attach role
            cql.execute(f"ATTACH SERVICE_LEVEL {sl_2} TO {tester}")
            assert list(cql.execute(f"LIST ATTACHED SERVICE_LEVEL OF {tester}")) == [(tester, sl_2)]
            assert list(cql.execute("LIST ALL ATTACHED SERVICE_LEVELS")) == [(tester, sl_2)]

            # test attachment illegal request
            with pytest.raises(InvalidRequest):
                cql.execute(f"ATTACH SERVICE_LEVEL {sl_2} TO {unique_name()}")
            with pytest.raises(InvalidRequest):
                cql.execute(f"ATTACH SERVICE_LEVEL {sl_1} TO {tester}")

            # tests detaching service levels
            tester2 = unique_name()
            cql.execute(f"CREATE ROLE {tester2}")
            cql.execute(f"CREATE SERVICE_LEVEL {sl_1} WITH SHARES = 998")
            cql.execute(f"ATTACH SERVICE_LEVEL {sl_1} TO {tester2}")
            cql.execute(f"DETACH SERVICE_LEVEL FROM {tester}")
            assert list(cql.execute(f"LIST ATTACHED SERVICE_LEVEL OF {tester2}")) == [(tester2, sl_1)]
            assert list(cql.execute(f"LIST ATTACHED SERVICE_LEVEL OF {tester}")) == []
            assert list(cql.execute("LIST ALL ATTACHED SERVICE_LEVELS")) == [(tester2, sl_1)]

            # test implicit detach when removing role
            cql.execute(f"DROP ROLE {tester2}")
            assert list(cql.execute("LIST ALL ATTACHED SERVICE_LEVELS")) == []
            cql.execute(f"ATTACH SERVICE_LEVEL {sl_1} TO {tester}")
            assert list(cql.execute("LIST ALL ATTACHED SERVICE_LEVELS")) == [(tester, sl_1)]

            # test implicit detach when removing service level
            cql.execute(f"DROP SERVICE_LEVEL {sl_1}")
            assert list(cql.execute("LIST ALL ATTACHED SERVICE_LEVELS")) == []
            with pytest.raises(InvalidRequest):
                cql.execute(f"ALTER SERVICE_LEVEL {unique_name()} WITH shares = 1")
        finally:
            cql.execute(f"DROP SERVICE_LEVEL IF EXISTS {sl_1}")
            cql.execute(f"DROP SERVICE_LEVEL IF EXISTS {sl_2}")


# Check that `current*()` CQL functions are re-evaluated on each execute
# even for prepared statements.
# Refs: #8816 (https://github.com/scylladb/scylla/issues/8816)
# We don't test the `currentdate()` function since we can't move the clock one
# day forward to demonstrate the desired behavior.
@pytest.mark.parametrize("function, type", [
    ("currenttimestamp", "timestamp"),
    ("currenttime", "time"),
    ("currenttimeuuid", "timeuuid"),
])
def test_timeuuid_fcts_prepared_re_evaluation(cql, test_keyspace, function, type):
    with new_test_table(cql, test_keyspace, f"pk {type} PRIMARY KEY") as table:
        insert = cql.prepare(f"INSERT INTO {table} (pk) VALUES ({function}())")
        cql.execute(insert)
        # currenttimestamp() has millisecond resolution, so make sure the
        # clock advances between the two executions.
        time.sleep(0.001)
        # Check that the second execution is evaluated again and yields a
        # different value.
        cql.execute(insert)
        assert len(list(cql.execute(f"SELECT * FROM {table}"))) == 2


# Returns the number of parallelized aggregation SELECT query executions,
# summed over all shards.
def get_select_parallelized(cql):
    return ScyllaMetrics.query(cql).get("scylla_cql_select_parallelized") or 0


# Run the enclosed block with parallelized aggregation enabled, and yield a
# function returning how many aggregation queries were parallelized since
# the block started.
@contextmanager
def parallelized_aggregation_enabled(cql):
    with config_value_context(cql, "enable_parallelized_aggregation", "true"):
        before = get_select_parallelized(cql)
        yield lambda: get_select_parallelized(cql) - before


def test_parallelized_select_count(cql, test_keyspace, scylla_only):
    with parallelized_aggregation_enabled(cql) as parallelized_count, \
            new_test_table(cql, test_keyspace, "k int, v int, PRIMARY KEY (k)") as table:
        value_count = 10
        for i in range(value_count):
            cql.execute(f"INSERT INTO {table} (k, v) VALUES ({i}, {i})")
        assert list(cql.execute(f"SELECT COUNT(*) FROM {table}")) == [(value_count,)]
        assert parallelized_count() == 1


def test_parallelized_select_min(cql, test_keyspace, scylla_only):
    with parallelized_aggregation_enabled(cql) as parallelized_count, \
            new_test_table(cql, test_keyspace, "k int, PRIMARY KEY (k)") as table:
        value_count = 10
        for i in range(value_count):
            cql.execute(f"INSERT INTO {table} (k) VALUES ({i})")
        assert list(cql.execute(f"SELECT MIN(k) FROM {table}")) == [(0,)]
        assert parallelized_count() == 1


def test_parallelized_select_max(cql, test_keyspace, scylla_only):
    with parallelized_aggregation_enabled(cql) as parallelized_count, \
            new_test_table(cql, test_keyspace, "k int, PRIMARY KEY (k)") as table:
        value_count = 10
        for i in range(value_count):
            cql.execute(f"INSERT INTO {table} (k) VALUES ({i})")
        assert list(cql.execute(f"SELECT MAX(k) FROM {table}")) == [(value_count - 1,)]
        assert parallelized_count() == 1


def test_parallelized_select_sum(cql, test_keyspace, scylla_only):
    with parallelized_aggregation_enabled(cql) as parallelized_count, \
            new_test_table(cql, test_keyspace, "k int, PRIMARY KEY (k)") as table:
        value_count = 10
        for i in range(value_count):
            cql.execute(f"INSERT INTO {table} (k) VALUES ({i})")
        assert list(cql.execute(f"SELECT SUM(k) FROM {table}")) == [((value_count - 1) * value_count // 2,)]
        assert parallelized_count() == 1


def test_non_parallelized_multiple_select(cql, test_keyspace, scylla_only):
    with parallelized_aggregation_enabled(cql) as parallelized_count, \
            new_test_table(cql, test_keyspace, "k int, PRIMARY KEY (k)") as table:
        value_count = 10
        for i in range(value_count):
            cql.execute(f"INSERT INTO {table} (k) VALUES ({i})")
        assert list(cql.execute(f"SELECT MIN(k), MAX(k) FROM {table}")) == [(0, value_count - 1)]
        # Despite the test's name, a SELECT with multiple aggregates is parallelized.
        assert parallelized_count() == 1


# GROUP BY queries are not parallelized.
def test_parallelized_select_sum_group_by(cql, test_keyspace, scylla_only):
    with parallelized_aggregation_enabled(cql) as parallelized_count, \
            new_test_table(cql, test_keyspace, "k int, c int, v int, PRIMARY KEY (k, c)") as table:
        value_count = 10
        for k in range(2):
            for c in range(value_count):
                cql.execute(f"INSERT INTO {table} (k, c, v) VALUES ({k}, {c}, {c})")
        expected_sum = (value_count - 1) * value_count // 2
        assert list(cql.execute(f"SELECT k, SUM(v) FROM {table} GROUP BY k")) == [(1, expected_sum), (0, expected_sum)]
        assert parallelized_count() == 0


def test_parallelized_select_counter_type(cql, test_keyspace, scylla_only):
    with parallelized_aggregation_enabled(cql) as parallelized_count, \
            new_test_table(cql, test_keyspace, "k int, c counter, PRIMARY KEY (k)") as table:
        cql.execute(f"UPDATE {table} SET c = c + 4 WHERE k = 0")
        cql.execute(f"UPDATE {table} SET c = c + 2 WHERE k = 1")

        assert list(cql.execute(f"SELECT SUM(c) FROM {table}")) == [(6,)]
        assert list(cql.execute(f"SELECT MIN(c) FROM {table}")) == [(2,)]
        assert list(cql.execute(f"SELECT MAX(c) FROM {table}")) == [(4,)]
        assert list(cql.execute(f"SELECT AVG(c) FROM {table}")) == [(3,)]
        assert parallelized_count() == 4


# It's pointless from performance pov to parallelize
# aggregation queries which reads only single partition.
def test_single_partition_aggregation_is_not_parallelized(cql, test_keyspace, scylla_only):
    value_count = 10
    with parallelized_aggregation_enabled(cql) as parallelized_count:
        with new_test_table(cql, test_keyspace, "pk int, ck int, col int, PRIMARY KEY (pk, ck)") as table:
            for pk in range(2):
                for c in range(value_count):
                    cql.execute(f"INSERT INTO {table} (pk, ck, col) VALUES ({pk}, {c}, {c})")

            assert list(cql.execute(f"SELECT COUNT(*) FROM {table} WHERE pk = 1")) == [(value_count,)]
            assert parallelized_count() == 0

            assert list(cql.execute(f"SELECT COUNT(*) FROM {table} WHERE pk = 1 AND ck = 1")) == [(1,)]
            assert parallelized_count() == 0

            # We don't check value of count(*) here but only if it wasn't parallelized
            cql.execute(f"SELECT COUNT(*) FROM {table} WHERE token(pk) = 1")
            assert parallelized_count() == 0

            assert list(cql.execute(f"SELECT COUNT(*) FROM {table} WHERE pk = 1 AND pk = 2")) == [(0,)]
            assert parallelized_count() == 0

        with new_test_table(cql, test_keyspace, "pk1 int, pk2 int, ck int, col int, PRIMARY KEY((pk1, pk2), ck)") as table2:
            for pk1 in range(2):
                for pk2 in range(2):
                    for c in range(value_count):
                        cql.execute(f"INSERT INTO {table2} (pk1, pk2, ck, col) VALUES ({pk1}, {pk2}, {c}, {c})")

            assert list(cql.execute(f"SELECT COUNT(*) FROM {table2} WHERE pk1 = 1 AND pk2 = 0")) == [(value_count,)]
            assert parallelized_count() == 0

            # Query with only partly restricted partition key requires `ALLOW FILTERING` clause
            # and we don't parallelize queries which need filtering.
            # See issue #19369.
            # (The C++ test saw an extra pk1 column in the internal result set, which
            # is used for filtering but isn't sent to the client.)
            assert list(cql.execute(f"SELECT COUNT(*) FROM {table2} WHERE pk1 = 1 ALLOW FILTERING")) == [(value_count * 2,)]
            assert parallelized_count() == 0


# A UDA with a REDUCEFUNC can be parallelized.
def test_parallelized_select_uda(cql, test_keyspace, scylla_only):
    with parallelized_aggregation_enabled(cql) as parallelized_count, \
            new_function(cql, test_keyspace, "(acc bigint, val int) RETURNS NULL ON NULL INPUT RETURNS bigint "
                         "LANGUAGE lua AS $$ return acc+val $$") as row_fct, \
            new_function(cql, test_keyspace, "(acc1 bigint, acc2 bigint) RETURNS NULL ON NULL INPUT RETURNS bigint "
                         "LANGUAGE lua AS $$ return acc1+acc2 $$") as reduce_fct, \
            new_function(cql, test_keyspace, "(acc bigint) RETURNS NULL ON NULL INPUT RETURNS bigint "
                         "LANGUAGE lua AS $$ return -acc $$") as final_fct, \
            new_aggregate(cql, test_keyspace, f"(int) SFUNC {row_fct} STYPE bigint REDUCEFUNC {reduce_fct} "
                          f"FINALFUNC {final_fct} INITCOND 0") as aggr, \
            new_test_table(cql, test_keyspace, "k int, PRIMARY KEY (k)") as table:
        value_count = 10
        for i in range(value_count):
            cql.execute(f"INSERT INTO {table} (k) VALUES ({i})")
        assert list(cql.execute(f"SELECT {test_keyspace}.{aggr}(k) FROM {table}")) == [(-((value_count - 1) * value_count // 2),)]
        assert parallelized_count() == 1


# A UDA without a REDUCEFUNC cannot be parallelized.
def test_not_parallelized_select_uda(cql, test_keyspace, scylla_only):
    with parallelized_aggregation_enabled(cql) as parallelized_count, \
            new_function(cql, test_keyspace, "(acc bigint, val int) RETURNS NULL ON NULL INPUT RETURNS bigint "
                         "LANGUAGE lua AS $$ return acc+val $$") as row_fct, \
            new_function(cql, test_keyspace, "(acc bigint) RETURNS NULL ON NULL INPUT RETURNS bigint "
                         "LANGUAGE lua AS $$ return -acc $$") as final_fct, \
            new_aggregate(cql, test_keyspace, f"(int) SFUNC {row_fct} STYPE bigint "
                          f"FINALFUNC {final_fct} INITCOND 0") as aggr, \
            new_test_table(cql, test_keyspace, "k int, PRIMARY KEY (k)") as table:
        value_count = 10
        for i in range(value_count):
            cql.execute(f"INSERT INTO {table} (k) VALUES ({i})")
        assert list(cql.execute(f"SELECT {test_keyspace}.{aggr}(k) FROM {table}")) == [(-((value_count - 1) * value_count // 2),)]
        assert parallelized_count() == 0


# Serialize a collection (in the native protocol v3+ format) whose elements
# may be null (None). The Python driver refuses to serialize nulls inside
# collections, so we build the bytes ourselves. `size_to_write` is the
# element count written in the header (for maps - the number of entries,
# while `elements_to_write` holds the keys and values interleaved).
def make_collection_raw_value(size_to_write, elements_to_write):
    out = struct.pack('>i', size_to_write)
    for val in elements_to_write:
        if val is None:
            out += struct.pack('>i', -1)
        else:
            out += struct.pack('>i', len(val)) + val
    return out


def make_int(val):
    return struct.pack('>i', val)


# Execute a prepared statement with the given already-serialized bound values,
# bypassing the driver's serialization.
def execute_with_raw_values(cql, stmt, raw_values):
    bound = stmt.bind([None] * len(raw_values))
    bound.values = raw_values
    return cql.execute(bound)


def test_null_and_unset_in_collections(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int primary key, l list<int>, s set<int>, m map<int, int>") as table:
        null_msg = "(null|NULL)"

        # Test null when specified inside a collection literal
        # It's impossible to specify unset value this way
        with pytest.raises(InvalidRequest, match=null_msg):
            cql.execute(f"INSERT INTO {table} (p, l) VALUES (0, [1, null, 3])")
        with pytest.raises(InvalidRequest, match=null_msg):
            cql.execute(f"INSERT INTO {table} (p, s) VALUES (0, {{1, null, 3}})")
        with pytest.raises(InvalidRequest, match=null_msg):
            cql.execute(f"INSERT INTO {table} (p, m) VALUES (0, {{0:1, null:3, 4:5}})")
        with pytest.raises(InvalidRequest, match=null_msg):
            cql.execute(f"INSERT INTO {table} (p, m) VALUES (0, {{0:1, 2:null, 4:5}})")

        # Update setting to bad collection value
        with pytest.raises(InvalidRequest, match=null_msg):
            cql.execute(f"UPDATE {table} SET l = [1, null, 2] WHERE p = 0")
        with pytest.raises(InvalidRequest, match=null_msg):
            cql.execute(f"UPDATE {table} SET s = {{1, null, 2}} WHERE p = 0")
        with pytest.raises(InvalidRequest, match=null_msg):
            cql.execute(f"UPDATE {table} SET m = {{0:1, null:3, 4:5}} WHERE p = 0")
        with pytest.raises(InvalidRequest, match=null_msg):
            cql.execute(f"UPDATE {table} SET m = {{0:1, 2:null, 4:5}} WHERE p = 0")

        # Update adding a bad single-element collection value
        with pytest.raises(InvalidRequest, match=null_msg):
            cql.execute(f"UPDATE {table} SET l = l + [null] WHERE p = 0")
        with pytest.raises(InvalidRequest, match=null_msg):
            cql.execute(f"UPDATE {table} SET s = s + {{null}} WHERE p = 0")
        with pytest.raises(InvalidRequest, match=null_msg):
            cql.execute(f"UPDATE {table} SET m = m + {{null:3}} WHERE p = 0")
        with pytest.raises(InvalidRequest, match=null_msg):
            cql.execute(f"UPDATE {table} SET m = m + {{2:null}} WHERE p = 0")

        # Update adding a bad collection value
        with pytest.raises(InvalidRequest, match=null_msg):
            cql.execute(f"UPDATE {table} SET l = l + [1, null, 2] WHERE p = 0")
        with pytest.raises(InvalidRequest, match=null_msg):
            cql.execute(f"UPDATE {table} SET s = s + {{1, null, 2}} WHERE p = 0")
        with pytest.raises(InvalidRequest, match=null_msg):
            cql.execute(f"UPDATE {table} SET m = m + {{0:1, null:3, 4:5}} WHERE p = 0")
        with pytest.raises(InvalidRequest, match=null_msg):
            cql.execute(f"UPDATE {table} SET m = m + {{0:1, 2:null, 4:5}} WHERE p = 0")



# Bind markers inside a collection literal (e.g., [1, ?, 3]) are a Scylla
# extension - Cassandra rejects them with "bind variables are not supported
# inside collection literals".
def test_null_and_unset_in_collection_literal_bind_markers(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int primary key, l list<int>, s set<int>, m map<int, int>") as table:
        null_msg = "(null|NULL)"
        unset_msg = "unset"

        # Test null and unset when sent as bind marker for collection value
        insert_list_with_marker = cql.prepare(f"INSERT INTO {table} (p, l) VALUES (0, [1, ?, 3])")
        insert_set_with_marker = cql.prepare(f"INSERT INTO {table} (p, s) VALUES (0, {{1, ?, 3}})")
        insert_map_with_key_marker = cql.prepare(f"INSERT INTO {table} (p, m) VALUES (0, {{0:1, ?:3, 4:5}})")
        insert_map_with_value_marker = cql.prepare(f"INSERT INTO {table} (p, m) VALUES (0, {{0:1, 2:?, 4:5}})")

        for stmt in [insert_list_with_marker, insert_set_with_marker, insert_map_with_key_marker, insert_map_with_value_marker]:
            with pytest.raises(InvalidRequest, match=null_msg):
                cql.execute(stmt, [None])
        for stmt in [insert_list_with_marker, insert_set_with_marker, insert_map_with_key_marker, insert_map_with_value_marker]:
            with pytest.raises(InvalidRequest, match=unset_msg):
                cql.execute(stmt, [UNSET_VALUE])

        # Update adding a collection value with bad bind marker
        add_list_with_marker = cql.prepare(f"UPDATE {table} SET l = l + [1, ?, 2] WHERE p = 0")
        add_set_with_marker = cql.prepare(f"UPDATE {table} SET s = s + {{1, ?, 2}} WHERE p = 0")
        add_map_with_key_marker = cql.prepare(f"UPDATE {table} SET m = m + {{0:1, ?:3, 4:5}} WHERE p = 0")
        add_map_with_value_marker = cql.prepare(f"UPDATE {table} SET m = m + {{0:1, 2:?, 4:5}} WHERE p = 0")

        for stmt in [add_list_with_marker, add_set_with_marker, add_map_with_key_marker, add_map_with_value_marker]:
            with pytest.raises(InvalidRequest, match=null_msg):
                cql.execute(stmt, [None])
        for stmt in [add_list_with_marker, add_set_with_marker, add_map_with_key_marker, add_map_with_value_marker]:
            with pytest.raises(InvalidRequest, match=unset_msg):
                cql.execute(stmt, [UNSET_VALUE])


# Cassandra fails a request which binds a whole collection containing a null
# element with a server error (a NullPointerException), instead of rejecting
# it with an InvalidRequest as Scylla does - so this is a Cassandra bug.
def test_null_in_bound_collection(cql, test_keyspace, cassandra_bug):
    with new_test_table(cql, test_keyspace, "p int primary key, l list<int>, s set<int>, m map<int, int>") as table:
        null_msg = "(null|NULL)"

        # Test sending whole collections with null and unset inside as bound value
        insert_list = cql.prepare(f"INSERT INTO {table} (p, l) VALUES (0, ?)")
        insert_set = cql.prepare(f"INSERT INTO {table} (p, s) VALUES (0, ?)")
        insert_map = cql.prepare(f"INSERT INTO {table} (p, m) VALUES (0, ?)")

        list_with_null = make_collection_raw_value(3, [make_int(1), None, make_int(2)])
        set_with_null = make_collection_raw_value(3, [make_int(1), None, make_int(2)])
        map_with_null_key = make_collection_raw_value(3, [make_int(0), make_int(1),
                                                          None, make_int(3),
                                                          make_int(4), make_int(5)])
        map_with_null_value = make_collection_raw_value(3, [make_int(0), make_int(1),
                                                            make_int(2), None,
                                                            make_int(4), make_int(5)])

        with pytest.raises(InvalidRequest, match=null_msg):
            execute_with_raw_values(cql, insert_list, [list_with_null])
        with pytest.raises(InvalidRequest, match=null_msg):
            execute_with_raw_values(cql, insert_set, [set_with_null])
        with pytest.raises(InvalidRequest, match=null_msg):
            execute_with_raw_values(cql, insert_map, [map_with_null_key])
        with pytest.raises(InvalidRequest, match=null_msg):
            execute_with_raw_values(cql, insert_map, [map_with_null_value])

        # Update adding a collection value with bad bind marker
        add_list = cql.prepare(f"UPDATE {table} SET l = l + ? WHERE p = 0")
        add_set = cql.prepare(f"UPDATE {table} SET s = s + ? WHERE p = 0")
        add_map = cql.prepare(f"UPDATE {table} SET m = m + ? WHERE p = 0")

        with pytest.raises(InvalidRequest, match=null_msg):
            execute_with_raw_values(cql, add_list, [list_with_null])
        with pytest.raises(InvalidRequest, match=null_msg):
            execute_with_raw_values(cql, add_set, [set_with_null])
        with pytest.raises(InvalidRequest, match=null_msg):
            execute_with_raw_values(cql, add_map, [map_with_null_key])
        with pytest.raises(InvalidRequest, match=null_msg):
            execute_with_raw_values(cql, add_map, [map_with_null_value])


# A list of IN values can contain NULL, which doesn't match anything. This is
# Scylla's behavior (see also test_null.py::test_primary_key_in_null) - Cassandra
# rejects it with "Invalid null value in condition".
def test_null_and_unset_in_in_list(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int primary key") as table:
        assert list(cql.execute(f"SELECT * FROM {table} WHERE p IN (1, null, 2)")) == []

        where_in_list_with_marker = cql.prepare(f"SELECT * FROM {table} WHERE p IN (1, ?, 2)")
        assert list(cql.execute(where_in_list_with_marker, [None])) == []
        with pytest.raises(InvalidRequest, match="unset"):
            cql.execute(where_in_list_with_marker, [UNSET_VALUE])

        list_with_null = make_collection_raw_value(3, [make_int(1), None, make_int(2)])
        where_in_list_marker = cql.prepare(f"SELECT * FROM {table} WHERE p IN ?")
        assert list(execute_with_raw_values(cql, where_in_list_marker, [list_with_null])) == []


def test_bind_variable_type_checking(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int primary key, a int, b text, c int") as table:
        # Test :var needing to have two conflicting types
        with pytest.raises(InvalidRequest, match="variable :var has type"):
            cql.prepare(f"INSERT INTO {table} (p, a, b) VALUES (0, :var, :var)")
        with pytest.raises(InvalidRequest, match="variable :var has type"):
            cql.prepare(f"SELECT * FROM {table} WHERE a = :var AND b = :var ALLOW FILTERING")

        # Test :var with a compatible type
        cql.prepare(f"INSERT INTO {table} (p, a, c) VALUES (0, :var, :var)")
        cql.prepare(f"SELECT * FROM {table} WHERE a = :var AND c = :var ALLOW FILTERING")


def test_bind_variable_type_checking_disabled(cql, test_keyspace, scylla_only):
    with config_value_context(cql, "cql_duplicate_bind_variable_names_refer_to_same_variable", "false"), \
            new_test_table(cql, test_keyspace, "p int primary key, a int, b text, c int") as table:
        # Test :var needing to have two conflicting types; will fail without
        # cql_duplicate_bind_variable_names_refer_to_same_variable = false
        prepared = cql.prepare(f"INSERT INTO {table} (p, a, b) VALUES (0, :var, :var)")

        # Verify that the parameters passed positionally work (non-positional won't make sense)
        cql.execute(prepared, [1, "abc"])

        assert list(cql.execute(f"SELECT a, b FROM {table} WHERE p = 0")) == [(1, "abc")]


def prepared_variable_names(cql, query):
    return ', '.join(col.name for col in cql.prepare(query).column_metadata)

def test_in_bind_variable_name(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int, c int, v int, PRIMARY KEY (p, c)") as table:
        assert prepared_variable_names(cql, f"SELECT * FROM {table} WHERE p = ? AND c IN ?") == "p, IN(c)"
        # The IF condition of an LWT statement is prepared as an expression rather than
        # as a restriction, so the name is reached along a different path.
        assert prepared_variable_names(cql, f"UPDATE {table} SET v = 1 WHERE p = 0 AND c = 0 IF v IN ?") == "IN(v)"


def test_in_bind_variable_name_lowercase_operator(cql, test_keyspace, scylla_only):
    with config_value_context(cql, 'cql_in_bind_variable_name_uses_uppercase_operator', 'false'):
        with new_test_table(cql, test_keyspace, "p int, c int, v int, PRIMARY KEY (p, c)") as table:
            assert prepared_variable_names(cql, f"SELECT * FROM {table} WHERE p = ? AND c IN ?") == "p, in(c)"
            assert prepared_variable_names(cql, f"UPDATE {table} SET v = 1 WHERE p = 0 AND c = 0 IF v IN ?") == "in(v)"


def test_setting_synchronous_updates_property(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "k int, v int, primary key (k)") as base:
        # Check if setting synchronous_updates property works with CREATE
        # MATERIALIZED VIEW and ALTER MATERIALIZED VIEW statements.
        mv = f"{test_keyspace}.{unique_name()}"
        cql.execute(f"create materialized view {mv} as select * from {base} "
                    "where k is not null and v is not null primary key (v, k) "
                    "with synchronous_updates = true")
        try:
            cql.execute(f"alter materialized view {mv} with synchronous_updates = true")
            cql.execute(f"alter materialized view {mv} with synchronous_updates = false")
        finally:
            cql.execute(f"drop materialized view {mv}")

        # Check if index can be altered
        cql.execute(f"create index on {base} (v)")
        cql.execute(f"alter materialized view {base}_v_idx_index with synchronous_updates = true")

        # Setting synchronous_updates in CREATE TABLE or ALTER TABLE is
        # invalid
        with pytest.raises(InvalidRequest):
            cql.execute(f"create table {test_keyspace}.{unique_name()} (k int, v int, primary key (k)) with synchronous_updates = true")
        with pytest.raises(InvalidRequest):
            cql.execute(f"alter table {base} with synchronous_updates = true")


# Reproduces #20768
# The C++ test checked the in-memory keyspace metadata directly; here we check
# it via DESCRIBE, which is generated from the in-memory keyspace metadata.
def test_alter_keyspace_updates_in_memory_objects_with_data_from_system_schema_scylla_keyspaces(cql, scylla_only):
    with new_test_keyspace(cql, "with replication = { 'class': 'NetworkTopologyStrategy', "
                                "'replication_factor': 1 } and tablets = { 'initial': 1 }") as ks:
        cql.execute(f"alter keyspace {ks} with tablets = {{ 'initial': 2 }}")
        cql.execute(f"alter keyspace {ks} with tablets = {{ 'initial': 3 }}")
        desc = cql.execute(f"describe keyspace {ks}").one().create_statement
        assert "'initial': 3" in desc


# Returns a new session that records the kind of every RESULT message it
# receives, so a test can check whether a request returned a SCHEMA_CHANGE
# result (the driver itself doesn't expose that).
@contextmanager
def result_kind_recording_cql(cql):
    with new_cql(cql) as session:
        kinds = []
        base_handler = session.client_protocol_handler
        class recording_handler(base_handler):
            @classmethod
            def decode_message(cls, *args, **kwargs):
                msg = super().decode_message(*args, **kwargs)
                if isinstance(msg, ResultMessage):
                    kinds.append(msg.kind)
                return msg
        session.client_protocol_handler = recording_handler
        yield session, kinds

# check if create statements emit schema change event properly
# we emit it even if resource wasn't created due to github.com/scylladb/scylladb/issues/16909
def test_schema_change_events(cql, test_keyspace, scylla_only):
    with result_kind_recording_cql(cql) as (session, kinds):
        def returns_schema_change(stmt):
            kinds.clear()
            session.execute(stmt)
            return kinds == [RESULT_KIND_SCHEMA_CHANGE]
        # keyspace
        ks = unique_name()
        assert returns_schema_change(f"create keyspace {ks} with replication = {{ 'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1 }};")
        try:
            assert returns_schema_change(f"create keyspace if not exists {ks} with replication = {{ 'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1 }};")
        finally:
            cql.execute(f"drop keyspace {ks}")

        # table
        users = f"{test_keyspace}.{unique_name()}"
        assert returns_schema_change(f"create table {users} (user_name varchar PRIMARY KEY);")
        try:
            assert returns_schema_change(f"create table if not exists {users} (user_name varchar PRIMARY KEY);")

            # view
            users_view = f"{test_keyspace}.{unique_name()}"
            assert returns_schema_change(f"create materialized view {users_view} as select user_name from {users} where user_name is not null primary key (user_name)")
            try:
                assert returns_schema_change(f"create materialized view if not exists {users_view} as select user_name from {users} where user_name is not null primary key (user_name)")
            finally:
                cql.execute(f"drop materialized view {users_view}")
        finally:
            cql.execute(f"drop table {users}")

        # type
        my_type = f"{test_keyspace}.{unique_name()}"
        assert returns_schema_change(f"create type {my_type} (first text);")
        try:
            assert returns_schema_change(f"create type if not exists {my_type} (first text);")
        finally:
            cql.execute(f"drop type {my_type}")


# The column types of a result, as CQL type names. Note that the native
# protocol has a single code for text/varchar, which the driver calls "varchar".
def column_types(rs):
    return [t.cql_parameterized_type() for t in rs.column_types]

# Untyped literals as selectors are a Scylla extension (Cassandra requires a
# cast to infer the type of a literal in the selection clause).
def test_select_constant_type_inference(cql, scylla_only):
    # Integer constant — small value fits int32
    rs = cql.execute("SELECT 1 FROM system.local")
    assert column_types(rs) == ['int']
    assert list(rs) == [(1,)]

    # Integer constant — large value requires bigint
    rs = cql.execute("SELECT 10000000000 FROM system.local")
    assert column_types(rs) == ['bigint']
    assert list(rs) == [(10000000000,)]

    # String constant
    rs = cql.execute("SELECT 'hello' FROM system.local")
    assert column_types(rs) == ['varchar']
    assert list(rs) == [('hello',)]

    # Boolean constant
    rs = cql.execute("SELECT true FROM system.local")
    assert column_types(rs) == ['boolean']
    assert list(rs) == [(True,)]

    # Floating-point constant
    rs = cql.execute("SELECT 3.14 FROM system.local")
    assert column_types(rs) == ['double']
    assert len(list(rs)) == 1

    # Negative integer constant
    rs = cql.execute("SELECT -1 FROM system.local")
    assert column_types(rs) == ['int']
    assert len(list(rs)) == 1

    # Scientific notation is inferred as double
    rs = cql.execute("SELECT 1e6 FROM system.local")
    assert column_types(rs) == ['double']
    assert len(list(rs)) == 1

    # Multiple constants
    rs = cql.execute("SELECT 1, 'hello', true FROM system.local")
    assert column_types(rs) == ['int', 'varchar', 'boolean']
    assert len(list(rs)) == 1

    # Function call as a top-level selector — type inferred from return type
    rs = cql.execute("SELECT now() FROM system.local")
    assert column_types(rs) == ['timeuuid']
    assert len(list(rs)) == 1

    # count(1) works
    rs = cql.execute("SELECT count(1) FROM system.local")
    assert len(list(rs)) == 1


# Note: the C++ test expected frozen collection types; the native protocol's
# result metadata doesn't carry frozenness, so we only check the collection
# and element types.
def test_select_collection_literal_type_inference(cql, scylla_only):
    # List literal
    rs = cql.execute("SELECT [1, 2, 3] FROM system.local")
    assert column_types(rs) == ['list<int>']
    assert len(list(rs)) == 1

    # Set literal
    rs = cql.execute("SELECT {1, 2, 3} FROM system.local")
    assert column_types(rs) == ['set<int>']
    assert len(list(rs)) == 1

    # Map literal
    rs = cql.execute("SELECT {'a': 1, 'b': 2} FROM system.local")
    assert column_types(rs) == ['map<varchar, int>']
    assert len(list(rs)) == 1

    # Nested collection literal
    rs = cql.execute("SELECT [[1, 2], [3, 4]] FROM system.local")
    assert column_types(rs) == ['list<list<int>>']
    assert len(list(rs)) == 1

    # Type widening within integer chain. The int literal 1 must be converted to
    # the 8-byte bigint representation, not just relabelled.
    rs = cql.execute("SELECT [1, 10000000000] FROM system.local")
    assert column_types(rs) == ['list<bigint>']
    assert list(rs) == [([1, 10000000000],)]

    rs = cql.execute("SELECT {1, 10000000000} FROM system.local")
    assert column_types(rs) == ['set<bigint>']
    assert len(list(rs)) == 1

    rs = cql.execute("SELECT {'a': 1, 'b': 10000000000} FROM system.local")
    assert column_types(rs) == ['map<varchar, bigint>']
    assert len(list(rs)) == 1

    # Integer widening: int32 + int64 + varint (from literal values)
    rs = cql.execute("SELECT [1, 10000000000, 99999999999999999999] FROM system.local")
    assert column_types(rs) == ['list<varint>']
    assert len(list(rs)) == 1

    # Full integer widening chain with C-style type hints
    rs = cql.execute("SELECT [(tinyint)1, (smallint)2, 3, 10000000000, 99999999999999999999] FROM system.local")
    assert column_types(rs) == ['list<varint>']
    assert len(list(rs)) == 1

    # Float chain: float + double → double. The (float)1.0 element must be
    # converted to a double value, not reinterpreted as 4 bytes.
    rs = cql.execute("SELECT [(float)1.0, 3.14] FROM system.local")
    assert column_types(rs) == ['list<double>']
    assert list(rs) == [([1.0, 3.14],)]

    for stmt in [
        # Cross-chain widening (int + double) should fail
        "SELECT [1, 3.14] FROM system.local",
        "SELECT {1, 3.14} FROM system.local",
        "SELECT {'a': 1, 'b': 3.14} FROM system.local",
        "SELECT {1: 'a', 3.14: 'b'} FROM system.local",
        # Cross-chain: float + int
        "SELECT [(float)1.0, 1] FROM system.local",
        # Mixed types in collection should fail
        "SELECT [1, 'hello'] FROM system.local",
        "SELECT {1, 'hello'} FROM system.local",
        "SELECT {'a': 1, 'b': 'hello'} FROM system.local",
        "SELECT {'a': 1, 2: 3} FROM system.local",
        "SELECT [1, true] FROM system.local",
        # Nested collection type mismatch
        "SELECT [[1, 2], [3, 'a']] FROM system.local",
        # Empty collection should fail (can't infer type)
        "SELECT {} FROM system.local",
        "SELECT [] FROM system.local",
        # Null has no inherent type. As a top-level selector there is no
        # column or function parameter to provide type context, so type
        # inference fails.
        "SELECT null FROM system.local",
        # Null cannot self-type, so collections containing null fail
        # at type inference time ("Could not infer type of ...").
        "SELECT [1, null] FROM system.local",
        "SELECT {1, null} FROM system.local",
        "SELECT {'a': null} FROM system.local",
        "SELECT {null: 1} FROM system.local",
        # All nulls in collection — no consensus possible
        "SELECT [null, null] FROM system.local",
        "SELECT {null: null} FROM system.local",
    ]:
        with pytest.raises(InvalidRequest):
            cql.execute(stmt)

    # Function calls inside collections — infer_type resolves return types
    # via functions::get() without producing prepared expressions
    rs = cql.execute("SELECT [now(), now()] FROM system.local")
    assert column_types(rs) == ['list<timeuuid>']
    assert len(list(rs)) == 1

    # Tuple literal
    rs = cql.execute("SELECT (1, 'hello', true) FROM system.local")
    assert column_types(rs) == ['frozen<tuple<int, varchar, boolean>>']
    assert len(list(rs)) == 1

    # SQL CAST in SELECT clause
    rs = cql.execute("SELECT CAST(1 AS bigint) FROM system.local")
    assert column_types(rs) == ['bigint']
    assert list(rs) == [(1,)]


# A narrower (T) cast widening into a wider sink (clustering key, column, WHERE RHS) must be
# converted to the sink's representation, not just relabelled.
def test_widening_value_into_wider_sink(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "pk int, ck bigint, d double, PRIMARY KEY (pk, ck)") as table:
        # INSERT sink: (int)5 widens to the bigint clustering key, (float)2.5 widens to
        # the double column. A relabel would store 4 bytes; we require real conversion.
        cql.execute(f"INSERT INTO {table} (pk, ck, d) VALUES (1, (int)5, (float)2.5)")
        assert list(cql.execute(f"SELECT ck, d FROM {table} WHERE pk = 1")) == [(5, 2.5)]

        # WHERE RHS sink: (int)5 must be converted to bigint to match the clustering key.
        # An unconverted 4-byte value would never compare equal to the stored bigint.
        assert list(cql.execute(f"SELECT ck, d FROM {table} WHERE pk = 1 AND ck = (int)5")) == [(5, 2.5)]

        # UPDATE sink + WHERE-key widening together.
        cql.execute(f"UPDATE {table} SET d = (float)3.5 WHERE pk = 1 AND ck = (int)5")
        assert list(cql.execute(f"SELECT d FROM {table} WHERE pk = 1")) == [(3.5,)]


# Reproduces a bug in which TWCS sstable sets filtered sstables by clustering key
# using the query-schema (reversed) ranges, which `sstable::may_contain_rows()`
# interprets as table-schema ranges. Both the optimized TWCS read path
# (`time_series_sstable_set::create_single_key_sstable_reader()`) and the regular
# path (`filter_sstable_for_reader_by_ck()`) had the bug, so we exercise both,
# switching between them with the `enable_optimized_twcs_queries` option.
def do_test_twcs_reversed_restricted_query(cql, keyspace, enable_optimized_twcs_queries):
    with new_test_table(cql, keyspace, "pk int, ck int, v int, PRIMARY KEY (pk, ck)",
            " WITH compaction = {"
            "   'compaction_window_size': '1',"
            "   'compaction_window_unit': 'MINUTES',"
            f"   'enable_optimized_twcs_queries': '{'true' if enable_optimized_twcs_queries else 'false'}',"
            "   'class': 'org.apache.cassandra.db.compaction.TimeWindowCompactionStrategy'"
            "}") as table:
        # Compactions would merge the sstables together, defeating the purpose
        # of the test. Note that we can't use the `enabled: false` compaction
        # option for this, because it replaces the strategy (and hence the
        # sstable set) with the null strategy, which wouldn't exercise the
        # TWCS read paths at all.
        with no_autocompaction_context(cql, table):
            # One sstable per clustering key, so that each sstable has a narrow
            # min/max clustering position range.
            n = 10
            for i in range(n):
                cql.execute(f"INSERT INTO {table} (pk, ck, v) VALUES (0, {i}, {i})")
                flush(cql, table)

            def count(where):
                return len(list(cql.execute(f"SELECT * FROM {table} WHERE {where} BYPASS CACHE")))

            assert count("pk = 0") == n
            assert count("pk = 0 ORDER BY ck DESC") == n
            assert count("pk = 0 AND ck >= 5") == n - 5
            assert count("pk = 0 AND ck >= 5 ORDER BY ck DESC") == n - 5
            assert count("pk = 0 AND ck < 5") == 5
            assert count("pk = 0 AND ck < 5 ORDER BY ck DESC") == 5
            assert count("pk = 0 AND ck >= 3 AND ck <= 6") == 4
            assert count("pk = 0 AND ck >= 3 AND ck <= 6 ORDER BY ck DESC") == 4

def test_twcs_reversed_restricted_query_optimized(cql, test_keyspace, scylla_only):
    do_test_twcs_reversed_restricted_query(cql, test_keyspace, True)


def test_twcs_reversed_restricted_query_regular(cql, test_keyspace, scylla_only):
    do_test_twcs_reversed_restricted_query(cql, test_keyspace, False)
