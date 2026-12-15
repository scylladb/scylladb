# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# Tests for the CREATE TABLE statement

import pytest

from cassandra.protocol import ConfigurationException, InvalidRequest
from .util import new_type, unique_name

def test_prepared_create_table_options_validated(cql, test_keyspace):
    """
    Scylla's CREATE TABLE validates its options when the statement is
    prepared, so nothing is cached before the checks run and a later
    execution cannot skip them. Cassandra validates them only when the
    statement is executed. Either is fine, as long as executing the
    prepared statement - not just the first time - doesn't succeed.
    """
    stmt = (f"CREATE TABLE {test_keyspace}.{unique_name()} (p int PRIMARY KEY)"
            " WITH compaction = {'class': 'LeveledCompactionStrategy'} AND min_index_interval = 0")
    try:
        prepared = cql.prepare(stmt)
    except ConfigurationException as e:
        assert "min_index_interval" in str(e)
        return
    for _ in range(2):
        with pytest.raises(ConfigurationException, match="min_index_interval"):
            cql.execute(prepared)


def test_prepared_create_table_after_keyspace_dropped(cql):
    """
    A prepared CREATE TABLE stays cached when its keyspace is dropped.
    Executing it afterwards must fail with InvalidRequest, not with a
    server error.
    """
    keyspace = unique_name()
    cql.execute(f"CREATE KEYSPACE {keyspace} WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}}")
    create_table = cql.prepare(f"CREATE TABLE {keyspace}.t (pk int PRIMARY KEY)")
    cql.execute(f"DROP KEYSPACE {keyspace}")

    # Scylla and Cassandra word the error message differently.
    with pytest.raises(InvalidRequest, match=f"Can't find a keyspace {keyspace}|Keyspace '{keyspace}' doesn't exist"):
        cql.execute(create_table)


def test_prepared_create_table_after_type_dropped(cql, test_keyspace):
    """
    A prepared CREATE TABLE can run after a user type it uses was dropped.
    It must then fail with InvalidRequest, as an unprepared CREATE TABLE
    does, and not create a table with a type that doesn't exist.
    Reproduces SCYLLADB-6583.
    """
    with new_type(cql, test_keyspace, "(a int)") as typ:
        create_table = cql.prepare(f"CREATE TABLE {test_keyspace}.{unique_name()} (pk int PRIMARY KEY, u frozen<{typ}>)")
    with pytest.raises(InvalidRequest, match=f"Unknown type {typ}"):
        cql.execute(create_table)


def test_prepared_create_table_after_type_recreated_with_duration(cql, test_keyspace):
    """
    A user type can be dropped and created again under the same name with
    other fields. A prepared CREATE TABLE that runs afterwards must check
    the new type: a duration field in its clustering key's type is rejected.
    Reproduces SCYLLADB-6583.
    """
    name = unique_name()
    with new_type(cql, test_keyspace, "(a int)", name) as typ:
        create_table = cql.prepare(f"CREATE TABLE {test_keyspace}.{unique_name()} (pk int, ck frozen<{typ}>, PRIMARY KEY (pk, ck))")
    with new_type(cql, test_keyspace, "(a int, d duration)", name):
        with pytest.raises(InvalidRequest, match="duration type is not supported for PRIMARY KEY (part ck|column 'ck')"):
            cql.execute(create_table)


def test_prepared_create_table_after_type_altered(cql, test_keyspace):
    """
    A prepared CREATE TABLE that runs after ALTER TYPE added a field to a
    user type it uses must create the table with the altered type, as an
    unprepared CREATE TABLE does.
    """
    with new_type(cql, test_keyspace, "(a int)") as typ:
        table = f"{test_keyspace}.{unique_name()}"
        create_table = cql.prepare(f"CREATE TABLE {table} (pk int PRIMARY KEY, u frozen<{typ}>)")
        cql.execute(f"ALTER TYPE {typ} ADD b int")
        cql.execute(create_table)
        try:
            cql.execute(f"INSERT INTO {table} (pk, u) VALUES (1, {{a: 1, b: 2}})")
            rows = list(cql.execute(f"SELECT u.b FROM {table} WHERE pk = 1"))
            assert rows == [(2,)]
        finally:
            cql.execute(f"DROP TABLE {table}")


def test_prepared_create_table_after_duration_added_to_clustering_key_type(cql, test_keyspace):
    """
    A clustering key can't contain a duration: CREATE TABLE rejects one, and
    ALTER TYPE refuses to add a duration field to a type that a clustering
    key of an existing table uses. A prepared CREATE TABLE that runs after
    ALTER TYPE added a duration field to its clustering key's type must be
    rejected too.
    Reproduces SCYLLADB-6583.
    """
    with new_type(cql, test_keyspace, "(a int)") as typ:
        create_table = cql.prepare(f"CREATE TABLE {test_keyspace}.{unique_name()} (pk int, ck frozen<{typ}>, PRIMARY KEY (pk, ck))")
        cql.execute(f"ALTER TYPE {typ} ADD d duration")
        with pytest.raises(InvalidRequest, match="duration type is not supported for PRIMARY KEY (part ck|column 'ck')"):
            cql.execute(create_table)


def test_prepared_create_table_after_duration_added_to_nested_type(cql, test_keyspace):
    """
    A prepared CREATE TABLE whose clustering key's type contains another
    user type, run after ALTER TYPE added a duration field to the inner
    type, must be rejected: its clustering key then contains a duration.
    Reproduces SCYLLADB-6583.
    """
    with new_type(cql, test_keyspace, "(a int)") as inner:
        with new_type(cql, test_keyspace, f"(i frozen<{inner}>)") as outer:
            create_table = cql.prepare(f"CREATE TABLE {test_keyspace}.{unique_name()} (pk int, ck frozen<{outer}>, PRIMARY KEY (pk, ck))")
            cql.execute(f"ALTER TYPE {inner} ADD d duration")
            with pytest.raises(InvalidRequest, match="duration type is not supported for PRIMARY KEY (part ck|column 'ck')"):
                cql.execute(create_table)
