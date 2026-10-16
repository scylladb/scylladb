# Copyright 2025-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0

#############################################################################
# Tests involving the "vector" column type.
from .util import new_test_table, unique_name


def test_vector_of_set_using_arguments_binding(cql, test_keyspace):
    """
    Tests that inserting and reading a vector of sets using argument binding
    succeeds.

    This test reproduces a problem where deserializing a value of a
    vector of sets incorrectly throws std::bad_cast exception.

    See issue #26704.
    """
    with new_test_table(cql, test_keyspace, "p int primary key, v vector<set<int>,2>") as table:
        prepared = cql.prepare(f"INSERT INTO {table} (p, v) VALUES (?, ?)")
        value_to_insert = [{1, 2, 3}, {4, 5, 6}]

        cql.execute(prepared, [0, value_to_insert])
        row = cql.execute(f"SELECT v FROM {table}").one()

        assert row is not None
        assert row.v == value_to_insert


# When a column is dropped, its type is recorded with its user types replaced
# by tuples, so the user type can later be dropped. Reproduces SCYLLADB-5423,
# where a dropped vector of a user type was recorded with the user type's
# name. So after the user type was dropped, the next schema change of the
# table failed to parse the recorded type - which stopped group 0, so every
# later schema change, of any table, failed too.
def test_drop_type_used_by_dropped_vector_column(cql, test_keyspace):
    udt = f'{test_keyspace}.{unique_name()}'
    cql.execute(f'CREATE TYPE {udt} (a int, b text)')
    try:
        with new_test_table(cql, test_keyspace, f'p int PRIMARY KEY, v vector<frozen<{udt}>, 2>') as table:
            cql.execute(f'ALTER TABLE {table} DROP v')
            cql.execute(f'DROP TYPE {udt}')
            cql.execute(f'ALTER TABLE {table} ADD z int')
            cql.execute(f'INSERT INTO {table} (p, z) VALUES (1, 2)')
            assert list(cql.execute(f'SELECT p, z FROM {table}')) == [(1, 2)]
    finally:
        cql.execute(f'DROP TYPE IF EXISTS {udt}')
