# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

#############################################################################
# Various tests for User-Defined Type (UDT) support in Scylla.
#
# There are additional tests involving UDTs in the context of other features
# (describe, aggregates, filtering, json, etc.) in other files. We also have
# many tests for UDTs ported from Cassandra in cassandra_tests/. Here we only
# have a few tests that didn't fit elsewhere.
#############################################################################

import re
import struct
import time
from collections import Counter
from datetime import datetime
from decimal import Decimal
from uuid import UUID

import pytest
from cassandra.cqltypes import BytesType, UserType
from cassandra.protocol import InvalidRequest, ResultMessage
from .util import new_test_keyspace, new_test_table, unique_key_int, unique_name, new_type, new_cql, new_function, is_scylla, config_value_context
from . import nodetool

# In test_select_collection_element.py we test that we can select
# WRITETIME(col[key]) and TTL(col[key]) for an element in a map and a set,
# reproducing issue #15427.
# Here we check that we can also select WRITETIME(a.field) for a field of
# an UDT:
def test_writetime_udt_field(cql, test_keyspace):
    with new_type(cql, test_keyspace, '(a int, b int)') as typ:
        schema = f"p int PRIMARY KEY, x {typ}"
        with new_test_table(cql, test_keyspace, schema) as table:
            p = unique_key_int()
            timestamp = int(time.time() * 1000000)
            timestamp1 = timestamp - 1234
            timestamp2 = timestamp - 1217
            cql.execute(f"UPDATE {table} USING TIMESTAMP {timestamp1} SET x.a = 42 WHERE p={p}")
            cql.execute(f"UPDATE {table} USING TIMESTAMP {timestamp2} SET x.b = 17 WHERE p={p}")
            assert list(cql.execute(f"SELECT WRITETIME(x.a) FROM {table} WHERE p={p}")) == [(timestamp1,)]
            assert list(cql.execute(f"SELECT WRITETIME(x.b) FROM {table} WHERE p={p}")) == [(timestamp2,)]

# And TTL(a.field) for a field of an UDT:
def test_ttl_udt_field(cql, test_keyspace):
    with new_type(cql, test_keyspace, '(a int, b int)') as typ:
        schema = f"p int PRIMARY KEY, x {typ}"
        with new_test_table(cql, test_keyspace, schema) as table:
            p = unique_key_int()
            ttl1 = 3600
            ttl2 = 7200
            cql.execute(f"UPDATE {table} USING TTL {ttl1} SET x.a = 42 WHERE p={p}")
            cql.execute(f"UPDATE {table} USING TTL {ttl2} SET x.b = 17 WHERE p={p}")
            # TTL() on a field returns the remaining TTL for that field, which may be slightly less than the original TTL by the time we read it, so we check that it's between ttl and ttl-100.
            [(t,)] = cql.execute(f"SELECT TTL(x.a) FROM {table} WHERE p={p}")
            assert t is not None and t <= ttl1 and t > ttl1 - 100
            [(t,)] = cql.execute(f"SELECT TTL(x.b) FROM {table} WHERE p={p}")
            assert t is not None and t <= ttl2 and t > ttl2 - 100
            # A field written without a TTL returns null TTL.
            cql.execute(f"UPDATE {table} SET x.a = 99 WHERE p={p}")
            [(t,)] = cql.execute(f"SELECT TTL(x.a) FROM {table} WHERE p={p}")
            assert t is None

# Test that WRITETIME(col.field) and TTL(col.field) fail with a clear error
# when col is not a UDT, e.g., an int.
def test_writetime_field_on_wrong_type(cql, test_keyspace):
    schema = f'p int PRIMARY KEY, v int'
    with new_test_table(cql, test_keyspace, schema) as table:
        # Subscript on a non-map/set column should be rejected.
        # Cassandra says "Invalid element selection: v is of type int is not a
        # collection". Scylla says "Column v is not a map/set/list, cannot be
        # subscripted"
        with pytest.raises(InvalidRequest, match=' v '):
            cql.execute(f"SELECT WRITETIME(v[3]) FROM {table}")
        with pytest.raises(InvalidRequest, match=' v '):
            cql.execute(f"SELECT TTL(v[3]) FROM {table}")
        # Field selection on a non-UDT column should be rejected.
        # Cassandra and Scylla both say "Invalid field selection:
        # v of type int is not a user type".
        with pytest.raises(InvalidRequest, match='user type'):
            cql.execute(f"SELECT WRITETIME(v.a) FROM {table}")
        with pytest.raises(InvalidRequest, match='user type'):
            cql.execute(f"SELECT TTL(v.a) FROM {table}")

# If a WRITETIME() of individual fields of a tuple is not supported (we have
# test for this - test_type_tuple.py::test_writetime_on_tuple), then it's
# reasonable that it is also not supported on a *frozen* UDT, since just like
# in a tuple, a frozen UDT does not have timestamps for individual fields.
# But, surprisingly, Cassandra does allow WRITETIME() on individual fields of
# a frozen UDT, and returns the timestamp of the whole UDT. Because of this
# difference from Cassandra, we mark this test as xfail. In the future we
# can consider if Cassandra's support for field timestamps in frozen UDTs
# but not tuples is a mistake, and replace the xfail by cassandra_bug.
# Reproduces SCYLLADB-5167 (WRITETIME and TTL of a field of a frozen UDT).
@pytest.mark.xfail(reason="SCYLLADB-5167")
def test_writetime_field_on_frozen_udt(cql, test_keyspace):
    with new_type(cql, test_keyspace, '(a int, b int)') as typ:
        schema = f'p int PRIMARY KEY, x frozen<{typ}>'
        with new_test_table(cql, test_keyspace, schema) as table:
            p = unique_key_int()
            timestamp = int(time.time() * 1000000) - 1234
            cql.execute(f'INSERT INTO {table}(p, x) VALUES ({p}, {{a: 1, b: 2}}) USING TIMESTAMP {timestamp}')
            # Scylla's error message: "WRITETIME on a field selection is
            # only valid for non-frozen UDT columns". Cassandra allows this.
            assert list(cql.execute(f'SELECT WRITETIME(x.a) FROM {table} WHERE p={p}')) == [(timestamp,)]

# Like test_writetime_field_on_frozen_udt, but for TTL.
# Reproduces SCYLLADB-5167 (WRITETIME and TTL of a field of a frozen UDT).
@pytest.mark.xfail(reason="SCYLLADB-5167")
def test_ttl_field_on_frozen_udt(cql, test_keyspace):
    with new_type(cql, test_keyspace, '(a int, b int)') as typ:
        schema = f'p int PRIMARY KEY, x frozen<{typ}>'
        with new_test_table(cql, test_keyspace, schema) as table:
            p = unique_key_int()
            ttl = 3600
            cql.execute(f'INSERT INTO {table}(p, x) VALUES ({p}, {{a: 1, b: 2}}) USING TTL {ttl}')
            # Scylla's error message: "TTL on a field selection is
            # only valid for non-frozen UDT columns". Cassandra allows this.
            [(t,)] = cql.execute(f'SELECT TTL(x.a) FROM {table} WHERE p={p}')
            assert t is not None and t <= ttl and t > ttl - 100

# This is a variant of the previous test (test_writetime_field_on_frozen_udt)
# with the frozen udt also being a primary key column (which is allowed for
# a *frozen* udt). Primary key columns don't have a timestamp or TTL at
# all, so this case should be rejected even if we generally allow WRITETIME
# or TTL on frozen udt members.
def test_writetime_ttl_frozen_udt_elements_pk(cql, test_keyspace):
    with new_type(cql, test_keyspace, '(a int, b int)') as typ:
        schema = f'pk frozen<{typ}> PRIMARY KEY'
        with new_test_table(cql, test_keyspace, schema) as table:
            # Scylla's error message is "WRITETIME is not legal on primary key
            # component pk". Cassandra's is "Cannot use selection function
            # writetime on PRIMARY KEY part pk".
            with pytest.raises(InvalidRequest, match='primary key|PRIMARY KEY'):
                cql.execute(f"SELECT WRITETIME(pk.a) FROM {table}")
            with pytest.raises(InvalidRequest, match='primary key|PRIMARY KEY'):
                cql.execute(f"SELECT TTL(pk.a) FROM {table}")

# CREATE TABLE refuses a non-frozen column of a UDT which has a non-frozen
# collection field. But if such a field is added to the UDT with ALTER TYPE
# ADD while a table already has a non-frozen column of this UDT, the ALTER
# is allowed - in Cassandra as well - and the new field works like a frozen
# collection: it can be set and read as a whole (CQL has no syntax for
# modifying an element of a collection inside a UDT field anyway). We decided
# to keep allowing this, so as not to break existing applications nor
# diverge from Cassandra, and this test checks that it keeps working.
def test_alter_type_add_collection_to_type_of_nonfrozen_column(cql, test_keyspace):
    with new_type(cql, test_keyspace, '(a int)') as typ:
        with new_test_table(cql, test_keyspace, f'p int PRIMARY KEY, v {typ}') as table:
            p = unique_key_int()
            cql.execute(f'ALTER TYPE {typ} ADD b list<int>')
            cql.execute(f'UPDATE {table} SET v.b = [1, 2] WHERE p = {p}')
            assert list(cql.execute(f'SELECT v.b FROM {table} WHERE p = {p}')) == [([1, 2],)]

# Test WRITETIME() on an entire frozen UDT column. A frozen UDT is stored as
# a single atomic cell, so it has a single timestamp like any atomic column.
def test_writetime_frozen_udt(cql, test_keyspace):
    with new_type(cql, test_keyspace, '(a int, b int)') as typ:
        schema = f"p int PRIMARY KEY, x frozen<{typ}>"
        with new_test_table(cql, test_keyspace, schema) as table:
            p = unique_key_int()
            timestamp = int(time.time() * 1000000) - 1234
            cql.execute(f"INSERT INTO {table}(p, x) VALUES ({p}, {{a: 1, b: 2}}) USING TIMESTAMP {timestamp}")
            assert list(cql.execute(f"SELECT WRITETIME(x) FROM {table} WHERE p={p}")) == [(timestamp,)]

# Test TTL() on an entire frozen UDT column. A frozen UDT is stored as
# a single atomic cell, so it has a single TTL like any atomic column.
def test_ttl_frozen_udt(cql, test_keyspace):
    with new_type(cql, test_keyspace, '(a int, b int)') as typ:
        schema = f"p int PRIMARY KEY, x frozen<{typ}>"
        with new_test_table(cql, test_keyspace, schema) as table:
            p = unique_key_int()
            ttl = 3600
            cql.execute(f"INSERT INTO {table}(p, x) VALUES ({p}, {{a: 1, b: 2}}) USING TTL {ttl}")
            [(t,)] = cql.execute(f"SELECT TTL(x) FROM {table} WHERE p={p}")
            assert t is not None and t <= ttl and t > ttl - 100

# Both Scylla and Cassandra refuse to ALTER TYPE ... ADD a field to a UDT
# used in a partition key (CASSANDRA-15933, tested in cassandra_tests/'s
# AlterTest.testAlterTypeUsedInPartitionKey), but renaming a field of such
# a UDT is allowed - it doesn't change the serialized partition key.
# Reproduces issue #9633 (SCYLLADB-6273), where Scylla refused the rename
# as well.
# It replaces dtest's udtencoding_test.py::test_udt_change_in_partition_key
# (see SCYLLADB-1929).
def test_alter_type_rename_used_in_partition_key(cql, test_keyspace):
    with new_type(cql, test_keyspace, '(v1 int)') as typ, new_type(cql, test_keyspace, '(city text)') as other:
        with new_test_table(cql, test_keyspace, f'pk frozen<{typ}>, ck int, val {other}, PRIMARY KEY(pk, ck)') as table:
            cql.execute(f'INSERT INTO {table} (pk, ck) VALUES ({{v1: 1}}, 2)')
            nodetool.flush(cql, table)
            cql.execute(f'ALTER TYPE {typ} RENAME v1 TO v1_renamed')
            assert list(cql.execute(f'SELECT pk.v1_renamed, ck FROM {table} WHERE pk = {{v1_renamed: 1}}')) == [(1, 2)]
            # Only the partition key's UDT is protected, not other UDTs of the table.
            cql.execute(f'ALTER TYPE {other} ADD zip int')

# A UDT literal nested in a map, with an unknown (or misspelled) field or a field
# of the wrong type, is rejected. Replaces dtest's udtencoding_test.py::test_udt (see SCYLLADB-1929).
def test_udt_literal_invalid_field_in_map(cql, test_keyspace):
    with new_type(cql, test_keyspace, '(city text, zip int)') as typ:
        with new_test_table(cql, test_keyspace, f'p int PRIMARY KEY, m map<text, frozen<{typ}>>') as table:
            cql.execute(f"INSERT INTO {table} (p, m) VALUES (1, {{'home': {{city: 'SF', zip: 94110}}}})")
            with pytest.raises(InvalidRequest, match="Unknown field 'street' in value of user defined type"):
                cql.execute(f"INSERT INTO {table} (p, m) VALUES (2, {{'home': {{street: 'x', city: 'SF', zip: 94110}}}})")
            with pytest.raises(InvalidRequest, match="Unknown field 'cityname' in value of user defined type"):
                cql.execute(f"INSERT INTO {table} (p, m) VALUES (2, {{'home': {{cityname: 'SF', zip: 94110}}}})")
            with pytest.raises(InvalidRequest, match='Invalid map literal for m: value'):
                cql.execute(f"INSERT INTO {table} (p, m) VALUES (2, {{'home': {{city: 'SF', zip: '94110'}}}})")

# Test a frozen UDT as a clustering column with descending clustering order.
# The column's type is then "reversed", and UDT literals and bind markers
# need to look through the reversed type to the underlying UDT. Check that
# a UDT literal (also with bind markers for its fields) and a bind marker
# for the whole UDT can be written and used in restrictions, and that rows
# come back in descending order.
# Reproduces #9215.
def test_udt_clustering_key_desc(cql, test_keyspace):
    with new_type(cql, test_keyspace, '(a int, b text)') as typ:
        schema = f"p int, c frozen<{typ}>, v int, PRIMARY KEY (p, c)"
        with new_test_table(cql, test_keyspace, schema, "WITH CLUSTERING ORDER BY (c DESC)") as table:
            p = unique_key_int()
            cql.execute(f"INSERT INTO {table} (p, c, v) VALUES ({p}, {{a: 1, b: 'x'}}, 1)")
            stmt = cql.prepare(f"INSERT INTO {table} (p, c, v) VALUES (?, {{a: ?, b: ?}}, ?)")
            cql.execute(stmt, [p, 2, 'y', 2])
            stmt = cql.prepare(f"INSERT INTO {table} (p, c, v) VALUES (?, ?, ?)")
            cql.execute(stmt, [p, (3, 'z'), 3])
            assert [r.v for r in cql.execute(f"SELECT v FROM {table} WHERE p = {p}")] == [3, 2, 1]
            assert [r.v for r in cql.execute(f"SELECT v FROM {table} WHERE p = {p} AND c = {{a: 2, b: 'y'}}")] == [2]
            assert [r.v for r in cql.execute(f"SELECT v FROM {table} WHERE p = {p} AND c < {{a: 3, b: 'z'}}")] == [2, 1]
            stmt = cql.prepare(f"SELECT v FROM {table} WHERE p = ? AND c >= {{a: ?, b: ?}}")
            assert [r.v for r in cql.execute(stmt, [p, 2, 'y'])] == [3, 2]

# Test that a string or integer constant can't be written to a frozen UDT
# clustering column. This used to work for a DESC clustering column, whose
# type is "reversed": the constant was parsed as the UDT's string
# representation, so '1:x' was read as {a: 1, b: 'x'}.
@pytest.mark.parametrize('order', ['ASC', 'DESC'])
def test_udt_clustering_key_rejects_constant(cql, test_keyspace, order):
    with new_type(cql, test_keyspace, '(a int, b text)') as typ:
        schema = f'p int, c frozen<{typ}>, v int, PRIMARY KEY (p, c)'
        with new_test_table(cql, test_keyspace, schema, f'WITH CLUSTERING ORDER BY (c {order})') as table:
            for constant in ["'1:x'", '5']:
                with pytest.raises(InvalidRequest, match='constant'):
                    cql.execute(f'INSERT INTO {table} (p, c, v) VALUES (0, {constant}, 1)')

#############################################################################
# The following tests were translated from scylla-dtest's user_types_test.py.
#############################################################################

# Test that a table can't use a user-defined type from another keyspace
# (CASSANDRA-9409).
# Translated from scylla-dtest's user_types_test.py::TestUserTypes::test_user_type_isolation.
def test_udt_from_another_keyspace(cql, test_keyspace):
    with new_type(cql, test_keyspace, '(first text, second int, third int)') as typ:
        with new_test_keyspace(cql, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as ks:
            with pytest.raises(InvalidRequest, match=f'Statement on keyspace {ks} cannot refer to a user type in keyspace {test_keyspace}'):
                cql.execute(f'CREATE TABLE {ks}.{unique_name()} (id int PRIMARY KEY, v frozen<{typ}>)')

# Test that a keyspace containing a table with a user-defined type column
# can be dropped. Reproduces #3068.
# Translated from scylla-dtest's user_types_test.py::TestUserTypes::test_keyspace_drop_with_table_containing_udt.
def test_drop_keyspace_with_udt_table(cql):
    ks = unique_name()
    cql.execute(f"CREATE KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}}")
    try:
        cql.execute(f'CREATE TYPE {ks}.udt (first text, second int)')
        cql.execute(f'CREATE TABLE {ks}.table1 (id uuid PRIMARY KEY, x frozen<udt>)')
        cql.execute(f'DROP KEYSPACE {ks}')
    finally:
        cql.execute(f'DROP KEYSPACE IF EXISTS {ks}')

# Test writing and reading a row with collections, a tuple and user-defined
# types of all kinds, nested in each other: a UDT with fields of many
# types, a list of UDTs containing a list of UDTs, and a list and a map of
# UDTs. All the values are written as literals, and then each column is
# read back. Finally, a list is replaced.
# Translated from scylla-dtest's user_types_test.py::TestUserTypes::test_complex_data_types.
def test_udt_complex_data_types(cql, test_keyspace):
    with new_type(cql, test_keyspace, '(label text, details text)') as todo_item, \
         new_type(cql, test_keyspace, f'(name text, todo_list list<frozen<{todo_item}>>)') as todo_list, \
         new_type(cql, test_keyspace, '(item1 ascii, item2 blob, item3 inet, item4 text, item5 timestamp, item6 timeuuid, '
                                      'item7 uuid, item8 varchar, item9 bigint, item10 decimal, item11 double, item12 float, '
                                      'item13 int, item14 varint, item15 boolean, item16 list<int>)') as sink, \
         new_test_table(cql, test_keyspace, f'key1 text PRIMARY KEY, mylist list<text>, myset set<uuid>, mymap map<text, int>, '
                                            f'mytuple frozen<tuple<text, int, uuid, boolean>>, myudt frozen<{sink}>, '
                                            f'mytodolists list<frozen<{todo_list}>>, many_sinks list<frozen<{sink}>>, '
                                            f'named_sinks map<text, frozen<{sink}>>') as table:
        sink1 = ("{item1: 'asdf', item2: 0x0012, item3: '127.0.0.2', item4: 'whatev1', item5: '2012-02-03 04:05+0000', "
                 "item6: d05a10c8-7c12-11e4-949d-b4b6763e9d6f, item7: f90b04b1-f9ad-4ffa-b869-a7d894ce6003, "
                 "item8: 'tyru', item9: -9223372036854771111, item10: 4321.45678, item11: 10012312.1222, "
                 "item12: 40012312.5252, item13: -1147483648, item14: 2047483648, item15: true, item16: [1,1,2,3,5,8]}")
        sink2 = ("{item1: 'fdsa', item2: 0x0013, item3: '127.0.0.3', item4: 'whatev2', item5: '2013-02-03 04:05+0000', "
                 "item6: d8ac38c8-7c12-11e4-8955-b4b6763e9d6f, item7: e3e84f21-f28c-4e0f-80e0-068a640ae53a, "
                 "item8: 'uytr', item9: -3333372036854775808, item10: 1234.12321, item11: 20012312.1222, "
                 "item12: 50012312.5252, item13: -1547483648, item14: 1947483648, item15: false, item16: [3,6,9,12,15]}")
        sink3 = ("{item1: 'zxcv', item2: 0x0014, item3: '127.0.0.4', item4: 'whatev3', item5: '2014-02-03 04:05+0000', "
                 "item6: de30838a-7c12-11e4-a907-b4b6763e9d6f, item7: f9381f0e-9467-4d4c-9315-eb9f0232487b, "
                 "item8: 'fghj', item9: -2239372036854775808, item10: 5555.55555, item11: 30012312.1222, "
                 "item12: 60012312.5252, item13: 2147483647, item14: 1347483648, item15: true, item16: [0,1,0,1,2,0]}")
        cql.execute(f"""
            INSERT INTO {table} (key1, mylist, myset, mymap, mytuple, myudt, mytodolists, many_sinks, named_sinks)
            VALUES (
            'row1', ['five', 'six', 'seven', 'eight'],
            {{4b66458a-2a19-41d3-af25-6faef4dea9fe, 080fdd90-ae74-41d6-9883-635625d3b069, 6cd7fab5-eacc-45c3-8414-6ad0177651d6}},
            {{'one': 1, 'two': 2, 'three': 3, 'four': 4}},
            ('hey', 10, 16e69fba-a656-4932-8a01-6782a34505d9, true),
            {{item1: 'heyimascii', item2: 0x0011, item3: '127.0.0.1', item4: 'whatev', item5: '2011-02-03 04:05+0000',
              item6: 0ad6dfb6-7a6e-11e4-bc39-b4b6763e9d6f, item7: bdf5e8ac-a75e-4321-9ac8-938fc9576c4a,
              item8: 'bleh', item9: -9223372036854775808, item10: 1234.45678, item11: 98712312.1222,
              item12: 98712312.5252, item13: -2147483648, item14: 2147483647, item15: false, item16: [1,3,5,7,11,13]}},
            [{{name: 'stuff to do!', todo_list: [
                {{label: 'buy groceries', details: 'bread and milk'}},
                {{label: 'pick up car from shop', details: '$325 due'}},
                {{label: 'call dave', details: 'for some reason'}}]}},
             {{name: 'more stuff to do!', todo_list: [
                {{label: 'buy new car', details: 'the old one is getting expensive'}},
                {{label: 'price insurance', details: 'current cost is $95/mo'}}]}}],
            [{sink1}, {sink2}, {sink3}],
            {{'namedsink1': {sink1}, 'namedsink2': {sink2}, 'namedsink3': {sink3}}})
        """)
        # The float field item12 has only 24 bits of precision, so it
        # loses the fraction (and more) of the values written above.
        expected_sink1 = ('asdf', b'\x00\x12', '127.0.0.2', 'whatev1', datetime(2012, 2, 3, 4, 5),
                          UUID('d05a10c8-7c12-11e4-949d-b4b6763e9d6f'), UUID('f90b04b1-f9ad-4ffa-b869-a7d894ce6003'),
                          'tyru', -9223372036854771111, Decimal('4321.45678'), 10012312.1222, 40012312.0,
                          -1147483648, 2047483648, True, [1, 1, 2, 3, 5, 8])
        expected_sink2 = ('fdsa', b'\x00\x13', '127.0.0.3', 'whatev2', datetime(2013, 2, 3, 4, 5),
                          UUID('d8ac38c8-7c12-11e4-8955-b4b6763e9d6f'), UUID('e3e84f21-f28c-4e0f-80e0-068a640ae53a'),
                          'uytr', -3333372036854775808, Decimal('1234.12321'), 20012312.1222, 50012312.0,
                          -1547483648, 1947483648, False, [3, 6, 9, 12, 15])
        expected_sink3 = ('zxcv', b'\x00\x14', '127.0.0.4', 'whatev3', datetime(2014, 2, 3, 4, 5),
                          UUID('de30838a-7c12-11e4-a907-b4b6763e9d6f'), UUID('f9381f0e-9467-4d4c-9315-eb9f0232487b'),
                          'fghj', -2239372036854775808, Decimal('5555.55555'), 30012312.1222, 60012312.0,
                          2147483647, 1347483648, True, [0, 1, 0, 1, 2, 0])
        def select(column):
            return cql.execute(f"SELECT {column} FROM {table} WHERE key1 = 'row1'").one()[0]
        assert select('mylist') == ['five', 'six', 'seven', 'eight']
        assert select('myset') == {UUID('080fdd90-ae74-41d6-9883-635625d3b069'), UUID('4b66458a-2a19-41d3-af25-6faef4dea9fe'),
                                   UUID('6cd7fab5-eacc-45c3-8414-6ad0177651d6')}
        assert select('mymap') == {'four': 4, 'one': 1, 'three': 3, 'two': 2}
        assert select('mytuple') == ('hey', 10, UUID('16e69fba-a656-4932-8a01-6782a34505d9'), True)
        assert select('myudt') == ('heyimascii', b'\x00\x11', '127.0.0.1', 'whatev', datetime(2011, 2, 3, 4, 5),
                                   UUID('0ad6dfb6-7a6e-11e4-bc39-b4b6763e9d6f'), UUID('bdf5e8ac-a75e-4321-9ac8-938fc9576c4a'),
                                   'bleh', -9223372036854775808, Decimal('1234.45678'), 98712312.1222, 98712312.0,
                                   -2147483648, 2147483647, False, [1, 3, 5, 7, 11, 13])
        assert select('mytodolists') == [
            ('stuff to do!', [('buy groceries', 'bread and milk'), ('pick up car from shop', '$325 due'),
                              ('call dave', 'for some reason')]),
            ('more stuff to do!', [('buy new car', 'the old one is getting expensive'),
                                   ('price insurance', 'current cost is $95/mo')])]
        assert select('many_sinks') == [expected_sink1, expected_sink2, expected_sink3]
        assert select('named_sinks') == {'namedsink1': expected_sink1, 'namedsink2': expected_sink2, 'namedsink3': expected_sink3}
        cql.execute(f"UPDATE {table} SET mylist = ['nine', 'ten', 'eleven'] WHERE key1 = 'row1'")
        assert select('mylist') == ['nine', 'ten', 'eleven']

# Test that the driver's schema metadata gains a type on CREATE TYPE and
# loses it on DROP TYPE. The driver updates it from the schema-change
# result of each statement, so this checks that the result names the type.
# Translated from the metadata checks of scylla-dtest's user_types_test.py::TestUserTypes::test_type_dropping.
def test_type_create_drop_driver_metadata(cql, test_keyspace):
    name = unique_name()
    with new_type(cql, test_keyspace, '(a int)', name=name):
        assert name in cql.cluster.metadata.keyspaces[test_keyspace].user_types
    assert name not in cql.cluster.metadata.keyspaces[test_keyspace].user_types

#############################################################################
# The following tests check UDT values byte-for-byte, e.g., that a frozen UDT
# written before ALTER TYPE ADD keeps its original (shorter) serialization.
#############################################################################

# Makes the driver treat every UDT, in results and bind markers, as a blob,
# so tests can check and send exact serialized values.
@pytest.fixture
def udt_as_blob(monkeypatch):
    read_type = ResultMessage.read_type
    def blob_read_type(cls, f, user_type_map):
        t = read_type(f, user_type_map)
        return BytesType if isinstance(t, type) and issubclass(t, UserType) else t
    monkeypatch.setattr(ResultMessage, 'read_type', classmethod(blob_read_type))

def i32(x):
    return struct.pack('>i', x)

def i64(x):
    return struct.pack('>q', x)

def txt(s):
    return s.encode()

# Serializes a UDT (or tuple) value from its already serialized fields;
# None is a null field.
def udt_blob(*fields):
    return b''.join(struct.pack('>i', -1) if f is None else struct.pack('>i', len(f)) + f for f in fields)

def assert_rows_ignore_order(result, expected):
    assert Counter(map(tuple, result)) == Counter(expected)

# Runs check() before and after flushing the table to sstables.
def before_and_after_flush(cql, table, check):
    check()
    nodetool.flush(cql, table)
    check()

# On Scylla, also checks the exact error message.
def assert_invalid_message(cql, stmt, msg, **kwargs):
    with pytest.raises(InvalidRequest) as excinfo:
        cql.execute(stmt, **kwargs)
    if is_scylla(cql):
        assert str(excinfo.value).endswith(f'message="{msg}"')

def test_user_type_nested(cql, test_keyspace):
    with new_type(cql, test_keyspace, '(f1 int)') as ut1:
        with new_type(cql, test_keyspace, f'(f2 frozen<{ut1}>)'):
            pass

@pytest.mark.parametrize('test_keyspace', ['tablets', 'vnodes'], indirect=True)
def test_user_type_reversed(cql, test_keyspace):
    with new_type(cql, test_keyspace, '(a int)') as typ:
        with new_test_table(cql, test_keyspace, f'a int, b frozen<{typ}>, primary key ((a), b)', ' with clustering order by (b desc)') as table:
            cql.execute(f'insert into {table} (a, b) values (1, (2))')
            assert list(cql.execute(f'select a, b.a from {table}')) == [(1, 2)]

# Cassandra 5.0 fails a tuple literal for a UDT column with ClassCastException.
@pytest.mark.parametrize('test_keyspace', ['tablets', 'vnodes'], indirect=True)
def test_user_type(cql, test_keyspace, udt_as_blob, cassandra_bug):
    with new_type(cql, test_keyspace, '(my_int int, my_bigint bigint, my_text text)') as ut1:
        with new_test_table(cql, test_keyspace, f'id int primary key, t frozen<{ut1}>') as table:
            cql.execute(f"insert into {table} (id, t) values (1, (1001, 2001, 'abc1'))")
            assert list(cql.execute(f'select t.my_int, t.my_bigint, t.my_text from {table} where id = 1')) == [(1001, 2001, 'abc1')]
            cql.execute(f"update {table} set t = {{ my_int: 1002, my_bigint: 2002, my_text: 'abc2' }} where id = 1")
            assert list(cql.execute(f'select t.my_int, t.my_bigint, t.my_text from {table} where id = 1')) == [(1002, 2002, 'abc2')]
            cql.execute(f"insert into {table} (id, t) values (2, (frozen<{ut1}>)(2001, 3001, 'abc4'))")
            assert list(cql.execute(f'select t from {table} where id = 2')) == [(udt_blob(i32(2001), i64(3001), txt('abc4')),)]

def test_invalid_user_type_statements(cql, test_keyspace):
    ks = test_keyspace
    def bad_table():
        return f'{ks}.{unique_name()}'
    with new_type(cql, ks, '(a int)') as ut1:
        _, ut1_name = ut1.split('.')
        # non-frozen UDTs can't be part of primary key
        assert_invalid_message(cql, f'create table {bad_table()} (a {ut1} primary key, b int)',
            'Invalid non-frozen user-defined type for PRIMARY KEY component a')
        assert_invalid_message(cql, f'create table {bad_table()} (a int, b {ut1}, c int, primary key (a, b))',
            'Invalid non-frozen user-defined type for PRIMARY KEY component b')

        # non-frozen UDTs can't be inside collections, in create table statements...
        assert_invalid_message(cql, f'create table {bad_table()} (a int primary key, b list<{ut1}>)',
            f'Non-frozen user types or collections are not allowed inside collections: list<{ut1}>')
        assert_invalid_message(cql, f'create table {bad_table()} (a int primary key, b set<{ut1}>)',
            f'Non-frozen user types or collections are not allowed inside collections: set<{ut1}>')
        assert_invalid_message(cql, f'create table {bad_table()} (a int primary key, b map<int, {ut1}>)',
            f'Non-frozen user types or collections are not allowed inside collections: map<int, {ut1}>')
        assert_invalid_message(cql, f'create table {bad_table()} (a int primary key, b map<{ut1}, int>)',
            f'Non-frozen user types or collections are not allowed inside collections: map<{ut1}, int>')
        # ... and in user type definitions
        assert_invalid_message(cql, f'create type {bad_table()} (a int, b list<{ut1}>)',
            f'Non-frozen user types or collections are not allowed inside collections: list<{ut1}>')

        # non-frozen UDTs can't be inside UDTs
        assert_invalid_message(cql, f'create type {bad_table()} (a int, b {ut1})',
            'A user type cannot contain non-frozen user type fields')

        # table cannot refer to UDT in another keyspace
        with new_test_keyspace(cql, "with replication={'class':'NetworkTopologyStrategy','replication_factor':1}") as ks2:
            with new_type(cql, ks2, '(a int)') as ks2_ut2:
                msg = (f'Statement on keyspace {ks} cannot refer to a user type in keyspace {ks2}; '
                       'user types can only be used in the keyspace they are defined in')
                assert_invalid_message(cql, f'create table {bad_table()} (a int primary key, b {ks2_ut2})', msg)
                assert_invalid_message(cql, f'create table {bad_table()} (a int primary key, b frozen<{ks2_ut2}>)', msg)

        # can't reference non-existing UDT
        ut2 = unique_name()
        assert_invalid_message(cql, f'create table {bad_table()} (a int primary key, b {ut2})', f'Unknown type {ks}.{ut2}')
        assert_invalid_message(cql, f'create type {bad_table()} (a int, b list<{ut2}>)', f'Unknown type {ks}.{ut2}')

        # can't delete fields of frozen UDT or non-UDT columns
        with new_test_table(cql, ks, f'a int primary key, b frozen<{ut1}>, c int') as cf1:
            assert_invalid_message(cql, f'delete b.a from {cf1} where a = 0',
                'Frozen UDT column b does not support field deletions')
            assert_invalid_message(cql, f'delete c.a from {cf1} where a = 0',
                'Invalid deletion operation for non-UDT column c')

            # can't update fields of frozen UDT or non-UDT columns
            assert_invalid_message(cql, f'update {cf1} set b.a = 0 where a = 0',
                'Invalid operation (b.a = 0) for frozen UDT column b')
            assert_invalid_message(cql, f'update {cf1} set c.a = 0 where a = 0',
                'Invalid operation (c.a = 0) for non-UDT column c')

        with new_test_table(cql, ks, f'a int primary key, b {ut1}, c int') as cf2:
            # can't delete or update non-existing fields of UDT columns
            assert_invalid_message(cql, f'delete b.foo from {cf2} where a = 0',
                'UDT column b does not have a field named foo')
            assert_invalid_message(cql, f'update {cf2} set b.foo = 0 where a = 0',
                'UDT column b does not have a field named foo')

            # can't insert UDT with non-existing fields
            assert_invalid_message(cql, f'insert into {cf2} (a, b, c) VALUES (0, {{a:0,foo:0}}, 0)',
                f"Unknown field 'foo' in value of user defined type {ut1_name}")
            assert_invalid_message(cql, f'insert into {cf2} (a, b, c) VALUES (0, (0, 0), 0)',
                f'Invalid tuple literal for b: too many elements. Type {ut1_name} expects 1 but got 2')

    # non-frozen UDTs can't contain non-frozen collections
    with new_type(cql, ks, '(a int, b list<int>)') as ut3:
        assert_invalid_message(cql, f'create table {bad_table()} (a int primary key, b {ut3})',
            'Non-frozen UDTs with nested non-frozen collections are not supported')

    # Scylla's own limit on the number of fields, Cassandra has none.
    if is_scylla(cql):
        # Huge schema changes are slow in debug builds.
        with config_value_context(cql, 'group0_raft_op_timeout_in_ms', '600000'):
            n = (1 << 15) - 1
            assert_invalid_message(cql, f"create type {bad_table()} ({', '.join(f'a{i} int' for i in range(n + 1))})",
                f'A user type cannot have more than {n} fields', timeout=600)
            ut4 = f'{ks}.{unique_name()}'
            cql.execute(f"create type {ut4} ({', '.join(f'a{i} int' for i in range(1, n + 1))})", timeout=600)
            try:
                assert_invalid_message(cql, f'alter type {ut4} add b int',
                    f'Cannot add new field to type {ut4}: maximum number of fields reached', timeout=600)
            finally:
                cql.execute(f'drop type {ut4}', timeout=600)

    # can't drop a type used by a table or by another type
    with new_type(cql, ks, '(a int)') as ut5:
        with new_test_table(cql, ks, f'a int primary key, b {ut5}') as cf3:
            assert_invalid_message(cql, f'drop type {ut5}', f'Cannot drop user type {ut5} as it is still used by table {cf3}')
    with new_type(cql, ks, '(a int)') as ut6:
        with new_type(cql, ks, f'(b frozen<{ut6}>)') as ut7:
            _, ut7_name = ut7.split('.')
            assert_invalid_message(cql, f'drop type {ut6}', f'Cannot drop user type {ut6} as it is still used by user type {ut7_name}')

    # cannot add duration field to UDT used in clustering keys (issue #12913);
    # Cassandra allows it.
    if not is_scylla(cql):
        return
    with new_type(cql, ks, '(a int, b int)') as ut8:
        with new_test_table(cql, ks, f'pk int, ck frozen<{ut8}>, primary key(pk, ck)') as cf4:
            assert_invalid_message(cql, f'alter type {ut8} add d duration',
                f'Cannot add new field to type {ut8} because it is used in the clustering key column ck of table {cf4} where durations are not allowed')

# Lua UDFs are Scylla-only.
def test_drop_user_type_used_in_udf(cql, test_keyspace, scylla_only):
    with new_type(cql, test_keyspace, '(a int)') as ut:
        _, ut_name = ut.split('.')
        with new_function(cql, test_keyspace, f"(a int) called on null input returns {ut_name} language lua as 'return {{a = 42}}'") as f1:
            assert_invalid_message(cql, f'drop type {ut}', f'Cannot drop user type {ut} as it is still used by function {test_keyspace}.{f1}')
        with new_function(cql, test_keyspace, f"(a {ut_name}) called on null input returns int language lua as 'return 42'") as f2:
            assert_invalid_message(cql, f'drop type {ut}', f'Cannot drop user type {ut} as it is still used by function {test_keyspace}.{f2}')

# Cassandra 5.0 fails a tuple literal for a UDT column with ClassCastException.
@pytest.mark.parametrize('test_keyspace', ['tablets', 'vnodes'], indirect=True)
@pytest.mark.parametrize('frozen', [True, False])
def test_alter_user_type(cql, test_keyspace, frozen, udt_as_blob, cassandra_bug):
    with new_type(cql, test_keyspace, '(b text)') as ut:
        with new_test_table(cql, test_keyspace, f"a int primary key, b {f'frozen<{ut}>' if frozen else ut}") as table:
            cql.execute(f"insert into {table} (a, b) values (1, {{b:'1'}})")
            assert_rows_ignore_order(cql.execute(f'select b.b from {table}'), [('1',)])

            cql.execute(f'alter type {ut} add a int')
            cql.execute(f"insert into {table} (a, b) values (2, {{a:2,b:'22'}})")
            # A frozen value keeps the fields it was written with.
            row1 = udt_blob(txt('1')) if frozen else udt_blob(txt('1'), None)
            assert_rows_ignore_order(cql.execute(f'select * from {table}'), [
                (1, row1),
                (2, udt_blob(txt('22'), i32(2))),
            ])
            # Cassandra can't filter on a non-frozen UDT.
            if frozen or is_scylla(cql):
                assert_rows_ignore_order(cql.execute(f"select * from {table} where b={{b:'1'}} allow filtering"), [(1, row1)])
            assert_rows_ignore_order(cql.execute(f'select b.a from {table}'), [(None,), (2,)])

            nodetool.flush(cql, table)
            cql.execute(f'alter type {ut} add c int')
            row1 = udt_blob(txt('1')) if frozen else udt_blob(txt('1'), None, None)
            row2 = udt_blob(txt('22'), i32(2)) if frozen else udt_blob(txt('22'), i32(2), None)
            assert_rows_ignore_order(cql.execute(f'select * from {table}'), [(1, row1), (2, row2)])

            cql.execute(f'alter type {ut} rename b to foo')
            cql.execute(f"insert into {table} (a, b) values (3, ('333', 3, 3))")
            cql.execute(f"insert into {table} (a, b) values (4, {{foo:'4444',c:4}})")
            def check():
                assert_rows_ignore_order(cql.execute(f'select * from {table}'), [
                    (1, row1),
                    (2, row2),
                    (3, udt_blob(txt('333'), i32(3), i32(3))),
                    (4, udt_blob(txt('4444'), None, i32(4))),
                ])
                assert_rows_ignore_order(cql.execute(f'select b.foo from {table}'), [('1',), ('22',), ('333',), ('4444',)])
            before_and_after_flush(cql, table, check)

# Cassandra 5.0 fails a tuple literal for a UDT column with ClassCastException.
@pytest.mark.parametrize('test_keyspace', ['tablets', 'vnodes'], indirect=True)
@pytest.mark.parametrize('frozen', [True, False])
def test_user_type_insert_delete(cql, test_keyspace, frozen, udt_as_blob, cassandra_bug):
    with new_type(cql, test_keyspace, '(a int, b text, c bigint)') as ut:
        with new_test_table(cql, test_keyspace, f"a int primary key, b {f'frozen<{ut}>' if frozen else ut}") as table:
            cql.execute(f"insert into {table} (a, b) values (1, {{a:1, b:'text1', c:1}})")
            cql.execute(f"insert into {table} (a, b) values (2, {{a:2, c:2}})")
            cql.execute(f"insert into {table} (a, b) values (3, {{b:'text3', c:3}})")
            cql.execute(f"insert into {table} (a, b) values (4, {{a:4, b:'text4'}})")
            cql.execute(f"insert into {table} (a, b) values (5, null)")
            cql.execute(f"insert into {table} (a, b) values (6, {{a:null}})")
            cql.execute(f"insert into {table} (a, b) values (7, (7))")
            cql.execute(f"insert into {table} (a, b) values (8, (8, null, 8))")
            cql.execute(f"insert into {table} (a, b) values (9, (9, 'text9'))")

            # A frozen tuple literal keeps only the fields it was given, and a
            # non-frozen UDT with all fields null is null.
            def check():
                assert_rows_ignore_order(cql.execute(f'select * from {table}'), [
                    (1, udt_blob(i32(1), txt('text1'), i64(1))),
                    (2, udt_blob(i32(2), None, i64(2))),
                    (3, udt_blob(None, txt('text3'), i64(3))),
                    (4, udt_blob(i32(4), txt('text4'), None)),
                    (5, None),
                    (6, udt_blob(None, None, None) if frozen else None),
                    (7, udt_blob(i32(7)) if frozen else udt_blob(i32(7), None, None)),
                    (8, udt_blob(i32(8), None, i64(8))),
                    (9, udt_blob(i32(9), txt('text9')) if frozen else udt_blob(i32(9), txt('text9'), None)),
                ])
                assert_rows_ignore_order(cql.execute(f'select b.b from {table}'),
                    [('text1',), (None,), ('text3',), ('text4',), (None,), (None,), (None,), (None,), ('text9',)])
            before_and_after_flush(cql, table, check)

            cql.execute(f'delete b from {table} where a in (1,2,3,4,5,6,7,8,9)')
            before_and_after_flush(cql, table, lambda: assert_rows_ignore_order(cql.execute(f'select b.b from {table}'), [(None,)] * 9))

@pytest.mark.parametrize('test_keyspace', ['tablets', 'vnodes'], indirect=True)
def test_nonfrozen_user_type_set_field(cql, test_keyspace, udt_as_blob):
    with new_type(cql, test_keyspace, '(a int, b int)') as ut_inner, \
         new_type(cql, test_keyspace, '(a int, b text, c bigint)') as ut, \
         new_test_table(cql, test_keyspace, f'a int primary key, b {ut}') as table:
        def check(where, expected):
            before_and_after_flush(cql, table, lambda: assert_rows_ignore_order(cql.execute(f'select * from {table} {where}'), expected))

        cql.execute(f"insert into {table} (a, b) values (1, {{a:1, b:'text1', c:1}})")
        cql.execute(f"insert into {table} (a, b) values (2, null)")
        cql.execute(f"insert into {table} (a, b) values (3, {{a:null}})")
        check('where a = 2', [(2, None)])

        cql.execute(f'update {table} set b.b = null where a in (2,3)')
        check('where a in (2, 3)', [(2, None), (3, None)])

        cql.execute(f"update {table} set b.b = 'text' where a = 1")
        cql.execute(f'update {table} set b.a = 2 where a = 2')
        cql.execute(f'update {table} set b.c = 2 where a = 2')
        cql.execute(f'update {table} set b.c = 3 where a = 3')
        check('', [
            (1, udt_blob(i32(1), txt('text'), i64(1))),
            (2, udt_blob(i32(2), None, i64(2))),
            (3, udt_blob(None, None, i64(3))),
        ])

        cql.execute(f'update {table} set b.a = null where a = 1')
        check('where a = 1', [(1, udt_blob(None, txt('text'), i64(1)))])

        cql.execute(f'delete b.c from {table} where a in (1,2,3)')
        check('', [
            (1, udt_blob(None, txt('text'), None)),
            (2, udt_blob(i32(2), None, None)),
            (3, None),
        ])

        cql.execute(f'delete b.b, b.a from {table} where a in (1,2)')
        check('', [(1, None), (2, None), (3, None)])

        cql.execute(f'alter type {ut} rename a to foo')
        cql.execute(f'alter type {ut} add d frozen<{ut_inner}>')
        assert_rows_ignore_order(cql.execute(f'select * from {table}'), [(1, None), (2, None), (3, None)])

        cql.execute(f'update {table} set b.foo = 1 where a = 1')
        cql.execute(f'update {table} set b.d = {{a:1, b:2}} where a = 2')
        check('', [
            (1, udt_blob(i32(1), None, None, None)),
            (2, udt_blob(None, None, None, udt_blob(i32(1), i32(2)))),
            (3, None),
        ])

@pytest.mark.parametrize('test_keyspace', ['tablets', 'vnodes'], indirect=True)
def test_nonfrozen_user_types_prepared(cql, test_keyspace, udt_as_blob):
    with new_type(cql, test_keyspace, '(a int, b text, c bigint)') as ut, \
         new_test_table(cql, test_keyspace, f'a int primary key, b {ut}') as table:
        insert = cql.prepare(f'insert into {table} (a, b) values (?, ?)')
        cql.execute(insert, [1, udt_blob(i32(1), txt('text1'), None)])
        cql.execute(insert, [2, udt_blob(i32(2), None, i64(2))])
        # A value with no fields at all.
        cql.execute(insert, [3, udt_blob()])
        assert_rows_ignore_order(cql.execute(f'select * from {table}'), [
            (1, udt_blob(i32(1), txt('text1'), None)),
            (2, udt_blob(i32(2), None, i64(2))),
            (3, None),
        ])

        # Cassandra can't filter on a non-frozen UDT.
        if is_scylla(cql):
            select_in = cql.prepare(f'select * from {table} where b in ? allow filtering')
            assert_rows_ignore_order(cql.execute(select_in, [[udt_blob(i32(1), txt('text1'), None), udt_blob()]]),
                [(1, udt_blob(i32(1), txt('text1'), None))])

        # A tuple<int, text, bigint> value is serialized like the UDT.
        cql.execute(insert, [4, udt_blob(i32(4), txt('text4'), i64(4))])
        assert_rows_ignore_order(cql.execute(f'select * from {table} where a = 4'), [(4, udt_blob(i32(4), txt('text4'), i64(4)))])

# Cassandra 5.0 fails a bound UDT value with too many fields with a server
# error (MarshalException) instead of InvalidRequest.
def test_nonfrozen_user_type_prepared_too_many_fields(cql, test_keyspace, udt_as_blob, cassandra_bug):
    with new_type(cql, test_keyspace, '(a int, b text, c bigint)') as ut, \
         new_test_table(cql, test_keyspace, f'a int primary key, b {ut}') as table:
        insert = cql.prepare(f'insert into {table} (a, b) values (?, ?)')
        with pytest.raises(InvalidRequest, match=re.escape('contained too many fields (expected 3, got 4)')):
            cql.execute(insert, [4, udt_blob(i32(4), txt('text4'), i64(4), i32(5))])

# Same as Cassandra's sandwichBetweenUDTs (ported to cassandra_tests/), which
# needs a driver supporting vectors of variable-width types.
@pytest.mark.parametrize('test_keyspace', ['tablets', 'vnodes'], indirect=True)
def test_vector_between_user_types(cql, test_keyspace, udt_as_blob):
    with new_type(cql, test_keyspace, '(y int)') as b, \
         new_type(cql, test_keyspace, f'(z vector<frozen<{b}>, 2>)') as a, \
         new_test_table(cql, test_keyspace, f'pk int primary key, value {a}') as table:
        # Each variable-size vector element is prefixed by its unsigned vint length.
        vector = b''.join(bytes([len(e)]) + e for e in (udt_blob(i32(1)), udt_blob(i32(2))))
        cql.execute(cql.prepare(f'insert into {table} (pk, value) values (0, ?)'), [udt_blob(vector)])
        assert list(cql.execute(f'select * from {table}')) == [(0, udt_blob(vector))]

# Reproduces issue #5544: CREATE TABLE failed with "Unknown type" for a quoted
# (case-sensitive) type name.
def test_user_type_quoted(cql, test_keyspace):
    with new_type(cql, test_keyspace, '(country_code int, number text)', name='"PHone"'):
        # Unqualified, as in the issue: resolved via the table's keyspace.
        for pn in ('"PHone"', 'frozen<"PHone">', 'frozen<list<"PHone">>'):
            with new_test_table(cql, test_keyspace, f'pk blob, pn {pn}, PRIMARY KEY (pk)'):
                pass

# CREATE, ALTER and DROP TYPE without a keyspace name use the session's keyspace.
def test_user_type_unqualified(cql, test_keyspace):
    ut = unique_name()
    fields = f"SELECT field_names FROM system_schema.types WHERE keyspace_name = '{test_keyspace}' AND type_name = '{ut}'"
    with new_cql(cql) as ncql:
        ncql.execute(f'USE {test_keyspace}')
        ncql.execute(f'CREATE TYPE {ut} (a int)')
        try:
            ncql.execute(f'ALTER TYPE {ut} ADD b int')
            assert list(cql.execute(fields).one().field_names) == ['a', 'b']
        finally:
            ncql.execute(f'DROP TYPE {ut}')
    assert not list(cql.execute(fields))
