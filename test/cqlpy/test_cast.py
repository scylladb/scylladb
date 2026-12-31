# Copyright 2023-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

###############################################################################
# Tests for CQL casting, e.g `blob_column = (blob)(int)123`
###############################################################################

# CQL supports type casting using C-style casts, although it's pretty limited.
# We only allow such casts between types that have a compatible binary representation.
# Compatible means that the bytes will stay unchanged after the conversion.
# This means that it's legal to cast an int to blob (int is just a 4 byte blob),
# but it's illegal to cast a bigint to int (change 4 bytes -> 8 bytes).
# This simplifies things, to cast we can just reinterpret the value as the other type.

# Another useful use of C-style casts is type hints.
# Sometimes it's impossible to infer the exact type of an expression from the context.
# In such cases the type can be specified by casting the expression to this type.
# For example: `overloadedFunction((int)?)`
# Without the cast it's impossible to guess what should be the bind marker's type.
# The function is overloaded, so there are many possible argument types.
# The type hint specifies that the bind marker has type int.

# An interesting thing is that such casts don't have to be explicit.
# CQL allows to put an int value in a place where a blob value is expected
# and it will be automatically converted without any explicit casting.

# Scylla's support for these casts is richer than Cassandra's, that's
# why some of the tests are marked scylla_only.
# For example Scylla allows expressions like `blob_col = (blob)(int)123`,
# but Cassandra rejects them.

import pytest
from cassandra.protocol import InvalidRequest, SyntaxException
from .util import unique_name, unique_key_int, new_test_table, new_type
import uuid

@pytest.fixture(scope="module")
def table1(cql, test_keyspace):
    table = test_keyspace + "." + unique_name()
    cql.execute(f"CREATE TABLE {table} (pk int PRIMARY KEY, blob_col blob, int_col int, bigint_col bigint)")
    yield table
    cql.execute("DROP TABLE " + table)

@pytest.fixture(scope="module")
def table2(cql, test_keyspace):
    table = test_keyspace + "." + unique_name()
    cql.execute(f"CREATE TABLE {table} (pk int PRIMARY KEY, d date)")
    yield table
    cql.execute("DROP TABLE " + table)

# Implicitly casting an integer constant to blob fails, it's unknown what the exact type is - is it tinyint, bigint?
# It's important that it stays this way - in the future we might implement guessing the type of untyped constants
# by assigning the smallest type that can fit the constant, but I think that we shouldn't allow converting them
# to blob without explicitly specifying size of the integer.
def test_cast_int_literal_to_blob(cql, table1):
    pk = unique_key_int()
    with pytest.raises(InvalidRequest, match='blob'):
        cql.execute(f"INSERT INTO {table1} (pk, blob_col) VALUES ({pk}, 12)")

# Putting (blob) before the integer also fails, it's still unknown what the exact type is.
def test_cast_int_literal_to_blob_with_blob_cast(cql, table1):
    pk = unique_key_int()
    with pytest.raises(InvalidRequest, match='blob'):
        cql.execute(f"INSERT INTO {table1} (pk, blob_col) VALUES ({pk}, (blob)123)")

# Putting (int) before the integer specifies the exact type and it's possible to cast the value.
def test_cast_int_literal_with_type_hint_to_blob(cql, table1, scylla_only):
    pk = unique_key_int()
    cql.execute(f"INSERT INTO {table1} (pk, blob_col) VALUES ({pk}, (int)1234)")
    assert list(cql.execute(f"SELECT pk, blob_col FROM {table1} WHERE pk = {pk}")) == [(pk, int(1234).to_bytes(4, 'big'))]

# Converting an int to blob is allowed, but converting a blob to int isn't.
# An int can always be converted to a valid blob, but blobs might have wrong amount of bytes
# and can't be converted to a valid int.
def test_cast_blob_literal_to_int(cql, table1):
    with pytest.raises(InvalidRequest, match='HEX'):
        cql.execute(f"INSERT INTO {table1} (pk) VALUES (0xBAAAAAAD)")
    with pytest.raises(InvalidRequest, match='blob'):
        cql.execute(f"INSERT INTO {table1} (pk) VALUES ((blob)0xBAAAAAAD)")
    with pytest.raises(InvalidRequest, match='blob'):
        cql.execute(f"INSERT INTO {table1} (pk) VALUES ((int)(blob)0xBAAAAAAD)")

# The function blobasint() takes a blob and returns an int. Then this int can be converted back to a blob.
def test_cast_int_func_result_to_blob_implicit(cql, table1):
    pk = unique_key_int()
    cql.execute(f"INSERT INTO {table1} (pk, blob_col) VALUES ({pk}, blobasint(0xdeadbeef))")
    assert list(cql.execute(f"SELECT pk, blob_col FROM {table1} WHERE pk = {pk}")) == [(pk, 0xdeadbeef.to_bytes(4, 'big'))]

# An int widens losslessly to bigint - the value is converted, not reinterpreted - so an
# int can be stored in a bigint column, both implicitly and via a (bigint) type hint.
# scylla_only: Cassandra rejects assigning an int where a bigint is expected.
def test_cast_int_to_bigint(cql, table1, scylla_only):
    expected = int.from_bytes((0xbeefdead).to_bytes(4, 'big'), 'big', signed=True)
    pk = unique_key_int()
    cql.execute(f"INSERT INTO {table1} (pk, bigint_col) VALUES ({pk}, blobasint(0xbeefdead))")
    assert list(cql.execute(f"SELECT bigint_col FROM {table1} WHERE pk = {pk}")) == [(expected,)]
    pk = unique_key_int()
    cql.execute(f"INSERT INTO {table1} (pk, bigint_col) VALUES ({pk}, (bigint)blobasint(0xbeefdead))")
    assert list(cql.execute(f"SELECT bigint_col FROM {table1} WHERE pk = {pk}")) == [(expected,)]

# The function token() returns a bigint, which can be converted to blob.
def test_cast_bigint_token_to_blobl(cql, table1):
    pk = unique_key_int()
    cql.execute(f"INSERT INTO {table1} (pk, blob_col) VALUEs ({pk}, token(1234))")
    assert list(cql.execute(f"SELECT pk, blob_col FROM {table1} WHERE pk = {pk}")) == [(pk, int(8821045555241575141).to_bytes(8, 'big'))]

# Doing (blob)(int)4321 should be allowed - the (int) specifies an exact type for the constant, and an int can be cast to blob.
def test_cast_int_with_type_hint_to_blob_explicit(cql, table1, scylla_only):
    pk = unique_key_int()
    cql.execute(f"INSERT INTO {table1} (pk, blob_col) VALUES ({pk}, (blob)(int)4321)")
    assert list(cql.execute(f"SELECT pk, blob_col FROM {table1} WHERE pk = {pk}")) == [(pk, int(4321).to_bytes(4, 'big'))]

# Passing (int)123432 as an argument of type blob should be allowed - it's a value of int type, so it can be implicitly cast to blob.
def test_cast_int_literal_with_type_hint_to_blob_func_arg(cql, table1, scylla_only):
    pk = unique_key_int()
    cql.execute(f"INSERT INTO {table1} (pk, blob_col) VALUES ({pk}, blobasint((int)123432))")
    assert list(cql.execute(f"SELECT pk, blob_col FROM {table1} WHERE pk = {pk}")) == [(pk, int(123432).to_bytes(4, 'big'))]

# Passing (blob)(int)567 as an argument of type blob should be allowed - same as (int)123432
def test_cast_int_literal_with_type_hint_to_blob_func_arg_explicit(cql, table1, scylla_only):
    pk = unique_key_int()
    cql.execute(f"INSERT INTO {table1} (pk, blob_col) VALUES ({pk}, blobasint((blob)(int)567))")
    assert list(cql.execute(f"SELECT pk, blob_col FROM {table1} WHERE pk = {pk}")) == [(pk, int(567).to_bytes(4, 'big'))]

# Executing the function blobasint(bigint) should fail. The bigint has 8 bytes, but blobasint expects 4 bytes.
# The cast itself is valid - a bigint can be cast to blob, but then executing the function should fail.
def test_blobasint_with_bigint_arg(cql, table1, scylla_only):
    pk = unique_key_int()
    with pytest.raises(InvalidRequest, match='blob'):
        cql.execute(f"INSERT INTO {table1} (pk, blob_col) VALUES ({pk}, blobasint((bigint)1234))")

# Function arguments allow implicit conversions between compatible types. blobasint takes a blob as an argument
# and returns an int, chaining them should be possible.
def test_blobasint_with_blobasint_arg(cql, table1):
    pk = unique_key_int()
    cql.execute(f"INSERT INTO {table1} (pk, blob_col) VALUES ({pk}, blobasint(blobasint(0xFEEDF00D)))")
    assert list(cql.execute(f"SELECT pk, blob_col FROM {table1} WHERE pk = {pk}")) == [(pk, 0xFEEDF00D.to_bytes(4, 'big'))]

# Long cast that should work just like the other examples.
def test_cast_long_chain(cql, table1, scylla_only):
    pk = unique_key_int()
    cql.execute(f"INSERT INTO {table1} (pk, blob_col) VALUES ({pk}, (blob)(blob)(blob)(blob)(blob)(blob)(blob)(blob)(tinyint)42)")
    assert list(cql.execute(f"SELECT pk, blob_col FROM {table1} WHERE pk = {pk}")) == [(pk, int(42).to_bytes(1, 'big'))]

# Casting should also work in a WHERE comparison.
def test_cast_int_to_blob_in_where_clause(cql, table1, scylla_only):
    pk = unique_key_int()
    cql.execute(f"INSERT INTO {table1} (pk, blob_col) VALUES ({pk}, 0x00BA0BAB)") 
    oobaobab_rows = cql.execute(f"SELECT pk FROM {table1} WHERE pk = {pk} AND blob_col = (blob)(int)12192683 ALLOW FILTERING")
    assert list(oobaobab_rows) == [(pk,)]

# Test type hints using C-style casts.
# toDate() has overloads, so preparing toDate(?) can't infer the type for ?.
# Specifying the type toDate((timestamp)?) or toDate((timeuuid)?) fixes the problem.
def test_function_arg_type_hint(cql, table2):
    pk = unique_key_int()

    # toDate has overloads toDate(timestamp) and toDate(timeuuid).
    # Can't infer the type for ?, so preparing the query fails.
    with pytest.raises(InvalidRequest, match='Ambiguous'):
        cql.prepare(f"INSERT INTO {table2} (pk, d) VALUES ({pk}, toDate(?))")

    timestamp_value = 2*86400000 # 2 days after 1970-01-01
    timeuuid_value = uuid.UUID('{53e99c40-b81b-11ed-be60-134dd121e491}')

    # Explicitly specifying the type using a type hint fixes the issue - the type for ? is now known.
    prepared_timestamp = cql.prepare(f"INSERT INTO {table2} (pk, d) VALUES ({pk}, toDate((timestamp)?))")
    prepared_timeuuid = cql.prepare(f"INSERT INTO {table2} (pk, d) VALUES ({pk}, toDate((timeuuid)?))")

    cql.execute(prepared_timestamp, [timestamp_value])
    assert list(cql.execute(f"SELECT d FROM {table2} WHERE pk = {pk}")) == [(2,)]

    # In prepared_timestamp the bind variable has type timestamp, so passing a timeuuid value should fail.
    with pytest.raises(TypeError):
        cql.execute(prepared_timestamp, [timeuuid_value])

    cql.execute(prepared_timeuuid, [timeuuid_value])
    assert list(cql.execute(f"SELECT d FROM {table2} WHERE pk = {pk}")) == [(19417,)]

    # In prepared_timeuuid the bind variable has type timeuuid, so passing a timestamp value should fail
    with pytest.raises(TypeError):
        cql.execute(prepared_timeuuid, [timestamp_value])

# Cassandra implements CAST(x AS type) with native functions, which can also
# be called by name: CAST(v AS int) is the same as cast_as_int(v), the name
# which Cassandra 5 gave this function (CASSANDRA-18037, which gave native
# functions snake_case names), or "castAsInt"(v), its old name, which has
# to be quoted because it isn't lowercase (Cassandra 4.1 and 5 support it).
# Reproduces SCYLLADB-5347.
def test_cast_function_by_name(cql, table1):
    p = unique_key_int()
    cql.execute(f'INSERT INTO {table1} (pk, bigint_col) VALUES ({p}, 7)')
    assert list(cql.execute(f'SELECT cast_as_int(bigint_col), "castAsInt"(bigint_col), CAST(bigint_col AS int) FROM {table1} WHERE pk = {p}')) == [(7, 7, 7)]

# Test the cast functions to every type which CAST supports converting to,
# called by both names: cast_as_<type> and the quoted old name
# "castAs<Type>" (see test_cast_function_by_name above). Each must return the
# same result as CAST.
def test_cast_function_by_name_all_types(cql, table1, table2):
    p = unique_key_int()
    cql.execute(f'INSERT INTO {table1} (pk, bigint_col) VALUES ({p}, 7)')
    for t in ['tinyint', 'smallint', 'int', 'bigint', 'float', 'double', 'decimal', 'varint', 'ascii', 'text']:
        # Check that cast_as_<t> and "castAs<T>" convert a bigint like
        # CAST(... AS <t>)
        [row] = cql.execute(f'SELECT cast_as_{t}(bigint_col), "castAs{t.capitalize()}"(bigint_col), CAST(bigint_col AS {t}) FROM {table1} WHERE pk = {p}')
        assert row[0] == row[1] == row[2]
    cql.execute(f"INSERT INTO {table2} (pk, d) VALUES ({p}, '2024-01-02')")
    # Check that cast_as_timestamp and "castAsTimestamp" convert a date like
    # CAST(... AS timestamp), and cast_as_date and "castAsDate" convert a
    # timestamp like CAST(... AS date)
    [row] = cql.execute(f'SELECT cast_as_timestamp(d), "castAsTimestamp"(d), CAST(d AS timestamp), cast_as_date(cast_as_timestamp(d)), "castAsDate"(cast_as_timestamp(d)), CAST(CAST(d AS timestamp) AS date) FROM {table2} WHERE pk = {p}')
    assert row[0] == row[1] == row[2]
    assert row[3] == row[4] == row[5]

# Test that the result column of a cast function called by name is named
# like the result of CAST, "cast(x as type)" - whether the function is called
# by its new name or its old name, with or without the "system." keyspace.
def test_cast_function_by_name_column_name(cql, table1):
    p = unique_key_int()
    cql.execute(f'INSERT INTO {table1} (pk, int_col, bigint_col) VALUES ({p}, 7, 7)')
    rs = cql.execute(f'SELECT cast_as_int(bigint_col), "castAsInt"(bigint_col), system.cast_as_int(bigint_col), system."castAsInt"(bigint_col), CAST(bigint_col AS int) FROM {table1} WHERE pk = {p}')
    assert rs.column_names == ['cast(bigint_col as int)'] * 5
    # Check that when the argument already has the target type, the call by
    # name is still named "cast(x as type)", but CAST is named after its
    # argument, because a CAST to the argument's own type is dropped
    rs = cql.execute(f'SELECT cast_as_int(int_col), CAST(int_col AS int) FROM {table1} WHERE pk = {p}')
    assert rs.column_names == ['cast(int_col as int)', 'int_col']

# Test that only the names cast_as_<type> and "castAs<Type>" are the names of
# cast functions, and that a call to them which CAST can't do fails.
def test_cast_function_by_name_errors(cql, table1):
    p = unique_key_int()
    cql.execute(f'INSERT INTO {table1} (pk, bigint_col) VALUES ({p}, 7)')
    # Check that other names - the old name unquoted, which is lowercased to
    # castasint, or a name with the type alias varchar instead of text -
    # aren't names of cast functions
    for name in ['castasint', '"castasint"', 'cast_as_varchar']:
        with pytest.raises(InvalidRequest, match='Unknown function'):
            cql.execute(f'SELECT {name}(bigint_col) FROM {table1} WHERE pk = {p}')
    # Check that there are cast functions only to the types which CAST can
    # convert other types to: there is no cast_as_blob, even for an argument
    # which is already a blob
    for name in ['cast_as_blob', '"castAsBlob"']:
        with pytest.raises(InvalidRequest, match='Unknown function'):
            cql.execute(f'SELECT {name}(blob_col) FROM {table1} WHERE pk = {p}')
    # Check that a call which CAST can't do - converting a blob to an int -
    # fails
    with pytest.raises(InvalidRequest):
        cql.execute(f'SELECT cast_as_int(blob_col) FROM {table1} WHERE pk = {p}')
    # Check that a call with a wrong number of arguments fails
    with pytest.raises(InvalidRequest):
        cql.execute(f'SELECT cast_as_int(bigint_col, bigint_col) FROM {table1} WHERE pk = {p}')
    # Check that a call with an argument whose type is unknown - a bind
    # marker - fails
    with pytest.raises(InvalidRequest):
        cql.prepare(f'SELECT cast_as_int(?) FROM {table1} WHERE pk = {p}')

# A quoted name is never a native type or a reserved name, so when it is the
# target of a C-style cast it is a user-defined type, even if it is spelled
# like one of those.
@pytest.mark.parametrize('type_name', ['int', 'varchar', 'date', 'byte', 'empty'])
def test_cast_to_quoted_user_defined_type(cql, test_keyspace, table1, type_name):
    p = unique_key_int()
    cql.execute(f"INSERT INTO {table1} (pk) VALUES ({p})")
    with new_type(cql, test_keyspace, '(a int)', name=f'"{type_name}"') as udt:
        for target in [f'"{type_name}"', udt]:
            assert [r.t.a for r in cql.execute(f'SELECT ({target}){{a: 7}} AS t FROM {table1} WHERE pk = {p}')] == [7]

# The following tests check C-style casts, "(T)x", in a select clause. Both
# Cassandra and Scylla allow them there, as they do CAST(x AS T) (see
# test_cast_data.py), but these are different operations: CAST converts, while
# a C-style cast reinterprets. Where a cast is rejected, Cassandra's error is
# often different from Scylla's.
def test_cast_in_select_clause(cql, table1):
    pk = unique_key_int()
    cql.execute(f"INSERT INTO {table1} (pk, int_col) VALUES ({pk}, 5)")
    five = int(5).to_bytes(4, 'big')
    assert list(cql.execute(f"SELECT (blob)int_col FROM {table1} WHERE pk = {pk}")) == [(five,)]
    # The alias has to win over reading AS as the operand of a cast to the
    # user-defined type "int_col".
    assert list(cql.execute(f"SELECT (blob)int_col AS b FROM {table1} WHERE pk = {pk}")) == [(five,)]
    assert list(cql.execute(f"SELECT (blob)(int)5 FROM {table1} WHERE pk = {pk}")) == [(five,)]

# A cast needs no table to select from. A SELECT without FROM is a Scylla
# extension.
def test_cast_in_select_without_from(cql, scylla_only):
    assert list(cql.execute("SELECT (blob)(int)5")) == [(int(5).to_bytes(4, 'big'),)]

# The target of a C-style cast may be a parameterized type, not only a scalar.
# None of these conversions is allowed, but each has to reach the type check
# rather than fail to parse.
def test_cast_to_parameterized_type(cql, table1):
    for target in ['list<int>', 'set<int>', 'map<int, int>', 'tuple<int, int>',
                   'frozen<list<int>>', 'vector<float, 3>']:
        with pytest.raises(InvalidRequest, match='[Cc]ast|Cannot assign value'):
            cql.execute(f"SELECT ({target})int_col FROM {table1}")

# A cast target that is just a name is a user-defined type, optionally qualified
# by a keyspace.  Neither exists here, so both are reported as unknown types -
# the point being that neither is a syntax error.
def test_cast_to_user_defined_type(cql, table1, test_keyspace):
    with pytest.raises(InvalidRequest, match='[Uu]nknown type'):
        cql.execute(f"SELECT (no_such_type_at_all)int_col FROM {table1}")
    with pytest.raises(InvalidRequest, match='[Uu]nknown type'):
        cql.execute(f"SELECT ({test_keyspace}.no_such_type_at_all)int_col FROM {table1}")
    # Names CQL reserves for itself are refused outright. Cassandra reports
    # this one as an unknown type too.
    with pytest.raises((SyntaxException, InvalidRequest), match='reserved|[Uu]nknown type'):
        cql.execute(f"SELECT (empty)int_col FROM {table1}")

# "(T)" is spelled exactly like a one-element tuple, so what is inside the
# parentheses is only read as a type once an operand turns out to follow it -
# and then it really has to be a type name. Cassandra gives a generic syntax
# error.
def test_cast_target_must_be_a_type_name(cql, table1):
    with pytest.raises(SyntaxException, match='Invalid type name in cast|expecting K_FROM'):
        cql.execute(f"SELECT (1, 2)int_col FROM {table1}")
    with pytest.raises(SyntaxException, match='Invalid type name in cast|expecting K_FROM'):
        cql.execute(f"SELECT (1)2 FROM {table1}")

# A type hint can be given to a named bind marker, even though ':' is also what
# separates the key of a map literal from its value. Cassandra parses this too,
# but gives the bind marker the type of the column and not that of the hint, so
# this test is scylla_only.
def test_cast_named_bind_marker(cql, table1, scylla_only):
    pk = unique_key_int()
    prepared = cql.prepare(f"INSERT INTO {table1} (pk, blob_col) VALUES ({pk}, (int):v)")
    cql.execute(prepared, {'v': 1234})
    assert list(cql.execute(f"SELECT blob_col FROM {table1} WHERE pk = {pk}")) == [(int(1234).to_bytes(4, 'big'),)]

# '[' after the ')' subscripts what precedes it, so an identifier-shaped target
# cannot be given a list literal to cast - it would be indistinguishable from
# subscripting a one-element tuple.  A target that opens with a type keyword is
# separable by lookahead and keeps its list literal (see the next test).
# Cassandra fails this with an internal server error, so this test is
# scylla_only.
def test_cast_operand_cannot_be_a_list_literal(cql, table1, scylla_only):
    with pytest.raises(SyntaxException):
        cql.execute(f"SELECT (blob)[1, 2] FROM {table1}")

def test_cast_of_a_list_literal(cql, table1):
    pk = unique_key_int()
    cql.execute(f"INSERT INTO {table1} (pk) VALUES ({pk})")
    assert list(cql.execute(f"SELECT (frozen<list<int>>)[1, 2] FROM {table1} WHERE pk = {pk}")) == [([1, 2],)]

# GROUP, PER and BYPASS are not reserved words, so they can name a column, and
# the parser has to tell "(int) group" from the start of a GROUP BY clause.
# test_clause_after_tuple_literal in test_type_tuple.py checks the clauses.
def test_cast_of_column_named_like_a_clause(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'p int PRIMARY KEY, group int, per int, bypass int') as table:
        cql.execute(f'INSERT INTO {table} (p, group, per, bypass) VALUES (1, 2, 3, 4)')
        assert list(cql.execute(f'SELECT (int) group, (int) per, (int) bypass FROM {table}')) == [(2, 3, 4)]
