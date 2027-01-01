# Copyright 2023-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

###############################################################################
# Tests for data casts, e.g `SELECT CAST (... AS int) FROM tbl`
#
# Note that this is a different feature from the query casts `(int)123`
# which are tested separately in test_cast.py. Whereas the query casts
# can only reinterpret data losslessly (e.g., cast an integer to a wider
# integer), the data casts tested here can actually convert data from one
# type to another in sometimes surprising ways. For example, a very large
# arbitrary-precision number (varint) can be cast into an integer and result
# in a wraparound, or be cast into a float and result an infinity. In
# this test file we'll check some of these surprising conversions, and
# verify that they are the same in Scylla and Cassandra and don't regress.
#
# See also cql_cast_test.py in dtest.
###############################################################################

import pytest
import math
import re
from datetime import datetime
from decimal import Decimal
from .util import new_test_table, unique_key_int, is_scylla
from cassandra.protocol import InvalidRequest
from cassandra.util import Date
from ctypes import c_float
from fractions import Fraction

@pytest.fixture(scope="module")
def table1(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, cVarint varint") as table:
        yield table

@pytest.fixture(scope="module")
def table2(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, c counter") as table:
        yield table

@pytest.fixture(scope="module")
def table3(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, i int, a ascii, bi bigint, b blob, bool boolean, d date, dec decimal, db double, dur duration, f float, addr inet, si smallint, t text, tim time, ts timestamp, tu timeuuid, ti tinyint, u uuid, vc varchar, vi varint") as table:
        yield table

# Utility function for emulating a wrapping cast of a big positive number
# into a smaller signed integer of given number of bits. For example,
# casting 511 to 8 bits results in -1.
def signed(number, bits):
    p = 2**bits
    ret = number % p
    if ret > p/2:
        return ret - p
    else:
        return ret

# Test casting a very large varint number to various other types, resulting
# in various non-trivial conversions including truncation or wrap-around of
# numbers.
def test_cast_from_large_varint(cql, table1):
    p = unique_key_int()
    p_negative = unique_key_int()
    v = 32767456456456456456545678943512357658768763546575675
    cql.execute(f'INSERT INTO {table1} (p, cVarint) VALUES ({p}, {v})')
    cql.execute(f'INSERT INTO {table1} (p, cVarint) VALUES ({p_negative}, {-v})')
    # We can read back the original number without a cast, or with a cast
    # to the same type. The "decimal" type can also hold a varint and return
    # the same number.
    assert [(v,)] == list(cql.execute(f"SELECT cVarint FROM {table1} WHERE p={p}"))
    assert [(v,)] == list(cql.execute(f"SELECT CAST(cVarint AS varint) FROM {table1} WHERE p={p}"))
    assert [(v,)] == list(cql.execute(f"SELECT CAST(cVarint AS decimal) FROM {table1} WHERE p={p}"))
    # Casting into smaller integer types results in wraparound
    assert [(signed(v,8),)] == list(cql.execute(f"SELECT CAST(cVarint AS tinyint) FROM {table1} WHERE p={p}"))
    assert [(signed(v,16),)] == list(cql.execute(f"SELECT CAST(cVarint AS smallint) FROM {table1} WHERE p={p}"))
    assert [(signed(v,32),)] == list(cql.execute(f"SELECT CAST(cVarint AS int) FROM {table1} WHERE p={p}"))
    assert [(signed(v,64),)] == list(cql.execute(f"SELECT CAST(cVarint AS bigint) FROM {table1} WHERE p={p}"))
    # Casting to a 32-bit floating point, which only supports numbers up
    # to 1e38, results in infinity
    assert [(math.inf,)] == list(cql.execute(f"SELECT CAST(cVarint AS float) FROM {table1} WHERE p={p}"))
    assert [(-math.inf,)] == list(cql.execute(f"SELECT CAST(cVarint AS float) FROM {table1} WHERE p={p_negative}"))
    # Casting to a 64-bit floating point, which supports the range of our
    # given number (though not its full precision!) is allowed, and some
    # precision is lost. Confusingly, Python's 64-bit floating point is
    # called "float", and we can use Python's float() function to convert
    # the large number into a 64-bit double to compare the expected result.
    assert [(float(v),)] == list(cql.execute(f"SELECT CAST(cVarint AS double) FROM {table1} WHERE p={p}"))
    # Casting the number to string types results in printing the string in
    # decimal, as expected - same as Python's str() function:
    assert [(str(v),)] == list(cql.execute(f"SELECT CAST(cVarint AS ascii) FROM {table1} WHERE p={p}"))
    assert [(str(v),)] == list(cql.execute(f"SELECT CAST(cVarint AS text) FROM {table1} WHERE p={p}"))
    # "varchar" is supposed to be an alias to "text" and worked just as well,
    # but surprisingly casting to varchar doesn't work on Cassandra, so let's
    # test it in a separate test below, test_cast_from_large_varint_to_varchar
    # Casting a number to all other types is NOT allowed:
    for t in ['blob', 'boolean', 'counter', 'date', 'duration', 'inet',
              'timestamp', 'timeuuid', 'uuid']:
        with pytest.raises(InvalidRequest, match='cast'):
            cql.execute(f"SELECT CAST(cVarint AS {t}) FROM {table1} WHERE p={p}")

# In test_cast_from_large_varint we checked that a varint can be cast
# to the "text" type. Since "varchar" is just an alias for "text", casting
# to varchar should work too, but in Cassandra it doesn't so this test
# is marked a Cassandra bug.
def test_cast_from_large_varint_to_varchar(cql, table1, cassandra_bug):
    p = unique_key_int()
    v = 32767456456456456456545678943512357658768763546575675
    cql.execute(f'INSERT INTO {table1} (p, cVarint) VALUES ({p}, {v})')
    assert [(str(v),)] == list(cql.execute(f"SELECT CAST(cVarint AS varchar) FROM {table1} WHERE p={p}"))

# In test_cast_column_names we are checking that columns are named in Cassandra style
def test_cast_column_names(cql, table1):
    p = unique_key_int()
    v = 123
    for t in ['int', 'double', 'text', 'tinyint', 'smallint']:
        cql.execute(f'INSERT INTO {table1} (p, cVarint) VALUES ({p}, {v})')
        assert cql.execute(f"SELECT CAST(cVarint as {t}) FROM {table1} WHERE p={p}").one()._fields[0] == f"cast_cvarint_as_{t}"

#In test_ignore_cast_to_the_same_type we are checking that query with casting of column to the same type is optimized
def test_ignore_cast_to_the_same_type(cql, table1):
    p = unique_key_int()
    v = 456
    cql.execute(f'INSERT INTO {table1} (p, cVarint) VALUES ({p}, {v})')
    assert cql.execute(f"SELECT CAST(p as int) FROM {table1} WHERE p={p}").one()._fields[0] == "p"

# Test casting a counter to various other types. Reproduces #14501.
def test_cast_from_counter(cql, table2):
    p = unique_key_int()
    # Set the counter to 1000 in two increments, to make it less trivial to
    # read correctly.
    cql.execute(f'UPDATE {table2} SET c = c + 230 WHERE p = {p}')
    cql.execute(f'UPDATE {table2} SET c = c + 770 WHERE p = {p}')
    # We can read back the original number without a cast, or with a silly
    # cast to the same type "counter".
    assert [(1000,)] == list(cql.execute(f"SELECT c FROM {table2} WHERE p={p}"))
    assert [(1000,)] == list(cql.execute(f"SELECT CAST(c AS counter) FROM {table2} WHERE p={p}"))
    # Casting into smaller integer types results in wraparound
    assert [(signed(1000,8),)] == list(cql.execute(f"SELECT CAST(c AS tinyint) FROM {table2} WHERE p={p}"))
    assert [(1000,)] == list(cql.execute(f"SELECT CAST(c AS smallint) FROM {table2} WHERE p={p}"))
    assert [(1000,)] == list(cql.execute(f"SELECT CAST(c AS int) FROM {table2} WHERE p={p}"))
    assert [(1000,)] == list(cql.execute(f"SELECT CAST(c AS bigint) FROM {table2} WHERE p={p}"))
    assert [(1000.0,)] == list(cql.execute(f"SELECT CAST(c AS float) FROM {table2} WHERE p={p}"))
    assert [(1000.0,)] == list(cql.execute(f"SELECT CAST(c AS double) FROM {table2} WHERE p={p}"))
    # Casting the counter to string types results in printing the number in
    # decimal, as expected
    assert [("1000",)] == list(cql.execute(f"SELECT CAST(c AS ascii) FROM {table2} WHERE p={p}"))
    assert [("1000",)] == list(cql.execute(f"SELECT CAST(c AS text) FROM {table2} WHERE p={p}"))
    # "varchar" is supposed to be an alias to "text" and should work, but
    # surprisingly casting to varchar doesn't work on Cassandra, so we
    # test it in a separate test below, test_cast_from_counter_to_varchar.
    # Casting a counter to all other types is NOT allowed:
    for t in ['blob', 'boolean', 'date', 'duration', 'inet',
              'timestamp', 'timeuuid', 'uuid']:
        with pytest.raises(InvalidRequest, match='cast'):
            cql.execute(f"SELECT CAST(c AS {t}) FROM {table2} WHERE p={p}")

# In test_cast_from_counter we checked that a counter can be cast to the
# "text" type. Since "varchar" is just an alias for "text", casting
# to varchar should work too, but in Cassandra it doesn't so this test
# is marked a Cassandra bug.
def test_cast_from_counter_to_varchar(cql, table2, cassandra_bug):
    p = unique_key_int()
    cql.execute(f'UPDATE {table2} SET c = c + 1000 WHERE p = {p}')
    assert [("1000",)] == list(cql.execute(f"SELECT CAST(c AS varchar) FROM {table2} WHERE p={p}"))

# Test casts from various types *to* counter type. This is a rather silly
# operation - casting to "counter" doesn't make a real counter. It could
# have been supported the same as casting to bigint, but Cassandra chose not
# to support it and neither do we.
# The only case that works is the do-nothing casting of a counter to counter,
# and that case is already checked in test_cast_from_counter().
def test_cast_to_counter(cql, table3):
    p = unique_key_int()
    for col in ['i', 'a', 'bi', 'b', 'bool', 'd', 'dec', 'db', 'dur', 'f', 'addr', 'si', 't', 'tim', 'ts', 'tu', 'ti', 'u', 'vc', 'vi']:
        with pytest.raises(InvalidRequest, match='cannot be cast'):
            cql.execute(f"SELECT CAST({col} AS counter) FROM {table3} WHERE p={p}")

# Test casting 32-bit floating-point to text. The output string should have
# enough digits to faithfully reproduce the original floating-point value
# when read back. We don't check in this test whether maybe it outputs too
# many digits that don't make any difference when read back.
# Reproduces issue #15127.
def test_cast_float_to_text(cql, table3):
    p = unique_key_int()
    # The numbers below (based on pi) have excessive precision, they are
    # truncated to Python's 64-bit precision, and later further truncated
    # to 32-bit floats when assigned to a Scylla "float" column.
    numbers = [ 3.141592653589793238462643383279502884197,
               -3.141592653589793238462643383279502884197,
               -31415926535897932384.62643383279502884197,
               0.00003141592653589793238462643383279502884197]
    for n in numbers:
        cql.execute(f'INSERT INTO {table3} (p, f) VALUES ({p}, {n})')
        # Sanity check: If we read "f" back, we get n truncated to 32-bit
        # precision. We use c_float to truncate n to 32-bit precision.
        expected_f = c_float(n)
        read_f = c_float(list(cql.execute(f"SELECT f FROM {table3} WHERE p={p}"))[0][0])
        assert expected_f.value == read_f.value  # that's how to compare c_float objects
        # Finally test CAST(f AS text): test that the resulting textual
        # representation has enough digits to restore f without loss of
        # precision. If we ask Scylla to cast f to text, and then convert
        # this text back to c_float, the result should be equal again to
        # expected_f. If the cast printed too few digits, it would not be
        # equal.
        ftext = list(cql.execute(f"SELECT CAST(f AS text) FROM {table3} WHERE p={p}"))[0][0]
        read_f = c_float(float(ftext))
        assert expected_f.value == read_f.value

# Same test as test_cast_float_to_text() above, just for 64-bit floats.
# Reproduces issue #15127.
def test_cast_double_to_text(cql, table3):
    p = unique_key_int()
    numbers = [ 3.141592653589793238462643383279502884197,
               -3.141592653589793238462643383279502884197,
               -31415926535897932384.62643383279502884197,
               0.00003141592653589793238462643383279502884197]
    for n in numbers:
        cql.execute(f'INSERT INTO {table3} (p, db) VALUES ({p}, {n})')
        # If we read "db" back, we get n truncated to 64-bit precision.
        assert n == list(cql.execute(f"SELECT db FROM {table3} WHERE p={p}"))[0][0]
        # If we ask Scylla to cast db to text, and then convert this text back
        # to 64-bit float, the result should be equal again to n. If the cast
        # printed too few digits, it would not be equal.
        ftext = list(cql.execute(f"SELECT CAST(db AS text) FROM {table3} WHERE p={p}"))[0][0]
        assert n == float(ftext)

# Test casting a float or a double to the integer types tinyint, smallint,
# int and bigint, including values that don't fit in the target type,
# infinities and NaN. There is no inherent reason why such a cast must give
# the results checked here - some SQL databases fail such a cast instead -
# but this is what Cassandra does: it converts as Java does (JLS 5.1.3), by
# truncating the value toward zero to an int (to a long, for bigint), where
# NaN becomes 0 and values beyond that range saturate to its minimum or
# maximum; tinyint and smallint then keep the low bits of that int.
# Scylla always gave the same results as Cassandra when the value, truncated,
# fits in an int (in a bigint, for bigint), or is negative. For NaN and for
# larger positive values, Scylla used to give the minimum int or bigint
# instead (so 0 instead of -1 for tinyint), because converting a value that
# doesn't fit in the target type is undefined behavior in C++.
# Reproduces SCYLLADB-4919.
@pytest.mark.parametrize('column', ['f', 'db'])
def test_cast_float_to_integer_types(cql, table3, column):
    int_max = 2**31 - 1
    int_min = -2**31
    bigint_max = 2**63 - 1
    bigint_min = -2**63
    # Each case is a value and the results of casting it to tinyint,
    # smallint, int and bigint. These values are exact in both float and
    # double, except 76571.345, which is truncated to 76571 anyway.
    cases = [
        # Values in the range of an int: tinyint and smallint keep their low
        # bits.
        (-0.9, 0, 0, 0, 0),
        (300.5, 44, 300, 300, 300),
        (-564.0, -52, -564, -564, -564),
        (76571.345, 27, 11035, 76571, 76571),
        (-2147483648.0, 0, 0, int_min, int_min),
        # Values beyond the range of an int saturate to int_max or int_min
        # before tinyint and smallint keep their low bits, so tinyint and
        # smallint are -1 or 0.
        (2147483648.0, -1, -1, int_max, 2147483648),
        (1e10, -1, -1, int_max, 10000000000),
        (-1e10, 0, 0, int_min, -10000000000),
        # Values beyond the range of a bigint saturate too.
        (9223372036854775808.0, -1, -1, int_max, bigint_max),
        (-9223372036854775808.0, 0, 0, int_min, bigint_min),
        (1e30, -1, -1, int_max, bigint_max),
        ('Infinity', -1, -1, int_max, bigint_max),
        ('-Infinity', 0, 0, int_min, bigint_min),
        # NaN becomes 0.
        ('NaN', 0, 0, 0, 0),
    ]
    if column == 'db':
        # Values near the limits of int and bigint, that only a double can
        # hold.
        cases += [
            (2147483647.9, -1, -1, int_max, int_max),
            (-2147483648.9, 0, 0, int_min, int_min),
            (-2147483649.0, 0, 0, int_min, -2147483649),
            (9223372036854774784.0, -1, -1, int_max, 9223372036854774784),
            (1e300, -1, -1, int_max, bigint_max),
        ]
    p = unique_key_int()
    for value, tinyint, smallint, int_, bigint in cases:
        cql.execute(f'INSERT INTO {table3} (p, {column}) VALUES ({p}, {value})')
        # Check that each cast gives Cassandra's result.
        assert [(tinyint, smallint, int_, bigint)] == list(cql.execute(
            f'SELECT CAST({column} AS tinyint), CAST({column} AS smallint), CAST({column} AS int), CAST({column} AS bigint) FROM {table3} WHERE p={p}')), value

# Casting NaN or an infinity to varint gives Cassandra's result. Cassandra
# converts a float or double to varint through a long, so NaN becomes 0 and an
# infinity the long's maximum or minimum. Scylla used to fail with a server
# error instead. (Scylla converts a finite value exactly, where Cassandra
# saturates it to a long, so finite values are not checked here.)
@pytest.mark.parametrize('column', ['f', 'db'])
def test_cast_nan_and_infinity_to_varint(cql, table3, column):
    p = unique_key_int()
    for value, expected in [('NaN', 0), ('Infinity', 2**63 - 1), ('-Infinity', -2**63)]:
        cql.execute(f'INSERT INTO {table3} (p, {column}) VALUES ({p}, {value})')
        assert [(expected,)] == list(cql.execute(f'SELECT CAST({column} AS varint) FROM {table3} WHERE p={p}')), value

# NaN and infinities have no decimal value, so casting them to decimal fails.
# Scylla used to fail with a server error, from parsing the text "nan" as a
# decimal; Cassandra still does (a NumberFormatException).
@pytest.mark.parametrize('column', ['f', 'db'])
def test_cast_nan_and_infinity_to_decimal(cql, table3, column, cassandra_bug):
    p = unique_key_int()
    for value in ['NaN', 'Infinity', '-Infinity']:
        cql.execute(f'INSERT INTO {table3} (p, {column}) VALUES ({p}, {value})')
        with pytest.raises(InvalidRequest, match='cannot be cast to decimal'):
            cql.execute(f'SELECT CAST({column} AS decimal) FROM {table3} WHERE p={p}')

# The driver names UTF8Type "varchar", its alias; call it "text" like CQL does.
def column_types(rs):
    return ['text' if t.cql_parameterized_type() == 'varchar' else t.cql_parameterized_type() for t in rs.column_types]

# avg() of a cast column must be computed in, and return, the cast's type.
@pytest.mark.parametrize('col_type,cast_type', [('int', 'double'), ('bigint', 'double'), ('float', 'float'), ('double', 'double')])
def test_cast_in_avg(cql, test_keyspace, col_type, cast_type):
    with new_test_table(cql, test_keyspace, f'sensor_id text, time timestamp, co_ppm {col_type}, PRIMARY KEY (sensor_id, time)') as table:
        values = [('07:01:00', 17), ('07:01:01', 18), ('07:01:02', 19), ('07:01:03', 20), ('07:01:04', 30), ('07:01:05', 31), ('07:01:10', 20)]
        inserts = ''.join(f"INSERT INTO {table}(sensor_id, time, co_ppm) VALUES ('my_home', '2016-08-30 {t}', {v});\n" for t, v in values)
        cql.execute(f'BEGIN UNLOGGED BATCH\n{inserts}APPLY BATCH')
        rs = cql.execute(f'SELECT avg(CAST(co_ppm AS {cast_type})) FROM {table}')
        assert column_types(rs) == [cast_type]
        expected = 155 / 7
        if cast_type == 'float':
            # float32 division of 155 by 7, as Scylla does it
            expected = c_float(expected).value
        assert list(rs) == [(expected,)]

# avg() over integers cast to decimal gives scale 1 (1.5). Cassandra rounds
# to the operands' scale 0 (1.5 -> 2), so this is scylla_only.
def test_cast_integers_to_decimal_in_avg(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'a tinyint PRIMARY KEY, b smallint, c int, d bigint, h varint') as table:
        cql.execute(f'INSERT INTO {table} (a, b, c, d, h) VALUES (1, 2, 3, 4, 8)')
        cql.execute(f'INSERT INTO {table} (a, b, c, d, h) VALUES (2, 3, 4, 5, 9)')
        rs = cql.execute(f'SELECT CAST(avg(CAST(a AS decimal)) AS text), CAST(avg(CAST(b AS decimal)) AS text), '
                         f'CAST(avg(CAST(c AS decimal)) AS text), CAST(avg(CAST(d AS decimal)) AS text), '
                         f'CAST(avg(CAST(h AS decimal)) AS text) FROM {table}')
        assert column_types(rs) == ['text'] * 5
        assert list(rs) == [('1.5', '2.5', '3.5', '4.5', '8.5')]

# Casting a decimal to bigint drops the fraction and wraps around like varint.
def test_cast_decimal_to_bigint(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'key text PRIMARY KEY, value decimal') as table:
        cases = {
            'k1': ('9223372036854775807', 2**63 - 1),
            'k2': ('9223372036854775808', -2**63),
            'k3': ('18446744073709551615', -1),
            'k4': ('18446744073709551616', 0),
            'k5': ('18446744073709551617', 1),
            'k6': ('18446744073709551617.1', 1),
            'k7': ('18446744073709551617.9', 1),
            'k8': ('-1', -1),
            'k9': ('-9223372036854775808', -2**63),
            'k10': ('-9223372036854775809', 2**63 - 1),
        }
        for k, (v, _) in cases.items():
            cql.execute(f"INSERT INTO {table} (key, value) VALUES ('{k}', {v})")
        rs = cql.execute(f'SELECT key, CAST(value AS bigint) FROM {table}')
        assert column_types(rs) == ['text', 'bigint']
        assert sorted(rs) == sorted((k, r) for k, (_, r) in cases.items())

# Casting a decimal to float must honor its exponent (1e1, 100e-1).
def test_cast_decimal_to_float(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'key text PRIMARY KEY, value decimal') as table:
        cases = {'k1': ('10', 10.0), 'k2': ('1e1', 10.0), 'k3': ('100e-1', 10.0), 'k4': ('-1e1', -10.0)}
        for k, (v, _) in cases.items():
            cql.execute(f"INSERT INTO {table} (key, value) VALUES ('{k}', {v})")
        rs = cql.execute(f'SELECT key, CAST(value AS float) FROM {table}')
        assert column_types(rs) == ['text', 'float']
        assert sorted(rs) == sorted((k, r) for k, (_, r) in cases.items())

# Casting a varint to a narrower integer keeps its low bits (wraps around).
@pytest.mark.parametrize('cast_type,bits', [('bigint', 64), ('int', 32)])
def test_cast_varint_to_integer(cql, test_keyspace, cast_type, bits):
    m = 2**(bits - 1)
    cases = {
        'k1': (m - 1, m - 1),
        'k2': (m, -m),
        'k3': (2 * m - 1, -1),
        'k4': (2 * m, 0),
        'k5': (2 * m + 1, 1),
        'k6': (-1, -1),
        'k7': (-m, -m),
        'k8': (-m - 1, m - 1),
    }
    with new_test_table(cql, test_keyspace, 'key text PRIMARY KEY, value varint') as table:
        for k, (v, _) in cases.items():
            cql.execute(f"INSERT INTO {table} (key, value) VALUES ('{k}', {v})")
        rs = cql.execute(f'SELECT key, CAST(value AS {cast_type}) FROM {table}')
        assert column_types(rs) == ['text', cast_type]
        assert sorted(rs) == sorted((k, r) for k, (_, r) in cases.items())

@pytest.fixture(scope="module")
def numeric_table(cql, test_keyspace):
    # i is left null, to check that a null stays null after a cast.
    with new_test_table(cql, test_keyspace, 'a tinyint PRIMARY KEY, b smallint, c int, d bigint, e float, f double, g decimal, h varint, i int') as table:
        cql.execute(f'INSERT INTO {table} (a, b, c, d, e, f, g, h) VALUES (1, 2, 3, 4, 5.2, 6.3, 7.3, 8)')
        yield table

def select_casts(cql, table, cols, cast_type):
    return cql.execute('SELECT ' + ', '.join(f'CAST({c} AS {cast_type})' for c in cols) + f' FROM {table}')

# Casting any numeric type to an integer type truncates toward zero.
@pytest.mark.parametrize('cast_type', ['tinyint', 'smallint', 'int', 'bigint'])
def test_cast_numeric_to_integer(cql, numeric_table, cast_type):
    rs = select_casts(cql, numeric_table, 'abcdefghi', cast_type)
    assert column_types(rs) == [cast_type] * 9
    assert list(rs) == [(1, 2, 3, 4, 5, 6, 7, 8, None)]

# rel=1e-6 absorbs float32 rounding of the non-integer values.
@pytest.mark.parametrize('cast_type', ['float', 'double', 'decimal'])
def test_cast_numeric_to_floating(cql, numeric_table, cast_type):
    rs = select_casts(cql, numeric_table, 'abcdefghi', cast_type)
    assert column_types(rs) == [cast_type] * 9
    row = rs.one()
    assert row[8] is None
    for val, expected in zip(row[:8], [1, 2, 3, 4, 5.2, 6.3, 7.3, 8]):
        assert float(val) == pytest.approx(expected, rel=1e-6)

# Numbers cast to strings print as CQL literals; a null stays null.
@pytest.mark.parametrize('cast_type', ['ascii', 'text'])
def test_cast_numeric_to_string(cql, numeric_table, cast_type):
    rs = select_casts(cql, numeric_table, 'abcdefghi', cast_type)
    assert column_types(rs) == [cast_type] * 9
    assert list(rs) == [('1', '2', '3', '4', '5.2', '6.3', '7.3', '8', None)]

# Casting an integer to decimal gives scale 1 (e.g., 1.0), not scale 0.
# Cassandra gives scale 0, so this is scylla_only.
def test_cast_integers_to_decimal(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'a tinyint PRIMARY KEY, b smallint, c int, d bigint, h varint') as table:
        cql.execute(f'INSERT INTO {table} (a, b, c, d, h) VALUES (1, 2, 3, 4, 8)')
        rs = select_casts(cql, table, 'abcdh', 'decimal')
        assert column_types(rs) == ['decimal'] * 5
        assert [d.as_tuple() for d in rs.one()] == [Decimal(f'{x}.0').as_tuple() for x in [1, 2, 3, 4, 8]]

# Casts of a reversed (DESC) clustering column must use the underlying type.
# Cassandra 5.0 finds no cast_as_* overload for the reversed type.
def test_cast_reversed_clustering_column(cql, test_keyspace, cassandra_bug):
    with new_test_table(cql, test_keyspace, 'a int, b smallint, c double, PRIMARY KEY (a, b)', 'WITH CLUSTERING ORDER BY (b DESC)') as table:
        cql.execute(f'INSERT INTO {table} (a, b, c) VALUES (1, 2, 6.3)')
        for cast_type, expected in [('tinyint', (1, 2, 6)), ('smallint', (1, 2, 6)), ('double', (1.0, 2.0, 6.3)),
                                    ('text', ('1', '2', '6.3')), ('ascii', ('1', '2', '6.3'))]:
            rs = select_casts(cql, table, 'abc', cast_type)
            assert column_types(rs) == [cast_type] * 3
            assert list(rs) == [expected]

# String types can't be cast to numbers; Scylla's error names both types,
# Cassandra 5 finds no matching cast_as_int overload.
@pytest.mark.parametrize('col_type,type_name', [('text', 'UTF8Type'), ('ascii', 'AsciiType')])
def test_cast_string_to_int_unsupported(cql, test_keyspace, col_type, type_name):
    with new_test_table(cql, test_keyspace, f'sensor_id text, time timestamp, co_ppm {col_type}, PRIMARY KEY (sensor_id, time)') as table:
        match = re.escape(f'{type_name} cannot be cast to org.apache.cassandra.db.marshal.Int32Type') if is_scylla(cql) else 'none of its type signatures match'
        with pytest.raises(InvalidRequest, match=match):
            cql.execute(f'SELECT CAST(co_ppm AS int) FROM {table}')

@pytest.fixture(scope="module")
def time_table(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'a timeuuid PRIMARY KEY, b timestamp, c date, d time') as table:
        cql.execute(f"INSERT INTO {table} (a, b, c, d) VALUES (d2177dd0-eaa2-11de-a572-001b779c76e3, '2015-05-21 11:03:02+00', '2015-05-21', '11:03:02')")
        yield table

# timeuuid, timestamp and date convert through the time point they share.
def test_cast_between_time_types(cql, time_table):
    rs = cql.execute(f'SELECT CAST(a AS timestamp), CAST(a AS date), CAST(b AS date), CAST(c AS timestamp) FROM {time_table}')
    assert column_types(rs) == ['timestamp', 'date', 'date', 'timestamp']
    assert list(rs) == [(datetime(2009, 12, 17, 0, 26, 29, 805000), Date('2009-12-17'), Date('2015-05-21'), datetime(2015, 5, 21))]

# Time types cast to strings use the ISO-8601 forms Cassandra prints.
@pytest.mark.parametrize('cast_type', ['text', 'ascii'])
def test_cast_time_types_to_string(cql, time_table, cast_type):
    rs = cql.execute(f'SELECT CAST(CAST(a AS timestamp) AS {cast_type}), CAST(CAST(a AS date) AS {cast_type}), '
                     f'CAST(CAST(b AS date) AS {cast_type}), CAST(CAST(c AS timestamp) AS {cast_type}) FROM {time_table}')
    assert column_types(rs) == [cast_type] * 4
    assert list(rs) == [('2009-12-17T00:26:29.805Z', '2009-12-17', '2015-05-21', '2015-05-21T00:00:00.000Z')]
    rs = cql.execute(f'SELECT CAST(a AS {cast_type}), CAST(b AS {cast_type}), CAST(c AS {cast_type}), CAST(d AS {cast_type}) FROM {time_table}')
    assert column_types(rs) == [cast_type] * 4
    assert list(rs) == [('d2177dd0-eaa2-11de-a572-001b779c76e3', '2015-05-21T11:03:02.000Z', '2015-05-21', '11:03:02.000000000')]

# Non-numeric types cast to strings give their CQL literal form.
@pytest.mark.parametrize('cast_type', ['text', 'ascii'])
def test_cast_ascii_inet_boolean_to_string(cql, test_keyspace, cast_type):
    with new_test_table(cql, test_keyspace, 'a ascii PRIMARY KEY, b inet, c boolean') as table:
        cql.execute(f"INSERT INTO {table} (a, b, c) VALUES ('test', '127.0.0.1', true)")
        rs = cql.execute(f'SELECT CAST(a AS {cast_type}), CAST(b AS {cast_type}), CAST(c AS {cast_type}) FROM {table}')
        assert column_types(rs) == [cast_type] * 3
        assert list(rs) == [('test', '127.0.0.1', 'true')]

# A cast to the column's own type is dropped (see test_ignore_cast_to_the_same_type);
# check that every type is still accepted.
def test_identity_casts(cql, table3):
    p = unique_key_int()
    values = {'a': ("'val'", 'ascii'), 'bi': ('0', 'bigint'), 'b': ('0x0000000000000003', 'blob'), 'bool': ('true', 'boolean'),
              'db': ('0.0', 'double'), 'f': ('0.0', 'float'), 'i': ('0', 'int'), 'si': ('0', 'smallint'), 't': ("'val'", 'text'),
              'ts': ("'2011-02-03 04:05+0000'", 'timestamp'), 'ti': ('0', 'tinyint'), 'u': ('123e4567-e89b-12d3-a456-426655440000', 'uuid'),
              'tu': ('123e4567-e89b-12d3-a456-426655440000', 'timeuuid'), 'd': ("'2011-02-03'", 'date'), 'tim': ("'08:12:54.123456789'", 'time'),
              'addr': ("'192.168.1.1'", 'inet'), 'vi': ('0', 'varint'), 'dec': ('0.0', 'decimal'), 'dur': ('5h23m10s', 'duration')}
    for col, (value, col_type) in values.items():
        cql.execute(f'INSERT INTO {table3} (p, {col}) VALUES ({p}, {value})')
        rs = cql.execute(f'SELECT CAST({col} AS {col_type}) FROM {table3} WHERE p = {p}')
        assert column_types(rs) == [col_type], col
        assert list(rs) == list(cql.execute(f'SELECT {col} FROM {table3} WHERE p = {p}')), col

# TODO: test casts from more types.

# A decimal is stored as an unscaled integer and a 32-bit power of ten, so a few
# bytes can hold a number with billions of digits. Casting it to a type that
# can't hold such a number should not calculate all these digits.
# Reproduces SCYLLADB-7434.
@pytest.mark.parametrize("exponent", [2**31 - 1, 10**9, 400, -400, -10**9, 1 - 2**31])
@pytest.mark.parametrize("unscaled", [7, -7, 0])
def test_cast_from_decimal_with_extreme_scale(cql, table3, unscaled, exponent):
    p = unique_key_int()
    cql.execute(f"INSERT INTO {table3} (p, dec) VALUES ({p}, {unscaled}e{exponent})")
    # The integer types keep the low bits, which are all zero in a big power of ten,
    # and a number below 1 truncates to 0.
    types = ["tinyint", "smallint", "int", "bigint"]
    # A cast of a huge number to varint still calculates all its digits.
    if exponent < 0 or unscaled == 0:
        types.append("varint")
    for t in types:
        assert [(0,)] == list(cql.execute(f"SELECT CAST(dec AS {t}) FROM {table3} WHERE p={p}"))
    expected = math.copysign(math.inf, unscaled) if exponent > 0 and unscaled != 0 else 0.0
    for t in ["float", "double"]:
        assert [(expected,)] == list(cql.execute(f"SELECT CAST(dec AS {t}) FROM {table3} WHERE p={p}"))

# Check decimals around the limits of the types they are cast to, where the
# digits do matter.
@pytest.mark.parametrize("unscaled", [1, -1, 3, 99999999999999999999999, -12345678901234567890123])
@pytest.mark.parametrize("exponent", [65, 64, 63, 62, 19, 1, 0, -1, -22, -23, -24, -300])
def test_cast_from_decimal_near_limits(cql, table3, unscaled, exponent):
    p = unique_key_int()
    cql.execute(f"INSERT INTO {table3} (p, dec) VALUES ({p}, {unscaled}e{exponent})")
    v = int(Fraction(unscaled) * Fraction(10) ** exponent)
    assert [(v,)] == list(cql.execute(f"SELECT CAST(dec AS varint) FROM {table3} WHERE p={p}"))
    for t, bits in [("tinyint", 8), ("smallint", 16), ("int", 32), ("bigint", 64)]:
        half = 2**(bits - 1)
        assert [((v + half) % (2 * half) - half,)] == list(cql.execute(f"SELECT CAST(dec AS {t}) FROM {table3} WHERE p={p}"))

@pytest.mark.parametrize("number", ["1.7976931348623157e308", "-1.7976931348623157e308", "1.8e308", "4.9e-324", "-4.9e-324", "1e-324", "3.4e38", "3.5e38", "1.5e-45", "1e-46"])
def test_cast_from_decimal_near_float_limits(cql, table3, number):
    p = unique_key_int()
    cql.execute(f"INSERT INTO {table3} (p, dec) VALUES ({p}, {number})")
    assert [(float(number),)] == list(cql.execute(f"SELECT CAST(dec AS double) FROM {table3} WHERE p={p}"))
    assert [(c_float(float(number)).value,)] == list(cql.execute(f"SELECT CAST(dec AS float) FROM {table3} WHERE p={p}"))
