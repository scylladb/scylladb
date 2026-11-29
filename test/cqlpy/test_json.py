# -*- coding: utf-8 -*-
# Copyright 2020-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

#############################################################################
# Various tests for JSON support in Scylla. Note that Cassandra also had
# extensive tests for JSON, which we ported in
# cassandra_tests/validation/entities/json_test.py. The tests here are either
# additional ones, or focusing on more esoteric issues or small tests aiming
# to reproduce bugs discovered by bigger Cassandra tests.
#############################################################################

from .util import unique_name, unique_key_int, new_test_table, is_scylla, new_type

from cassandra.protocol import FunctionFailure, InvalidRequest
from cassandra.util import Date, Duration, Time

import pytest
import json
import struct
from decimal import Decimal
from datetime import datetime
from uuid import UUID

@pytest.fixture(scope="module")
def type1(cql, test_keyspace):
    type_name = test_keyspace + "." + unique_name()
    cql.execute("CREATE TYPE " + type_name + " (t text, b boolean)")
    yield type_name
    cql.execute("DROP TYPE " + type_name)

@pytest.fixture(scope="module")
def table1(cql, test_keyspace, type1):
    table = test_keyspace + "." + unique_name()
    cql.execute(f"""CREATE TABLE {table} (p int PRIMARY KEY,
        v int,
        bigv bigint,
        a ascii,
        b boolean,
        vi varint,
        mai map<ascii, int>,
        tup frozen<tuple<text, int>>,
        l list<text>,
        d double,
        t time,
        dec decimal,
        tupmap map<frozen<tuple<text, int>>, int>,
        t1 frozen<{type1}>,
        \"CaseSensitive\" int,
        ts timestamp,
        timeuuidmap map<timeuuid, int>,
        uuidmap map<uuid, int>,
        bigintmap map<bigint, int>,
        decimalmap map<decimal, int>,
        doublemap map<double, int>,
        floatmap map<float, int>,
        intmap map<int, int>,
        tinyintmap map<tinyint, int>,
        smallintmap map<smallint, int>,
        varintmap map<varint, int>,
        blobmap map<blob, int>,
        booleanmap map<boolean, int>,
        datemap map<date, int>,
        inetmap map<inet, int>,
        timemap map<time, int>,
        timestampmap map<timestamp, int>)
        """)
    yield table
    cql.execute("DROP TABLE " + table)

# The EquivalentJson class wraps a JSON string, and compare equal to other
# strings if both are valid JSON strings which decode to the same object.
# EquivalentJson("....") can be used in equality assertions below, to check
# whether functionally-equivalent JSON is returned instead of checking for
# identical strings.
class EquivalentJson:
    def __init__(self, s):
        self.obj = json.loads(s)
    def __eq__(self, other):
        if isinstance(other, EquivalentJson):
            return self.obj == other.obj
        elif isinstance(other, str):
            return self.obj == json.loads(other)
        return NotImplemented
    # Implementing __repr__ is useful because when a comparison fails, pytest
    # helpfully prints what it tried to compare, and uses __repr__ for that.
    def __repr__(self):
        return f'EquivalentJson("{self.obj}")'

# Test that failed fromJson() parsing an invalid JSON results in the expected
# error - FunctionFailure - and not some weird internal error.
# Reproduces issue #7911.
def test_failed_json_parsing_unprepared(cql, table1):
    p = unique_key_int()
    with pytest.raises(FunctionFailure):
        cql.execute(f"INSERT INTO {table1} (p, v) VALUES ({p}, fromJson('dog'))")
def test_failed_json_parsing_prepared(cql, table1):
    p = unique_key_int()
    stmt = cql.prepare(f"INSERT INTO {table1} (p, v) VALUES (?, fromJson(?))")
    with pytest.raises(FunctionFailure):
        cql.execute(stmt, [p, 'dog'])

# Similarly, if the JSON parsing did not fail, but yielded a type which is
# incompatible with the type we want it to yield, we should get a clean
# FunctionFailure, not some internal server error.
# We have here examples of returning a string where a number was expected,
# and returning a unicode string where ASCII was expected, and returning
# a number of the wrong type
# Reproduces issue #7911.
def test_fromjson_wrong_type_unprepared(cql, table1):
    p = unique_key_int()
    with pytest.raises(FunctionFailure):
        cql.execute(f"INSERT INTO {table1} (p, v) VALUES ({p}, fromJson('\"dog\"'))")
    with pytest.raises(FunctionFailure):
        cql.execute(f"INSERT INTO {table1} (p, a) VALUES ({p}, fromJson('3'))")
def test_fromjson_wrong_type_prepared(cql, table1):
    p = unique_key_int()
    stmt = cql.prepare(f"INSERT INTO {table1} (p, v) VALUES (?, fromJson(?))")
    with pytest.raises(FunctionFailure):
        cql.execute(stmt, [p, '"dog"'])
    stmt = cql.prepare(f"INSERT INTO {table1} (p, a) VALUES (?, fromJson(?))")
    with pytest.raises(FunctionFailure):
        cql.execute(stmt, [p, '3'])
def test_fromjson_bad_ascii_unprepared(cql, table1):
    p = unique_key_int()
    with pytest.raises(FunctionFailure):
        cql.execute(f"INSERT INTO {table1} (p, a) VALUES ({p}, fromJson('\"שלום\"'))")
def test_fromjson_bad_ascii_prepared(cql, table1):
    p = unique_key_int()
    stmt = cql.prepare(f"INSERT INTO {table1} (p, a) VALUES (?, fromJson(?))")
    with pytest.raises(FunctionFailure):
        cql.execute(stmt, [p, '"שלום"'])
def test_fromjson_nonint_unprepared(cql, table1):
    p = unique_key_int()
    with pytest.raises(FunctionFailure):
        cql.execute(f"INSERT INTO {table1} (p, v) VALUES ({p}, fromJson('1.2'))")
def test_fromjson_nonint_prepared(cql, table1):
    p = unique_key_int()
    stmt = cql.prepare(f"INSERT INTO {table1} (p, v) VALUES (?, fromJson(?))")
    with pytest.raises(FunctionFailure):
        cql.execute(stmt, [p, '1.2'])

# In test_fromjson_nonint_*() above we noted that the floating point number 1.2
# cannot be assigned into an integer column v. In contrast, the numbers 1e6
# or 1.23456789E+9, despite appearing to C programmers like a floating-point
# constant, are perfectly valid integers - whole numbers and fitting the range
# of int and bigint respectively - so they should be assignable into an int or
# bigint. This test checks that.
# Reproduces issue #10100.
# This test is marked with "cassandra_bug" because it fails in Cassandra as
# well and we consider this failure a bug.
def test_fromjson_int_scientific_notation_unprepared(cql, table1, cassandra_bug):
    p = unique_key_int()
    cql.execute(f"INSERT INTO {table1} (p, bigv) VALUES ({p}, fromJson('1.23456789E+9'))")
    assert list(cql.execute(f"SELECT p, bigv from {table1} where p = {p}")) == [(p, 1234567890)]
    cql.execute(f"INSERT INTO {table1} (p, v) VALUES ({p}, fromJson('1e6'))")
    assert list(cql.execute(f"SELECT p, v from {table1} where p = {p}")) == [(p, 1000000)]
def test_fromjson_int_scientific_notation_prepared(cql, table1, cassandra_bug):
    p = unique_key_int()
    stmt = cql.prepare(f"INSERT INTO {table1} (p, bigv) VALUES (?, fromJson(?))")
    cql.execute(stmt, [p, '1.23456789E+9'])
    assert list(cql.execute(f"SELECT p, bigv from {table1} where p = {p}")) == [(p, 1234567890)]
    stmt = cql.prepare(f"INSERT INTO {table1} (p, v) VALUES (?, fromJson(?))")
    cql.execute(stmt, [p, '1e6'])
    assert list(cql.execute(f"SELECT p, v from {table1} where p = {p}")) == [(p, 1000000)]

# The JSON standard does not define or limit the range or precision of
# numbers. However, if a number is assigned to a Scylla number type, the
# assignment can overflow and should result in an error - not be silently
# wrapped around.
# Reproduces issue #7914
def test_fromjson_int_overflow_unprepared(cql, table1):
    p = unique_key_int()
    # The highest legal int is 2147483647 (2^31-1).2147483648 is not a legal
    # int, so trying to insert it should result in an error - not silent
    # wraparound to -2147483648 as happened in Scylla.
    with pytest.raises(FunctionFailure):
        cql.execute(f"INSERT INTO {table1} (p, v) VALUES ({p}, fromJson('2147483648'))")
def test_fromjson_bigint_overflow_unprepared(cql, table1):
    p = unique_key_int()
    with pytest.raises(FunctionFailure):
        cql.execute(f"INSERT INTO {table1} (p, bigv) VALUES ({p}, fromJson('9223372036854775808'))")
def test_fromjson_int_overflow_prepared(cql, table1):
    p = unique_key_int()
    stmt = cql.prepare(f"INSERT INTO {table1} (p, v) VALUES (?, fromJson(?))")
    with pytest.raises(FunctionFailure):
        cql.execute(stmt, [p, '2147483648'])
def test_fromjson_bigint_overflow_prepared(cql, table1):
    p = unique_key_int()
    stmt = cql.prepare(f"INSERT INTO {table1} (p, bigv) VALUES (?, fromJson(?))")
    with pytest.raises(FunctionFailure):
        cql.execute(stmt, [p, '9223372036854775808'])

# On the other hand, let's check a case of the biggest bigint (64-bit
# integer) which should *not* overflow. Let's check that we handle it
# correctly.
def test_fromjson_bigint_nonoverflow(cql, table1):
    p = unique_key_int()
    stmt = cql.prepare(f"INSERT INTO {table1} (p, bigv) VALUES (?, fromJson(?))")
    cql.execute(stmt, [p, '9223372036854775807'])
    assert list(cql.execute(f"SELECT bigv from {table1} where p = {p}")) == [(9223372036854775807,)]

# Test the same non-overflowing integer with scientific notation. This is the
# same test as test_fromjson_int_scientific_notation_prepared above (so
# reproduces #10100), just with a number higher than 2^53. This presents
# difficult problem for a parser like the RapidJSON one we use, that decides
# to read scientific notation numbers through a "double" variable: a double
# only had 53 significant bits of mantissa, so may not preserve numbers higher
# than 2^53 accurately.
# Note that the JSON standard (RFC 8259) explains that because implementations
# may use double-precision representation (as the Scylla-used RapidJSON does),
# "numbers that are integers and are in the range [-(2**53)+1, (2**53)-1] are
# interoperable in the sense that implementations will agree exactly on their
# numeric values.". Because the number in this test is higher, the JSON
# standard suggests it may be fine to botch it up, so it might be acceptable
# to fail this test.
# Reproduces #10100 and #10137.
@pytest.mark.xfail(reason="issue #10137")
def test_fromjson_bigint_nonoverflow_scientific(cql, table1, cassandra_bug):
    p = unique_key_int()
    stmt = cql.prepare(f"INSERT INTO {table1} (p, bigv) VALUES (?, fromJson(?))")
    # 1152921504606846975 is 2^60-1, more than 2^53 but less than what a
    # bigint can store (2^63-1). We do not use 2^63-1 in this test because
    # an inaccuracy there in the up direction can lead us to overflowing
    # the signed integer and UBSAN errors - while we want to detect the
    # inaccuracy cleanly, here.
    cql.execute(stmt, [p, '115292150460684697.5e1'])
    assert list(cql.execute(f"SELECT bigv from {table1} where p = {p}")) == [(1152921504606846975,)]

# When writing to an integer column, Cassandra's fromJson() function allows
# not just JSON number constants, it also allows a string containing a number.
# Strings which do not hold a number fail with a FunctionFailure. In
# particular, the empty string "" is not a valid number, and should report an
# error, but both Scylla and Cassandra have bugs that allow it for some types
# and not for others. The following tests reproduce #7944. Where Cassandra
# has (what we consider to be) a bug, it is marked with "cassandra_bug"
# which causes it to xfail when testing against Cassandra.
def test_fromjson_int_empty_string_unprepared(cql, table1, cassandra_bug):
    p = unique_key_int()
    with pytest.raises(FunctionFailure):
        cql.execute(f"INSERT INTO {table1} (p, v) VALUES ({p}, fromJson('\"\"'))")
def test_fromjson_int_empty_string_prepared(cql, table1, cassandra_bug):
    p = unique_key_int()
    stmt = cql.prepare(f"INSERT INTO {table1} (p, v) VALUES (?, fromJson(?))")
    with pytest.raises(FunctionFailure):
        cql.execute(stmt, [p, '""'])
@pytest.mark.xfail(reason="issue #7944")
def test_fromjson_varint_empty_string_unprepared(cql, table1):
    p = unique_key_int()
    with pytest.raises(FunctionFailure):
        cql.execute(f"INSERT INTO {table1} (p, vi) VALUES ({p}, fromJson('\"\"'))")
@pytest.mark.xfail(reason="issue #7944")
def test_fromjson_varint_empty_string_prepared(cql, table1):
    p = unique_key_int()
    stmt = cql.prepare(f"INSERT INTO {table1} (p, vi) VALUES (?, fromJson(?))")
    with pytest.raises(FunctionFailure):
        cql.execute(stmt, [p, '""'])

# Most types allow an "empty" value - a zero-length value, which is not the
# same as null - and SELECT JSON returns it as an empty string. The test
# cassandra_tests/empty_values_test.py, translated from Cassandra, checks
# this for some of the types, and the following tests check more.
def check_select_json_empty_value(cql, test_keyspace, typ):
    with new_test_table(cql, test_keyspace, f'p int PRIMARY KEY, v {typ}') as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table} (p, v) VALUES ({p}, blobAs{typ}(0x))")
        assert list(cql.execute(f"SELECT JSON v FROM {table} WHERE p = {p}")) == [('{"v": ""}',)]

# Same for the toJson() function of an empty value.
def check_tojson_empty_value(cql, test_keyspace, typ):
    with new_test_table(cql, test_keyspace, f'p int PRIMARY KEY, v {typ}') as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table} (p, v) VALUES ({p}, blobAs{typ}(0x))")
        assert list(cql.execute(f"SELECT toJson(v) FROM {table} WHERE p = {p}")) == [('""',)]

EMPTY_VALUE_TYPES = ["int", "bigint", "varint", "float", "double", "decimal", "timestamp"]

# Reproduces SCYLLADB-5185 (SELECT JSON of an empty value failed, for some
# of these types with a server error).
@pytest.mark.parametrize("typ", EMPTY_VALUE_TYPES)
def test_select_json_empty_value(cql, test_keyspace, typ):
    check_select_json_empty_value(cql, test_keyspace, typ)

# toJson() of an empty value should also return an empty string, like
# SELECT JSON does. Cassandra did this up to version 4.1, but Cassandra 5.0
# returns null instead - while its SELECT JSON still returns an empty string.
# This change came, apparently by accident, with CASSANDRA-18566 - a
# performance refactor of how functions handle their arguments, which copied
# into toJson() the rule that a user-defined function gets an empty value of
# a non-string type as a null. We consider this a Cassandra bug.
# Reproduces SCYLLADB-5185.
@pytest.mark.parametrize("typ", EMPTY_VALUE_TYPES)
def test_tojson_empty_value(cql, test_keyspace, typ, cassandra_bug):
    check_tojson_empty_value(cql, test_keyspace, typ)

# Cassandra doesn't allow an empty value of these types at all.
# Reproduces SCYLLADB-5185 (SELECT JSON of an empty value failed with a
# server error).
@pytest.mark.parametrize("typ", ["smallint", "tinyint"])
def test_select_json_empty_value_scylla_only(cql, test_keyspace, scylla_only, typ):
    check_select_json_empty_value(cql, test_keyspace, typ)
    check_tojson_empty_value(cql, test_keyspace, typ)

# Like smallint and tinyint, the date and time types allow an empty value
# in Scylla but not in Cassandra (which added them in CASSANDRA-7523 without
# empty values), and existing data may contain them. SELECT JSON and toJson()
# of these empty values already worked before SCYLLADB-5185 was fixed, so
# this test isn't a reproducer - just coverage.
@pytest.mark.parametrize("typ", ["date", "time"])
def test_select_json_empty_value_date_time(cql, test_keyspace, scylla_only, typ):
    check_select_json_empty_value(cql, test_keyspace, typ)
    check_tojson_empty_value(cql, test_keyspace, typ)

# Cassandra fails here with a NullPointerException (CASSANDRA-21743).
# Reproduces SCYLLADB-5185 (for an empty boolean value, SELECT JSON produced
# the invalid JSON {"v": }).
def test_select_json_empty_boolean(cql, test_keyspace, cassandra_bug):
    check_select_json_empty_value(cql, test_keyspace, "boolean")
    check_tojson_empty_value(cql, test_keyspace, "boolean")

# Cassandra allows the strings "true" and "false", not just the JSON constants
# true and false, to be assigned to a boolean column.
# Reproduces issue #7915
def test_fromjson_boolean_string_unprepared(cql, table1):
    p = unique_key_int()
    cql.execute(f"INSERT INTO {table1} (p, b) VALUES ({p}, fromJson('\"true\"'))")
    assert list(cql.execute(f"SELECT p, b from {table1} where p = {p}")) == [(p, True)]
    cql.execute(f"INSERT INTO {table1} (p, b) VALUES ({p}, fromJson('\"false\"'))")
    assert list(cql.execute(f"SELECT p, b from {table1} where p = {p}")) == [(p, False)]
# Reproduces issue #7915
def test_fromjson_boolean_string_prepared(cql, table1):
    p = unique_key_int()
    stmt = cql.prepare(f"INSERT INTO {table1} (p, b) VALUES (?, fromJson(?))")
    cql.execute(stmt, [p, '"true"'])
    assert list(cql.execute(f"SELECT p, b from {table1} where p = {p}")) == [(p, True)]
    cql.execute(stmt, [p, '"false"'])
    assert list(cql.execute(f"SELECT p, b from {table1} where p = {p}")) == [(p, False)]
    cql.execute(stmt, [p, '"fALSe"'])
    assert list(cql.execute(f"SELECT p, b from {table1} where p = {p}")) == [(p, False)]

# Test that null argument is allowed for fromJson(), with unprepared statement
# Reproduces issue #7912.
def test_fromjson_null_unprepared(cql, table1):
    p = unique_key_int()
    cql.execute(f"INSERT INTO {table1} (p, v) VALUES ({p}, fromJson(null))")
    assert list(cql.execute(f"SELECT p, v from {table1} where p = {p}")) == [(p, None)]

# Test that null argument is allowed for fromJson(), with prepared statement
# Reproduces issue #7912.
def test_fromjson_null_prepared(cql, table1):
    p = unique_key_int()
    stmt = cql.prepare(f"INSERT INTO {table1} (p, v) VALUES (?, fromJson(?))")
    cql.execute(stmt, [p, None])
    assert list(cql.execute(f"SELECT p, v from {table1} where p = {p}")) == [(p, None)]

# Test that fromJson can parse a map<ascii,int>. Strangely Scylla had a bug
# setting a map<ascii,int> with fromJson(), while map<text,int> worked well.
# Reproduces #7949.
def test_fromjson_map_ascii_unprepared(cql, table1):
    p = unique_key_int()
    cql.execute("INSERT INTO " + table1 + " (p, mai) VALUES (" + str(p) + ", fromJson('{\"a\": 1, \"b\": 2}'))")
    assert list(cql.execute(f"SELECT p, mai from {table1} where p = {p}")) == [(p, {'a': 1, 'b': 2})]
def test_fromjson_map_ascii_prepared(cql, table1):
    p = unique_key_int()
    stmt = cql.prepare(f"INSERT INTO {table1} (p, mai) VALUES (?, fromJson(?))")
    cql.execute(stmt, [p, '{"a": 1, "b": 2}'])
    assert list(cql.execute(f"SELECT p, mai from {table1} where p = {p}")) == [(p, {'a': 1, 'b': 2})]

# After the above test for map<ascii,int> was fixed, it turned out (see
# issue #18477) that we have the same bug for fromJson() or INSERT JSON
# of map<timeuuid,int>. Let's test that type, and in more tests below -
# all other types as map keys (except "duration" which isn't allowed as
# a map key) - so we don't discover these bugs one by one...
# Test for fromJson() for map<timeuuid, int>:
# Reproduces #18477:
def test_fromjson_map_key_timeuuid(cql, table1):
    p = unique_key_int()
    cql.execute("INSERT INTO " + table1 + " (p, timeuuidmap) VALUES (" + str(p) + ", fromJson('{\"a4a70900-24e1-11df-8924-001ff3591711\": 3}'))")
    assert list(cql.execute(f"SELECT p, timeuuidmap from {table1} where p = {p}")) == [(p, {UUID('a4a70900-24e1-11df-8924-001ff3591711'): 3})]

def test_fromjson_map_key_uuid(cql, table1):
    p = unique_key_int()
    cql.execute("INSERT INTO " + table1 + " (p, uuidmap) VALUES (" + str(p) + ", fromJson('{\"a4a70900-24e1-11df-8924-001ff3591711\": 3}'))")
    assert list(cql.execute(f"SELECT p, uuidmap from {table1} where p = {p}")) == [(p, {UUID('a4a70900-24e1-11df-8924-001ff3591711'): 3})]

def test_fromjson_map_key_number(cql, table1):
    # For all number types, the JSON should contain as a map key a quoted
    # version of the number, e.g, "17" with the quotes. An unquoted version
    # is not supported (even though it looks like legal JSON), and generates
    # a FunctionFailure error:
    for t in ["bigint", "decimal", "double", "float", "int", "smallint", "tinyint", "varint"]:
        p = unique_key_int()
        with pytest.raises(FunctionFailure):
            cql.execute("INSERT INTO " + table1 + f" (p, {t}map) VALUES (" + str(p) + ", fromJson('{17: 3}'))")
        cql.execute("INSERT INTO " + table1 + f" (p, {t}map) VALUES (" + str(p) + ", fromJson('{\"17\": 3}'))")
        assert list(cql.execute(f"SELECT p, {t}map from {table1} where p = {p}")) == [(p, {17: 3})]

# Reproduces #18477:
def test_fromjson_map_key_blob(cql, table1):
    p = unique_key_int()
    # A blob is encoded in JSON as string containing 0x and then hex, e.g.,
    # "0x12ab3e".
    cql.execute("INSERT INTO " + table1 + f" (p, blobmap) VALUES (" + str(p) + ", fromJson('{\"0x12ab3e\": 3}'))")
    assert list(cql.execute(f"SELECT p, blobmap from {table1} where p = {p}")) == [(p, {b'\x12\xab\x3e': 3})]

def test_fromjson_map_key_boolean(cql, table1):
    # While in general, Cassandra and Scylla allow boolean to be encoded in
    # JSON as either the unquoted Json constants true/false or as quoted
    # strings "true"/"false", for map keys only the quoted version is
    # supported.
    p = unique_key_int()
    cql.execute("INSERT INTO " + table1 + f" (p, booleanmap) VALUES (" + str(p) + ", fromJson('{\"true\": 3}'))")
    assert list(cql.execute(f"SELECT p, booleanmap from {table1} where p = {p}")) == [(p, {True: 3})]

# Reproduces #18477:
def test_fromjson_map_key_date(cql, table1):
    p = unique_key_int()
    cql.execute("INSERT INTO " + table1 + f" (p, datemap) VALUES (" + str(p) + ", fromJson('{\"2011-02-03\": 3}'))")
    assert list(cql.execute(f"SELECT p, datemap from {table1} where p = {p}")) == [(p, {Date('2011-02-03'): 3})]

# Reproduces #18477:
def test_fromjson_map_key_inet(cql, table1):
    p = unique_key_int()
    cql.execute("INSERT INTO " + table1 + f" (p, inetmap) VALUES (" + str(p) + ", fromJson('{\"1.2.3.4\": 3}'))")
    assert list(cql.execute(f"SELECT p, inetmap from {table1} where p = {p}")) == [(p, {'1.2.3.4': 3})]

# Reproduces #18477:
def test_fromjson_map_key_time(cql, table1):
    p = unique_key_int()
    cql.execute("INSERT INTO " + table1 + f" (p, timemap) VALUES (" + str(p) + ", fromJson('{\"07:35:07.000111222\": 3}'))")
    assert list(cql.execute(f"SELECT p, timemap from {table1} where p = {p}")) == [(p, {Time('07:35:07.000111222'): 3})]

# Reproduces #18477:
def test_fromjson_map_key_timestamp(cql, table1):
    p = unique_key_int()
    # The following is just one example of a recognized timestamp format.
    # We have other tests above for the other allowed formats - here our
    # goal isn't to check all of them, but just check on in the context
    # of a map's key.
    cql.execute("INSERT INTO " + table1 + f" (p, timestampmap) VALUES (" + str(p) + ", fromJson('{\"2014-01-01 12:15:45+0000\": 3}'))")
    assert list(cql.execute(f"SELECT p, timestampmap from {table1} where p = {p}")) == [(p, {datetime(2014, 1, 1, 12, 15, 45): 3})]


# With fromJson() the JSON "null" constant can be used to unset a column,
# but can also be used to unset a part of a tuple column. In both cases,
# in addition to fromJson() allowing the expected type, the "null" constant
# should also be allowed. But it's not like a null is allowed *everywhere*
# that a normal value is allowed. For example, it cannot be given as an
# element of a list.
# Reproduces #7954.
def test_fromjson_null_constant(cql, table1):
    p = unique_key_int()
    # Check that a "null" JSON constant can be used to unset a column
    stmt = cql.prepare(f"INSERT INTO {table1} (p, v) VALUES (?, fromJson(?))")
    cql.execute(stmt, [p, '1'])
    assert list(cql.execute(f"SELECT p, v from {table1} where p = {p}")) == [(p, 1)]
    cql.execute(stmt, [p, 'null'])
    assert list(cql.execute(f"SELECT p, v from {table1} where p = {p}")) == [(p, None)]
    # Check that a "null" JSON constant can be used to unset part of a tuple
    stmt = cql.prepare(f"INSERT INTO {table1} (p, tup) VALUES (?, fromJson(?))")
    cql.execute(stmt, [p, '["a", 1]'])
    assert list(cql.execute(f"SELECT p, tup from {table1} where p = {p}")) == [(p, ('a', 1))]
    cql.execute(stmt, [p, '["a", null]'])
    assert list(cql.execute(f"SELECT p, tup from {table1} where p = {p}")) == [(p, ('a', None))]
    cql.execute(stmt, [p, '[null, 2]'])
    assert list(cql.execute(f"SELECT p, tup from {table1} where p = {p}")) == [(p, (None, 2))]
    # However, a "null" JSON constant is not just allowed everywhere that a
    # normal value is allowed. E.g, it cannot be part of a list. Let's
    # verify that we didn't overdo the fix.
    stmt = cql.prepare(f"INSERT INTO {table1} (p, l) VALUES (?, fromJson(?))")
    with pytest.raises(FunctionFailure):
        cql.execute(stmt, [p, '["a", null]'])

# Check that toJson() correctly formats double values. Strangely, we had a bug`
# (issue #7972) where the double value 123.456 was correctly formatted, but
# the value 123123.123123 was truncated to an integer. This test reproduces
# this.
def test_tojson_double(cql, table1):
    p = unique_key_int()
    stmt = cql.prepare(f"INSERT INTO {table1} (p, d) VALUES (?, ?)")
    cql.execute(stmt, [p, 123.456])
    assert list(cql.execute(f"SELECT d, toJson(d) from {table1} where p = {p}")) == [(123.456, "123.456")]
    # While 123.456 above worked, in issue #7972 we note that 123123.123123
    # does not work.
    cql.execute(stmt, [p, 123123.123123])
    assert list(cql.execute(f"SELECT d, toJson(d) from {table1} where p = {p}")) == [(123123.123123, "123123.123123")]

# Check that toJson() correctly formats "time" values. The JSON translation
# is a string containing the time (there is no time type in JSON), and of
# course, a string needs to be wrapped in quotes.
# Reproduces issue #7988.
def test_tojson_time(cql, table1):
    p = unique_key_int()
    stmt = cql.prepare(f"INSERT INTO {table1} (p, t) VALUES (?, ?)")
    cql.execute(stmt, [p, 123])
    assert list(cql.execute(f"SELECT toJson(t) from {table1} where p = {p}")) == [('"00:00:00.000000123"',)]

# Test the same thing in test_tojson_time above, with SELECT JSON instead
# of SELECT toJson(). Also reproduces issue #7988.
def test_select_json_time(cql, table1):
    p = unique_key_int()
    stmt = cql.prepare(f"INSERT INTO {table1} (p, t) VALUES (?, ?)")
    cql.execute(stmt, [p, 123])
    assert list(cql.execute(f"SELECT JSON t from {table1} where p = {p}")) == [(EquivalentJson('{"t": "00:00:00.000000123"}'),)]

# Check that toJson() returns timestamp string in correct cassandra compatible format (issue #7997)
# with milliseconds and timezone specification
def test_tojson_timestamp(cql, table1):
    p = unique_key_int()
    stmt = cql.prepare(f"INSERT INTO {table1} (p, ts) VALUES (?, ?)")
    cql.execute(stmt, [p, datetime(2014, 1, 1, 12, 15, 45)])
    assert list(cql.execute(f"SELECT toJson(ts) from {table1} where p = {p}")) == [('"2014-01-01 12:15:45.000Z"',)]

# Although toJson() converts a timestamp to one specific textual format (as we
# saw in the previous test), following Postel's law several other alternative
# formats are recognized by fromJson():
def test_fromjson_timestamp(cql, table1):
    stmt = cql.prepare(f"INSERT INTO {table1} (p, ts) VALUES (?, fromJson(?))")
    for json in [
        '"2014-01-01 12:15:45.000Z"',
        '"2014-01-01T12:15:45.000Z"',
        '"2014-01-01 12:15:45.000+0000"',
        '"2014-01-01 12:15:45+0000"',
    ]:
        p = unique_key_int()
        cql.execute(stmt, [p, json])
        assert list(cql.execute(f"SELECT ts from {table1} where p = {p}")) == [(datetime(2014, 1, 1, 12, 15, 45),)]

# However, there is one variation on the timestamp format that Scylla refuses
# to accept, while Cassandra allows: Scylla allows the *fractional* second
# to only have millisecond precision because that's the precision that
# timestamps actually have. So Scylla allows "2014-01-01 12:15:45.000Z"
# but forbids "2014-01-01 12:15:45.000000Z" - whereas Cassandra allows both,
# and this is what this test shows.
# The same difference is reproduced in the test
#    test_type_timestamp.py::test_type_timestamp_from_string_overprecise
# and there we decided to accept Scylla's error handling as the better
# approach, and mark this test a Cassandra bug, so we do the same here.
#
# See also issue #16575 which is about Scylla mistakenly using this
# forbidden format when outputting JSON - which was a problem because then
# we can't read the JSON we wrote.
def test_fromjson_timestamp_submilli(cql, table1, cassandra_bug):
    stmt = cql.prepare(f"INSERT INTO {table1} (p, ts) VALUES (?, fromJson(?))")
    p = unique_key_int()
    json = '"2014-01-01 12:15:45.0000000Z"'
    with pytest.raises(FunctionFailure, match='Milliseconds'):
        cql.execute(stmt, [p, json])
        assert list(cql.execute(f"SELECT ts from {table1} where p = {p}")) == [(datetime(2014, 1, 1, 12, 15, 45),)]

# Test that toJson() can prints a decimal type with a very high mantissa.
# Reproduces issue #8002, where it was written as 1 and a billion zeroes,
# running out of memory.
# We need to skip this test because in debug mode memory allocation is not
# bounded, and this test can hang or crash instead of failing immediately.
# We also have a smaller xfailing test below, test_tojson_decimal_high_mantissa2.
@pytest.mark.skip_bug(
    link="https://github.com/scylladb/scylladb/issues/8002",
    reason="this test can hang or crash instead of failing immediately",
)
def test_tojson_decimal_high_mantissa(cql, table1):
    p = unique_key_int()
    stmt = cql.prepare(f"INSERT INTO {table1} (p, dec) VALUES ({p}, ?)")
    high = '1e1000000000'
    cql.execute(stmt, [Decimal(high)])
    assert list(cql.execute(f"SELECT toJson(dec) from {table1} where p = {p}")) == [(EquivalentJson(high),)]

# This is a smaller version of test_tojson_decimal_high_mantissa, showing
# that a much smaller exponent, 1e1000 works (this is not surprising) but
# results in 1000 digits of output. This hints that 1e1000000000 will not
# work at all, without testing it directly as above.
@pytest.mark.xfail(reason="issue #8002")
def test_tojson_decimal_high_mantissa2(cql, table1):
    p = unique_key_int()
    stmt = cql.prepare(f"INSERT INTO {table1} (p, dec) VALUES ({p}, ?)")
    # Although 1e1000 is higher than a normal double, it should be fine for
    # Scylla's "decimal" type:
    high = '1e1000'
    cql.execute(stmt, [Decimal(high)])
    result = cql.execute(f"SELECT toJson(dec) from {table1} where p = {p}").one()[0]
    # We expect the "result" JSON string to be 1E+1000 - not 100000000....000000.
    assert len(result) < 10

# Reproducers for issue #8077: SELECT JSON on a function call should result
# in the same JSON strings as it does on Cassandra.
def test_select_json_function_call(cql, table1):
    p = unique_key_int()
    cql.execute(f"INSERT INTO {table1} (p, v) VALUES ({p}, 17) USING TIMESTAMP 1234")
    input_and_output = {
        'v':                       '{"v": 17}',
        'count(*)':                '{"count": 1}',
        'ttl(v)':                  '{"ttl(v)": null}',
        'writetime(v)':            '{"writetime(v)": 1234}',
        'intAsBlob(v)':            '{"system.intasblob(v)": "0x00000011"}',
        'blobasInt(intAsBlob(v))': '{"system.blobasint(system.intasblob(v))": 17}',
        'tojson(v)':               '{"system.tojson(v)": "17"}',
        'CAST(v AS FLOAT)':        '{"cast(v as float)": 17.0}',
    }
    for input, output in input_and_output.items():
        assert list(cql.execute(f"SELECT JSON {input} from {table1} where p = {p}")) == [(EquivalentJson(output),)]

# Whereas in CQL map keys might be of many types, in JSON map keys must always
# be strings. So when SELECT JSON prints a map value with a non-string key to
# JSON, it needs to format this key as a string. When the map key *contains* a
# string, e.g., tuple<int, text>, we must not forget to *quote* that string
# before inserting into the key's string representation. But we forgot :-)
# This is issue #8087.
# This issue is also reproduced by the much more comprehensive test
# cassandra_tests/validation/entities/json_test.py::testInsertJsonSyntaxWithNonNativeMapKeys
def test_select_json_string_in_nonstring_map_key(cql, table1):
    p = unique_key_int()
    stmt = cql.prepare(f"INSERT INTO {table1} (p, tupmap) VALUES ({p}, ?)")
    cql.execute(stmt, [{('hello', 3): 7}])
    expected = '{"tupmap": {"[\\"hello\\", 3]": 7}}'
    assert list(cql.execute(f"SELECT JSON tupmap from {table1} where p = {p}")) == [(expected,)]

# Like test_select_json_string_in_nonstring_map_key, but with strings which
# themselves contain characters which need escaping (a quote and a backslash),
# so they need to be escaped twice in the map key. Check that the SELECT JSON
# output is valid JSON, and that writing it back with INSERT JSON gives the
# same map. Reproduces issue #8087.
def test_select_json_nonstring_map_key_roundtrip(cql, table1):
    p = unique_key_int()
    value = {('he"llo', 3): 7, ('back\\slash', 4): 8}
    stmt = cql.prepare(f"INSERT INTO {table1} (p, tupmap) VALUES ({p}, ?)")
    cql.execute(stmt, [value])
    [(j,)] = cql.execute(f"SELECT JSON p, tupmap from {table1} where p = {p}")
    keys = {tuple(json.loads(k)): v for k, v in json.loads(j)['tupmap'].items()}
    assert keys == value
    p2 = unique_key_int()
    stmt = cql.prepare(f"INSERT INTO {table1} JSON ?")
    cql.execute(stmt, [json.dumps({**json.loads(j), 'p': p2})])
    assert list(cql.execute(f"SELECT tupmap from {table1} where p = {p2}")) == [(value,)]

# Test that SELECT JSON correctly prints unset components of a UDT or tuple
# as "null". This test passes which demonstrates that issue #8092 is specific
# to altering a UDT, and doesn't just happen for every null component of a
# UDT or tuple.
def test_select_json_null_component(cql, table1, type1):
    p = unique_key_int()
    stmt = cql.prepare(f"INSERT INTO {table1} (p, tup) VALUES ({p}, ?)")
    cql.execute(stmt, [('hello', None)])
    assert list(cql.execute(f"SELECT JSON tup from {table1} where p = {p}")) == [('{"tup": ["hello", null]}',)]

    stmt = cql.prepare(f"INSERT INTO {table1} (p, t1) VALUES ({p}, ?)")
    cql.execute(stmt, [('hello', None)])
    assert list(cql.execute(f"SELECT JSON t1 from {table1} where p = {p}")) == [('{"t1": {"t": "hello", "b": null}}',)]

# Test that after a field is added to a UDT (with ALTER TYPE), SELECT JSON
# and toJson() of a value written before the change print the new field as
# null - and that SELECT JSON's output can be inserted back.
# Reproduces #8092.
def test_select_json_udt_added_field(cql, test_keyspace):
    with new_type(cql, test_keyspace, '(a int)') as typ:
        with new_test_table(cql, test_keyspace, f"p int primary key, v frozen<{typ}>") as table:
            p = unique_key_int()
            cql.execute(f"INSERT INTO {table} (p, v) VALUES ({p}, {{a: 1}})")
            cql.execute(f"ALTER TYPE {typ} ADD b int")
            [(j,)] = cql.execute(f"SELECT JSON p, v FROM {table} WHERE p = {p}")
            assert json.loads(j) == {"p": p, "v": {"a": 1, "b": None}}
            [(j2,)] = cql.execute(f"SELECT toJson(v) FROM {table} WHERE p = {p}")
            assert json.loads(j2) == {"a": 1, "b": None}
            p2 = unique_key_int()
            cql.execute(cql.prepare(f"INSERT INTO {table} JSON ?"), [json.dumps({**json.loads(j), 'p': p2})])
            [(j3,)] = cql.execute(f"SELECT JSON v FROM {table} WHERE p = {p2}")
            assert json.loads(j3) == {"v": {"a": 1, "b": None}}

# Reproducer for issue #8078: Test that the "AS" clause (alias) in
# a SELECT JSON is honored, and the returned JSON string contains the
# given alias instead of the original column name or function call.
#
# This issue is also reproduced (together with additional issues) by the
# translated Cassandra unit tests:
# cassandra_tests/validation/entities/json_test.py::testSelectJsonSyntax
# cassandra_tests/validation/entities/json_test.py::testCaseSensitivity
def test_select_json_with_alias(cql, table1):
    p = unique_key_int()
    cql.execute(f"INSERT INTO {table1} (p, v, bigv, a, \"CaseSensitive\") VALUES ({p}, 17, 34, 'dog', 99)")
    # We aim here to cover many interesting cases: alias for one column,
    # aliases for several columns, some columns with alias and some without,
    # aliasing a function call, case-sensitive aliases and case-sensitive
    # column names.
    input_and_output = {
        'v':                       '{"v": 17}',
        'v as hello':              '{"hello": 17}',
        'v as Hello':              '{"hello": 17}',
        'v as "Hello"':            '{"\\"Hello\\"": 17}',
        'v as "Hello World!"':     '{"\\"Hello World!\\"": 17}',
        'ttl(v)':                  '{"ttl(v)": null}',
        'ttl(v) as hi':            '{"hi": null}',
        '"CaseSensitive"':         '{"\\"CaseSensitive\\"": 99}',
        '"CaseSensitive" as cs':   '{"cs": 99}',
        'v, p':                    '{"v": 17, "p": ' + str(p) + '}',
        'v, p as xyz':             '{"v": 17, "xyz": ' + str(p) + '}',
        'v, bigv, a':              '{"v": 17, "bigv": 34, "a": "dog"}',
        'v, bigv as xyz, a':       '{"v": 17, "xyz": 34, "a": "dog"}',
        'v as qwe, bigv as xyz, a' :'{"qwe": 17, "xyz": 34, "a": "dog"}',
        'v as q, bigv as x, a as z':'{"q": 17, "x": 34, "z": "dog"}',
        # Although it's not useful, it's allowed to use the same alias
        # for multiple columns...
        'v as q, bigv as q, a as q':'{"q": 17, "q": 34, "q": "dog"}',
    }
    for input, output in input_and_output.items():
        assert list(cql.execute(f"SELECT JSON {input} from {table1} where p = {p}")) == [(EquivalentJson(output),)]

# Unlike a regular INSERT, INSERT JSON needs the clustering key even when it
# sets only static columns. It sets every column missing from the JSON value
# to null, or to unset with DEFAULT UNSET, so a missing c is a null or unset
# clustering key, not a request to write only the static row. Cassandra
# rejects it too. SCYLLADB-4466 asked for INSERT JSON to write the static row
# here, as a regular INSERT does; if we ever do that, this test must change.
def test_insert_json_static_only_requires_clustering_key(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int, c int, s int static, PRIMARY KEY (p, c)") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table} (p, s) VALUES ({p}, 7)")
        assert list(cql.execute(f"SELECT p, c, s FROM {table} WHERE p = {p}")) == [(p, None, 7)]
        scylla = is_scylla(cql)
        json_value = f'{{"p": {p}, "s": 8}}'
        for suffix in ["", " DEFAULT UNSET", " IF NOT EXISTS"]:
            print(f"INSERT JSON with suffix {suffix!r}")
            if scylla:
                missing_c = "Missing mandatory PRIMARY KEY part c"
            elif suffix == " DEFAULT UNSET":
                missing_c = "Invalid unset value for column c"
            else:
                cassandra_up_to_5 = "Invalid null value in condition for column c"
                cassandra_6 = "Invalid null value for column c"
                missing_c = f"{cassandra_up_to_5}|{cassandra_6}"
            with pytest.raises(InvalidRequest, match=missing_c):
                cql.execute(f"INSERT INTO {table} JSON '{json_value}'{suffix}")
            stmt = cql.prepare(f"INSERT INTO {table} JSON ?{suffix}")
            with pytest.raises(InvalidRequest, match=missing_c):
                cql.execute(stmt, [json_value])
        assert list(cql.execute(f"SELECT p, c, s FROM {table} WHERE p = {p}")) == [(p, None, 7)]

# The grammar around DISTINCT and JSON is hairy. Test the combination.
def test_select_distinct_json(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int, c int, v int, PRIMARY KEY (p, c)") as table:
        p1 = unique_key_int()
        p2 = unique_key_int()
        # Insert two rows per partition
        cql.execute(f"INSERT INTO {table} (p, c, v) VALUES ({p1}, 1, 10)")
        cql.execute(f"INSERT INTO {table} (p, c, v) VALUES ({p1}, 2, 20)")
        cql.execute(f"INSERT INTO {table} (p, c, v) VALUES ({p2}, 1, 30)")
        cql.execute(f"INSERT INTO {table} (p, c, v) VALUES ({p2}, 2, 40)")
        # DISTINCT can only select partition key columns (p)
        # Should return exactly 2 rows (one per partition)
        result = list(cql.execute(f"SELECT JSON DISTINCT p FROM {table} WHERE p IN ({p1}, {p2})"))
        # Check that the results are valid JSON with the expected structure
        json_values = sorted([json.loads(row[0])["p"] for row in result])
        assert json_values == sorted([p1, p2])
        # Without DISTINCT, should return all 4 rows
        result = list(cql.execute(f"SELECT JSON p FROM {table} WHERE p IN ({p1}, {p2})"))
        json_values = [json.loads(row[0])["p"] for row in result]
        assert sorted(json_values) == sorted([p1, p1, p2, p2])

# Test that INSERT JSON with a bad JSON string - one that isn't valid JSON,
# isn't a JSON object, or has a value which doesn't fit its column's type -
# fails with an InvalidRequest error, not some internal server error. Test
# both a bound value and a string literal. We don't check the specific
# error messages, which differ between Scylla and Cassandra.
# Reproduces #8085.
def test_insert_json_invalid(cql, table1):
    p = unique_key_int()
    bad_json = [
        # Not valid JSON:
        'not json', '', '{"p": %d, "v": 1' % p,
        # Valid JSON, but not a JSON object:
        'null', '[1, 2]', '12.34', '"hello"', 'true',
        # A JSON object, but with a value which doesn't fit its column:
        '{"p": %d, "v": "notanint"}' % p,
        '{"p": %d, "v": [1]}' % p,
        '{"p": %d, "mai": 3}' % p,
        '{"p": %d, "l": {"a": 1}}' % p,
        '{"p": %d, "tup": {"a": 1}}' % p,
        '{"p": %d, "t1": [1]}' % p,
        '{"p": %d, "ts": [1]}' % p,
        '{"p": %d, "blobmap": {"0xzz": 1}}' % p,
        '{"p": %d, "a": 3}' % p,
        '{"p": %d, "l": [1]}' % p,
    ]
    stmt = cql.prepare(f"INSERT INTO {table1} JSON ?")
    for s in bad_json:
        with pytest.raises(InvalidRequest):
            cql.execute(stmt, [s])
        with pytest.raises(InvalidRequest):
            cql.execute(f"INSERT INTO {table1} JSON '{s}'")
    # A null bound value is also an InvalidRequest error.
    with pytest.raises(InvalidRequest):
        cql.execute(stmt, [None])

# A JSON null in a JSON array for a tuple column sets that component of the
# tuple to null - in INSERT JSON just like in fromJson() (which is checked
# by test_fromjson_null_constant above).
# Reproduces #7954.
def test_insert_json_tuple_null_component(cql, table1):
    p = unique_key_int()
    cql.execute(f"""INSERT INTO {table1} JSON '{{"p": {p}, "tup": ["a", null]}}'""")
    assert list(cql.execute(f"SELECT tup FROM {table1} WHERE p = {p}")) == [(('a', None),)]
    cql.execute(f"""INSERT INTO {table1} JSON '{{"p": {p}, "tup": [null, 2]}}'""")
    assert list(cql.execute(f"SELECT tup FROM {table1} WHERE p = {p}")) == [((None, 2),)]

# Scylla accepts a tuple literal with fewer components than the tuple type,
# e.g., ('a') for a tuple<text, int> column, and stores a shorter tuple whose
# missing components are null. SELECT JSON should print these components as
# null, so its output has all the tuple's components - and can be inserted
# back with INSERT JSON. This test is Scylla-only because Cassandra 6 rejects
# such a short tuple literal, and Cassandra 5 accepts it but then fails
# SELECT JSON with a server error.
def test_select_json_short_tuple(cql, table1, scylla_only):
    p = unique_key_int()
    cql.execute(f"INSERT INTO {table1} (p, tup) VALUES ({p}, ('a'))")
    assert list(cql.execute(f"SELECT tup FROM {table1} WHERE p = {p}")) == [(('a', None),)]
    [(j,)] = cql.execute(f"SELECT JSON p, tup FROM {table1} WHERE p = {p}")
    assert json.loads(j) == {"p": p, "tup": ["a", None]}
    # Insert the JSON back, into a different row, and read it back.
    p2 = unique_key_int()
    cql.execute(f"INSERT INTO {table1} JSON '{json.dumps({'p': p2, 'tup': json.loads(j)['tup']})}'")
    assert list(cql.execute(f"SELECT tup FROM {table1} WHERE p = {p2}")) == [(('a', None),)]

# A JSON value for a tuple column may have fewer items than the tuple type,
# and the missing components are then null - both in INSERT JSON and in
# fromJson(). This is the same as for a tuple literal: ('hi') is accepted for
# a tuple<text, int> column. Cassandra rejects such a JSON array ("Tuple is
# missing items"), but Scylla accepts it deliberately: Scylla allows
# ALTER TABLE to add components to a tuple column's type (Cassandra doesn't
# allow changing a column's type at all), and an application that still
# writes the old, shorter tuple, as a literal or in JSON, should keep
# working. This is why this test is scylla_only. See SCYLLADB-5260.
def test_json_tuple_missing_components(cql, table1, scylla_only):
    p = unique_key_int()
    cql.execute(f"""INSERT INTO {table1} JSON '{{"p": {p}, "tup": ["hi"]}}'""")
    assert cql.execute(f'SELECT tup FROM {table1} WHERE p = {p}').one().tup == ('hi', None)
    p = unique_key_int()
    cql.execute(f"""INSERT INTO {table1} (p, tup) VALUES ({p}, fromJson('["hi"]'))""")
    assert cql.execute(f'SELECT tup FROM {table1} WHERE p = {p}').one().tup == ('hi', None)

# Test that the field names of a user-defined type in JSON follow the same
# case-sensitivity rules as column names: In INSERT JSON and fromJson(), a
# field name in quotes (e.g., "\"Foo\"") is case-sensitive, and other field
# names are case-insensitive (so "a" and "A" both mean the field a, and
# "Foo" means foo). SELECT JSON and toJson() print a field name which has
# uppercase letters in quotes, so it can be read back.
# Reproduces #8086.
def test_json_udt_case_sensitive_field(cql, test_keyspace):
    with new_type(cql, test_keyspace, '(a int, "Foo" int)') as typ:
        with new_test_table(cql, test_keyspace, f"p int primary key, v frozen<{typ}>") as table:
            p = unique_key_int()
            insert_json = cql.prepare(f"INSERT INTO {table} JSON ?")
            for v in ['{"a": 1, "\\"Foo\\"": 2}', '{"A": 1, "\\"Foo\\"": 2}']:
                cql.execute(insert_json, ['{"p": %d, "v": %s}' % (p, v)])
                [(j,)] = cql.execute(f"SELECT JSON v FROM {table} WHERE p = {p}")
                assert json.loads(j) == {"v": {"a": 1, '"Foo"': 2}}
            # An unquoted "Foo" means the field foo, which doesn't exist
            with pytest.raises(InvalidRequest):
                cql.execute(insert_json, ['{"p": %d, "v": {"Foo": 2}}' % p])
            insert_fromjson = cql.prepare(f"INSERT INTO {table} (p, v) VALUES (?, fromJson(?))")
            cql.execute(insert_fromjson, [p, '{"a": 3, "\\"Foo\\"": 4}'])
            [(j,)] = cql.execute(f"SELECT toJson(v) FROM {table} WHERE p = {p}")
            assert json.loads(j) == {"a": 3, '"Foo"': 4}

# A UDT field name may contain non-ASCII characters (in CQL, such a name
# must be quoted). An unquoted field name in JSON is converted to lowercase,
# which must leave its non-ASCII characters unchanged - so an unquoted JSON
# field name with a non-ASCII lowercase letter means the field with exactly
# that name, and SELECT JSON prints it unquoted.
def test_json_udt_non_ascii_field(cql, test_keyspace):
    with new_type(cql, test_keyspace, '("\u00e9" int)') as typ:
        with new_test_table(cql, test_keyspace, f'p int primary key, v frozen<{typ}>') as table:
            p = unique_key_int()
            insert_json = cql.prepare(f'INSERT INTO {table} JSON ?')
            cql.execute(insert_json, ['{"p": %d, "v": {"\u00e9": 1}}' % p])
            [(j,)] = cql.execute(f'SELECT JSON v FROM {table} WHERE p = {p}')
            assert json.loads(j) == {'v': {'\u00e9': 1}}
            # A non-ASCII field name which doesn't exist is an error
            with pytest.raises(InvalidRequest):
                cql.execute(insert_json, ['{"p": %d, "v": {"\u00e8": 1}}' % p])

# A UDT field name may itself begin and end with a double-quote character:
# The CQL identifier """foo""" is the name "foo", including the quotes.
# SELECT JSON must print such a name in an additional pair of quotes,
# otherwise INSERT JSON of its output would remove the name's own quotes,
# and write its value to a different field - here, foo. Cassandra has this
# bug (CASSANDRA-21746), so this test is marked cassandra_bug.
# Reproduces #8086 (an edge case of its fix).
def test_json_udt_quoted_field_name(cql, test_keyspace, cassandra_bug):
    with new_type(cql, test_keyspace, '("""foo""" int, foo int)') as typ:
        with new_test_table(cql, test_keyspace, f"p int primary key, v frozen<{typ}>") as table:
            p = unique_key_int()
            cql.execute(f'INSERT INTO {table} (p, v) VALUES ({p}, {{"""foo""": 1, foo: 2}})')
            [(j,)] = cql.execute(f"SELECT JSON v FROM {table} WHERE p = {p}")
            p2 = unique_key_int()
            cql.execute(cql.prepare(f"INSERT INTO {table} JSON ?"), [json.dumps({**json.loads(j), 'p': p2})])
            [(j2,)] = cql.execute(f"SELECT JSON v FROM {table} WHERE p = {p2}")
            assert json.loads(j2) == json.loads(j)

# Because field names in JSON are case-insensitive unless quoted, two
# different names in a JSON object may refer to the same UDT field (e.g.,
# "a" and "A"). Such ambiguous input, like a repeated name, should be
# rejected rather than silently ignoring one of the values. This test is
# scylla_only because Cassandra accepts this input, and silently uses one of
# the values - not even consistently the first or the last one.
# Reproduces #8086 (an edge case of its fix).
def test_json_udt_duplicate_field(cql, test_keyspace, scylla_only):
    with new_type(cql, test_keyspace, '(a int)') as typ:
        with new_test_table(cql, test_keyspace, f'p int primary key, v frozen<{typ}>') as table:
            p = unique_key_int()
            insert_json = cql.prepare(f'INSERT INTO {table} JSON ?')
            insert_fromjson = cql.prepare(f'INSERT INTO {table} (p, v) VALUES (?, fromJson(?))')
            for v in ['{"a": 1, "A": 2}', '{"A": 1, "a": 2}', '{"a": 1, "a": 2}', '{"a": 1, "\\"a\\"": 2}']:
                with pytest.raises(InvalidRequest, match='Duplicate field'):
                    cql.execute(insert_json, ['{"p": %d, "v": %s}' % (p, v)])
                with pytest.raises(FunctionFailure, match='Duplicate field'):
                    cql.execute(insert_fromjson, [p, v])

# SELECT JSON must JSON-escape the column names it prints. CQL allows a
# column name with a double quote in it (e.g., the quoted identifier
# "a""b" is the name a"b), and SELECT JSON must still return valid JSON.
# Reproduces SCYLLADB-5263.
def test_select_json_column_name_with_quote(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'p int primary key, "a""b" int') as table:
        p = unique_key_int()
        cql.execute(f'INSERT INTO {table} (p, "a""b") VALUES ({p}, 1)')
        [(j,)] = cql.execute(f"SELECT JSON * FROM {table} WHERE p = {p}")
        assert json.loads(j) == {"p": p, 'a"b': 1}

# A column name may itself begin and end with a double-quote character:
# The CQL identifier """foo""" is the name "foo", including the quotes.
# SELECT JSON must print such a name in an additional pair of quotes,
# otherwise INSERT JSON of its output would remove the name's own quotes,
# and write its value to a different column - here, foo. This is the same
# as test_json_udt_quoted_field_name, but for column names. Cassandra has
# this bug (CASSANDRA-21746), so this test is marked cassandra_bug.
# Reproduces SCYLLADB-5263.
def test_select_json_quoted_column_name(cql, test_keyspace, cassandra_bug):
    with new_test_table(cql, test_keyspace, 'p int primary key, """foo""" int, foo int') as table:
        p = unique_key_int()
        cql.execute(f'INSERT INTO {table} (p, """foo""", foo) VALUES ({p}, 1, 2)')
        [(j,)] = cql.execute(f"SELECT JSON * FROM {table} WHERE p = {p}")
        p2 = unique_key_int()
        cql.execute(cql.prepare(f"INSERT INTO {table} JSON ?"), [json.dumps({**json.loads(j), 'p': p2})])
        [(j2,)] = cql.execute(f"SELECT JSON * FROM {table} WHERE p = {p2}")
        assert json.loads(j2) == {**json.loads(j), 'p': p2}

# The following tests were ported from test/boost/json_cql_query_test.cc.

# Exact SELECT JSON/toJson() text per native type, incl. quoted names and null.
# scylla_only: Cassandra 5 dropped unixtimestampof().
def test_select_json_types(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'a ascii PRIMARY KEY, b bigint, c blob, d boolean, e double, f float, '
            '"G" inet, "H" int, "I" text, j timestamp, k timeuuid, l uuid, m varchar, n varint, o decimal, '
            'p tinyint, q smallint, r date, s time, u duration, w int') as table:
        cql.execute(f"""INSERT INTO {table} (a, b, c, d, e, f, "G", "H", "I", j, k, l, m, n, o, p, q, r, s, u) VALUES (
            'ascii', 123456789, 0xdeadbeef, true, 3.14, 3.14, '127.0.0.1', 3, 'zażółć gęślą jaźń',
            '2001-10-18 14:15:55.134+0000', d2177dd0-eaa2-11de-a572-001b779c76e3, d2177dd0-eaa2-11de-a572-001b779c76e3,
            'varchar', 123, 1.23, 3, 3, '1970-01-02', '00:00:00.000000001', 1y2mo3w4d5h6m7s8ms9us10ns)""")
        assert list(cql.execute(f"""SELECT JSON a, b, c, d, e, f, "G", "H", "I", j, k, l, m, n, o, p, q, r, s, u, w,
            unixtimestampof(k) FROM {table} WHERE a = 'ascii'""")) == [(
                '{"a": "ascii", '
                '"b": 123456789, '
                '"c": "0xdeadbeef", '
                '"d": true, '
                '"e": 3.14, '
                '"f": 3.14, '
                '"\\"G\\"": "127.0.0.1", '
                '"\\"H\\"": 3, '
                '"\\"I\\"": "zażółć gęślą jaźń", '
                '"j": "2001-10-18 14:15:55.134Z", '
                '"k": "d2177dd0-eaa2-11de-a572-001b779c76e3", '
                '"l": "d2177dd0-eaa2-11de-a572-001b779c76e3", '
                '"m": "varchar", '
                '"n": 123, '
                '"o": 1.23, '
                '"p": 3, '
                '"q": 3, '
                '"r": "1970-01-02", '
                '"s": "00:00:00.000000001", '
                '"u": "1y2mo25d5h6m7s8ms9us10ns", '
                '"w": null, '
                '"system.unixtimestampof(k)": 1261009589805}',)]
        assert list(cql.execute(f"""SELECT toJson(a), toJson(b), toJson(c), toJson(d), toJson(e), toJson(f),
            toJson("G"), toJson("H"), toJson("I"), toJson(j), toJson(k), toJson(l), toJson(m), toJson(n),
            toJson(o), toJson(p), toJson(q), toJson(r), toJson(s), toJson(u), toJson(w),
            toJson(unixtimestampof(k)), toJson(toJson(toJson(p))) FROM {table} WHERE a = 'ascii'""")) == [(
                '"ascii"', '123456789', '"0xdeadbeef"', 'true', '3.14', '3.14', '"127.0.0.1"', '3',
                '"zażółć gęślą jaźń"', '"2001-10-18 14:15:55.134Z"', '"d2177dd0-eaa2-11de-a572-001b779c76e3"',
                '"d2177dd0-eaa2-11de-a572-001b779c76e3"', '"varchar"', '123', '1.23', '3', '3', '"1970-01-02"',
                '"00:00:00.000000001"', '"1y2mo25d5h6m7s8ms9us10ns"', 'null', '1261009589805', '"\\"3\\""')]

# NaN/Infinity print as null; toJson() takes exactly one argument.
# scylla_only: Scylla prints a whole float as 0, Cassandra as 0.0.
def test_select_json_collections(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'a text PRIMARY KEY, b map<int, text>, c set<float>, '
            'd list<frozen<list<tinyint>>>') as table:
        cql.execute(f"""INSERT INTO {table} (a, b, c, d) VALUES ('key', {{ 1 : 'abc', 3 : 'de', 2 : '!' }},
            {{ 0.0, 4.5, 2.25, 1.125, NAN, INFINITY }}, [[ 3 , 1, 4, 1, 5, 9 ], [ ], [ 1, 1, 2 ]])""")
        assert list(cql.execute(f"SELECT JSON * FROM {table} WHERE a = 'key'")) == [(
            '{"a": "key", '
            '"b": {"1": "abc", "2": "!", "3": "de"}, '
            '"c": [0, 1.125, 2.25, 4.5, null, null], '
            '"d": [[3, 1, 4, 1, 5, 9], [], [1, 1, 2]]}',)]
        assert list(cql.execute(f"SELECT toJson(a), toJson(b), toJson(c), toJson(d) FROM {table} WHERE a = 'key'")) == [(
            '"key"', '{"1": "abc", "2": "!", "3": "de"}', '[0, 1.125, 2.25, 4.5, null, null]', '[[3, 1, 4, 1, 5, 9], [], [1, 1, 2]]')]
        with pytest.raises(InvalidRequest):
            cql.execute(f"SELECT toJson(a, b) FROM {table} WHERE a = 'key'")
        with pytest.raises(InvalidRequest):
            cql.execute(f"SELECT toJson() FROM {table} WHERE a = 'key'")

# The driver returns a float column as the double nearest to its float32 value.
def f32(x):
    return struct.unpack('f', struct.pack('f', x))[0]

def test_insert_json_types(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'a ascii PRIMARY KEY, b bigint, c blob, d boolean, e double, f float, '
            '"G" inet, "H" int, "I" text, j timestamp, k timeuuid, l uuid, m varchar, n varint, o decimal, '
            'p tinyint, q smallint, r date, s time, u duration') as table:
        cql.execute(f"""INSERT INTO {table} JSON '{{"a": "ascii", "b": 123456789, "c": "0xdeadbeef", "d": true,
            "e": 3.14, "f": "3.14", "\\"G\\"": "127.0.0.1", "\\"H\\"": 3, "\\"I\\"": "zażółć gęślą jaźń",
            "j": "2001-10-18T14:15:55.134+0000", "k": "d2177dd0-eaa2-11de-a572-001b779c76e3",
            "l": "d2177dd0-eaa2-11de-a572-001b779c76e3", "m": "varchar", "n": 123, "o": 1.23, "p": "3", "q": 3,
            "r": "1970-01-02", "s": "00:00:00.000000001", "u": "1y2mo25d5h6m7s8ms9us10ns"}}'""")
        uuid = UUID('d2177dd0-eaa2-11de-a572-001b779c76e3')
        # Regular columns are ordered by name, so uppercase "G", "H", "I" come first.
        rows = list(cql.execute(f"SELECT * FROM {table} WHERE a = 'ascii'"))
        assert [tuple(r) for r in rows] == [(
            'ascii', '127.0.0.1', 3, 'zażółć gęślą jaźń', 123456789, b'\xde\xad\xbe\xef', True, 3.14, f32(3.14),
            datetime(2001, 10, 18, 14, 15, 55, 134000), uuid, uuid, 'varchar', 123, Decimal('1.23'), 3, 3,
            Date(1), Time(1), Duration(14, 25, 18367008009010))]
        assert rows[0].o.as_tuple() == Decimal('1.23').as_tuple()

        cql.execute(f"""UPDATE {table} SET b = fromJson('42') WHERE a = fromJson('"ascii"')""")
        cql.execute(f"""UPDATE {table} SET "I" = fromJson('"zażółć gęślą jaźń"') WHERE a = fromJson('"ascii"')""")
        cql.execute(f"""UPDATE {table} SET n = fromJson('"2147483648"') WHERE a = fromJson('"ascii"')""")
        cql.execute(f"""UPDATE {table} SET o = fromJson('"3.45"') WHERE a = fromJson('"ascii"')""")
        rows = list(cql.execute(f"""SELECT a, b, "I", n, o FROM {table} WHERE a = 'ascii'"""))
        assert rows == [('ascii', 42, 'zażółć gęślą jaźń', 2147483648, Decimal('3.45'))]
        assert str(rows[0].o) == '3.45'

        for bad in ['"c": "6"', '"c": "0392fa"', '"\\"G\\"": 87654321', '"k": 123456', '"k": "3157"',
                    '"r": 12.34', '"s": 1234']:
            with pytest.raises(InvalidRequest):
                cql.execute(f"""INSERT INTO {table} JSON '{{"a": "abc", {bad}}}'""")

    with new_test_table(cql, test_keyspace, 'p1 int, p2 int, p3 int, c1 int, c2 int, v int, '
            'PRIMARY KEY((p1, p2, p3), c1, c2)') as table:
        cql.execute(f"""INSERT INTO {table} JSON '{{"p1": 1, "p2": 2, "p3": 3, "c1": 4, "c2": 5, "v": 6}}'""")
        assert list(cql.execute(f"SELECT * FROM {table}")) == [(1, 2, 3, 4, 5, 6)]

# A collection missing from INSERT JSON is set to null.
# scylla_only: Scylla prints a whole float as 0, Cassandra as 0.0.
def test_insert_json_collections(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'a text PRIMARY KEY, b map<int, text>, c set<float>, '
            'd list<frozen<list<tinyint>>>') as table:
        cql.execute(f"""INSERT INTO {table} JSON '{{"a": "key", "b": {{"1": "abc", "2": "!", "3": "de"}},
            "c": [0, 1.125, 2.25, 4.5], "d": [[3, 1, 4, 1, 5, 9], [], [1, 1, 2]]}}'""")
        assert list(cql.execute(f"SELECT JSON * FROM {table} WHERE a = 'key'")) == [(
            '{"a": "key", '
            '"b": {"1": "abc", "2": "!", "3": "de"}, '
            '"c": [0, 1.125, 2.25, 4.5], '
            '"d": [[3, 1, 4, 1, 5, 9], [], [1, 1, 2]]}',)]
        cql.execute(f"""INSERT INTO {table} JSON '{{"a": "key2"}}'""")
        assert list(cql.execute(f"SELECT JSON * FROM {table} WHERE a = 'key2'")) == [(
            '{"a": "key2", "b": null, "c": null, "d": null}',)]

# Frozen collections and UDTs, missing or explicitly null, read back as null.
def test_insert_json_null_frozen_collections(cql, test_keyspace):
    with new_type(cql, test_keyspace, '(a int, b int)') as ut:
        with new_test_table(cql, test_keyspace, f'k int primary key, l frozen<list<int>>, m frozen<map<int, int>>, '
                f's frozen<set<int>>, u frozen<{ut}>') as table:
            cql.execute(f"""INSERT INTO {table} JSON '{{"k": 0}}'""")
            cql.execute(f"""INSERT INTO {table} JSON '{{"k": 1, "m": null, "s": null, "l": null, "u": null}}'""")
            for k in [0, 1]:
                assert list(cql.execute(f"SELECT JSON * FROM {table} WHERE k = {k}")) == [(
                    f'{{"k": {k}, "l": null, "m": null, "s": null, "u": null}}',)]

# An int column takes whole numbers in fraction/exponent form, not 12.34/Inf/NaN.
# Cassandra rejects all non-integer notations, which we consider a bug (#10100).
def test_insert_json_integer_in_scientific_notation(cql, test_keyspace, cassandra_bug):
    with new_test_table(cql, test_keyspace, 'pk int primary key, v bigint') as table:
        # 9.007199254740991E+15 is 2^53-1, the largest integer a double holds exactly.
        good = {1: ('150.0', 150), 2: ('234', 234), 3: ('1E+6', 1000000), 4: ('9.007199254740991E+15', 9007199254740991),
                5: ('0.0e3', 0), 6: ('-0.0e1', 0), 7: ('-1.234E+3', -1234)}
        for pk, (v, _) in good.items():
            cql.execute(f"""INSERT INTO {table} JSON '{{"pk": {pk}, "v": {v}}}'""")
        assert sorted(cql.execute(f"SELECT pk, v FROM {table}")) == [(pk, expected) for pk, (_, expected) in good.items()]
        for pk, v in [(8, '12.34'), (9, '1e-1'), (10, '+Inf'), (11, '-inf'), (12, 'NaN')]:
            with pytest.raises(InvalidRequest):
                cql.execute(f"""INSERT INTO {table} JSON '{{"pk": {pk}, "v": {v}}}'""")

# A prepared BATCH of INSERT JSON statements, mixing named and positional markers.
# scylla_only: Scylla prints a whole float as 1, Cassandra as 1.0.
def test_prepared_json(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'a text PRIMARY KEY, b map<int, text>, c decimal, d list<float>') as table:
        stmt = cql.prepare(f"""BEGIN BATCH
            INSERT INTO {table} JSON :named_bound0;
            INSERT INTO {table} JSON ?;
            INSERT INTO {table} JSON :named_bound1;
            INSERT INTO {table} JSON ?;
            APPLY BATCH""")
        cql.execute(stmt, [
            '{"a": "a1", "b": {"3": "three", "6": "six", "0": "zero"}, "c": 1.23, "d": [1.25, 3.75, 2.5]}',
            '{"a": "a2", "b": {"6": "six", "0": "zero"}, "c": 1.23, "d": [3.75, 2.5]}',
            '{"a": "a3", "b": {"3": "three", "0": "zero"}, "c": 1.23, "d": [1.25, 2.5]}',
            '{"a": "a4", "b": {"1": "one"}, "c": 1.23, "d": [1]}'])
        expected = {
            'a1': '{"a": "a1", "b": {"0": "zero", "3": "three", "6": "six"}, "c": 1.23, "d": [1.25, 3.75, 2.5]}',
            'a2': '{"a": "a2", "b": {"0": "zero", "6": "six"}, "c": 1.23, "d": [3.75, 2.5]}',
            'a3': '{"a": "a3", "b": {"0": "zero", "3": "three"}, "c": 1.23, "d": [1.25, 2.5]}',
            'a4': '{"a": "a4", "b": {"1": "one"}, "c": 1.23, "d": [1]}',
        }
        for a, j in expected.items():
            assert list(cql.execute(f"SELECT JSON * FROM {table} WHERE a = '{a}'")) == [(j,)]

# DEFAULT UNSET keeps a column missing from the JSON value; the default,
# DEFAULT NULL, deletes it. Here with a clustering key.
def test_json_default_unset(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'a text, b int, c int, d int, PRIMARY KEY (a, b)') as table:
        cql.execute(f"""INSERT INTO {table} JSON '{{"a": "abc", "b": 2, "c": 1}}'""")
        assert list(cql.execute(f"SELECT * FROM {table} WHERE a = 'abc'")) == [('abc', 2, 1, None)]
        cql.execute(f"""INSERT INTO {table} JSON '{{"a": "abc", "b": 2, "d": 5}}' DEFAULT UNSET""")
        assert list(cql.execute(f"SELECT * FROM {table} WHERE a = 'abc'")) == [('abc', 2, 1, 5)]
        cql.execute(f"""INSERT INTO {table} JSON '{{"a": "abc", "b": 2, "d": 4}}' DEFAULT NULL""")
        assert list(cql.execute(f"SELECT * FROM {table} WHERE a = 'abc'")) == [('abc', 2, None, 4)]

# An explicit null regular column is fine, but every primary key column,
# partition and clustering, must be present.
def test_json_insert_null(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'myid text, mytext text, mytext1 text, mytext2 text, '
            'PRIMARY KEY (myid, mytext)') as table:
        cql.execute(f"""INSERT INTO {table} JSON '{{"myid" : "id2", "mytext" : "text234", "mytext1" : "text235", "mytext2" : null}}'""")
        assert list(cql.execute(f"SELECT * FROM {table}")) == [('id2', 'text234', 'text235', None)]
        for bad in ['{}', '{"mytext" : "text234", "mytext1" : "text235", "mytext2" : null}',
                    '{"myid" : "id2", "mytext1" : "text235", "mytext2" : null}']:
            with pytest.raises(InvalidRequest):
                cql.execute(f"INSERT INTO {table} JSON '{bad}'")

# A tuple is a JSON list of exactly its element types.
def test_json_tuple(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'id int PRIMARY KEY, v tuple<int, text, float>') as table:
        cql.execute(f"""INSERT INTO {table} JSON '{{"id" : 7, "v": [5, "test123", 2.5]}}'""")
        assert list(cql.execute(f"SELECT * FROM {table}")) == [(7, (5, 'test123', f32(2.5)))]
        cql.execute(f"INSERT INTO {table} (id, v) VALUES (3, (5, 'test543', 4.5))")
        assert list(cql.execute(f"SELECT JSON * FROM {table} WHERE id = 3")) == [('{"id": 3, "v": [5, "test543", 4.5]}',)]
        for bad in ['[5, "test123", 2.5, 3]', '["test123", 5, 2.5]', '{"1": 5}']:
            with pytest.raises(InvalidRequest):
                cql.execute(f"""INSERT INTO {table} JSON '{{"id" : 7, "v": {bad}}}'""")

# A vector is a JSON list of exactly its dimension.
def test_json_vector(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'id int PRIMARY KEY, v vector<int, 3>') as table:
        cql.execute(f"""INSERT INTO {table} JSON '{{"id" : 7, "v": [5, 123, 25]}}'""")
        assert list(cql.execute(f"SELECT * FROM {table}")) == [(7, [5, 123, 25])]
        cql.execute(f"INSERT INTO {table} (id, v) VALUES (3, [5, 543, 45])")
        assert list(cql.execute(f"SELECT JSON * FROM {table} WHERE id = 3")) == [('{"id": 3, "v": [5, 543, 45]}',)]
        for bad in ['[5, 123, 25, 3]', '["test123", 5, 25]', '{"1" : 5}']:
            with pytest.raises(InvalidRequest):
                cql.execute(f"""INSERT INTO {table} JSON '{{"id" : 7, "v": {bad}}}'""")

# A UDT is a JSON object keyed by field name; a missing field is null.
# Cassandra 5.0 fails a tuple literal for a UDT with a ClassCastException.
@pytest.mark.parametrize("frozen", [True, False], ids=["frozen", "nonfrozen"])
def test_json_udt(cql, test_keyspace, frozen, cassandra_bug):
    with new_type(cql, test_keyspace, '(first int, second text, third float)') as typ:
        with new_test_table(cql, test_keyspace, f'id int PRIMARY KEY, v {f"frozen<{typ}>" if frozen else typ}') as table:
            cql.execute(f"""INSERT INTO {table} JSON '{{"id" : 7, "v": {{"first": 5, "third": 2.5, "second": "test123"}}}}'""")
            rows = list(cql.execute(f"SELECT * FROM {table}"))
            assert rows == [(7, (5, 'test123', f32(2.5)))]
            assert rows[0].v._fields == ('first', 'second', 'third')
            cql.execute(f"INSERT INTO {table} (id, v) VALUES (3, (5, 'test543', 4.5))")
            assert list(cql.execute(f"SELECT JSON * FROM {table} WHERE id = 3")) == [(
                '{"id": 3, "v": {"first": 5, "second": "test543", "third": 4.5}}',)]
            cql.execute(f'INSERT INTO {table} (id, v) VALUES (3, {{"first": 3, "third": 4.5}})')
            assert list(cql.execute(f"SELECT JSON * FROM {table} WHERE id = 3")) == [(
                '{"id": 3, "v": {"first": 3, "second": null, "third": 4.5}}',)]
            for bad in ['[5, "test123", 2.5, 3, 3]', '{"wrong": 5, "third": 2.5, "second": "test123"}',
                        '{"first": "hi", "third": 2.5, "second": "test123"}']:
                with pytest.raises(InvalidRequest):
                    cql.execute(f"""INSERT INTO {table} JSON '{{"id" : 7, "v": {bad}}}'""")
    # The CQL name below has a literal backslash-n. SELECT JSON prints a
    # case-sensitive field name in escaped quotes, so INSERT JSON can read it back.
    with new_type(cql, test_keyspace, r'("WeirdNameThatNeedsEscaping\n,)" int)') as typ:
        with new_test_table(cql, test_keyspace, f'id int PRIMARY KEY, v {f"frozen<{typ}>" if frozen else typ}') as table:
            cql.execute(f"INSERT INTO {table} (id, v) VALUES (1, (7))")
            assert list(cql.execute(f"SELECT JSON * FROM {table} WHERE id = 1")) == [(
                r'{"id": 1, "v": {"\"WeirdNameThatNeedsEscaping\\n,)\"": 7}}',)]

# fromJson() of a list of UDTs with decimal and varint fields. Reproduces #4348.
def test_unpack_decimal(cql, test_keyspace):
    with new_type(cql, test_keyspace, '(d1 decimal, d2 varint, d3 int)') as typ:
        with new_test_table(cql, test_keyspace, f'id int PRIMARY KEY, ds list<frozen<{typ}>>') as table:
            cql.execute(f"""UPDATE {table} SET ds = fromJson('[{{"d1":1,"d2":2,"d3":3}}]') WHERE id = 1""")
            rows = list(cql.execute(f"SELECT * FROM {table} WHERE id = 1"))
            assert rows == [(1, [(Decimal('1'), 2, 3)])]
            assert rows[0].ds[0].d1.as_tuple() == Decimal('1').as_tuple()
