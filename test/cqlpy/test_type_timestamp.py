# Copyright 2022-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

#############################################################################
# Tests involving the "timestamp" column type.
#
# Please do not confuse the "timestamp" column type tested here, with the
# unrelated concept of the "timestamp" of a write (the "USING TIMESTAMP").
# That latter concept is tested in test_timestamp.py, not here.
#############################################################################

from .util import new_test_table, unique_key_int
from datetime import datetime
from cassandra.protocol import InvalidRequest
import pytest

@pytest.fixture(scope="module")
def table1(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int primary key, t timestamp") as table:
        yield table

@pytest.fixture(scope="module")
def table2(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int, c int, t timestamp, primary key (p,c)") as table:
        yield table

# According to the Cassandra documentation, a timestamp is a 64-bit integer
# "representing a number of milliseconds since the standard base time known
# as the epoch". This underlying "number" can be stored into a timestamp
# column by writing an integer directly to it, and later the number can be
# extracted during select with the built-in tounixtimestamp() function.
#
# In issue #11588, a user who mistakenly used a microsecond count reported
# that the write was successful, but then the read failed reporting that
# "timestamp is out of range. Must be in milliseconds since epoch".
# This is wrong and unhelpful beahvior, and the following test reproduces
# it. Cassandra currently allows the out-of-range number to be both written
# and then read - so that is the Cassandra-compatible approach - but
# arguably a more correct and useful behavior would be to fail the write
# up-front, even before reaching the read.
@pytest.mark.xfail(reason="issue #11588")
def test_type_timestamp_overflow(cql, table1):
    p = unique_key_int()
    t = 1667215862 * 1000000
    # t is out of the normal range for milliseconds since the epoch (it
    # was calculated as microseconds since the epoch), but Cassandra allows
    # to write it. Scylla may decide in the future to fail this write (in
    # which case this test should be changed to accept both options, or
    # be marked scylla_only), but passing the write and failing the read
    # (as in #11588) is a bug.
    cql.execute(f"INSERT INTO {table1} (p, t) VALUES ({p}, {t})")
    assert list(cql.execute(f"SELECT tounixtimestamp(t) from {table1} where p = {p}")) == [(t,)]

# Check that setting a timestamp to a reasonable number of milliseconds
# since the epoch, we can read it back properly: We can read the same
# number back using tounixtimestamp(), and also the Python driver can
# convert the timestamp to a Python datetime object as expect.
def test_type_timestamp_select(cql, table1):
    p = unique_key_int()
    t = 1667215862123
    cql.execute(f"INSERT INTO {table1} (p, t) VALUES ({p}, {t})")
    assert list(cql.execute(f"SELECT tounixtimestamp(t) from {table1} where p = {p}")) == [(t,)]
    assert list(cql.execute(f"SELECT t from {table1} where p = {p}")) == [(datetime(2022, 10, 31, 11, 31, 2, 123000),)]

# Above we created a timestamp value from an integer. The documentation also
# says that it can be assigned a string, and that this string uses a ISO 8601
# date, with an RFC 8222 4-digit time zone specification.
# Check that the various variations of this format indeed work.
def test_type_timestamp_from_string(cql, table1):
    p = unique_key_int()
    # Some example valid timestamp formats, taken from the documentation
    # https://docs.scylladb.com/stable/cql/types.html#timestamps:
    cql.execute(f"INSERT INTO {table1} (p, t) VALUES ({p}, '2011-02-03 04:05+0000')")
    assert list(cql.execute(f"SELECT t from {table1} where p = {p}")) == [(datetime(2011, 2, 3, 4, 5, 0, 0),)]
    cql.execute(f"INSERT INTO {table1} (p, t) VALUES ({p}, '2011-02-03 04:05:12+0000')")
    assert list(cql.execute(f"SELECT t from {table1} where p = {p}")) == [(datetime(2011, 2, 3, 4, 5, 12, 0),)]
    cql.execute(f"INSERT INTO {table1} (p, t) VALUES ({p}, '2011-02-03 04:05:12.345+0000')")
    assert list(cql.execute(f"SELECT t from {table1} where p = {p}")) == [(datetime(2011, 2, 3, 4, 5, 12, 345000),)]
    cql.execute(f"INSERT INTO {table1} (p, t) VALUES ({p}, '2011-02-03T05:06:17.123+0000')")
    assert list(cql.execute(f"SELECT t from {table1} where p = {p}")) == [(datetime(2011, 2, 3, 5, 6, 17, 123000),)]
    cql.execute(f"INSERT INTO {table1} (p, t) VALUES ({p}, '2011-02-03+0000')")
    assert list(cql.execute(f"SELECT t from {table1} where p = {p}")) == [(datetime(2011, 2, 3, 0, 0, 0, 0),)]
    # As noticed in issue #20501, Instead of +0000 the strings "UTC", "GMT" and "z" are also allowed timezones.
    cql.execute(f"INSERT INTO {table1} (p, t) VALUES ({p}, '2011-02-03 UTC')")
    assert list(cql.execute(f"SELECT t from {table1} where p = {p}")) == [(datetime(2011, 2, 3, 0, 0, 0, 0),)]
    cql.execute(f"INSERT INTO {table1} (p, t) VALUES ({p}, '2011-02-03 GMT')")
    assert list(cql.execute(f"SELECT t from {table1} where p = {p}")) == [(datetime(2011, 2, 3, 0, 0, 0, 0),)]
    cql.execute(f"INSERT INTO {table1} (p, t) VALUES ({p}, '2011-02-03z')")
    assert list(cql.execute(f"SELECT t from {table1} where p = {p}")) == [(datetime(2011, 2, 3, 0, 0, 0, 0),)]
    cql.execute(f"INSERT INTO {table1} (p, t) VALUES ({p}, '2011-02-03Z')")
    assert list(cql.execute(f"SELECT t from {table1} where p = {p}")) == [(datetime(2011, 2, 3, 0, 0, 0, 0),)]
    # Dropping the timezone string +0000 is allowed, but results in an unknown
    # timezone (the on the machine running Scylla), so we don't know how to
    # check the correctness of the result. But at least the insert should
    # succeed and not result in InvalidRequest.
    cql.execute(f"INSERT INTO {table1} (p, t) VALUES ({p}, '2011-02-03 04:05:12.345')")
    # An invalid format for the timestamp should result in InvalidRequest:
    with pytest.raises(InvalidRequest):
        cql.execute(f"INSERT INTO {table1} (p, t) VALUES ({p}, 'an invalid timestamp')")

# Check that a string with an hour, minute, second or time zone offset that is
# out of range is an error, and doesn't silently become a different time.
# Reproduces SCYLLADB-7959.
@pytest.mark.parametrize('t', [
    '2011-02-03T25:00:00Z',
    '2011-02-03T100:00Z',
    '2011-02-03T10:60Z',
    '2011-02-03T10:61:00Z',
    '2011-02-03T10:10:60Z',
    # 24:00:00 is allowed (see the next test), but no later time is.
    '2011-02-03T24:00:01Z',
    '2011-02-03T24:01Z',
    '2011-02-03T24:00:00.001Z',
    '2011-02-03T10:00+25:00',
    '2011-02-03T10:00-2500',
    '2011-02-03T10:00+18:01',
    '2011-02-03T10:00-19',
    '2011-02-03T10:00+1260',
    # The colon must be followed by minutes.
    '2011-02-03T10:00+01:',
])
def test_type_timestamp_from_string_out_of_range(cql, table1, t):
    p = unique_key_int()
    with pytest.raises(InvalidRequest, match='nable to parse'):
        cql.execute(f"INSERT INTO {table1} (p, t) VALUES ({p}, '{t}')")

# Check the largest values that are in range. The time 24:00 is the end of the
# day, so it is the same as 00:00 of the next day.
@pytest.mark.parametrize('t,expected', [
    ('2011-02-03T23:59:59.999Z', datetime(2011, 2, 3, 23, 59, 59, 999000)),
    ('2011-02-03T24:00Z', datetime(2011, 2, 4)),
    ('2011-02-28T24:00:00.000Z', datetime(2011, 3, 1)),
    ('2011-02-03T10:00+18:00', datetime(2011, 2, 2, 16, 0)),
    ('2011-02-03T10:00-1800', datetime(2011, 2, 4, 4, 0)),
    ('2011-02-03T10:00+0059', datetime(2011, 2, 3, 9, 1)),
])
def test_type_timestamp_from_string_largest_in_range(cql, table1, t, expected):
    p = unique_key_int()
    cql.execute(f"INSERT INTO {table1} (p, t) VALUES ({p}, '{t}')")
    assert list(cql.execute(f'SELECT t FROM {table1} WHERE p = {p}')) == [(expected,)]

# Check that a month or a day that doesn't exist is an error.
@pytest.mark.parametrize('t', ['2011-13-01Z', '2011-00-01T10:00Z', '2011-01-00Z', '2011-01-32T10:00Z'])
def test_type_timestamp_from_string_invalid_date(cql, table1, t):
    p = unique_key_int()
    with pytest.raises(InvalidRequest, match='nable to parse'):
        cql.execute(f"INSERT INTO {table1} (p, t) VALUES ({p}, '{t}')")

# If the month has fewer than 31 days, Cassandra silently replaces days up to
# 31 by the last day of the month, so '2011-02-30' becomes February 28th. This
# is a Cassandra bug, CASSANDRA-22010.
@pytest.mark.parametrize('t', ['2011-02-29Z', '2011-02-30T10:00Z', '2011-04-31Z'])
def test_type_timestamp_from_string_day_not_in_month(cql, table1, cassandra_bug, t):
    p = unique_key_int()
    with pytest.raises(InvalidRequest, match='nable to parse'):
        cql.execute(f"INSERT INTO {table1} (p, t) VALUES ({p}, '{t}')")

# Scylla allows extra spaces around the timezone name in a timestamp string,
# but Cassandra doesn't ("Unable to parse a date/time"), so this test is
# Scylla-only.
def test_type_timestamp_from_string_extra_spaces(cql, table1, scylla_only):
    p = unique_key_int()
    cql.execute(f"INSERT INTO {table1} (p, t) VALUES ({p}, '2011-02-03  Z ')")
    assert list(cql.execute(f"SELECT t from {table1} where p = {p}")) == [(datetime(2011, 2, 3, 0, 0, 0, 0),)]

# The timestamp column type has millisecond resolution. What happens if we
# assign a string to a timestamp column which attempts to specify a time
# with too many digits of precision? In Cassandra, the extra digits are
# silently truncated. In Scylla, it's an error with somewhat obscure wording:
#  "marshaling error: unable to parse date '2011-02-03 04:05:12.345678+0000':
#   marshaling error: Milliseconds length exceeds expected (6)"
# For now, let's accept Scylla's error handling as the better approach, so
# mark this test cassandra_bug.
def test_type_timestamp_from_string_overprecise(cql, table1, cassandra_bug):
    p = unique_key_int()
    with pytest.raises(InvalidRequest):
        cql.execute(f"INSERT INTO {table1} (p, t) VALUES ({p}, '2011-02-03 04:05:12.345678+0000')")
        assert list(cql.execute(f"SELECT t from {table1} where p = {p}")) == [(datetime(2011, 2, 3, 4, 5, 12, 345000),)]

# Check that filtering expressions of timestamps - equality and inequality
# checks - work as expected
def test_type_timestamp_comparison(cql, table2):
    p = unique_key_int()
    cql.execute(f"INSERT INTO {table2} (p, c, t) VALUES ({p}, 1, '2011-02-03 04:05:12.345+0000')")
    assert list(cql.execute(f"SELECT c from {table2} where p = {p} and t = '2011-02-03 04:05:12.345+0000' ALLOW FILTERING")) == [(1,)]
    assert list(cql.execute(f"SELECT c from {table2} where p = {p} and t = '2012-02-03 04:05:12.345+0000' ALLOW FILTERING")) == []
    assert list(cql.execute(f"SELECT c from {table2} where p = {p} and t < '2011-02-04+0000' ALLOW FILTERING")) == [(1,)]
    assert list(cql.execute(f"SELECT c from {table2} where p = {p} and t < '2011-02-03+0000' ALLOW FILTERING")) == []
    assert list(cql.execute(f"SELECT c from {table2} where p = {p} and t > '2011-02-03+0000' ALLOW FILTERING")) == [(1,)]
    assert list(cql.execute(f"SELECT c from {table2} where p = {p} and t > '2011-02-04+0000' ALLOW FILTERING")) == []
    assert list(cql.execute(f"SELECT c from {table2} where p = {p} and t <= '2011-02-03 04:05:12.345+0000' ALLOW FILTERING")) == [(1,)]
    assert list(cql.execute(f"SELECT c from {table2} where p = {p} and t < '2011-02-03 04:05:12.345+0000' ALLOW FILTERING")) == []
    assert list(cql.execute(f"SELECT c from {table2} where p = {p} and t >= '2011-02-03 04:05:12.345+0000' ALLOW FILTERING")) == [(1,)]
    assert list(cql.execute(f"SELECT c from {table2} where p = {p} and t > '2011-02-03 04:05:12.345+0000' ALLOW FILTERING")) == []

# Cassandra 4 added the feature of arithmetic between values in general, and
# timestamps in particular (to which durations can be added). Scylla used to
# be missing this feature - see #2693, #2694 and their many duplicates.
@pytest.mark.xfail(reason="issue #2693, #2694")
def test_type_timestamp_arithmetic(cql, table2):
    p = unique_key_int()
    cql.execute(f"INSERT INTO {table2} (p, c, t) VALUES ({p}, 1, '2011-02-03 04:05:12.345+0000')")
    assert list(cql.execute(f"SELECT c from {table2} where p = {p} and t > '2011-02-03 04:05:12.345+0000' - 1d ALLOW FILTERING")) == [(1,)]
    assert list(cql.execute(f"SELECT c from {table2} where p = {p} and t = '2011-02-03 05:05:12.345+0000' - 1h ALLOW FILTERING")) == [(1,)]
