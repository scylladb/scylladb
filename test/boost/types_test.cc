/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <string_view>
#include "test/lib/scylla_test_case.hh"
#include <seastar/net/inet_address.hh>
#include "utils/UUID_gen.hh"
#include <seastar/net/ip.hh>
#include <boost/multiprecision/cpp_int.hpp>
#include "types/types.hh"
#include "types/tuple.hh"
#include "keys/compound.hh"
#include "db/marshal/type_parser.hh"
#include "cql3/cql3_type.hh"
#include "utils/big_decimal.hh"
#include "utils/chunked_string.hh"
#include "utils/managed_bytes.hh"
#include "types/json_utils.hh"
#include "types/map.hh"
#include "types/list.hh"
#include "types/set.hh"
#include "types/user.hh"
#include "types/vector.hh"
#include "test/lib/exception_utils.hh"
#include "test/lib/test_utils.hh"

using namespace std::literals::chrono_literals;
using namespace std::literals::string_view_literals;

void test_parsing_fails(const shared_ptr<const abstract_type>& type, sstring str)
{
    try {
        type->from_string(str);
        BOOST_FAIL(format("Parsing of '{}' should have failed", str));
    } catch (const marshal_exception& e) {
        // expected
    }
}

BOOST_AUTO_TEST_CASE(test_value_cast) {
    BOOST_REQUIRE_EXCEPTION(value_cast<uint32_t>(data_value(int32_t(42))), std::bad_cast,
            exception_predicate::message_equals("std::bad_cast"));

    data_value dv(sstring("foo"));
    const sstring& v1 = value_cast<sstring>(dv);
    BOOST_REQUIRE_EQUAL(v1, "foo");
    sstring v2 = value_cast<sstring>(std::move(dv));
    BOOST_REQUIRE_EQUAL(v2, "foo");
    BOOST_REQUIRE_EQUAL(v1, "");
}

BOOST_AUTO_TEST_CASE(test_null_is_not_empty) {
    data_value empty(sstring(""));
    data_value null = data_value::make_null(utf8_type);
    BOOST_REQUIRE(empty != null);
}

BOOST_AUTO_TEST_CASE(test_has_artificial_empty_value) {
    auto udt = user_type_impl::get_instance("ks", to_bytes("ut"), {to_bytes("a")}, {int32_type}, false);
    struct row {
        data_type type;
        bool has_empty;
        bool deserialize_throws;
        // The native value an empty buffer deserializes to, for types with has_empty.
        std::optional<data_value> empty_value = std::nullopt;
    };
    auto tuple_type = tuple_type_impl::get_instance({int32_type, utf8_type});
    const std::vector<row> expected = {
        {bytes_type, true, false, data_value(bytes())},
        {utf8_type, true, false, data_value(sstring())},
        {ascii_type, true, false, data_value(ascii_native_type{sstring()})},
        {empty_type, true, false, data_value(empty_type_representation())},
        {tuple_type, true, false, make_tuple_value(tuple_type, {data_value::make_null(int32_type), data_value::make_null(utf8_type)})},
        {udt, true, false, make_user_value(udt, {data_value::make_null(int32_type)})},
        {reversed_type_impl::get_instance(bytes_type), true, false, data_value(bytes())},
        {int32_type, false, false},
        {uuid_type, false, false},
        {timestamp_type, false, false},
        {boolean_type, false, false},
        {duration_type, false, false},
        {decimal_type, false, false},
        {varint_type, false, false},
        {inet_addr_type, false, false},
        {reversed_type_impl::get_instance(int32_type), false, false},
        {counter_type, false, true},
        {list_type_impl::get_instance(int32_type, true), false, true},
        {set_type_impl::get_instance(int32_type, true), false, true},
        {map_type_impl::get_instance(int32_type, int32_type, true), false, true},
        {vector_type_impl::get_instance(int32_type, 3), false, true},
    };
    for (const auto& [type, has_empty, deserialize_throws, empty_value] : expected) {
        BOOST_TEST_CONTEXT(type->name()) {
            BOOST_REQUIRE_EQUAL(type->has_artificial_empty_value(), !has_empty);
            if (deserialize_throws) {
                BOOST_REQUIRE_THROW(type->deserialize(bytes_view()), std::exception);
            } else {
                auto v = type->deserialize(bytes_view());
                if (has_empty) {
                    BOOST_REQUIRE(empty_value);
                    BOOST_REQUIRE(v == *empty_value);
                }
            }
        }
    }
}

BOOST_AUTO_TEST_CASE(test_null_data_value_to_parsable_string) {
    auto null_utf8 = data_value::make_null(utf8_type);
    BOOST_REQUIRE_EQUAL(null_utf8.to_parsable_string(), "null");

    auto null_int = data_value::make_null(int32_type);
    BOOST_REQUIRE_EQUAL(null_int.to_parsable_string(), "null");

    auto null_list = data_value::make_null(list_type_impl::get_instance(int32_type, true));
    BOOST_REQUIRE_EQUAL(null_list.to_parsable_string(), "null");

    auto null_map = data_value::make_null(map_type_impl::get_instance(utf8_type, int32_type, true));
    BOOST_REQUIRE_EQUAL(null_map.to_parsable_string(), "null");
}

BOOST_AUTO_TEST_CASE(test_bytes_type_string_conversions) {
    BOOST_REQUIRE(bytes_type->equal(bytes_type->from_string("616263646566"), bytes_type->decompose(data_value(bytes{"abcdef"}))));
}

BOOST_AUTO_TEST_CASE(test_byte_type_string_conversions) {
    BOOST_REQUIRE(byte_type->equal(byte_type->from_string("123"), byte_type->decompose(int8_t(123))));
    BOOST_REQUIRE_EQUAL(byte_type->to_string(byte_type->decompose(int8_t(123))), "123");

    BOOST_REQUIRE(byte_type->equal(byte_type->from_string("12"), byte_type->decompose(int8_t(12))));
    BOOST_REQUIRE(byte_type->equal(byte_type->from_string("0012"), byte_type->decompose(int8_t(12))));
    BOOST_REQUIRE(byte_type->equal(byte_type->from_string("+12"), byte_type->decompose(int8_t(12))));
    BOOST_REQUIRE_EQUAL(byte_type->to_string(byte_type->decompose(int8_t(12))), "12");
    BOOST_REQUIRE(byte_type->equal(byte_type->from_string("-12"), byte_type->decompose(int8_t(-12))));
    BOOST_REQUIRE_EQUAL(byte_type->to_string(byte_type->decompose(int8_t(-12))), "-12");

    BOOST_REQUIRE(byte_type->equal(byte_type->from_string("0"), byte_type->decompose(int8_t(0))));
    BOOST_REQUIRE(byte_type->equal(byte_type->from_string("-0"), byte_type->decompose(int8_t(0))));
    BOOST_REQUIRE(byte_type->equal(byte_type->from_string("+0"), byte_type->decompose(int8_t(0))));
    BOOST_REQUIRE_EQUAL(byte_type->to_string(byte_type->decompose(int8_t(0))), "0");

    BOOST_REQUIRE(byte_type->equal(byte_type->from_string("-128"), byte_type->decompose(int8_t(-128))));
    BOOST_REQUIRE_EQUAL(byte_type->to_string(byte_type->decompose((int8_t(-128)))), "-128");

    BOOST_REQUIRE(byte_type->equal(byte_type->from_string("127"), byte_type->decompose(int8_t(127))));
    BOOST_REQUIRE_EQUAL(byte_type->to_string(byte_type->decompose(int8_t(127))), "127");

    test_parsing_fails(byte_type, "asd");
    test_parsing_fails(byte_type, "-129");
    test_parsing_fails(byte_type, "128");

    BOOST_REQUIRE_EQUAL(byte_type->to_string(bytes()), "");
}

BOOST_AUTO_TEST_CASE(test_ascii_type_string_conversions) {
    BOOST_REQUIRE(ascii_type->equal(ascii_type->from_string("ascii"), ascii_type->decompose("ascii")));
    BOOST_REQUIRE_EQUAL(ascii_type->to_string(ascii_type->decompose("ascii")), "ascii");

    test_parsing_fails(ascii_type, "¡Hola!");
}

BOOST_AUTO_TEST_CASE(test_short_type_string_conversions) {
    BOOST_REQUIRE(short_type->equal(short_type->from_string("12345"), short_type->decompose(int16_t(12345))));
    BOOST_REQUIRE_EQUAL(short_type->to_string(short_type->decompose(int16_t(12345))), "12345");

    BOOST_REQUIRE(short_type->equal(short_type->from_string("12"), short_type->decompose(int16_t(12))));
    BOOST_REQUIRE(short_type->equal(short_type->from_string("0012"), short_type->decompose(int16_t(12))));
    BOOST_REQUIRE(short_type->equal(short_type->from_string("+12"), short_type->decompose(int16_t(12))));
    BOOST_REQUIRE_EQUAL(short_type->to_string(short_type->decompose(int16_t(12))), "12");
    BOOST_REQUIRE(short_type->equal(short_type->from_string("-12"), short_type->decompose(int16_t(-12))));
    BOOST_REQUIRE_EQUAL(short_type->to_string(short_type->decompose(int16_t(-12))), "-12");

    BOOST_REQUIRE(short_type->equal(short_type->from_string("0"), short_type->decompose(int16_t(0))));
    BOOST_REQUIRE(short_type->equal(short_type->from_string("-0"), short_type->decompose(int16_t(0))));
    BOOST_REQUIRE(short_type->equal(short_type->from_string("+0"), short_type->decompose(int16_t(0))));
    BOOST_REQUIRE_EQUAL(short_type->to_string(short_type->decompose(int16_t(0))), "0");

    BOOST_REQUIRE(short_type->equal(short_type->from_string("-32768"), short_type->decompose(int16_t(-32768))));
    BOOST_REQUIRE_EQUAL(short_type->to_string(short_type->decompose((int16_t(-32768)))), "-32768");

    BOOST_REQUIRE(short_type->equal(short_type->from_string("32677"), short_type->decompose(int16_t(32677))));
    BOOST_REQUIRE_EQUAL(short_type->to_string(short_type->decompose(int16_t(32677))), "32677");

    test_parsing_fails(short_type, "asd");
    test_parsing_fails(short_type, "-32769");
    test_parsing_fails(short_type, "32768");

    BOOST_REQUIRE_EQUAL(short_type->to_string(bytes()), "");
}

BOOST_AUTO_TEST_CASE(test_int32_type_string_conversions) {
    BOOST_REQUIRE(int32_type->equal(int32_type->from_string("1234567890"), int32_type->decompose(1234567890)));
    BOOST_REQUIRE_EQUAL(int32_type->to_string(int32_type->decompose(1234567890)), "1234567890");

    BOOST_REQUIRE(int32_type->equal(int32_type->from_string("12"), int32_type->decompose(12)));
    BOOST_REQUIRE(int32_type->equal(int32_type->from_string("0012"), int32_type->decompose(12)));
    BOOST_REQUIRE(int32_type->equal(int32_type->from_string("+12"), int32_type->decompose(12)));
    BOOST_REQUIRE_EQUAL(int32_type->to_string(int32_type->decompose(12)), "12");
    BOOST_REQUIRE(int32_type->equal(int32_type->from_string("-12"), int32_type->decompose(-12)));
    BOOST_REQUIRE_EQUAL(int32_type->to_string(int32_type->decompose(-12)), "-12");

    BOOST_REQUIRE(int32_type->equal(int32_type->from_string("0"), int32_type->decompose(0)));
    BOOST_REQUIRE(int32_type->equal(int32_type->from_string("-0"), int32_type->decompose(0)));
    BOOST_REQUIRE(int32_type->equal(int32_type->from_string("+0"), int32_type->decompose(0)));
    BOOST_REQUIRE_EQUAL(int32_type->to_string(int32_type->decompose(0)), "0");

    BOOST_REQUIRE(int32_type->equal(int32_type->from_string("-2147483648"), int32_type->decompose((int32_t)-2147483648)));
    BOOST_REQUIRE_EQUAL(int32_type->to_string(int32_type->decompose((int32_t)-2147483648)), "-2147483648");

    BOOST_REQUIRE(int32_type->equal(int32_type->from_string("2147483647"), int32_type->decompose((int32_t)2147483647)));
    BOOST_REQUIRE_EQUAL(int32_type->to_string(int32_type->decompose((int32_t)2147483647)), "2147483647");

    test_parsing_fails(int32_type, "asd");
    test_parsing_fails(int32_type, "-2147483649");
    test_parsing_fails(int32_type, "2147483648");
    test_parsing_fails(int32_type, "2147483648123");

    BOOST_REQUIRE_EQUAL(int32_type->to_string(bytes()), "");
}

BOOST_AUTO_TEST_CASE(test_long_type_string_conversions) {
    BOOST_REQUIRE_EQUAL(long_type->to_string(long_type->decompose(int64_t(42))), "42");
}

BOOST_AUTO_TEST_CASE(test_timeuuid_type_string_conversions) {
    auto now = utils::UUID_gen::get_time_UUID();
    BOOST_REQUIRE(timeuuid_type->equal(timeuuid_type->from_string(fmt::to_string(now)), timeuuid_type->decompose(now)));
    auto uuid = utils::UUID(sstring("d2177dd0-eaa2-11de-a572-001b779c76e3"));
    BOOST_REQUIRE(timeuuid_type->equal(timeuuid_type->from_string("D2177dD0-EAa2-11de-a572-001B779C76e3"), timeuuid_type->decompose(uuid)));

    test_parsing_fails(timeuuid_type, "something");
    test_parsing_fails(timeuuid_type, "D2177dD0-EAa2-11de-a572-001B779C76e3a");
    test_parsing_fails(timeuuid_type, "D2177dD0-EAa2-11de-a572001-B779C76e3");
    test_parsing_fails(timeuuid_type, "D2177dD0EAa211dea572001B779C76e3");
    test_parsing_fails(timeuuid_type, fmt::to_string(utils::make_random_uuid()));
}

BOOST_AUTO_TEST_CASE(test_simple_date_type_string_conversions) {
    BOOST_REQUIRE(simple_date_type->equal(simple_date_type->from_string("1970-01-01"), serialized(simple_date_native_type{0x80000000})));
    BOOST_REQUIRE_EQUAL(simple_date_type->to_string(serialized(simple_date_native_type{0x80000000})), "1970-01-01");

    BOOST_REQUIRE(simple_date_type->equal(simple_date_type->from_string("-5877641-06-23"), serialized(simple_date_native_type{0x00000000})));
    BOOST_REQUIRE_EQUAL(simple_date_type->to_string(serialized(simple_date_native_type{0x00000000})), "-5877641-06-23");

    BOOST_REQUIRE(simple_date_type->equal(simple_date_type->from_string("5881580-07-11"), serialized(simple_date_native_type{0xffffffff})));
    BOOST_REQUIRE_EQUAL(simple_date_type->to_string(serialized(simple_date_native_type{0xffffffff})), "5881580-07-11");

    test_parsing_fails(simple_date_type, "something");
    test_parsing_fails(simple_date_type, "-5877641-06-22");
    test_parsing_fails(simple_date_type, "5881580-07-12");
}

BOOST_AUTO_TEST_CASE(test_time_type_string_conversions) {
    BOOST_REQUIRE(time_type->equal(time_type->from_string("12:34:56"), time_type->decompose(int64_t(45296000000000))));
    BOOST_REQUIRE_EQUAL(time_type->to_string(time_type->decompose(int64_t(45296000000000))), "12:34:56.000000000");

    BOOST_REQUIRE(time_type->equal(time_type->from_string("12:34:56.000000000"), time_type->decompose(int64_t(45296000000000))));
    BOOST_REQUIRE_EQUAL(time_type->to_string(time_type->decompose(int64_t(45296000000000))), "12:34:56.000000000");

    BOOST_REQUIRE(time_type->equal(time_type->from_string("12:34:56.123456789"), time_type->decompose(int64_t(45296123456789))));
    BOOST_REQUIRE_EQUAL(time_type->to_string(time_type->decompose(int64_t(45296123456789))), "12:34:56.123456789");

    BOOST_REQUIRE(time_type->equal(time_type->from_string("00:00:00.000000000"), time_type->decompose(int64_t(0x00000000))));
    BOOST_REQUIRE_EQUAL(time_type->to_string(time_type->decompose(int64_t(0x00000000))), "00:00:00.000000000");

    BOOST_REQUIRE(time_type->equal(time_type->from_string("23:59:59.999999999"), time_type->decompose(int64_t(86399999999999))));
    BOOST_REQUIRE_EQUAL(time_type->to_string(time_type->decompose(int64_t(86399999999999))), "23:59:59.999999999");

    BOOST_REQUIRE(time_type->equal(time_type->from_string("-00:00:00.000000000"), time_type->decompose(int64_t(0x00000000))));
    BOOST_REQUIRE(time_type->equal(time_type->from_string("-00:00:00.000000001"), time_type->decompose(int64_t(0x00000001))));

    test_parsing_fails(time_type, "something");
    test_parsing_fails(time_type, "00:00");
    test_parsing_fails(time_type, "24:00:00.000000000");
    test_parsing_fails(time_type, "-01:00:00.0000000000");
    test_parsing_fails(time_type, "00:-01:00.0000000000");
    test_parsing_fails(time_type, "00:00:-10.0000000000");
    test_parsing_fails(time_type, "00:00:00.-0000000001");
    // Non-numeric or out-of-range components, which std::stol() rejects
    test_parsing_fails(time_type, "x:00:00");
    test_parsing_fails(time_type, "00:00:x");
    test_parsing_fails(time_type, "99999999999999999999:00:00");
}


BOOST_AUTO_TEST_CASE(test_duration_type_string_conversions) {
    // See `duration_test.cc` for more conversion tests.
    BOOST_REQUIRE(duration_type->equal(duration_type->from_string("1y3mo5m2s"),
                                       duration_type->decompose(cql_duration("1y3mo5m2s"))));
}

BOOST_AUTO_TEST_CASE(test_uuid_type_comparison) {
    auto uuid1 = uuid_type->decompose(utils::UUID(sstring("ad4d3770-7a50-11e6-ac4d-000000000003")));
    auto uuid2 = uuid_type->decompose(utils::UUID(sstring("c512ba10-7a50-11e6-ac4d-000000000003")));
    
    BOOST_REQUIRE_EQUAL(true, uuid_type->less(uuid1, uuid2));
    BOOST_REQUIRE_EQUAL(false, uuid_type->less(uuid2, uuid1));
}

BOOST_AUTO_TEST_CASE(test_uuid_type_string_conversions) {
    auto now = utils::UUID_gen::get_time_UUID();
    BOOST_REQUIRE(uuid_type->equal(uuid_type->from_string(fmt::to_string(now)), uuid_type->decompose(now)));
    auto random = utils::make_random_uuid();
    BOOST_REQUIRE(uuid_type->equal(uuid_type->from_string(fmt::to_string(random)), uuid_type->decompose(random)));
    auto uuid = utils::UUID(sstring("d2177dd0-eaa2-11de-a572-001b779c76e3"));
    BOOST_REQUIRE(uuid_type->equal(uuid_type->from_string("D2177dD0-EAa2-11de-a572-001B779C76e3"), uuid_type->decompose(uuid)));

    test_parsing_fails(uuid_type, "something");
    test_parsing_fails(uuid_type, "D2177dD0-EAa2-11de-a572-001B779C76e3a");
    test_parsing_fails(uuid_type, "D2177dD0-EAa2-11de-a572001-B779C76e3");
    test_parsing_fails(uuid_type, "D2177dD0EAa211dea572001B779C76e3");
}

BOOST_AUTO_TEST_CASE(test_inet_type_string_conversions) {
    net::inet_address addr("127.0.0.1");
    BOOST_REQUIRE(inet_addr_type->equal(inet_addr_type->from_string("127.0.0.1"), inet_addr_type->decompose(addr)));

    test_parsing_fails(inet_addr_type, "something");
    test_parsing_fails(inet_addr_type, "300.127.127.127");
    test_parsing_fails(inet_addr_type, "127-127.127.127");
    test_parsing_fails(inet_addr_type, "127.127.127.127.127");
}

void test_timestamp_like_string_conversions(data_type timestamp_type) {
    timestamp_type->from_string("now");
    db_clock::time_point tp(db_clock::duration(1435881600000));
    BOOST_REQUIRE(timestamp_type->equal(timestamp_type->from_string("1435881600000"), timestamp_type->decompose(tp)));
    BOOST_REQUIRE(timestamp_type->equal(timestamp_type->from_string("2015-07-03+0000"), timestamp_type->decompose(tp)));
    BOOST_REQUIRE(timestamp_type->equal(timestamp_type->from_string("2015-07-03-00"), timestamp_type->decompose(tp)));
    BOOST_REQUIRE(timestamp_type->equal(timestamp_type->from_string("2015-07-03 00:00+0000"), timestamp_type->decompose(tp)));
    BOOST_REQUIRE(timestamp_type->equal(timestamp_type->from_string("2015-07-03 01:00:00+0000"), timestamp_type->decompose(tp + 1h)));
    BOOST_REQUIRE(timestamp_type->equal(timestamp_type->from_string("2015-07-03 01:02:03.123+0000"), timestamp_type->decompose(tp + 123ms + 1h + 2min + 3s)));
    BOOST_REQUIRE(timestamp_type->equal(timestamp_type->from_string("2015-7-3 1:2:3.123+0000"), timestamp_type->decompose(tp + 123ms + 1h + 2min + 3s)));
    BOOST_REQUIRE(timestamp_type->equal(timestamp_type->from_string("2015-007-003 001:002:003.123+0000"), timestamp_type->decompose(tp + 123ms + 1h + 2min + 3s)));
    BOOST_REQUIRE(timestamp_type->equal(timestamp_type->from_string("2015-007-003 001:002:003.1+0000"), timestamp_type->decompose(tp + 100ms + 1h + 2min + 3s)));
    BOOST_REQUIRE(timestamp_type->equal(timestamp_type->from_string("2015-07-03 12:30:00+1230"), timestamp_type->decompose(tp)));
    BOOST_REQUIRE(timestamp_type->equal(timestamp_type->from_string("2015-07-03 12:00:00+12"), timestamp_type->decompose(tp)));
    BOOST_REQUIRE(timestamp_type->equal(timestamp_type->from_string("2015-07-03 12:30:00+12:30"), timestamp_type->decompose(tp)));
    BOOST_REQUIRE(timestamp_type->equal(timestamp_type->from_string("2015-07-02 23:00-0100"), timestamp_type->decompose(tp)));
    BOOST_REQUIRE(timestamp_type->equal(timestamp_type->from_string("2015-07-03T00:00+0000"), timestamp_type->decompose(tp)));
    BOOST_REQUIRE(timestamp_type->equal(timestamp_type->from_string("2015-07-03T01:00:00+0000"), timestamp_type->decompose(tp + 1h)));
    BOOST_REQUIRE(timestamp_type->equal(timestamp_type->from_string("2015-07-03t00:00:00z"), timestamp_type->decompose(tp)));
    BOOST_REQUIRE(timestamp_type->equal(timestamp_type->from_string("2015-07-03T00:00:00Z"), timestamp_type->decompose(tp)));
    BOOST_REQUIRE(timestamp_type->equal(timestamp_type->from_string("2015-07-03T00:00:00.123+0000"), timestamp_type->decompose(tp + 123ms)));
    BOOST_REQUIRE(timestamp_type->equal(timestamp_type->from_string("2015-07-03T12:30:00+1230"), timestamp_type->decompose(tp)));
    BOOST_REQUIRE(timestamp_type->equal(timestamp_type->from_string("2015-07-02T23:00-0100"), timestamp_type->decompose(tp)));

    BOOST_REQUIRE_EQUAL(timestamp_type->to_string(timestamp_type->decompose(tp)), "2015-07-03T00:00:00.000Z");

    // test fractional milliseconds
    tp = db_clock::time_point(db_clock::duration(1435881600123));
    BOOST_REQUIRE_EQUAL(timestamp_type->to_string(timestamp_type->decompose(tp)), "2015-07-03T00:00:00.123Z");

    // test time_stamps around the unix epoch time
    tp = db_clock::time_point(db_clock::duration(0));
    BOOST_REQUIRE_EQUAL(timestamp_type->to_string(timestamp_type->decompose(tp)), "1970-01-01T00:00:00.000Z");
    tp = db_clock::time_point(db_clock::duration(456));
    BOOST_REQUIRE_EQUAL(timestamp_type->to_string(timestamp_type->decompose(tp)), "1970-01-01T00:00:00.456Z");
    tp = db_clock::time_point(db_clock::duration(-456));
    BOOST_REQUIRE_EQUAL(timestamp_type->to_string(timestamp_type->decompose(tp)), "1969-12-31T23:59:59.544Z");

    // test time_stamps around year 0
    tp = db_clock::time_point(db_clock::duration(-62167219200000));
    BOOST_REQUIRE_EQUAL(timestamp_type->to_string(timestamp_type->decompose(tp)), "0000-01-01T00:00:00.000Z");
    tp = db_clock::time_point(db_clock::duration(-62167219199211));
    BOOST_REQUIRE_EQUAL(timestamp_type->to_string(timestamp_type->decompose(tp)), "0000-01-01T00:00:00.789Z");
    tp = db_clock::time_point(db_clock::duration(-62167219200789));
    BOOST_REQUIRE_EQUAL(timestamp_type->to_string(timestamp_type->decompose(tp)), "-0001-12-31T23:59:59.211Z");

    auto now = time(nullptr);
    ::tm local_now;
    ::localtime_r(&now, &local_now);
    char buf[100];
    db_clock::time_point now_tp(db_clock::duration(now * 1000));
    strftime(buf, sizeof(buf), "%Y-%m-%d %H:%M:%S%z", &local_now);
    BOOST_REQUIRE(timestamp_type->equal(timestamp_type->from_string(buf), timestamp_type->decompose(now_tp)));
    // Without a zone offset, the string is in the local time zone. But in the
    // hour repeated when daylight saving time ends, the same local time is
    // two different times an hour apart, and the parser may return either -
    // not necessarily now. So check that the parsed time is this local time.
    // Requiring that it is now failed in that hour - see SCYLLADB-5675.
    strftime(buf, sizeof(buf), "%Y-%m-%d %H:%M:%S", &local_now);
    auto parsed = db_clock::to_time_t(value_cast<db_clock::time_point>(timestamp_type->deserialize(timestamp_type->from_string(buf))));
    ::tm parsed_local;
    ::localtime_r(&parsed, &parsed_local);
    char parsed_buf[100];
    strftime(parsed_buf, sizeof(parsed_buf), "%Y-%m-%d %H:%M:%S", &parsed_local);
    BOOST_REQUIRE_EQUAL(std::string_view(parsed_buf), std::string_view(buf));

    struct tm dst = { 0 };
    dst.tm_isdst = -1;
    dst.tm_year = 2015 - 1900;
    dst.tm_mon = 1 - 1;
    dst.tm_mday = 2;
    dst.tm_hour = 3;
    dst.tm_min = 4;
    dst.tm_sec = 5;
    auto dst_jan = db_clock::from_time_t(mktime(&dst));
    strftime(buf, sizeof(buf), "%Y-%m-%d %H:%M:%S", &dst);
    BOOST_REQUIRE(timestamp_type->equal(timestamp_type->from_string(buf), timestamp_type->decompose(dst_jan)));

    dst.tm_isdst = -1;
    dst.tm_mon = 6 - 1;
    auto dst_jun = db_clock::from_time_t(mktime(&dst));
    strftime(buf, sizeof(buf), "%Y-%m-%d %H:%M:%S", &dst);
    BOOST_REQUIRE(timestamp_type->equal(timestamp_type->from_string(buf), timestamp_type->decompose(dst_jun)));

    test_parsing_fails(timestamp_type, "something");
    test_parsing_fails(timestamp_type, "2001-99-01");
    test_parsing_fails(timestamp_type, "2001-01-01 12:00:00.0a");
    test_parsing_fails(timestamp_type, "2001-01-01 12:00:00.1234");
    test_parsing_fails(timestamp_type, "2001-01-01 12:00p0000");
    test_parsing_fails(timestamp_type, "2001-01-01 12:00+1200a");
}

BOOST_AUTO_TEST_CASE(test_timestamp_string_conversions) {
    test_timestamp_like_string_conversions(timestamp_type);
}

BOOST_AUTO_TEST_CASE(test_date_string_conversions) {
    test_timestamp_like_string_conversions(date_type);
}

BOOST_AUTO_TEST_CASE(test_boolean_type_string_conversions) {
    BOOST_REQUIRE(boolean_type->equal(boolean_type->from_string(""), boolean_type->decompose(false)));
    BOOST_REQUIRE(boolean_type->equal(boolean_type->from_string("false"), boolean_type->decompose(false)));
    BOOST_REQUIRE(boolean_type->equal(boolean_type->from_string("fAlSe"), boolean_type->decompose(false)));
    BOOST_REQUIRE(boolean_type->equal(boolean_type->from_string("true"), boolean_type->decompose(true)));
    BOOST_REQUIRE(boolean_type->equal(boolean_type->from_string("tRue"), boolean_type->decompose(true)));

    BOOST_REQUIRE_EQUAL(boolean_type->to_string(boolean_type->decompose(false)), "false");
    BOOST_REQUIRE_EQUAL(boolean_type->to_string(boolean_type->decompose(true)), "true");
    BOOST_REQUIRE_EQUAL(boolean_type->to_string(bytes()), "");
}

template<typename T>
void test_floating_type_compare(data_type t)
{
    auto nan = t->decompose(std::numeric_limits<T>::quiet_NaN());
    auto pinf = t->decompose(std::numeric_limits<T>::infinity());
    auto ninf = t->decompose(-std::numeric_limits<T>::infinity());
    auto pzero = t->decompose(T(0.));
    auto nzero = t->decompose(T(-0.));

    BOOST_REQUIRE(t->less(ninf, pinf));
    BOOST_REQUIRE(t->less(ninf, nan));
    BOOST_REQUIRE(t->less(pinf, nan));
    BOOST_REQUIRE(t->less(nzero, nan));
    BOOST_REQUIRE(t->less(pzero, nan));
    BOOST_REQUIRE(t->less(nzero, pinf));
    BOOST_REQUIRE(t->less(pzero, pinf));
    BOOST_REQUIRE(t->less(ninf, nzero));
    BOOST_REQUIRE(t->less(ninf, pzero));
    BOOST_REQUIRE(t->less(nzero, pzero));
}

BOOST_AUTO_TEST_CASE(test_floating_types_compare) {
    test_floating_type_compare<float>(float_type);
    test_floating_type_compare<double>(double_type);
}

template<typename T>
void test_float_type_to_string(data_type t) {
    auto v = t->decompose(T(42.1));
    BOOST_REQUIRE_EQUAL(t->to_string(v), "42.1");
}

BOOST_AUTO_TEST_CASE(test_float_types_to_string) {
    test_float_type_to_string<float>(float_type);
    test_float_type_to_string<double>(double_type);
}

BOOST_AUTO_TEST_CASE(test_duration_type_compare) {
    duration_type->equal(duration_type->from_string("3d5m"), duration_type->from_string("3d5m"));
}

BOOST_AUTO_TEST_CASE(test_varint) {
    BOOST_REQUIRE(varint_type->equal(varint_type->from_string("-1"), varint_type->decompose(utils::multiprecision_int(-1))));
    BOOST_REQUIRE(varint_type->equal(varint_type->from_string("255"), varint_type->decompose(utils::multiprecision_int(255))));
    BOOST_REQUIRE(varint_type->equal(varint_type->from_string("1"), varint_type->decompose(utils::multiprecision_int(1))));
    BOOST_REQUIRE(varint_type->equal(varint_type->from_string("0"), varint_type->decompose(utils::multiprecision_int(0))));

    BOOST_CHECK_EQUAL(value_cast<utils::multiprecision_int>(varint_type->deserialize(varint_type->from_string("-1"))),
                      utils::multiprecision_int(-1));
    BOOST_CHECK_EQUAL(value_cast<utils::multiprecision_int>(varint_type->deserialize(varint_type->from_string("255"))),
                      utils::multiprecision_int(255));
    BOOST_CHECK_EQUAL(value_cast<utils::multiprecision_int>(varint_type->deserialize(varint_type->from_string("1"))),
                      utils::multiprecision_int(1));
    BOOST_CHECK_EQUAL(value_cast<utils::multiprecision_int>(varint_type->deserialize(varint_type->from_string("0"))),
                      utils::multiprecision_int(0));

    BOOST_CHECK_EQUAL(value_cast<utils::multiprecision_int>(varint_type->deserialize(varint_type->from_string("-123"))),
                      utils::multiprecision_int(-123));
    BOOST_CHECK_EQUAL(value_cast<utils::multiprecision_int>(varint_type->deserialize(varint_type->from_string("123"))),
                      utils::multiprecision_int(123));

    BOOST_REQUIRE(varint_type->equal(from_hex("000000"), from_hex("00")));
    BOOST_REQUIRE(varint_type->equal(from_hex("ffffff"), from_hex("ff")));
    BOOST_REQUIRE(varint_type->equal(from_hex("001000"), from_hex("1000")));
    BOOST_REQUIRE(varint_type->equal(from_hex("ff9000"), from_hex("9000")));

    BOOST_REQUIRE(varint_type->equal(from_hex("ff"), varint_type->decompose(utils::multiprecision_int(-1))));

    BOOST_REQUIRE(varint_type->equal(from_hex("00ff"), varint_type->decompose(utils::multiprecision_int(255))));

    BOOST_CHECK_EQUAL(value_cast<utils::multiprecision_int>(varint_type->deserialize(from_hex("ff"))), utils::multiprecision_int(-1));
    BOOST_CHECK_EQUAL(value_cast<utils::multiprecision_int>(varint_type->deserialize(from_hex("00ff"))), utils::multiprecision_int(255));

    BOOST_REQUIRE(!varint_type->equal(from_hex("00ff"), varint_type->decompose(utils::multiprecision_int(-1))));
    BOOST_REQUIRE(!varint_type->equal(from_hex("ff"), varint_type->decompose(utils::multiprecision_int(255))));

    BOOST_REQUIRE(varint_type->equal(from_hex("00deadbeef"), varint_type->decompose(utils::multiprecision_int("0xdeadbeef"))));
    BOOST_REQUIRE(varint_type->equal(from_hex("00ffffffffffffffffffffffffffffffff"), varint_type->decompose(utils::multiprecision_int("340282366920938463463374607431768211455"))));

    BOOST_CHECK_EQUAL(value_cast<utils::multiprecision_int>(varint_type->deserialize(from_hex("00deadbeef"))), utils::multiprecision_int("0xdeadbeef"));
    BOOST_CHECK_EQUAL(value_cast<utils::multiprecision_int>(varint_type->deserialize(from_hex("00ffffffffffffffffffffffffffffffff"))), utils::multiprecision_int("340282366920938463463374607431768211455"));

    BOOST_REQUIRE_EQUAL(from_hex("80000000"), varint_type->decompose(utils::multiprecision_int(-2147483648)));

    test_parsing_fails(varint_type, "1A");
}

BOOST_AUTO_TEST_CASE(test_decimal) {
    auto bd = value_cast<big_decimal>(decimal_type->deserialize(decimal_type->from_string("-1")));
    BOOST_CHECK_EQUAL(bd.scale(), 0);
    BOOST_CHECK_EQUAL(bd.unscaled_value(), -1);
    BOOST_CHECK_EQUAL(decimal_type->to_string(decimal_type->decompose(bd)), "-1");

    bd = value_cast<big_decimal>(decimal_type->deserialize(decimal_type->from_string("-1.00")));
    BOOST_CHECK_EQUAL(bd.scale(), 2);
    BOOST_CHECK_EQUAL(bd.unscaled_value(), -100);
    BOOST_CHECK_EQUAL(decimal_type->to_string(decimal_type->decompose(bd)), "-1");

    bd = value_cast<big_decimal>(decimal_type->deserialize(decimal_type->from_string("123")));
    BOOST_CHECK_EQUAL(bd.scale(), 0);
    BOOST_CHECK_EQUAL(bd.unscaled_value(), 123);
    BOOST_CHECK_EQUAL(decimal_type->to_string(decimal_type->decompose(bd)), "123");

    bd = value_cast<big_decimal>(decimal_type->deserialize(decimal_type->from_string("1.23e3")));
    BOOST_CHECK_EQUAL(bd.scale(), -1);
    BOOST_CHECK_EQUAL(bd.unscaled_value(), 123);
    BOOST_CHECK_EQUAL(decimal_type->to_string(decimal_type->decompose(bd)), "1230");

    bd = value_cast<big_decimal>(decimal_type->deserialize(decimal_type->from_string("1.23e+3")));
    BOOST_CHECK_EQUAL(bd.scale(), -1);
    BOOST_CHECK_EQUAL(bd.unscaled_value(), 123);
    BOOST_CHECK_EQUAL(decimal_type->to_string(decimal_type->decompose(bd)), "1230");

    bd = value_cast<big_decimal>(decimal_type->deserialize(decimal_type->from_string("1.23")));
    BOOST_CHECK_EQUAL(bd.scale(), 2);
    BOOST_CHECK_EQUAL(bd.unscaled_value(), 123);
    BOOST_CHECK_EQUAL(decimal_type->to_string(decimal_type->decompose(bd)), "1.23");

    bd = value_cast<big_decimal>(decimal_type->deserialize(decimal_type->from_string("0.123")));
    BOOST_CHECK_EQUAL(bd.scale(), 3);
    BOOST_CHECK_EQUAL(bd.unscaled_value(), 123);
    BOOST_CHECK_EQUAL(decimal_type->to_string(decimal_type->decompose(bd)), "0.123");

    bd = value_cast<big_decimal>(decimal_type->deserialize(decimal_type->from_string("0.00123")));
    BOOST_CHECK_EQUAL(bd.scale(), 5);
    BOOST_CHECK_EQUAL(bd.unscaled_value(), 123);
    BOOST_CHECK_EQUAL(decimal_type->to_string(decimal_type->decompose(bd)), "0.00123");

    BOOST_REQUIRE(decimal_type->equal(decimal_type->from_string("-1"), decimal_type->from_string("-1.00")));
    BOOST_REQUIRE(decimal_type->equal(decimal_type->from_string("1.23e5"), decimal_type->from_string("123000.0")));
    BOOST_REQUIRE(decimal_type->equal(decimal_type->from_string("1.23e5"), decimal_type->from_string("1230e2")));
    BOOST_REQUIRE(decimal_type->equal(decimal_type->from_string("1.23e-2"), decimal_type->from_string("0.01230")));

    BOOST_REQUIRE(!decimal_type->equal(decimal_type->from_string("-1"), decimal_type->from_string("-1.01")));
    BOOST_REQUIRE(!decimal_type->equal(decimal_type->from_string("1.23e5"), decimal_type->from_string("123000.1")));
    BOOST_REQUIRE(!decimal_type->equal(decimal_type->from_string("1.23e5"), decimal_type->from_string("1231e2")));
    BOOST_REQUIRE(!decimal_type->equal(decimal_type->from_string("1.23e-2"), decimal_type->from_string("0.01231")));
}

BOOST_AUTO_TEST_CASE(test_compound_type_compare) {
    compound_type<> type({utf8_type, utf8_type, utf8_type});

    BOOST_REQUIRE(type.compare(
        type.serialize_value({bytes("a"), bytes("b"), bytes("c")}),
        type.serialize_value({bytes("a"), bytes("b"), bytes("c")})) == 0);

    BOOST_REQUIRE(type.compare(
        type.serialize_value({bytes("a"), bytes("b"), bytes("c")}),
        type.serialize_value({bytes("a"), bytes("b"), bytes("d")})) < 0);

    BOOST_REQUIRE(type.compare(
        type.serialize_value({bytes("a"), bytes("b"), bytes("d")}),
        type.serialize_value({bytes("a"), bytes("b"), bytes("c")})) > 0);

    BOOST_REQUIRE(type.compare(
        type.serialize_value({bytes("a"), bytes("b"), bytes("d")}),
        type.serialize_value({bytes("a"), bytes("d"), bytes("c")})) < 0);

    BOOST_REQUIRE(type.compare(
        type.serialize_value({bytes("a"), bytes("d"), bytes("c")}),
        type.serialize_value({bytes("c"), bytes("b"), bytes("c")})) < 0);
}

template <typename T>
std::optional<T>
extract(data_value a) {
    if (a.is_null()) {
        return std::nullopt;
    } else {
        return std::make_optional(value_cast<T>(a));
    }
}

template <typename T>
using opt = std::optional<T>;

BOOST_AUTO_TEST_CASE(test_tuple) {
    auto t = tuple_type_impl::get_instance({int32_type, long_type, utf8_type});
    using native_type = tuple_type_impl::native_type;
    using c_type = std::tuple<opt<int32_t>, opt<int64_t>, opt<sstring>>;
    auto native_to_c = [] (native_type v) {
        return std::make_tuple(extract<int32_t>(v[0]), extract<int64_t>(v[1]), extract<sstring>(v[2]));
    };
    auto c_to_native = [] (c_type v) {
        return native_type({std::get<0>(v), std::get<1>(v), std::get<2>(v)});
    };
    auto native_to_bytes = [t] (native_type v) {
        return t->decompose(make_tuple_value(t, v));
    };
    auto bytes_to_native = [t] (bytes v) {
        return value_cast<native_type>(t->deserialize(v));
    };
    auto c_to_bytes = [=] (c_type v) {
        return native_to_bytes(c_to_native(v));
    };
    auto bytes_to_c = [=] (bytes v) {
        return native_to_c(bytes_to_native(v));
    };
    auto round_trip = [=] (c_type v) {
        return bytes_to_c(c_to_bytes(v));
    };
    auto v1 = c_type(int32_t(1), int64_t(2), sstring("abc"));
    BOOST_REQUIRE(v1 == round_trip(v1));
    auto v2 = c_type(int32_t(1), int64_t(2), std::nullopt);
    BOOST_REQUIRE(v2 == round_trip(v2));
    auto b1 = c_to_bytes(v1);
    auto b2 = c_to_bytes(v2);
    BOOST_REQUIRE(t->compare(b1, b2) > 0);
    BOOST_REQUIRE(t->compare(b2, b2) == 0);

    auto test_string_conversion = [=] (c_type v, sstring s) {
        BOOST_REQUIRE_EQUAL(t->to_string(c_to_bytes(v)), s);
        BOOST_REQUIRE(t->equal(t->from_string(s), c_to_bytes(v)));
    };

    test_string_conversion({10, {}, "a@@:b:c"}, "10:@:a\\@\\@\\:b\\:c");
}

// Build a managed_bytes from `data` whose internal allocator limits each
// fragment's payload to `frag_size` bytes, forcing multiple chunks.
// The returned managed_bytes must not outlive this call's stack frame because
// it holds a raw pointer to the local allocation strategy — wrap usage inside
// a lambda that runs while this object is alive, or keep it on the same stack.
static managed_bytes make_fragmented_managed_bytes(bytes_view data, size_t frag_size) {
    // The allocator limit must cover both the payload and the per-fragment
    // metadata overhead so that managed_bytes' internal max_seg() computes
    // back to frag_size.
    size_t alloc_limit = frag_size
        + std::max(sizeof(multi_chunk_blob_storage), sizeof(single_chunk_blob_storage));
    class limited_alloc : public standard_allocation_strategy {
    public:
        explicit limited_alloc(size_t limit) {
            _preferred_max_contiguous_allocation = limit;
        }
    };
    limited_alloc alloc(alloc_limit);
    managed_bytes result;
    with_allocator(alloc, [&] {
        result = managed_bytes(data);
    });
    return result;
}

// Test that tuple from_string correctly handles an escaped colon (\:) when
// the backslash and the colon fall in different chunks of a chunked_string.
// Without correct cross-chunk handling the `:` would be mistaken for a field
// separator, splitting a single-field tuple into two — causing an exception or
// returning the wrong value.
BOOST_AUTO_TEST_CASE(test_tuple_from_string_escaped_colon_cross_chunk_boundary) {
    // Single-field tuple<text> whose value is "a:b" — serialised as "a\:b".
    // Raw bytes of the serialised form: 'a', '\\', ':', 'b'  (4 bytes total).
    // With frag_size=2 the managed_bytes splits as:
    //   chunk 0: { 'a', '\\' }   ← escape character is the LAST byte
    //   chunk 1: { ':',  'b' }   ← colon is the FIRST byte of the next chunk
    // This is the boundary case for split_field_strings / count_segments.
    auto tuple_t = tuple_type_impl::get_instance({utf8_type});

    const bytes_view raw = bytes_view(reinterpret_cast<const int8_t*>("a\\:b"), 4); // 4 bytes: a \ : b
    const size_t frag_size = 2;                           // forces boundary between \ and :
    auto mb = make_fragmented_managed_bytes(raw, frag_size);
    auto csv = utils::chunked_string_view(mb);

    // from_string must treat \: as an escaped colon and parse a single field.
    managed_bytes result = tuple_t->from_string(csv);

    // Deserialise and check that the single field is "a:b" (colon unescaped).
    auto native = value_cast<tuple_type_impl::native_type>(tuple_t->deserialize(result));
    BOOST_REQUIRE_EQUAL(native.size(), 1u);
    BOOST_REQUIRE(!native[0].is_null());
    BOOST_REQUIRE_EQUAL(value_cast<sstring>(native[0]), "a:b");
}

BOOST_AUTO_TEST_CASE(test_vector) {
    auto t = vector_type_impl::get_instance(int32_type, 3);
    using native_type = vector_type_impl::native_type;
    using c_type = std::array<int32_t, 3>;
    auto native_to_c = [] (native_type v) {
        return std::array<int32_t, 3>{value_cast<int32_t>(v[0]), value_cast<int32_t>(v[1]), value_cast<int32_t>(v[2])};
    };
    auto c_to_native = [] (c_type v) {
        return native_type({std::get<0>(v), std::get<1>(v), std::get<2>(v)});
    };
    auto native_to_bytes = [t] (native_type v) {
        return t->decompose(make_vector_value(t, v));
    };
    auto bytes_to_native = [t] (bytes v) {
        return value_cast<native_type>(t->deserialize(v));
    };
    auto c_to_bytes = [=] (c_type v) {
        return native_to_bytes(c_to_native(v));
    };
    auto bytes_to_c = [=] (bytes v) {
        return native_to_c(bytes_to_native(v));
    };
    auto round_trip = [=] (c_type v) {
        return bytes_to_c(c_to_bytes(v));
    };
    auto v1 = c_type({1, 2, 3});
    BOOST_REQUIRE(v1 == round_trip(v1));
    auto v2 = c_type({1, 2, 0});
    BOOST_REQUIRE(v2 == round_trip(v2));
    auto b1 = c_to_bytes(v1);
    auto b2 = c_to_bytes(v2);
    BOOST_REQUIRE(t->compare(b1, b2) > 0);
    BOOST_REQUIRE(t->compare(b2, b2) == 0);
}

BOOST_AUTO_TEST_CASE(test_vector_rejects_truncated_variable_element_length) {
    auto t = vector_type_impl::get_instance(utf8_type, 1);

    BOOST_REQUIRE_THROW(t->validate(bytes()), exceptions::invalid_request_exception);
    // 0x80 starts a two-byte unsigned vint, but the second byte is missing.
    BOOST_REQUIRE_THROW(t->validate(from_hex("80")), exceptions::invalid_request_exception);
}

void test_validation_fails(const shared_ptr<const abstract_type>& type, bytes_view v)
{
    try {
        type->validate(v);
        BOOST_FAIL("Validation should have failed");
    } catch (const marshal_exception& e) {
        // expected
    }
}

BOOST_AUTO_TEST_CASE(test_ascii_type_validation) {
    ascii_type->validate(bytes());
    ascii_type->validate(bytes("foo"));
    test_validation_fails(ascii_type, bytes("fóo"));
}

BOOST_AUTO_TEST_CASE(test_utf8_type_validation) {
    utf8_type->validate(bytes());
    utf8_type->validate(bytes("foo"));
    utf8_type->validate(bytes("fóo"));
    test_validation_fails(utf8_type, bytes("test") + from_hex("fe"));
}

BOOST_AUTO_TEST_CASE(test_int32_type_validation) {
    int32_type->validate(bytes());
    int32_type->validate(from_hex("deadbeef"));
    test_validation_fails(int32_type, from_hex("00"));
    test_validation_fails(int32_type, from_hex("0000000000"));
}

BOOST_AUTO_TEST_CASE(test_long_type_validation) {
    long_type->validate(bytes());
    long_type->validate(from_hex("deadbeefdeadbeef"));
    test_validation_fails(long_type, from_hex("00"));
    test_validation_fails(long_type, from_hex("00000000"));
    test_validation_fails(long_type, from_hex("000000000000000000"));
}

// A decimal needs at least one byte of unscaled value after its scale - SCYLLADB-5221.
BOOST_AUTO_TEST_CASE(test_decimal_type_validation) {
    decimal_type->validate(bytes());
    decimal_type->validate(from_hex("0000000000"));
    test_validation_fails(decimal_type, from_hex("00"));
    test_validation_fails(decimal_type, from_hex("0000"));
    test_validation_fails(decimal_type, from_hex("000000"));
    test_validation_fails(decimal_type, from_hex("00000002"));
}

BOOST_AUTO_TEST_CASE(test_timeuuid_type_validation) {
    auto now = utils::UUID_gen::get_time_UUID();
    timeuuid_type->validate(now.serialize());
    auto random = utils::make_random_uuid();
    test_validation_fails(timeuuid_type, random.serialize());
    test_validation_fails(timeuuid_type, from_hex("00"));
}

BOOST_AUTO_TEST_CASE(test_uuid_type_validation) {
    auto now = utils::UUID_gen::get_time_UUID();
    uuid_type->validate(now.serialize());
    auto random = utils::make_random_uuid();
    uuid_type->validate(random.serialize());
    test_validation_fails(uuid_type, from_hex("00"));
}

BOOST_AUTO_TEST_CASE(test_duration_type_validation) {
    duration_type->validate(managed_bytes_view(duration_type->from_string("1m23us")));
    using exception_predicate::message_equals;
    BOOST_REQUIRE_EXCEPTION(
            duration_type->validate(from_hex("ff")),
            marshal_exception,
            message_equals("marshaling error: Expected at least 3 bytes for a duration, got 1"));

    BOOST_REQUIRE_EXCEPTION(
            duration_type->validate(from_hex("fffffffffffffffffe0202")),
            marshal_exception,
            message_equals("marshaling error: The duration months (9223372036854775807) must be a 32 bit integer"));

    BOOST_REQUIRE_EXCEPTION(
            duration_type->validate(from_hex("010201")),
            marshal_exception,
            message_equals("marshaling error: The duration months, days, and "
                           "nanoseconds must be all of the same sign (-1, 1, -1)"));
}

BOOST_AUTO_TEST_CASE(test_duration_deserialization) {
    BOOST_REQUIRE_EQUAL(
            value_cast<cql_duration>(duration_type->deserialize(duration_type->from_string("1mo3d2m"))),
            cql_duration("1mo3d2m"));
}

BOOST_AUTO_TEST_CASE(test_parse_bad_hex) {
    auto parser = db::marshal::type_parser("636f6c75kd6h:org.apache.cassandra.db.marshal.ListType(org.apache.cassandra.db.marshal.Int32Type)");
    BOOST_REQUIRE_THROW(parser.parse(), exceptions::syntax_exception);
}

BOOST_AUTO_TEST_CASE(test_parse_long_hex) {
    auto parser = db::marshal::type_parser("6636f6c756d6e636f6c756d6e36f6c756d6e:org.apache.cassandra.db.marshal.ListType(org.apache.cassandra.db.marshal.Int32Type)");
    BOOST_REQUIRE_THROW(parser.parse(), exceptions::syntax_exception);
}

BOOST_AUTO_TEST_CASE(test_parse_valid_list) {
    auto parser = db::marshal::type_parser("636f6c756d6e:org.apache.cassandra.db.marshal.ListType(org.apache.cassandra.db.marshal.Int32Type)");
    auto type = parser.parse();
    BOOST_REQUIRE(type->as_cql3_type().to_string() == "list<int>");
}

BOOST_AUTO_TEST_CASE(test_parse_valid_set) {
    auto parser = db::marshal::type_parser("org.apache.cassandra.db.marshal.SetType(org.apache.cassandra.db.marshal.Int32Type)");
    auto type = parser.parse();
    BOOST_REQUIRE(type->as_cql3_type().to_string() == "set<int>");
}

BOOST_AUTO_TEST_CASE(test_parse_valid_map) {
    auto parser = db::marshal::type_parser("org.apache.cassandra.db.marshal.MapType(org.apache.cassandra.db.marshal.Int32Type,org.apache.cassandra.db.marshal.Int32Type)");
    auto type = parser.parse();
    BOOST_REQUIRE(type->as_cql3_type().to_string() == "map<int, int>");
}

BOOST_AUTO_TEST_CASE(test_parse_valid_duration) {
    auto parser = db::marshal::type_parser("org.apache.cassandra.db.marshal.DurationType");
    auto type = parser.parse();
    BOOST_REQUIRE(type->as_cql3_type().to_string() == "duration");
}

BOOST_AUTO_TEST_CASE(test_parse_valid_tuple) {
    auto parser = db::marshal::type_parser("org.apache.cassandra.db.marshal.TupleType(org.apache.cassandra.db.marshal.Int32Type,org.apache.cassandra.db.marshal.Int32Type)");
    auto type = parser.parse();
    BOOST_REQUIRE(type->as_cql3_type().to_string() == "frozen<tuple<int, int>>");
}

BOOST_AUTO_TEST_CASE(test_parse_invalid_tuple) {
    auto parser = db::marshal::type_parser("org.apache.cassandra.db.marshal.TupleType()");
    BOOST_REQUIRE_THROW(parser.parse(), exceptions::configuration_exception);
}

BOOST_AUTO_TEST_CASE(test_parse_valid_vector) {
    auto parser = db::marshal::type_parser("org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.Int32Type,5)");
    auto type = parser.parse();
    BOOST_REQUIRE(type->as_cql3_type().to_string() == "vector<int, 5>");
}

BOOST_AUTO_TEST_CASE(test_parse_invalid_vector) {
    auto parser = db::marshal::type_parser("org.apache.cassandra.db.marshal.VectorType()");
    BOOST_REQUIRE_THROW(parser.parse(), exceptions::configuration_exception);
}

BOOST_AUTO_TEST_CASE(test_parse_valid_frozen_set) {
    auto parser = db::marshal::type_parser("org.apache.cassandra.db.marshal.FrozenType(org.apache.cassandra.db.marshal.SetType(org.apache.cassandra.db.marshal.Int32Type))");
    auto type = parser.parse();
    BOOST_REQUIRE(type->as_cql3_type().to_string() == "frozen<set<int>>");
}

BOOST_AUTO_TEST_CASE(test_empty_frozen_set_compare) {
    auto parser = db::marshal::type_parser("org.apache.cassandra.db.marshal.FrozenType(org.apache.cassandra.db.marshal.SetType(org.apache.cassandra.db.marshal.Int32Type))");
    auto type = parser.parse();
    std::unordered_set<int> set = {1, 2, 3};
    type->compare(bytes_view(), bytes_view(*data_value(set).serialize()));
}

BOOST_AUTO_TEST_CASE(test_parse_valid_set_frozen_set) {
    sstring frozen = "org.apache.cassandra.db.marshal.FrozenType(org.apache.cassandra.db.marshal.SetType(org.apache.cassandra.db.marshal.Int32Type))";
    auto parser = db::marshal::type_parser("org.apache.cassandra.db.marshal.SetType(" + frozen + ")");
    auto type = parser.parse();
    BOOST_REQUIRE(type->as_cql3_type().to_string() == "set<frozen<set<int>>>");
}

BOOST_AUTO_TEST_CASE(test_parse_valid_set_frozen_set_set) {
    sstring set_set = "org.apache.cassandra.db.marshal.SetType(org.apache.cassandra.db.marshal.SetType(org.apache.cassandra.db.marshal.Int32Type))";
    sstring frozen = "org.apache.cassandra.db.marshal.FrozenType(" + set_set + ")";
    auto parser = db::marshal::type_parser("org.apache.cassandra.db.marshal.SetType(" + frozen + ")");
    auto type = parser.parse();
    BOOST_REQUIRE(type->as_cql3_type().to_string() == "set<frozen<set<set<int>>>>");
}


BOOST_AUTO_TEST_CASE(test_parse_invalid_type) {
    auto parser = db::marshal::type_parser("636f6c756d6e:org.apache.cassandra.db.marshal.ListType(org.apache.cassandra.db.marshal.Int32Type, org.apache.cassandra.db.marshal.UTF8Type)");
    BOOST_REQUIRE_THROW(parser.parse(), exceptions::configuration_exception);
}

BOOST_AUTO_TEST_CASE(test_parse_recursive_type) {
    sstring key("org.apache.cassandra.db.marshal.Int32Type");
    sstring value("org.apache.cassandra.db.marshal.TupleType(org.apache.cassandra.db.marshal.Int32Type,org.apache.cassandra.db.marshal.Int32Type)");
    auto parser = db::marshal::type_parser("org.apache.cassandra.db.marshal.MapType(" + key + "," + value + ")");
    auto type = parser.parse();
    BOOST_REQUIRE_EQUAL(type->as_cql3_type().to_string(), "map<int, frozen<tuple<int, int>>>");
}

BOOST_AUTO_TEST_CASE(test_create_reversed_type) {
    auto ri = reversed_type_impl::get_instance(bytes_type);
    BOOST_REQUIRE(ri->is_reversed());
    BOOST_REQUIRE(ri->is_value_compatible_with(*bytes_type));
    BOOST_REQUIRE(!ri->is_compatible_with(*bytes_type));
    auto val_lt = bytes_type->decompose(data_value(bytes("a")));
    auto val_gt = bytes_type->decompose(data_value(bytes("b")));
    auto straight_comp = bytes_type->compare(bytes_view(val_lt), bytes_view(val_gt));
    auto reverse_comp = ri->compare(bytes_view(val_lt), bytes_view(val_gt));
    BOOST_REQUIRE(straight_comp == (0 <=> reverse_comp));
}

BOOST_AUTO_TEST_CASE(test_reversed_type_to_string) {
    auto ri = reversed_type_impl::get_instance(int32_type);
    auto v = ri->decompose(42);
    BOOST_REQUIRE_EQUAL(ri->to_string(v), "42");
}

BOOST_AUTO_TEST_CASE(test_create_reverse_collection_type) {
    auto my_set_type = set_type_impl::get_instance(bytes_type, true);
    auto ri = reversed_type_impl::get_instance(my_set_type);
    BOOST_REQUIRE(ri->is_reversed());
    BOOST_REQUIRE(ri->is_collection());
    BOOST_REQUIRE(ri->is_multi_cell());

    std::vector<data_value> first_set;
    bytes b1("1");
    bytes b2("2");
    first_set.push_back(data_value(b1));
    first_set.push_back(data_value(b2));

    std::vector<data_value> second_set;
    bytes b3("2");
    second_set.push_back(data_value(b1));
    second_set.push_back(data_value(b3));

    auto bv1 = my_set_type->decompose(make_set_value(my_set_type, first_set));
    auto bv2 = my_set_type->decompose(make_set_value(my_set_type, second_set));

    auto straight_comp = my_set_type->compare(bytes_view(bv1), bytes_view(bv2));
    auto reverse_comp = ri->compare(bytes_view(bv2), bytes_view(bv2));
    BOOST_REQUIRE(straight_comp == (0 <=> reverse_comp));
}

BOOST_AUTO_TEST_CASE(test_parse_reversed_type) {
    sstring value("org.apache.cassandra.db.marshal.ReversedType(org.apache.cassandra.db.marshal.Int32Type)");
    auto parser = db::marshal::type_parser(value);
    auto ri = parser.parse();
    BOOST_REQUIRE(ri->as_cql3_type().to_string() == "int");
    BOOST_REQUIRE(ri->is_reversed());
    BOOST_REQUIRE(ri->is_value_compatible_with(*int32_type));
    BOOST_REQUIRE(!ri->is_compatible_with(*int32_type));

    auto val_lt = int32_type->decompose(1);
    auto val_gt = int32_type->decompose(2);
    auto straight_comp = int32_type->compare(bytes_view(val_lt), bytes_view(val_gt));
    auto reverse_comp = ri->compare(bytes_view(val_lt), bytes_view(val_gt));
    BOOST_REQUIRE(straight_comp == (0 <=> reverse_comp));
}

BOOST_AUTO_TEST_CASE(test_reversed_type_value_compatibility) {
    auto rb = reversed_type_impl::get_instance(bytes_type);
    auto rs = reversed_type_impl::get_instance(utf8_type);

    BOOST_REQUIRE(!rb->is_compatible_with(*bytes_type));
    BOOST_REQUIRE(!rb->is_compatible_with(*utf8_type));
    BOOST_REQUIRE(rb->is_value_compatible_with(*rs));
    BOOST_REQUIRE(rb->is_value_compatible_with(*utf8_type));
}

BOOST_AUTO_TEST_CASE(test_parsing_of_user_type) {
    sstring text = "org.apache.cassandra.db.marshal.UserType(keyspace1,61646472657373,737472656574:org.apache.cassandra.db.marshal.UTF8Type,63697479:org.apache.cassandra.db.marshal.UTF8Type,7a6970:org.apache.cassandra.db.marshal.Int32Type)";
    auto type = db::marshal::type_parser::parse(text);
    if (!type->is_multi_cell()) {
        text = "org.apache.cassandra.db.marshal.FrozenType(" + text + ")";
    }
    BOOST_REQUIRE(type->name() == text);
}

static auto msg = [] (const char* m, data_type x, data_type y) -> std::string {
    return format("{}({}, {})", m, x->name(), y->name());
};

// Sort order does not change
auto verify_compat = [] (data_type to, data_type from) {
    BOOST_CHECK_MESSAGE(to->is_compatible_with(*from), msg("verify_compat is_compatible", to, from));
    // value compatibility is implied by compatibility
    BOOST_CHECK_MESSAGE(to->is_value_compatible_with(*from), msg("verify_compat is_value_compatible", to, from));
};
// Sort order may change
auto verify_value_compat = [] (data_type to, data_type from) {
    BOOST_CHECK_MESSAGE(!to->is_compatible_with(*from), msg("verify_value_compat !is_compatible", to, from)); // or verify_compat would be used
    BOOST_CHECK_MESSAGE(to->is_value_compatible_with(*from), msg("verify_value_compat is_value_compatible", to, from));
};
// Cannot be cast
auto verify_not_compat = [] (data_type to, data_type from) {
    BOOST_CHECK_MESSAGE(!to->is_compatible_with(*from), msg("verify_not_compat !is_compatible", to, from));
    BOOST_CHECK_MESSAGE(!to->is_value_compatible_with(*from), msg("verify_not_compat !is_value_compatible", to, from));
};
auto cc = verify_compat;
auto vc = verify_value_compat;
auto nc = verify_not_compat;

struct test_case {
    void (*verify)(data_type to, data_type from);
    data_type to;
    data_type from;
};

BOOST_AUTO_TEST_CASE(test_map_to_string) {
    auto n = data_value(int32_t(42));
    auto m = map_type_impl::get_instance(int32_type, int32_type, true);
    using native_type = std::vector<std::pair<data_value, data_value>>;
    native_type native{std::pair(n, n), std::pair(n, n)};
    auto ptr = std::make_unique<native_type>(std::move(native));
    auto v = data_value::make(m, std::move(ptr));
    BOOST_REQUIRE_EQUAL(m->to_string(v.serialize_nonnull()), "{42 : 42}, {42 : 42}");
}

BOOST_AUTO_TEST_CASE(test_map_to_json) {
    auto k = data_value(int32_t(42));
    auto v = data_value("abc");
    auto m = map_type_impl::get_instance(int32_type, utf8_type, true);
    using native_type = std::vector<std::pair<data_value, data_value>>;
    native_type native{std::pair(k, v), std::pair(k, v)};
    auto ptr = std::make_unique<native_type>(std::move(native));
    auto map_v = data_value::make(m, std::move(ptr));
    BOOST_REQUIRE_EQUAL(to_json_string(*m, map_v.serialize()), "{\"42\": \"abc\", \"42\": \"abc\"}");
}

BOOST_AUTO_TEST_CASE(test_set_to_string) {
    auto m = set_type_impl::get_instance(int32_type, true);
    using native_type = std::vector<data_value>;
    native_type native{data_value(int32_t(41)), data_value(int32_t(42))};
    auto ptr = std::make_unique<native_type>(std::move(native));
    auto v = data_value::make(m, std::move(ptr));
    BOOST_REQUIRE_EQUAL(m->to_string(v.serialize_nonnull()), "41; 42");
}

BOOST_AUTO_TEST_CASE(test_list_to_string) {
    auto m = list_type_impl::get_instance(int32_type, true);
    using native_type = std::vector<data_value>;
    native_type native{data_value(int32_t(41)), data_value(int32_t(42))};
    auto ptr = std::make_unique<native_type>(std::move(native));
    auto v = data_value::make(m, std::move(ptr));
    BOOST_REQUIRE_EQUAL(m->to_string(v.serialize_nonnull()), "41, 42");
}

// A null value rendered on its own - SCYLLADB-3883.
BOOST_AUTO_TEST_CASE(test_null_value_to_string_impl_is_empty) {
    BOOST_REQUIRE_EQUAL(int32_type->to_string_impl(data_value::make_null(int32_type)), "");
}

// A deserialized null element keeps the element type - SCYLLADB-3883.
BOOST_AUTO_TEST_CASE(test_deserialized_null_list_element_keeps_element_type) {
    auto m = list_type_impl::get_instance(int32_type, true);
    using native_type = std::vector<data_value>;
    native_type native{data_value::make_null(int32_type)};
    auto v = data_value::make(m, std::make_unique<native_type>(std::move(native)));
    auto serialized = v.serialize_nonnull();
    auto deserialized = m->deserialize(serialized);
    const auto& elements = value_cast<list_type_impl::native_type>(deserialized);
    BOOST_REQUIRE(elements[0].is_null());
    BOOST_REQUIRE(elements[0].type() == int32_type);
}

BOOST_AUTO_TEST_CASE(test_collection_type_compatibility) {
    auto m__bi = map_type_impl::get_instance(bytes_type, int32_type, true);
    auto mf_bi = map_type_impl::get_instance(bytes_type, int32_type, false);
    auto m__bb = map_type_impl::get_instance(bytes_type, bytes_type, true);
    auto mf_bb = map_type_impl::get_instance(bytes_type, bytes_type, false);
    auto m__ii = map_type_impl::get_instance(int32_type, int32_type, true);
    auto mf_ii = map_type_impl::get_instance(int32_type, int32_type, false);
    auto m__ib = map_type_impl::get_instance(int32_type, bytes_type, true);
    auto mf_ib = map_type_impl::get_instance(int32_type, bytes_type, false);
    auto s__i = set_type_impl::get_instance(int32_type, true);
    auto sf_i = set_type_impl::get_instance(int32_type, false);
    auto s__b = set_type_impl::get_instance(bytes_type, true);
    auto sf_b = set_type_impl::get_instance(bytes_type, false);
    auto l__i = list_type_impl::get_instance(int32_type, true);
    auto lf_i = list_type_impl::get_instance(int32_type, false);
    auto l__b = list_type_impl::get_instance(bytes_type, true);
    auto lf_b = list_type_impl::get_instance(bytes_type, false);

    test_case tests[] = {
            { nc, m__bi, int32_type },  // collection vs. primitive
            { cc, m__bi, m__bi },       // identity
            { nc, m__bi, m__ib },       // key not compatible
            { nc, mf_bi, mf_ib },       //  "
            { nc, m__bb, mf_bb },       // frozen vs. unfrozen
            { nc, mf_ii, mf_bb },       // key not compatible
            { nc, mf_ii, mf_ib },       // frozen, and value not compatible
            { cc, m__ib, m__ii },       // unfrozen so values don't need to sort
            { nc, m__ii, m__bb },       // key not compatible
            { nc, m__ii, m__bi },       // key not compatible
            { nc, m__ii, m__ib },       // values not compatible
            { vc, mf_ib, mf_ii },       // values value-compatible but don't sort
            { nc, l__i,  s__i },        // different collection kinds
            { nc, s__b,  s__i },        // different sorts
            { nc, sf_b,  sf_i },        // different sorts
            { nc, sf_i,  s__i },        // different temperature
            { nc, sf_i,  sf_b },        // elements not compatible
            { cc, l__b,  l__i },        // unfrozen so values don't need to sort
            { vc, lf_b,  lf_i },        // values don't sort, so only value-compatible
            { nc, lf_i,  l__i },        // different temperature
            { nc, lf_i,  lf_b },        // elements not compatible
    };
    for (auto&& tc : tests) {
        tc.verify(tc.to, tc.from);
    }
}

SEASTAR_TEST_CASE(test_simple_type_compatibility) {
    test_case tests[] = {
        { vc, bytes_type, int32_type },
        { nc, int32_type, bytes_type },
        { cc, varint_type, int32_type },
        { cc, varint_type, long_type },
        { cc, varint_type, short_type },
        { cc, varint_type, byte_type },
        { nc, int32_type, varint_type },
        { nc, long_type, varint_type },
        { cc, bytes_type, utf8_type },
        { cc, utf8_type, ascii_type },
        { cc, bytes_type, ascii_type },
        { nc, utf8_type, bytes_type },
        { nc, ascii_type, bytes_type },
        { nc, ascii_type, utf8_type },
        { cc, timestamp_type, date_type },
        { cc, date_type, timestamp_type },
    };
    for (auto&& tc : tests) {
        tc.verify(tc.to, tc.from);
    }
    return make_ready_future<>();
}

SEASTAR_TEST_CASE(test_empty_type_serialization) {
    auto v = data_value(empty_type_representation());
    auto ser = v.serialize();
    BOOST_REQUIRE(ser.has_value());
    BOOST_REQUIRE_EQUAL(*ser, to_bytes(sstring(""sv)));
    return make_ready_future<>();
}

SEASTAR_TEST_CASE(test_list_type_serialization) {
    auto list_type = list_type_impl::get_instance(int32_type, false);
    auto list = make_list_value(list_type, {data_value(7), data_value::make_null(int32_type), data_value(6)});
    auto ser = list.serialize();
    BOOST_REQUIRE(ser.has_value());
    BOOST_REQUIRE_EQUAL(*ser, to_bytes(sstring("\0\0\0\3\0\0\0\4\0\0\0\7\xff\xff\xff\xff\0\0\0\4\0\0\0\6"sv)));
    BOOST_REQUIRE_EQUAL(list, list_type->deserialize_value(managed_bytes_view(*ser)));
    return make_ready_future<>();
}
