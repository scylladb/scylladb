/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */


#include <boost/test/unit_test.hpp>

#include "utils/big_decimal.hh"
#include "exceptions/exceptions.hh"
#undef SEASTAR_TESTING_MAIN
#include <seastar/testing/test_case.hh>
#include "test/lib/cql_test_env.hh"
#include "test/lib/cql_assertions.hh"
#include "test/lib/exception_utils.hh"

#include <seastar/core/future-util.hh>
#include "transport/messages/result_message.hh"
#include "utils/chunked_string.hh"

BOOST_AUTO_TEST_SUITE(castas_fcts_test)

SEASTAR_TEST_CASE(test_unsupported_conversions) {
    return do_with_cql_env_thread([&] (auto& e) {
        using ire = exceptions::invalid_request_exception;
        using exception_predicate::message_contains;
        e.execute_cql("CREATE TABLE air_quality_data_text (sensor_id text, time timestamp, co_ppm text, PRIMARY KEY (sensor_id, time));").get();
        BOOST_REQUIRE_EXCEPTION(e.execute_cql("select CAST(co_ppm AS int) from air_quality_data_text").get(), ire,
            message_contains("UTF8Type cannot be cast to org.apache.cassandra.db.marshal.Int32Type"));
        e.execute_cql("CREATE TABLE air_quality_data_ascii (sensor_id text, time timestamp, co_ppm ascii, PRIMARY KEY (sensor_id, time));").get();
        BOOST_REQUIRE_EXCEPTION(e.execute_cql("select CAST(co_ppm AS int) from air_quality_data_ascii").get(), ire,
            message_contains("AsciiType cannot be cast to org.apache.cassandra.db.marshal.Int32Type"));
    });
}

SEASTAR_TEST_CASE(test_time_casts_in_selection_clause) {
    return do_with_cql_env_thread([&] (auto& e) {
        e.execute_cql("CREATE TABLE test (a timeuuid primary key,"
                      "b timestamp,"
                      "c date,"
                      "d time)").get();

        e.execute_cql("INSERT INTO test (a, b, c, d) VALUES (d2177dd0-eaa2-11de-a572-001b779c76e3, '2015-05-21 11:03:02+00', '2015-05-21', '11:03:02')").get();
        {
            auto msg = e.execute_cql("SELECT CAST(a AS timestamp), CAST(a AS date), CAST(b as date), CAST(c AS timestamp) FROM test").get();
            assert_that(msg).is_rows().with_size(1).with_row({{to_bytes(timestamp_type->from_string("2009-12-17t00:26:29.805+00"))},
                                                              {to_bytes(simple_date_type->from_string("2009-12-17"))},
                                                              {to_bytes(simple_date_type->from_string("2015-05-21"))},
                                                              {to_bytes(timestamp_type->from_string("2015-05-21t00:00:00+00"))}});
        }
        {
            auto msg = e.execute_cql("SELECT CAST(CAST(a AS timestamp) AS text), CAST(CAST(a AS date) AS text), CAST(CAST(b as date) AS text), CAST(CAST(c AS timestamp) AS text) FROM test").get();
            assert_that(msg).is_rows().with_size(1).with_row({{to_bytes(utf8_type->from_string("2009-12-17T00:26:29.805Z"))},
                                                              {to_bytes(utf8_type->from_string("2009-12-17"))},
                                                              {to_bytes(utf8_type->from_string("2015-05-21"))},
                                                              {to_bytes(utf8_type->from_string("2015-05-21T00:00:00.000Z"))}});
        }
        {
            auto msg = e.execute_cql("SELECT CAST(a AS text), CAST(b as text), CAST(c AS text), CAST(d AS text) FROM test").get();
            assert_that(msg).is_rows().with_size(1).with_row({{to_bytes(utf8_type->from_string("d2177dd0-eaa2-11de-a572-001b779c76e3"))},
                                                              {to_bytes(utf8_type->from_string("2015-05-21T11:03:02.000Z"))},
                                                              {to_bytes(utf8_type->from_string("2015-05-21"))},
                                                              {to_bytes(utf8_type->from_string("11:03:02.000000000"))}});
        }
        {
            auto msg = e.execute_cql("SELECT CAST(CAST(a AS timestamp) AS ascii), CAST(CAST(a AS date) AS ascii), CAST(CAST(b as date) AS ascii), CAST(CAST(c AS timestamp) AS ascii) FROM test").get();
            assert_that(msg).is_rows().with_size(1).with_row({{to_bytes(ascii_type->from_string("2009-12-17T00:26:29.805Z"))},
                                                              {to_bytes(ascii_type->from_string("2009-12-17"))},
                                                              {to_bytes(ascii_type->from_string("2015-05-21"))},
                                                              {to_bytes(ascii_type->from_string("2015-05-21T00:00:00.000Z"))}});
        }
        {
            auto msg = e.execute_cql("SELECT CAST(a AS ascii), CAST(b as ascii), CAST(c AS ascii), CAST(d AS ascii) FROM test").get();
            assert_that(msg).is_rows().with_size(1).with_row({{to_bytes(ascii_type->from_string("d2177dd0-eaa2-11de-a572-001b779c76e3"))},
                                                              {to_bytes(ascii_type->from_string("2015-05-21T11:03:02.000Z"))},
                                                              {to_bytes(ascii_type->from_string("2015-05-21"))},
                                                              {to_bytes(ascii_type->from_string("11:03:02.000000000"))}});
        }
    });
}

SEASTAR_TEST_CASE(test_other_type_casts_in_selection_clause) {
    return do_with_cql_env_thread([&] (auto& e) {
        e.execute_cql("CREATE TABLE test (a ascii primary key,"
                      "b inet,"
                      "c boolean)").get();
        e.execute_cql("INSERT INTO test (a, b, c) VALUES ('test', '127.0.0.1', true)").get();
        {
            auto msg = e.execute_cql("SELECT CAST(a AS text), CAST(b as text), CAST(c AS text) FROM test").get();
            assert_that(msg).is_rows().with_size(1).with_row({{to_bytes(utf8_type->from_string("test"))},
                                                              {to_bytes(utf8_type->from_string("127.0.0.1"))},
                                                              {to_bytes(utf8_type->from_string("true"))}});
        }
        {
            auto msg = e.execute_cql("SELECT CAST(a AS ascii), CAST(b as ascii), CAST(c AS ascii) FROM test").get();
            assert_that(msg).is_rows().with_size(1).with_row({{to_bytes(ascii_type->from_string("test"))},
                                                              {to_bytes(ascii_type->from_string("127.0.0.1"))},
                                                              {to_bytes(ascii_type->from_string("true"))}});
        }
    });
}

SEASTAR_TEST_CASE(test_identity_casts) {
    return do_with_cql_env_thread([&] (auto& e) {
        const std::pair<data_type, const char*> type_value_pairs[] = {
                {ascii_type, "'val'"},
                {long_type, "0"},
                {bytes_type, "0x0000000000000003"},
                {boolean_type, "true"},
                {double_type, "0.0"},
                {float_type, "0.0"},
                {int32_type, "0"},
                {short_type, "0"},
                {utf8_type, "'val'"},
                {timestamp_type, "'2011-02-03 04:05+0000'"},
                {byte_type, "0"},
                {uuid_type, "123e4567-e89b-12d3-a456-426655440000"},
                {timeuuid_type, "123e4567-e89b-12d3-a456-426655440000"},
                {simple_date_type, "'2011-02-03'"},
                {time_type, "'08:12:54.123456789'"},
                {inet_addr_type, "'192.168.1.1'"},
                {varint_type, "0"},
                {decimal_type, "0.0"},
                {duration_type, "5h23m10s"},
        };

        for (const auto& [type, value] : type_value_pairs) {
            const auto type_name = type->cql3_type_name();
            cquery_nofail(e, format("create table t_{} (pk int primary key, v {})", type_name, type_name));
            cquery_nofail(e, format("insert into t_{} (pk, v) values (0, {})", type_name, value));
            cquery_nofail(e, format("select cast(v as {}) from t_{} where pk = 0", type_name, type_name, value));
        }
    });
}

// FIXME: Add test with user-defined functions after they are available.

BOOST_AUTO_TEST_SUITE_END()
