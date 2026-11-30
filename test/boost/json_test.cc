
/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#define BOOST_TEST_MODULE json

#include <boost/test/unit_test.hpp>

#include <seastar/core/sstring.hh>

#include "utils/rjson.hh"

using namespace seastar;

BOOST_AUTO_TEST_CASE(test_value_to_quoted_string) {
    std::vector<sstring> input = {
            "\"\\\b\f\n\r\t",
            sstring(1, '\0') + "\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0a\x0b\x0c\x0d\x0e\x0f\x10\x11\x12\x13\x14\x15\x16\x17\x18\x19\x1a\x1b\x1c\x1d\x1e\x1f",
            "regular string",
            "mixed\t\t\t\ba\f \007 string \002 fgh",
            "chào mọi người 123!",
            "ყველას მოგესალმებით 456?;",
            "всем привет",
            "大家好",
            ""
    };

    std::vector<sstring> expected = {
            "\"\\\"\\\\\\b\\f\\n\\r\\t\"",
            "\"\\u0000\\u0001\\u0002\\u0003\\u0004\\u0005\\u0006\\u0007\\b\\t\\n\\u000B\\f\\r\\u000E\\u000F\\u0010\\u0011\\u0012\\u0013\\u0014\\u0015\\u0016\\u0017\\u0018\\u0019\\u001A\\u001B\\u001C\\u001D\\u001E\\u001F\"",
            "\"regular string\"",
            "\"mixed\\t\\t\\t\\ba\\f \\u0007 string \\u0002 fgh\"",
            "\"chào mọi người 123!\"",
            "\"ყველას მოგესალმებით 456?;\"",
            "\"всем привет\"",
            "\"大家好\"",
            "\"\""
    };

    for (size_t i = 0; i < input.size(); ++i) {
        BOOST_CHECK_EQUAL(rjson::quote_json_string(input[i]), expected[i]);
    }
}

BOOST_AUTO_TEST_CASE(test_parsing_map_from_null) {
    std::map<sstring, sstring> empty_map;
    auto map1 = rjson::parse_to_map<std::map<sstring, sstring>>("null");
    auto map2 = rjson::parse_to_map<std::map<sstring, sstring>>("{}");
    BOOST_REQUIRE(map1 == map2);
    BOOST_REQUIRE(map1 == empty_map);
}

// Reproduces SCYLLADB-6989: when parsing failed after some values were already
// parsed, rjson::parse() leaked them. The leak is only detected in build modes
// with LeakSanitizer (debug and sanitize), which reports it when the test exits.
BOOST_AUTO_TEST_CASE(test_failed_parse_does_not_leak) {
    // Check that a parse error after a complete array frees the array.
    BOOST_REQUIRE_THROW(rjson::parse("{\"a\": [1, 2, 3], "), rjson::error);
    // Check that garbage after a complete document frees the document.
    BOOST_REQUIRE_THROW(rjson::parse("{\"a\": \"hello\"} garbage"), rjson::error);
    // Check that try_parse() also frees what it parsed before the error.
    BOOST_REQUIRE(!rjson::try_parse("{\"a\": [1, 2, 3], "));
    // Check that exceeding the maximum nesting level after a complete
    // array frees the array.
    BOOST_REQUIRE_THROW(rjson::parse("[[1, 2, 3], [[]]]", 2), rjson::error);
}

BOOST_AUTO_TEST_CASE(test_print_with_sorted_keys) {
    // Objects at any depth, also inside arrays, are printed with their
    // members sorted by name. Arrays keep their order.
    auto value = rjson::parse(R"({"b": {"y": 1, "x": [{"q": true, "p": null}, 2]}, "a": "s", "": 1.5})");
    BOOST_REQUIRE_EQUAL(rjson::print_with_sorted_keys(value),
            R"({"":1.5,"a":"s","b":{"x":[{"p":null,"q":true},2],"y":1}})");
    // These two values differ only in the order of the members of their
    // objects, so they are printed identically.
    auto reordered = rjson::parse(R"({"": 1.5, "b": {"x": [{"p": null, "q": true}, 2], "y": 1}, "a": "s"})");
    BOOST_REQUIRE_EQUAL(rjson::print_with_sorted_keys(reordered), rjson::print_with_sorted_keys(value));
    BOOST_REQUIRE_NE(rjson::print_with_sorted_keys(rjson::parse("[1, 2]")),
            rjson::print_with_sorted_keys(rjson::parse("[2, 1]")));
    // Names are compared byte by byte, so a non-ASCII name follows the ASCII
    // ones, and a name is preceded by its prefix.
    BOOST_REQUIRE_EQUAL(rjson::print_with_sorted_keys(rjson::parse(R"({"ż": 1, "ab": 2, "a": 3, "B": 4})")),
            R"({"B":4,"a":3,"ab":2,"ż":1})");
}

BOOST_AUTO_TEST_CASE(test_print_with_sorted_keys_same_as_print_for_sorted_value) {
    // A value whose objects are already sorted is printed exactly as by
    // print(). A caller can then change from print() to
    // print_with_sorted_keys() and keep the bytes of such values.
    for (const char* json : {
            R"({"M":{"a":{"N":"1"},"b":{"L":[{"S":"x"},{"M":{}}]}}})",
            R"({"SS":["b","a"]})",
            R"({"NULL":true})",
            R"("str\u0000ing\n")",
            R"([1,-2,3.25,1e300,18446744073709551615,-9223372036854775808])",
            "{}",
            "[]"}) {
        auto value = rjson::parse(json);
        BOOST_REQUIRE_EQUAL(rjson::print_with_sorted_keys(value), rjson::print(value));
    }
}

BOOST_AUTO_TEST_CASE(test_print_with_sorted_keys_max_nested_level) {
    auto value = rjson::parse(R"({"a":[{"b":1}]})");
    BOOST_REQUIRE_EQUAL(rjson::print_with_sorted_keys(value, 3), R"({"a":[{"b":1}]})");
    BOOST_REQUIRE_THROW(rjson::print_with_sorted_keys(value, 2), rjson::error);
}
