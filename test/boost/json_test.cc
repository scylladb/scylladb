
/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#define BOOST_TEST_MODULE json

#include <boost/test/unit_test.hpp>

#include <seastar/core/sstring.hh>

#include "bytes_ostream.hh"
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

// A string escaped in slices comes out as if it was escaped whole, also when a slice ends inside a
// multi-byte character.
BOOST_AUTO_TEST_CASE(test_escape_json_string_in_slices) {
    const auto input = sstring("tab\t \"quoted\" back\\slash \x01 chào 大家好 всем");
    const auto expected = sstring("tab\\t \\\"quoted\\\" back\\\\slash \\u0001 chào 大家好 всем");

    for (size_t slice = 1; slice <= 7; ++slice) {
        auto out = bytes_ostream{};
        for (size_t pos = 0; pos < input.size(); pos += slice) {
            rjson::escape_json_string(out, std::string_view(input).substr(pos, slice));
        }
        auto written = sstring{};
        for (bytes_view fragment : out.fragments()) {
            written += sstring(reinterpret_cast<const char*>(fragment.data()), fragment.size());
        }
        BOOST_CHECK_EQUAL(written, expected);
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
