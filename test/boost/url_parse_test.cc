/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "boost_test_macros.hh"
#include "test/lib/boost_test_main.hh"
#include "utils/http.hh"

import boost.test;

using namespace utils::http;

BOOST_AUTO_TEST_CASE(test_parse_ipv6) {

    static const std::string ipv6_addr_str = "2001:db8:4006:812::200e";
    auto info = parse_simple_url("http://[" + ipv6_addr_str + "]:8080");

    BOOST_CHECK_EQUAL(info.host, ipv6_addr_str);
    BOOST_CHECK_EQUAL(info.scheme, "http");
    BOOST_CHECK(!info.is_https());
    BOOST_CHECK_EQUAL(info.port, 8080);
    BOOST_CHECK_EQUAL(info.path, "");
}

BOOST_AUTO_TEST_CASE(test_parse_kmip) {
    auto info = parse_simple_url("kmip://127.0.0.1");

    BOOST_CHECK_EQUAL(info.host, "127.0.0.1");
    BOOST_CHECK_EQUAL(info.scheme, "kmip");
    BOOST_CHECK(!info.is_https());
    BOOST_CHECK_EQUAL(info.port, 80); // default
    BOOST_CHECK_EQUAL(info.path, "");
}

BOOST_AUTO_TEST_CASE(test_parse_https) {
    auto info = parse_simple_url("https://127.0.0.1");

    BOOST_CHECK_EQUAL(info.host, "127.0.0.1");
    BOOST_CHECK_EQUAL(info.scheme, "https");
    BOOST_CHECK(info.is_https());
    BOOST_CHECK_EQUAL(info.port, 443); // default

    info = parse_simple_url("HTTPS://www.apa.org");

    BOOST_CHECK_EQUAL(info.host, "www.apa.org");
    BOOST_CHECK_EQUAL(info.scheme, "HTTPS");
    BOOST_CHECK(info.is_https());
    BOOST_CHECK_EQUAL(info.port, 443); // default
    BOOST_CHECK_EQUAL(info.path, "");
}


BOOST_AUTO_TEST_CASE(test_parse_path) {
    auto info = parse_simple_url("https://127.0.0.1:333/ola/korv");

    BOOST_CHECK_EQUAL(info.host, "127.0.0.1");
    BOOST_CHECK_EQUAL(info.scheme, "https");
    BOOST_CHECK(info.is_https());
    BOOST_CHECK_EQUAL(info.port, 333); // default
    BOOST_CHECK_EQUAL(info.path, "/ola/korv");
}

BOOST_AUTO_TEST_CASE(test_parse_content_range) {
    auto r = parse_content_range("bytes 4096-8191/8192");
    BOOST_REQUIRE(r);
    BOOST_CHECK_EQUAL(r->first, 4096);
    BOOST_CHECK_EQUAL(r->last, 8191);
    BOOST_CHECK_EQUAL(r->total, 8192);

    // Only the form S3 and GCS send: the unit as is and a numeric length.
    for (std::string_view value : {
            "",
            "bytes 0-1",
            "bytes */8192",          // what a 416 carries: no range was satisfied
            "bytes 0-0/*",           // neither S3 nor GCS leaves the length out
            "Bytes 1-2/3",
            "bytes 0-1/2 ",
            "bytes +0-1/2",
            "bytes 0-18446744073709551616/18446744073709551617", // does not fit uint64_t
            "bytes 4-3/8192",        // last before first
            "bytes 4-10/10",         // last at or past the length
    }) {
        BOOST_CHECK_MESSAGE(!parse_content_range(value), fmt::format("\"{}\" parsed", value));
    }
}

BOOST_AUTO_TEST_CASE(test_url_encode) {
    const std::string_view unreserved = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~";
    BOOST_CHECK_EQUAL(url_encode(""), "");
    BOOST_CHECK_EQUAL(url_encode(unreserved), unreserved);
    BOOST_CHECK_EQUAL(url_encode("a/b c+d"), "a%2Fb%20c%2Bd");
    BOOST_CHECK_EQUAL(url_encode("%2a"), "%252a");
    BOOST_CHECK_EQUAL(url_encode("?#&=:@"), "%3F%23%26%3D%3A%40");
    // Bytes outside ASCII, and NUL.
    BOOST_CHECK_EQUAL(url_encode("\xc3\xa9\xff"), "%C3%A9%FF");
    BOOST_CHECK_EQUAL(url_encode(std::string_view("a\0b", 3)), "a%00b");
}
