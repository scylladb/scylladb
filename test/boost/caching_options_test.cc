/*
 * Copyright (C) 2017-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "boost_test_macros.hh"
#include "test/lib/boost_test_main.hh"
#include "schema/caching_options.hh"

import boost.test;

BOOST_AUTO_TEST_CASE(test_caching_options) {
    using string_map = std::map<sstring, sstring>;
    {
        string_map in_map = { {"keys", "ALL"}, {"rows_per_partition", "NONE"}};
        caching_options co = caching_options::from_map(in_map);
        auto out_map = co.to_map();
        BOOST_REQUIRE(in_map == out_map);
    }
    {
        sstring in_str = "{\"keys\":\"NONE\",\"rows_per_partition\":\"10\"}";
        caching_options co = caching_options::from_sstring(in_str);
        sstring out_str = co.to_sstring();
        BOOST_REQUIRE_EQUAL(in_str, out_str);
    }
    {
        sstring in_str = "{\"keys\": \"SOME\", \"rows_per_partition\": \"ALL\"}";
        BOOST_REQUIRE_THROW(caching_options::from_sstring(in_str), std::exception);
    }
    {
        sstring in_str = "{\"keys\": \"NONE, }";
        BOOST_REQUIRE_THROW(caching_options::from_sstring(in_str), std::exception);
    }
}
