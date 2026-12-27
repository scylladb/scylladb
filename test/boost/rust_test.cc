/*
 * Copyright (C) 2022-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "boost_test_macros.hh"
#include "test/lib/boost_test_main.hh"

#include "rust/inc.hh"

import boost.test;

BOOST_AUTO_TEST_CASE(test_inc) {
    int k = 1;
    BOOST_REQUIRE(rust::inc(k) == 2);
}
