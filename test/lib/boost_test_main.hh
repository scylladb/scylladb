/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

// Defines main() for a Boost.Test program that doesn't need a Seastar
// reactor. Include it in one translation unit of the program.
//
// It replaces defining BOOST_TEST_MODULE before including Boost.Test, which
// needs Boost.Test's own headers. Those that need a reactor include
// <seastar/testing/main.hh> or "test/lib/scylla_test_case.hh" instead.

import std;
import boost.test;

int main(int argc, char** argv) {
    return boost::unit_test::unit_test_main([] {
        namespace framework = boost::unit_test::framework;
        auto& suite = framework::master_test_suite();
        suite.p_name.value = std::filesystem::path(suite.argv[0]).filename().string();
        return true;
    }, argc, argv);
}
