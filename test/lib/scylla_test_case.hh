/*
 * Copyright (C) 2023-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

/* That's to define a new entry point that process scylla tests specific options */

#include "boost_test_macros.hh"
#include <seastar/testing/macros.hh>
#include "test/lib/scylla_tests_cmdline_options.hh"

import seastar;
import seastar.testing;
import boost.test;

int main(int argc, char** argv) {
    scylla_tests_cmdline_options_processor processor;
    auto [new_argc, new_argv] = processor.process_cmdline_options(argc, argv);
    return seastar::testing::entry_point(new_argc, new_argv);
}
