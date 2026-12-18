/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */


#include <filesystem>
#include <string>
#include <boost/test/unit_test.hpp>
#include <seastar/http/response_parser.hh>
#include <seastar/net/api.hh>
#include <seastar/testing/test_case.hh>
#include "locator/snitch_base.hh"

namespace fs = std::filesystem;

static fs::path test_files_subdir("test/resource/snitch_property_files");

future<> one_test(const std::string& property_fname, bool exp_result) {
    using namespace locator;
    using namespace std::filesystem;

    printf("Testing %s property file: %s\n",
           (exp_result ? "well-formed" : "ill-formed"),
           property_fname.c_str());

    path fname(test_files_subdir);
    fname /= path(property_fname);

    auto my_address = gms::inet_address("localhost");

    snitch_config cfg;
    cfg.name = "Ec2Snitch";
    cfg.properties_file_name = fname.string();
    cfg.listen_address = my_address;
    cfg.broadcast_address = my_address;
    return load_snitch(cfg).then_wrapped([exp_result] (auto&& f) {
        try {
            f.get();
            if (!exp_result) {
                BOOST_ERROR("Failed to catch an error in a malformed "
                            "configuration file");
            }
        } catch (std::exception& e) {
            BOOST_CHECK(!exp_result);
        }
    });
}

#define GOSSIPING_TEST_CASE(tag, exp_res) \
SEASTAR_TEST_CASE(tag) { \
    return one_test(#tag".property", exp_res); \
}

////////////////////////////////////////////////////////////////////////////////
GOSSIPING_TEST_CASE(good_1,                    true);
