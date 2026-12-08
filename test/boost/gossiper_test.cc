/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#undef SEASTAR_TESTING_MAIN
#include <seastar/testing/test_case.hh>

#include "gms/gossiper.hh"
#include "test/lib/cql_test_env.hh"

BOOST_AUTO_TEST_SUITE(gossiper_test)

// The REST handler rejects an address without state, but the state can also
// disappear after a caller checked it. Reproduces SCYLLADB-7005.
SEASTAR_TEST_CASE(test_force_remove_endpoint_without_state) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        auto& gossiper = env.gossiper().local();
        const gms::inet_address unknown("127.0.0.254");
        BOOST_REQUIRE(!gossiper.get_endpoint_state_ptr(unknown));

        gossiper.force_remove_endpoint(unknown, gms::null_permit_id).get();

        BOOST_REQUIRE(!gossiper.get_endpoint_state_ptr(unknown));
    });
}

BOOST_AUTO_TEST_SUITE_END()
