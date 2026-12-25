/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#undef SEASTAR_TESTING_MAIN
#include <seastar/testing/test_case.hh>
#include <seastar/util/defer.hh>

#include "test/lib/cql_test_env.hh"
#include "gms/gossiper.hh"
#include "gms/versioned_value.hh"
#include "replica/database.hh"
#include "service/load_broadcaster.hh"

// An exception from a gossip listener aborts the node, so the listeners must
// ignore invalid values from other nodes. Reproduces SCYLLADB-7339.

using gms::application_state;

static gms::versioned_value val(sstring value) {
    return gms::versioned_value(utils::chunked_string(value));
}

BOOST_AUTO_TEST_SUITE(gossip_listeners_test)

SEASTAR_TEST_CASE(test_load_broadcaster_ignores_invalid_load) {
    return do_with_cql_env_thread([](cql_test_env& env) {
        auto lb = seastar::make_shared<service::load_broadcaster>(env.db(), env.gossiper().local());
        auto stop = defer([&]() noexcept {
            lb->stop_broadcasting().get();
        });
        const auto id = locator::host_id::create_random_id();
        const auto ip = gms::inet_address("127.0.0.2");

        auto change_load = [&](sstring load) {
            lb->on_change(ip, id, {{application_state::LOAD, val(load)}}, gms::null_permit_id).get();
        };

        change_load("invalid");
        BOOST_REQUIRE(!lb->get_load_info().contains(id));

        change_load("12.5");
        BOOST_REQUIRE_EQUAL(lb->get_load_info().at(id), 12.5);

        // Not a number, out of the range of double, and not valid in the JSON of the REST API.
        for (const auto* load : {"", "invalid", "1e999", "nan", "inf"}) {
            change_load(load);
            BOOST_REQUIRE_EQUAL(lb->get_load_info().at(id), 12.5);

            gms::endpoint_state es(ip);
            es.add_application_state(application_state::LOAD, val(load));
            lb->on_join(ip, id, gms::make_endpoint_state_ptr(std::move(es)), gms::null_permit_id).get();
            BOOST_REQUIRE_EQUAL(lb->get_load_info().at(id), 12.5);
        }
    });
}

BOOST_AUTO_TEST_SUITE_END()
