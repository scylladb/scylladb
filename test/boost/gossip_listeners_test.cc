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
#include "db/system_keyspace.hh"
#include "gms/gossiper.hh"
#include "gms/versioned_value.hh"
#include "replica/database.hh"
#include "service/load_broadcaster.hh"
#include "service/storage_service.hh"
#include "utils/UUID_gen.hh"

// An exception from a gossip listener aborts the node, so the listeners must
// ignore invalid values from other nodes. Reproduces SCYLLADB-7339.

using gms::application_state;

namespace service {
struct peer_info_test_access {
    static auto get(storage_service& ss, locator::host_id id, const gms::application_state_map& states) {
        return ss.get_peer_info_for_update(id, states);
    }
};
} // namespace service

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

SEASTAR_TEST_CASE(test_peer_info_ignores_invalid_values) {
    return do_with_cql_env_thread([](cql_test_env& env) {
        const auto id = locator::host_id::create_random_id();
        const auto schema_version = utils::UUID_gen::get_time_UUID();

        auto info = service::peer_info_test_access::get(env.get_storage_service().local(), id,
                {
                        {application_state::SCHEMA, val(fmt::to_string(schema_version))},
                        {application_state::RPC_ADDRESS, val("invalid address")},
                        {application_state::INTERNAL_IP, val("invalid address")},
                });
        BOOST_REQUIRE(info);
        BOOST_REQUIRE(info->schema_version == schema_version);
        BOOST_REQUIRE(!info->rpc_address);
        BOOST_REQUIRE(!info->preferred_ip);

        info = service::peer_info_test_access::get(env.get_storage_service().local(), id,
                {
                        {application_state::SCHEMA, val("invalid")},
                        {application_state::RPC_ADDRESS, val("127.0.0.2")},
                });
        BOOST_REQUIRE(info);
        BOOST_REQUIRE(!info->schema_version);
        BOOST_REQUIRE(info->rpc_address == net::inet_address("127.0.0.2"));
    });
}

BOOST_AUTO_TEST_SUITE_END()
