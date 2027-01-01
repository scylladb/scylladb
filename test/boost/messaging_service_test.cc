/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#undef SEASTAR_TESTING_MAIN
#include <seastar/testing/test_case.hh>
#include <seastar/testing/thread_test_case.hh>
#include <seastar/core/abort_source.hh>

#include "test/lib/cql_test_env.hh"
#include "gms/inet_address_serializer.hh"
#include "message/messaging_service.hh"
#include "idl/uuid.dist.hh"
#include "idl/gossip.dist.hh"
#include "message/rpc_protocol_impl.hh"
#include "idl/uuid.dist.impl.hh"

using namespace std::chrono_literals;

namespace netw {
struct messaging_service_test_access {
    static size_t host_connections(const messaging_service& ms) {
        return ms._host_connections.size();
    }
};
} // namespace netw

BOOST_AUTO_TEST_SUITE(messaging_service_test)

// A connection must be tracked once, no matter how many CLIENT_ID messages it sends.
// Reproduces SCYLLADB-7355.
SEASTAR_THREAD_TEST_CASE(test_repeated_client_id_is_registered_once) {
    cql_test_config cfg;
    cfg.ms_listen = true;
    do_with_cql_env_thread(
            [](cql_test_env& env) {
                auto& sharded_ms = env.get_messaging_service();
                auto& ms = sharded_ms.local();
                const auto host_id = ms.host_id();
                abort_source as;

                // The messages of a connection are handled in order, so the reply means that the CLIENT_IDs before it were handled.
                auto sync = [&] {
                    ser::gossip_rpc_verbs::send_gossip_echo(&ms, host_id, netw::messaging_service::clock_type::now() + 30s, as, 0, false).get();
                };
                auto tracked = [&] {
                    return sharded_ms.map_reduce0(netw::messaging_service_test_access::host_connections, size_t(0), std::plus<size_t>()).get();
                };

                // The first message of a new connection is a CLIENT_ID.
                sync();
                const auto before = tracked();
                BOOST_REQUIRE_GT(before, 0u);

                auto client = ms.get_rpc_client(netw::messaging_verb::GOSSIP_ECHO, ms.addr_for_host_id(host_id), host_id);
                auto send_client_id =
                        ms.rpc()->make_client<rpc::no_wait_type(gms::inet_address, uint32_t, uint64_t, utils::UUID)>(netw::messaging_verb::CLIENT_ID);
                for (int i = 0; i < 5; ++i) {
                    // The same host ID, and another one.
                    send_client_id(*client, ms.broadcast_address(), 0u, uint64_t(1024), host_id.uuid()).get();
                    send_client_id(*client, ms.broadcast_address(), 0u, uint64_t(1024), utils::make_random_uuid()).get();
                }
                sync();
                BOOST_REQUIRE(!client->error());
                BOOST_REQUIRE_EQUAL(tracked(), before);

                // Closed connections are forgotten, also if each had another host ID.
                for (int i = 0; i < 300; ++i) {
                    netw::messaging_service::rpc_protocol_client_wrapper c(
                            ms.rpc()->protocol(), rpc::client_options{}, socket_address(ms.broadcast_address(), ms.port()));
                    send_client_id(c, ms.broadcast_address(), 0u, uint64_t(1024), utils::make_random_uuid()).get();
                    c.stop().get();
                }
                BOOST_REQUIRE_LE(tracked(), before + 65 * smp::count);
            },
            cfg)
            .get();
}

BOOST_AUTO_TEST_SUITE_END()
