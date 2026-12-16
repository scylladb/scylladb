/*
 * Copyright (C) 2023-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <boost/test/unit_test.hpp>
#include <boost/test/tools/output_test_stream.hpp>
#include <chrono>
#include <fmt/ranges.h>
#include <seastar/util/closeable.hh>
#include <seastar/core/future.hh>
#include <seastar/core/sleep.hh>
#include "test/lib/scylla_test_case.hh"
#include "test/lib/test_utils.hh"
#include "locator/token_metadata.hh"
#include "locator/simple_strategy.hh"
#include "locator/abstract_replication_strategy.hh"
#include <seastar/core/sharded.hh>
#include "locator/everywhere_replication_strategy.hh"
#include "locator/network_topology_strategy.hh"
#include "locator/local_strategy.hh"
#include <fmt/std.h>
#include "service/topology_state_machine.hh"

using namespace locator;

namespace {
    const auto ks_name = sstring("test-ks");

    host_id gen_id(int id) {
        return host_id{utils::UUID(0, id)};
    }

    endpoint_dc_rack get_dc_rack(host_id) {
        return {
            .dc = "unk-dc",
            .rack = "unk-rack"
        };
    }

    token_metadata::config create_token_metadata_config(host_id this_host_id) {
        return token_metadata::config{topology::config{
            .this_host_id = this_host_id,
            .local_dc_rack = get_dc_rack(this_host_id)
        }};
    }

    template <typename Strategy>
    mutable_static_erm_ptr create_erm(mutable_token_metadata_ptr tmptr, replication_strategy_config_options opts = {}) {
        dc_rack_fn get_dc_rack_fn = get_dc_rack;
        tmptr->update_topology_change_info(get_dc_rack_fn).get();
        auto& topo = tmptr->get_topology();
        auto strategy = seastar::make_shared<Strategy>(replication_strategy_params(opts, std::nullopt, std::nullopt), &topo);
        return calculate_vnode_effective_replication_map(std::move(strategy), tmptr).get();
    }
}

SEASTAR_THREAD_TEST_CASE(test_pending_and_read_endpoints_for_everywhere_strategy) {
    const auto e1_id = gen_id(1);
    const auto e2_id = gen_id(2);
    const auto t1 = dht::token::from_int64(10);
    const auto t2 = dht::token::from_int64(20);

    semaphore sem(1);
    auto tm_cfg = create_token_metadata_config(e1_id);
    shared_token_metadata stm([&] () noexcept { return get_units(sem, 1); }, tm_cfg);
    auto stop_stm = deferred_stop(stm);
    auto token_metadata = stm.make_token_metadata_ptr();
    token_metadata->update_topology(e1_id, get_dc_rack(e1_id), node::state::normal);
    token_metadata->update_topology(e2_id, get_dc_rack(e2_id), node::state::normal);
    token_metadata->update_normal_tokens({t1}, e1_id).get();
    token_metadata->add_bootstrap_token(t2, e2_id);
    token_metadata->set_read_new(token_metadata::read_new_t::yes);

    auto erm = create_erm<everywhere_replication_strategy>(token_metadata);
    BOOST_REQUIRE_EQUAL(erm->get_pending_replicas(t2),
        host_id_vector_topology_change{e2_id});
    BOOST_REQUIRE_EQUAL(erm->get_replicas_for_reading(t2),
        (host_id_vector_replica_set{e2_id, e1_id}));
}

SEASTAR_THREAD_TEST_CASE(test_pending_endpoints_for_bootstrap_second_node) {
    const auto t1 = dht::token::from_int64(1);
    const auto t2 = dht::token::from_int64(100);
    const auto e1_id = gen_id(1);
    const auto e2_id = gen_id(2);

    semaphore sem(1);
    auto tm_cfg = create_token_metadata_config(e1_id);
    shared_token_metadata stm([&] () noexcept { return get_units(sem, 1); }, tm_cfg);
    auto stop_stm = deferred_stop(stm);
    auto token_metadata = stm.make_token_metadata_ptr();
    token_metadata->update_topology(e1_id, get_dc_rack(e1_id), node::state::normal);
    token_metadata->update_topology(e2_id, get_dc_rack(e2_id), node::state::normal);
    token_metadata->update_normal_tokens({t1}, e1_id).get();
    token_metadata->add_bootstrap_token(t2, e2_id);

    auto erm = create_erm<simple_strategy>(token_metadata, {{"replication_factor", "1"}});
    BOOST_REQUIRE_EQUAL(erm->get_pending_replicas(dht::token::from_int64(0)),
        host_id_vector_topology_change{});
    BOOST_REQUIRE_EQUAL(erm->get_pending_replicas(dht::token::from_int64(1)),
        host_id_vector_topology_change{});
    BOOST_REQUIRE_EQUAL(erm->get_pending_replicas(dht::token::from_int64(2)),
        host_id_vector_topology_change{e2_id});
    BOOST_REQUIRE_EQUAL(erm->get_pending_replicas(dht::token::from_int64(100)),
        host_id_vector_topology_change{e2_id});
    BOOST_REQUIRE_EQUAL(erm->get_pending_replicas(dht::token::from_int64(101)),
        host_id_vector_topology_change{});
}

SEASTAR_THREAD_TEST_CASE(test_pending_endpoints_for_bootstrap_with_replicas) {
    const auto t1 = dht::token::from_int64(1);
    const auto t10 = dht::token::from_int64(10);
    const auto t100 = dht::token::from_int64(100);
    const auto t1000 = dht::token::from_int64(1000);
    const auto e1_id = gen_id(1);
    const auto e2_id = gen_id(2);
    const auto e3_id = gen_id(3);

    semaphore sem(1);
    auto tm_cfg = create_token_metadata_config(e1_id);
    shared_token_metadata stm([&] () noexcept { return get_units(sem, 1); }, tm_cfg);
    auto stop_stm = deferred_stop(stm);
    auto token_metadata = stm.make_token_metadata_ptr();
    token_metadata->update_topology(e1_id, get_dc_rack(e1_id), node::state::normal);
    token_metadata->update_topology(e2_id, get_dc_rack(e2_id), node::state::normal);
    token_metadata->update_topology(e3_id, get_dc_rack(e3_id), node::state::normal);
    token_metadata->update_normal_tokens({t1, t1000}, e2_id).get();
    token_metadata->update_normal_tokens({t10}, e3_id).get();
    token_metadata->add_bootstrap_token(t100, e1_id);

    auto erm = create_erm<simple_strategy>(token_metadata, {{"replication_factor", "2"}});
    BOOST_REQUIRE_EQUAL(erm->get_pending_replicas(dht::token::from_int64(1)),
        host_id_vector_topology_change{});
    BOOST_REQUIRE_EQUAL(erm->get_pending_replicas(dht::token::from_int64(2)),
        host_id_vector_topology_change{e1_id});
    BOOST_REQUIRE_EQUAL(erm->get_pending_replicas(dht::token::from_int64(11)),
        host_id_vector_topology_change{e1_id});
    BOOST_REQUIRE_EQUAL(erm->get_pending_replicas(dht::token::from_int64(100)),
        host_id_vector_topology_change{e1_id});
    BOOST_REQUIRE_EQUAL(erm->get_pending_replicas(dht::token::from_int64(101)),
        host_id_vector_topology_change{});
}

SEASTAR_THREAD_TEST_CASE(test_pending_endpoints_for_leave_with_replicas) {
    const auto t1 = dht::token::from_int64(1);
    const auto t10 = dht::token::from_int64(10);
    const auto t100 = dht::token::from_int64(100);
    const auto t1000 = dht::token::from_int64(1000);
    const auto e1_id = gen_id(1);
    const auto e2_id = gen_id(2);
    const auto e3_id = gen_id(3);

    semaphore sem(1);
    auto tm_cfg = create_token_metadata_config(e1_id);
    shared_token_metadata stm([&] () noexcept { return get_units(sem, 1); }, tm_cfg);
    auto stop_stm = deferred_stop(stm);
    auto token_metadata = stm.make_token_metadata_ptr();
    token_metadata->update_topology(e1_id, get_dc_rack(e1_id), node::state::normal);
    token_metadata->update_topology(e2_id, get_dc_rack(e2_id), node::state::normal);
    token_metadata->update_topology(e3_id, get_dc_rack(e3_id), node::state::normal);
    token_metadata->update_normal_tokens({t1, t1000}, e2_id).get();
    token_metadata->update_normal_tokens({t10}, e3_id).get();
    token_metadata->update_normal_tokens({t100}, e1_id).get();
    token_metadata->add_leaving_endpoint(e1_id);

    auto erm = create_erm<simple_strategy>(token_metadata, {{"replication_factor", "2"}});
    BOOST_REQUIRE_EQUAL(erm->get_pending_replicas(dht::token::from_int64(1)),
        host_id_vector_topology_change{});
    BOOST_REQUIRE_EQUAL(erm->get_pending_replicas(dht::token::from_int64(2)),
        host_id_vector_topology_change{e2_id});
    BOOST_REQUIRE_EQUAL(erm->get_pending_replicas(dht::token::from_int64(11)),
        host_id_vector_topology_change{e3_id});
    BOOST_REQUIRE_EQUAL(erm->get_pending_replicas(dht::token::from_int64(100)),
        host_id_vector_topology_change{e3_id});
    BOOST_REQUIRE_EQUAL(erm->get_pending_replicas(dht::token::from_int64(101)),
        host_id_vector_topology_change{});
}

SEASTAR_THREAD_TEST_CASE(test_pending_endpoints_for_replace_with_replicas) {
    const auto t1 = dht::token::from_int64(1);
    const auto t10 = dht::token::from_int64(10);
    const auto t100 = dht::token::from_int64(100);
    const auto t1000 = dht::token::from_int64(1000);
    const auto e1_id = gen_id(1);
    const auto e2_id = gen_id(2);
    const auto e3_id = gen_id(3);
    const auto e4_id = gen_id(4);

    semaphore sem(1);
    auto tm_cfg = create_token_metadata_config(e1_id);
    shared_token_metadata stm([&] () noexcept { return get_units(sem, 1); }, tm_cfg);
    auto stop_stm = deferred_stop(stm);
    auto token_metadata = stm.make_token_metadata_ptr();
    token_metadata->update_topology(e1_id, get_dc_rack(e1_id), node::state::normal);
    token_metadata->update_topology(e2_id, get_dc_rack(e2_id), node::state::normal);
    token_metadata->update_topology(e3_id, get_dc_rack(e3_id), node::state::normal);
    token_metadata->update_topology(e4_id, get_dc_rack(e4_id), node::state::normal);
    token_metadata->update_normal_tokens({t1000}, e1_id).get();
    token_metadata->update_normal_tokens({t1, t100}, e2_id).get();
    token_metadata->update_normal_tokens({t10}, e3_id).get();
    token_metadata->add_replacing_endpoint(e3_id, e4_id);

    auto erm = create_erm<simple_strategy>(token_metadata, {{"replication_factor", "2"}});
    BOOST_REQUIRE_EQUAL(erm->get_pending_replicas(dht::token::from_int64(100)),
        host_id_vector_topology_change{});
    BOOST_REQUIRE_EQUAL(erm->get_pending_replicas(dht::token::from_int64(1000)),
        host_id_vector_topology_change{});
    BOOST_REQUIRE_EQUAL(erm->get_pending_replicas(dht::token::from_int64(1001)),
        host_id_vector_topology_change{e4_id});
    BOOST_REQUIRE_EQUAL(erm->get_pending_replicas(dht::token::from_int64(1)),
        host_id_vector_topology_change{e4_id});
    BOOST_REQUIRE_EQUAL(erm->get_pending_replicas(dht::token::from_int64(2)),
        host_id_vector_topology_change{e4_id});
    BOOST_REQUIRE_EQUAL(erm->get_pending_replicas(dht::token::from_int64(10)),
        host_id_vector_topology_change{e4_id});
    BOOST_REQUIRE_EQUAL(erm->get_pending_replicas(dht::token::from_int64(11)),
        host_id_vector_topology_change{});
}

SEASTAR_THREAD_TEST_CASE(test_endpoints_for_reading_when_bootstrap_with_replicas) {
    const auto t1 = dht::token::from_int64(1);
    const auto t10 = dht::token::from_int64(10);
    const auto t100 = dht::token::from_int64(100);
    const auto t1000 = dht::token::from_int64(1000);
    const auto e1_id = gen_id(1);
    const auto e2_id = gen_id(2);
    const auto e3_id = gen_id(3);

    semaphore sem(1);
    auto tm_cfg = create_token_metadata_config(e1_id);
    shared_token_metadata stm([&] () noexcept { return get_units(sem, 1); }, tm_cfg);
    auto stop_stm = deferred_stop(stm);
    auto token_metadata = stm.make_token_metadata_ptr();
    token_metadata->update_topology(e1_id, get_dc_rack(e1_id), node::state::normal);
    token_metadata->update_topology(e2_id, get_dc_rack(e2_id), node::state::normal);
    token_metadata->update_topology(e3_id, get_dc_rack(e3_id), node::state::normal);
    token_metadata->update_normal_tokens({t1, t1000}, e2_id).get();
    token_metadata->update_normal_tokens({t10}, e3_id).get();
    token_metadata->add_bootstrap_token(t100, e1_id);

    auto check_endpoints = [](mutable_static_erm_ptr erm, int64_t t,
        host_id_vector_replica_set expected_replicas,
        std::source_location sl = std::source_location::current())
    {
        BOOST_TEST_INFO("line: " << sl.line());
        const auto expected_set = std::unordered_set<locator::host_id>(expected_replicas.begin(),
            expected_replicas.end());
        const auto actual_replicas = erm->get_replicas_for_reading(dht::token::from_int64(t));
        const auto actual_set = std::unordered_set<locator::host_id>(actual_replicas.begin(),
            actual_replicas.end());
        BOOST_REQUIRE_EQUAL(expected_set, actual_set);
    };

    auto check_no_endpoints = [](mutable_static_erm_ptr erm, int64_t t,
        std::source_location sl = std::source_location::current())
    {
        BOOST_TEST_INFO("line: " << sl.line());
        BOOST_REQUIRE_EQUAL(erm->get_replicas_for_reading(dht::token::from_int64(t)),
                            erm->get_natural_replicas(dht::token::from_int64(t)));
    };

    {
        auto erm = create_erm<simple_strategy>(token_metadata, {{"replication_factor", "2"}});
        check_no_endpoints(erm, 2);
    }

    {
        token_metadata->set_read_new(locator::token_metadata::read_new_t::yes);
        auto erm = create_erm<simple_strategy>(token_metadata, {{"replication_factor", "2"}});

        check_endpoints(erm, 2, {e3_id, e1_id});
        check_endpoints(erm, 10, {e3_id, e1_id});
        check_endpoints(erm, 11, {e1_id, e2_id});
        check_endpoints(erm, 100, {e1_id, e2_id});
        check_no_endpoints(erm, 101);
        check_no_endpoints(erm, 1001);
        check_no_endpoints(erm, 1);
    }
}

SEASTAR_THREAD_TEST_CASE(test_replace_node_with_same_endpoint) {
    const auto t1 = dht::token::from_int64(1);
    const auto e1_id1 = gen_id(1);
    const auto e1_id2 = gen_id(2);

    semaphore sem(1);
    auto tm_cfg = create_token_metadata_config(e1_id2);
    shared_token_metadata stm([&] () noexcept { return get_units(sem, 1); }, tm_cfg);
    auto stop_stm = deferred_stop(stm);
    auto token_metadata = stm.make_token_metadata_ptr();
    token_metadata->update_topology(e1_id1, get_dc_rack(e1_id1), node::state::being_replaced);
    token_metadata->update_normal_tokens({t1}, e1_id1).get();

    token_metadata->update_topology(e1_id2, get_dc_rack(e1_id2), node::state::replacing);

    token_metadata->add_replacing_endpoint(e1_id1, e1_id2);

    auto erm = create_erm<simple_strategy>(token_metadata, {{"replication_factor", "2"}});
    BOOST_REQUIRE_EQUAL(erm->get_pending_replicas(dht::token::from_int64(1)),
        host_id_vector_topology_change{e1_id2});
    BOOST_REQUIRE_EQUAL(erm->get_natural_replicas(dht::token::from_int64(1)),
        host_id_vector_replica_set{e1_id1});
    BOOST_REQUIRE_EQUAL(token_metadata->get_endpoint(t1), e1_id1);
}

// A node given a subset of its tokens loses the others, also from the sorted tokens.
SEASTAR_THREAD_TEST_CASE(test_update_normal_tokens_drops_tokens) {
    const auto e1_id = gen_id(1);
    const auto e2_id = gen_id(2);
    const auto t1 = dht::token::from_int64(10);
    const auto t2 = dht::token::from_int64(20);
    const auto t3 = dht::token::from_int64(30);

    semaphore sem(1);
    auto tm_cfg = create_token_metadata_config(e1_id);
    shared_token_metadata stm([&] () noexcept { return get_units(sem, 1); }, tm_cfg);
    auto stop_stm = deferred_stop(stm);
    auto tmptr = stm.make_token_metadata_ptr();
    auto& tm = *tmptr;

    tm.update_topology(e1_id, get_dc_rack(e1_id), node::state::normal);
    tm.update_topology(e2_id, get_dc_rack(e2_id), node::state::normal);
    tm.update_normal_tokens({t1, t2}, e1_id).get();
    tm.update_normal_tokens({t3}, e2_id).get();
    BOOST_REQUIRE(std::ranges::equal(tm.sorted_tokens(), std::vector{t1, t2, t3}));

    tm.update_normal_tokens({t1}, e1_id).get();
    BOOST_REQUIRE(std::ranges::equal(tm.sorted_tokens(), std::vector{t1, t3}));
    BOOST_REQUIRE(!tm.get_endpoint(t2));
    BOOST_REQUIRE(tm.get_tokens(e1_id) == std::vector{t1});
    BOOST_REQUIRE(tm.first_token(t2) == t3);
}

SEASTAR_THREAD_TEST_CASE(test_stale_version_notification) {
    const auto e1_id = gen_id(1);

    semaphore sem(1);
    auto tm_cfg = create_token_metadata_config(e1_id);
    shared_token_metadata stm([&] () noexcept { return get_units(sem, 1); }, tm_cfg);
    auto stop_stm = deferred_stop(stm);
    stm.set_stall_detector_threshold(std::chrono::steady_clock::duration(std::chrono::milliseconds(10)));

    // hold the first version
    auto tm = stm.get();
    auto token_metadata = stm.make_token_metadata_ptr();
    stm.mutate_token_metadata([] (auto& md) {
        md.set_version(service::topology::version_t{42});
        return make_ready_future();
    }).get();

    seastar::sleep(std::chrono::milliseconds(20)).get(); // wait for the notification task to run

    boost::test_tools::output_test_stream my_stream;
    std::streambuf* oldCerr = std::cerr.rdbuf();
    std::cerr.rdbuf(my_stream.rdbuf());

    // free expired version
    tm = stm.get();

    std::cerr.rdbuf(oldCerr);

    BOOST_TEST(my_stream.str().find("topology version 0 held for") != std::string::npos);
}

SEASTAR_THREAD_TEST_CASE(test_raw_token) {
    const auto t1 = dht::token::from_int64(1);
    const auto t2 = dht::token::from_int64(2);

    dht::raw_token_opt rt_opt;
    BOOST_REQUIRE(!rt_opt);
    rt_opt = dht::raw_token(t1);
    BOOST_REQUIRE(*rt_opt == t1);

    BOOST_REQUIRE(dht::raw_token() == dht::minimum_token());
    BOOST_REQUIRE(dht::raw_token() < dht::raw_token(dht::first_token()));
    BOOST_REQUIRE(dht::raw_token() < dht::first_token());
    BOOST_REQUIRE(dht::raw_token() < dht::maximum_token());

    auto rt1 = dht::raw_token(t1);
    BOOST_REQUIRE(bool(rt1));
    BOOST_REQUIRE(rt1 > dht::raw_token());
    BOOST_REQUIRE(rt1 > dht::minimum_token());
    BOOST_REQUIRE_EQUAL(rt1, t1);
    BOOST_REQUIRE(rt1 == t1);
    BOOST_REQUIRE(rt1 < t2);
    BOOST_REQUIRE(rt1 < dht::maximum_token());
}

// get_datacenter_token_owners() and get_datacenter_racks_token_owners()
// are cached by token_metadata. Verify that the caches are invalidated
// by the token_metadata mutators that can change them, and are not
// carried over stale by cloning.
SEASTAR_THREAD_TEST_CASE(test_datacenter_token_owners_track_mutations) {
    const auto e1_id = gen_id(1);
    const auto e2_id = gen_id(2);
    const auto e3_id = gen_id(3);
    const auto t1 = dht::token::from_int64(10);
    const auto t2 = dht::token::from_int64(20);
    const auto t3 = dht::token::from_int64(30);
    const endpoint_dc_rack dc1_rack1{"dc1", "rack1"};
    const endpoint_dc_rack dc1_rack2{"dc1", "rack2"};
    const endpoint_dc_rack dc2_rack1{"dc2", "rack1"};
    const endpoint_dc_rack dc2_rack2{"dc2", "rack2"};

    using dc_owners_map = std::unordered_map<sstring, std::unordered_set<host_id>>;
    using dc_racks_owners_map = std::unordered_map<sstring, std::unordered_map<sstring, std::unordered_set<host_id>>>;

    semaphore sem(1);
    auto tm_cfg = create_token_metadata_config(e1_id);
    shared_token_metadata stm([&] () noexcept { return get_units(sem, 1); }, tm_cfg);
    auto stop_stm = deferred_stop(stm);
    auto tmptr = stm.make_token_metadata_ptr();
    auto& tm = *tmptr;

    tm.update_topology(e1_id, dc1_rack1, node::state::normal);
    tm.update_topology(e2_id, dc1_rack2, node::state::normal);
    tm.update_normal_tokens({t1}, e1_id).get();
    tm.update_normal_tokens({t2}, e2_id).get();

    BOOST_REQUIRE(tm.get_datacenter_token_owners() == (dc_owners_map{{"dc1", {e1_id, e2_id}}}));
    BOOST_REQUIRE(tm.get_datacenter_racks_token_owners() == (dc_racks_owners_map{{"dc1", {{"rack1", {e1_id}}, {"rack2", {e2_id}}}}}));

    // A node that owns no tokens is not a token owner.
    tm.update_topology(e3_id, dc2_rack1, node::state::normal);
    BOOST_REQUIRE(tm.get_datacenter_token_owners() == (dc_owners_map{{"dc1", {e1_id, e2_id}}}));

    // Until it gets tokens.
    tm.update_normal_tokens({t3}, e3_id).get();
    BOOST_REQUIRE(tm.get_datacenter_token_owners() == (dc_owners_map{{"dc1", {e1_id, e2_id}}, {"dc2", {e3_id}}}));
    BOOST_REQUIRE(tm.get_datacenter_racks_token_owners() == (dc_racks_owners_map{
            {"dc1", {{"rack1", {e1_id}}, {"rack2", {e2_id}}}},
            {"dc2", {{"rack1", {e3_id}}}}}));

    // Moving a token owner to another DC/rack via update_topology().
    tm.update_topology(e2_id, dc2_rack2, std::nullopt);
    BOOST_REQUIRE(tm.get_datacenter_token_owners() == (dc_owners_map{{"dc1", {e1_id}}, {"dc2", {e2_id, e3_id}}}));
    BOOST_REQUIRE(tm.get_datacenter_racks_token_owners() == (dc_racks_owners_map{
            {"dc1", {{"rack1", {e1_id}}}},
            {"dc2", {{"rack1", {e3_id}}, {"rack2", {e2_id}}}}}));

    // Moving another token owner.
    tm.update_topology(e1_id, dc2_rack1);
    BOOST_REQUIRE(tm.get_datacenter_token_owners() == (dc_owners_map{{"dc2", {e1_id, e2_id, e3_id}}}));
    BOOST_REQUIRE(tm.get_datacenter_racks_token_owners() == (dc_racks_owners_map{
            {"dc2", {{"rack1", {e1_id, e3_id}}, {"rack2", {e2_id}}}}}));

    // A clone sees the same owners.
    auto clone = tm.clone_async().get();
    BOOST_REQUIRE(clone.get_datacenter_token_owners() == tm.get_datacenter_token_owners());
    BOOST_REQUIRE(clone.get_datacenter_racks_token_owners() == tm.get_datacenter_racks_token_owners());

    // Removing a token owner.
    tm.remove_endpoint(e3_id).get();
    BOOST_REQUIRE(tm.get_datacenter_token_owners() == (dc_owners_map{{"dc2", {e1_id, e2_id}}}));
    BOOST_REQUIRE(tm.get_datacenter_racks_token_owners() == (dc_racks_owners_map{
            {"dc2", {{"rack1", {e1_id}}, {"rack2", {e2_id}}}}}));

    // Mutating the original does not affect the clone.
    BOOST_REQUIRE(clone.get_datacenter_token_owners() == (dc_owners_map{{"dc2", {e1_id, e2_id, e3_id}}}));
    clone.clear_gently().get();
}

SEASTAR_THREAD_TEST_CASE(test_clone_keeps_pending_replicas) {
    const auto e1_id = gen_id(1);
    const auto e2_id = gen_id(2);
    const auto token = dht::token::from_int64(50);
    const replication_strategy_config_options opts{{"replication_factor", "1"}};

    for (bool leaving : {false, true}) {
        semaphore sem(1);
        auto tm_cfg = create_token_metadata_config(e1_id);
        shared_token_metadata stm([&] () noexcept { return get_units(sem, 1); }, tm_cfg);
        auto stop_stm = deferred_stop(stm);
        auto token_metadata = stm.make_token_metadata_ptr();
        token_metadata->update_topology(e1_id, get_dc_rack(e1_id), node::state::normal);
        token_metadata->update_topology(e2_id, get_dc_rack(e2_id), node::state::normal);
        token_metadata->update_normal_tokens({dht::token::from_int64(1)}, e1_id).get();
        if (leaving) {
            token_metadata->update_normal_tokens({dht::token::from_int64(100)}, e2_id).get();
            token_metadata->add_leaving_endpoint(e2_id);
        } else {
            token_metadata->add_bootstrap_token(dht::token::from_int64(100), e2_id);
        }
        auto erm = create_erm<simple_strategy>(token_metadata, opts);
        BOOST_REQUIRE(!erm->get_pending_replicas(token).empty());

        // Clone on this shard and on the next one, as replicating token_metadata to all shards does.
        for (auto shard : {this_shard_id(), (this_shard_id() + 1) % this_smp_shard_count()}) {
            auto [pending, reading] = smp::submit_to(shard, [&] {
                return seastar::async([&] {
                    auto clone = make_lw_shared<locator::token_metadata>(token_metadata->clone_async().get());
                    auto strategy = seastar::make_shared<simple_strategy>(
                            replication_strategy_params(opts, std::nullopt, std::nullopt), &clone->get_topology());
                    auto clone_erm = calculate_vnode_effective_replication_map(std::move(strategy), clone).get();
                    auto replicas = std::make_pair(clone_erm->get_pending_replicas(token), clone_erm->get_replicas_for_reading(token));
                    clone_erm = nullptr;
                    clone->clear_gently().get();
                    return replicas;
                });
            }).get();
            BOOST_REQUIRE_EQUAL(pending, erm->get_pending_replicas(token));
            BOOST_REQUIRE_EQUAL(reading, erm->get_replicas_for_reading(token));
        }
    }
}

// The factory clones the replicas of the map offered for reuse, if it has the same
// replication strategy, and they are the ones that would be calculated.
SEASTAR_THREAD_TEST_CASE(test_vnode_replicas_reused_for_the_same_strategy) {
    const auto e1_id = gen_id(1);
    const auto e2_id = gen_id(2);
    const auto e3_id = gen_id(3);
    const auto e4_id = gen_id(4);
    const auto e5_id = gen_id(5);
    const std::unordered_map<host_id, endpoint_dc_rack> location = {
        {e1_id, {"dc1", "r1"}}, {e2_id, {"dc1", "r2"}}, {e3_id, {"dc1", "r1"}}, {e4_id, {"dc2", "r1"}}, {e5_id, {"dc1", "r2"}},
    };

    semaphore sem(1);
    shared_token_metadata stm([&] () noexcept { return get_units(sem, 1); },
            token_metadata::config{topology::config{.this_host_id = e1_id, .local_dc_rack = location.at(e1_id)}});
    auto stop_stm = deferred_stop(stm);
    sharded<effective_replication_map_factory> ermf;
    ermf.start().get();
    auto stop_ermf = deferred_stop(ermf);
    auto& factory = ermf.local();

    // The same ring, with e5 bootstrapping, under a new ring version on each call.
    auto make_tm = [&] {
        auto tm = stm.make_token_metadata_ptr();
        tm->invalidate_cached_rings();
        for (auto [id, token] : {std::pair(e1_id, 1), std::pair(e2_id, 10), std::pair(e3_id, 100), std::pair(e4_id, 1000)}) {
            tm->update_topology(id, location.at(id), node::state::normal);
            tm->update_normal_tokens({dht::token::from_int64(token)}, id).get();
        }
        tm->update_topology(e5_id, location.at(e5_id), node::state::bootstrapping);
        tm->add_bootstrap_token(dht::token::from_int64(500), e5_id);
        tm->set_read_new(token_metadata::read_new_t::yes);
        dc_rack_fn get_dc_rack_fn = [&] (host_id id) -> std::optional<endpoint_dc_rack> { return location.at(id); };
        tm->update_topology_change_info(get_dc_rack_fn).get();
        return tm;
    };

    const auto tm = make_tm();
    auto make_rs = [&]<typename Strategy>(std::type_identity<Strategy>, replication_strategy_config_options opts) -> replication_strategy_ptr {
        return seastar::make_shared<Strategy>(replication_strategy_params(opts, std::nullopt, std::nullopt), &tm->get_topology());
    };
    const auto simple = make_rs(std::type_identity<simple_strategy>(), {{"replication_factor", "2"}});
    const auto nts = make_rs(std::type_identity<network_topology_strategy>(), {{"dc1", "2"}, {"dc2", "1"}});
    const auto everywhere = make_rs(std::type_identity<everywhere_replication_strategy>(), {});

    auto reuses = [&] (replication_strategy_ptr old_rs, replication_strategy_ptr new_rs) {
        auto old_erm = factory.create_static_effective_replication_map(old_rs, make_tm()).get();
        auto new_tm = make_tm();
        auto before = factory.get_stats().vnode_maps_reused;
        auto new_erm = factory.create_static_effective_replication_map(new_rs, new_tm, old_erm).get();
        BOOST_REQUIRE_EQUAL(&new_erm->get_token_metadata(), new_tm.get());
        if (auto* vnode_erm = new_erm->maybe_as_vnode_effective_replication_map()) {
            auto calculated = calculate_vnode_effective_replication_map(new_rs, new_tm).get();
            BOOST_REQUIRE(vnode_erm->get_dirty_endpoints() == calculated->maybe_as_vnode_effective_replication_map()->get_dirty_endpoints());
            BOOST_REQUIRE_EQUAL(new_erm->get_replication_factor(), calculated->get_replication_factor());
            // One token in each range of the current and of the target ring.
            for (int64_t t : {1, 10, 100, 500, 1000, 1001}) {
                auto token = dht::token::from_int64(t);
                BOOST_REQUIRE_EQUAL(new_erm->get_natural_replicas(token), calculated->get_natural_replicas(token));
                BOOST_REQUIRE_EQUAL(new_erm->get_pending_replicas(token), calculated->get_pending_replicas(token));
                BOOST_REQUIRE_EQUAL(new_erm->get_replicas_for_reading(token), calculated->get_replicas_for_reading(token));
            }
        }
        return factory.get_stats().vnode_maps_reused > before;
    };

    for (const auto& rs : {simple, nts, everywhere}) {
        BOOST_REQUIRE(reuses(rs, rs));
    }
    BOOST_REQUIRE(!reuses(simple, make_rs(std::type_identity<simple_strategy>(), {{"replication_factor", "3"}})));
    BOOST_REQUIRE(!reuses(simple, everywhere));
    BOOST_REQUIRE(!reuses(simple, make_rs(std::type_identity<local_strategy>(), {})));
}

SEASTAR_THREAD_TEST_CASE(test_update_normal_tokens_of_many_nodes) {
    const auto e1_id = gen_id(1);
    const auto e2_id = gen_id(2);
    const auto e3_id = gen_id(3);
    const auto e4_id = gen_id(4);
    const auto t1 = dht::token::from_int64(10);
    const auto t2 = dht::token::from_int64(20);
    const auto t3 = dht::token::from_int64(30);
    const auto t4 = dht::token::from_int64(40);
    const auto t5 = dht::token::from_int64(50);
    const auto t6 = dht::token::from_int64(60);
    const endpoint_dc_rack dc_rack{"dc1", "rack1"};

    semaphore sem(1);
    auto tm_cfg = create_token_metadata_config(e1_id);
    shared_token_metadata stm([&] () noexcept { return get_units(sem, 1); }, tm_cfg);
    auto stop_stm = deferred_stop(stm);
    auto tmptr = stm.make_token_metadata_ptr();
    auto& tm = *tmptr;
    for (auto id : {e1_id, e2_id, e3_id, e4_id}) {
        tm.update_topology(id, dc_rack, node::state::normal);
    }

    using tokens_map = std::unordered_map<host_id, std::unordered_set<token>>;
    tm.update_normal_tokens(tokens_map{{e1_id, {t1, t3}}, {e2_id, {t2}}, {e3_id, {t4, t5}}}).get();
    BOOST_REQUIRE(std::ranges::equal(tm.sorted_tokens(), std::vector{t1, t2, t3, t4, t5}));
    BOOST_REQUIRE_EQUAL(tm.count_normal_token_owners(), 3);

    // e1 loses t3, e2 takes t4 over from e3, which is not updated, and e4 is new.
    tm.update_normal_tokens(tokens_map{{e1_id, {t1}}, {e2_id, {t2, t4}}, {e4_id, {t6}}}).get();
    BOOST_REQUIRE(std::ranges::equal(tm.sorted_tokens(), std::vector{t1, t2, t4, t5, t6}));
    BOOST_REQUIRE(tm.get_tokens(e1_id) == std::vector{t1});
    BOOST_REQUIRE(tm.get_tokens(e2_id) == (std::vector{t2, t4}));
    BOOST_REQUIRE(tm.get_tokens(e3_id) == std::vector{t5});
    BOOST_REQUIRE(tm.get_tokens(e4_id) == std::vector{t6});
    BOOST_REQUIRE_EQUAL(tm.count_normal_token_owners(), 4);

    // e3 loses its last token, so it no longer owns any.
    tm.update_normal_tokens(tokens_map{{e1_id, {t1, t5}}}).get();
    BOOST_REQUIRE(!tm.is_normal_token_owner(e3_id));
    BOOST_REQUIRE(std::ranges::equal(tm.sorted_tokens(), std::vector{t1, t2, t4, t5, t6}));
}

// Clones share the token ring, but changing or clearing one leaves the others alone.
SEASTAR_THREAD_TEST_CASE(test_clones_do_not_see_token_changes) {
    const auto e1_id = gen_id(1);
    const auto e2_id = gen_id(2);
    const auto t1 = dht::token::from_int64(10);
    const auto t2 = dht::token::from_int64(20);
    const auto t3 = dht::token::from_int64(30);
    const endpoint_dc_rack dc_rack{"dc1", "rack1"};

    semaphore sem(1);
    auto tm_cfg = create_token_metadata_config(e1_id);
    shared_token_metadata stm([&] () noexcept { return get_units(sem, 1); }, tm_cfg);
    auto stop_stm = deferred_stop(stm);
    auto tmptr = stm.make_token_metadata_ptr();
    auto& tm = *tmptr;
    tm.update_topology(e1_id, dc_rack, node::state::normal);
    tm.update_topology(e2_id, dc_rack, node::state::normal);
    tm.update_normal_tokens({t1, t2}, e1_id).get();

    auto require_unchanged = [&] (const token_metadata& tm) {
        BOOST_REQUIRE(std::ranges::equal(tm.sorted_tokens(), std::vector{t1, t2}));
        BOOST_REQUIRE(tm.get_endpoint(t2) == e1_id);
        BOOST_REQUIRE(!tm.get_endpoint(t3));
        BOOST_REQUIRE(tm.is_normal_token_owner(e1_id));
        BOOST_REQUIRE(!tm.is_normal_token_owner(e2_id));
    };

    auto clone = tm.clone_async().get();
    auto clone2 = tm.clone_async().get();
    require_unchanged(clone);

    // Change a clone.
    clone.update_normal_tokens({t2, t3}, e2_id).get();
    BOOST_REQUIRE(std::ranges::equal(clone.sorted_tokens(), std::vector{t1, t2, t3}));
    BOOST_REQUIRE(clone.get_endpoint(t2) == e2_id);
    require_unchanged(tm);
    require_unchanged(clone2);

    // Clear a clone which still shares the ring.
    auto clone3 = tm.clone_async().get();
    clone3.clear_gently().get();
    require_unchanged(tm);

    // Change the original.
    tm.remove_endpoint(e1_id).get();
    BOOST_REQUIRE(tm.sorted_tokens().empty());
    require_unchanged(clone2);

    clone.clear_gently().get();
    clone2.clear_gently().get();
}
