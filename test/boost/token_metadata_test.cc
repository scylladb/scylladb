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
#include <seastar/util/defer.hh>
#include <seastar/core/future.hh>
#include <seastar/core/sleep.hh>
#include <seastar/testing/on_internal_error.hh>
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

SEASTAR_THREAD_TEST_CASE(test_topology_change_info_survives_clone) {
    const auto e1_id = gen_id(1);
    const auto e2_id = gen_id(2);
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

        // Without the topology change info the map would silently lack pending replicas.
        {
            auto strategy = seastar::make_shared<simple_strategy>(
                    replication_strategy_params(opts, std::nullopt, std::nullopt), &token_metadata->get_topology());
            seastar::testing::scoped_no_abort_on_internal_error abort_guard;
            auto degraded = calculate_vnode_effective_replication_map(std::move(strategy), token_metadata).get();
            BOOST_REQUIRE(degraded->get_pending_replicas(dht::token::from_int64(50)).empty());
        }

        auto erm = create_erm<simple_strategy>(token_metadata, opts);
        auto clone = stm.make_token_metadata_ptr(token_metadata->clone_async().get());
        BOOST_REQUIRE(clone->get_topology_change_info());
        auto strategy = seastar::make_shared<simple_strategy>(replication_strategy_params(opts, std::nullopt, std::nullopt), &clone->get_topology());
        auto clone_erm = calculate_vnode_effective_replication_map(std::move(strategy), clone).get();
        const auto token = dht::token::from_int64(50);
        BOOST_REQUIRE(!erm->get_pending_replicas(token).empty());
        BOOST_REQUIRE_EQUAL(clone_erm->get_pending_replicas(token), erm->get_pending_replicas(token));
        clone->set_read_new(token_metadata::read_new_t::yes);
        BOOST_REQUIRE(clone->get_topology_change_info()->read_new == token_metadata::read_new_t::yes);
    }
}

SEASTAR_THREAD_TEST_CASE(test_replace_without_topology_change_info) {
    const auto e1_id = gen_id(1);
    const auto e2_id = gen_id(2);
    const auto e3_id = gen_id(3);
    const auto token = dht::token::from_int64(50);
    const replication_strategy_config_options opts{{"replication_factor", "1"}};
    semaphore sem(1);
    auto tm_cfg = create_token_metadata_config(e1_id);
    shared_token_metadata stm([&] () noexcept { return get_units(sem, 1); }, tm_cfg);
    auto stop_stm = deferred_stop(stm);
    auto token_metadata = stm.make_token_metadata_ptr();
    token_metadata->update_topology(e1_id, get_dc_rack(e1_id), node::state::normal);
    token_metadata->update_topology(e2_id, get_dc_rack(e2_id), node::state::being_replaced);
    token_metadata->update_normal_tokens({dht::token::from_int64(1)}, e1_id).get();
    token_metadata->update_normal_tokens({dht::token::from_int64(100)}, e2_id).get();
    token_metadata->add_replacing_endpoint(e2_id, e3_id);

    auto calculate_reports_error = [&] {
        auto strategy = seastar::make_shared<simple_strategy>(
                replication_strategy_params(opts, std::nullopt, std::nullopt), &token_metadata->get_topology());
        std::ostringstream log;
        seastar::testing::scoped_no_abort_on_internal_error abort_guard;
        auto erm = [&] {
            seastar::logger::set_ostream(log);
            auto restore_ostream = defer([] noexcept { seastar::logger::set_ostream(std::cerr); });
            return calculate_vnode_effective_replication_map(std::move(strategy), token_metadata).get();
        }();
        BOOST_REQUIRE(erm->get_pending_replicas(token).empty());
        return log.str().find("no topology change info") != std::string::npos;
    };
    // Before its ring is known the replacing node isn't in the topology and has no pending replicas.
    BOOST_REQUIRE(!calculate_reports_error());
    token_metadata->update_topology(e3_id, get_dc_rack(e3_id), node::state::replacing);
    BOOST_REQUIRE(calculate_reports_error());
    auto erm = create_erm<simple_strategy>(token_metadata, opts);
    BOOST_REQUIRE_EQUAL(erm->get_pending_replicas(token), host_id_vector_topology_change{e3_id});
}

SEASTAR_THREAD_TEST_CASE(test_cross_shard_clone_drops_topology_change_info) {
    if (this_smp_shard_count() < 2) {
        BOOST_TEST_MESSAGE("skipped: needs smp >= 2");
        return;
    }
    const auto e1_id = gen_id(1);
    const auto e2_id = gen_id(2);
    semaphore sem(1);
    auto tm_cfg = create_token_metadata_config(e1_id);
    shared_token_metadata stm([&] () noexcept { return get_units(sem, 1); }, tm_cfg);
    auto stop_stm = deferred_stop(stm);
    auto token_metadata = stm.make_token_metadata_ptr();
    token_metadata->update_topology(e1_id, get_dc_rack(e1_id), node::state::normal);
    token_metadata->update_topology(e2_id, get_dc_rack(e2_id), node::state::normal);
    token_metadata->update_normal_tokens({dht::token::from_int64(1)}, e1_id).get();
    token_metadata->add_bootstrap_token(dht::token::from_int64(100), e2_id);
    dc_rack_fn get_dc_rack_fn = get_dc_rack;
    token_metadata->update_topology_change_info(get_dc_rack_fn).get();
    auto same_shard = token_metadata->clone_async().get();
    BOOST_REQUIRE(same_shard.get_topology_change_info());
    // Other shards get pending replicas by cloning shard 0's maps, not from the cloned info.
    BOOST_REQUIRE(!smp::submit_to(1, [&] () -> future<bool> {
        auto other_shard = co_await token_metadata->clone_async();
        co_return other_shard.get_topology_change_info().has_value();
    }).get());
}

// A cloned topology change info is stale once the ring changes, so every ring mutator drops it.
SEASTAR_THREAD_TEST_CASE(test_ring_mutators_drop_topology_change_info) {
    const auto e1_id = gen_id(1);
    const auto e2_id = gen_id(2);
    const auto e3_id = gen_id(3);
    const auto token = [] (int64_t t) { return dht::token::from_int64(t); };
    const std::vector<std::pair<const char*, std::function<void(token_metadata&)>>> mutators{
        {"update_normal_tokens", [&] (token_metadata& tm) { tm.update_normal_tokens({token(2)}, e1_id).get(); }},
        {"add_bootstrap_tokens", [&] (token_metadata& tm) { tm.add_bootstrap_token(token(101), e2_id); }},
        {"remove_bootstrap_tokens", [&] (token_metadata& tm) { tm.remove_bootstrap_tokens({token(100)}); }},
        {"add_leaving_endpoint", [&] (token_metadata& tm) { tm.add_leaving_endpoint(e1_id); }},
        {"del_leaving_endpoint", [&] (token_metadata& tm) { tm.del_leaving_endpoint(e1_id); }},
        {"add_replacing_endpoint", [&] (token_metadata& tm) { tm.add_replacing_endpoint(e1_id, e3_id); }},
        {"del_replacing_endpoint", [&] (token_metadata& tm) { tm.del_replacing_endpoint(e1_id); }},
        {"remove_endpoint", [&] (token_metadata& tm) { tm.remove_endpoint(e2_id); }},
    };
    for (const auto& [name, mutate] : mutators) {
        semaphore sem(1);
        auto tm_cfg = create_token_metadata_config(e1_id);
        shared_token_metadata stm([&] () noexcept { return get_units(sem, 1); }, tm_cfg);
        auto stop_stm = deferred_stop(stm);
        auto token_metadata = stm.make_token_metadata_ptr();
        for (auto id : {e1_id, e2_id, e3_id}) {
            token_metadata->update_topology(id, get_dc_rack(id), node::state::normal);
        }
        token_metadata->update_normal_tokens({token(1)}, e1_id).get();
        token_metadata->add_bootstrap_token(token(100), e2_id);
        dc_rack_fn get_dc_rack_fn = get_dc_rack;
        token_metadata->update_topology_change_info(get_dc_rack_fn).get();
        auto clone = token_metadata->clone_async().get();
        BOOST_REQUIRE_MESSAGE(clone.get_topology_change_info(), name);
        mutate(clone);
        BOOST_REQUIRE_MESSAGE(!clone.get_topology_change_info(), name);
    }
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
    tm.remove_endpoint(e3_id);
    BOOST_REQUIRE(tm.get_datacenter_token_owners() == (dc_owners_map{{"dc2", {e1_id, e2_id}}}));
    BOOST_REQUIRE(tm.get_datacenter_racks_token_owners() == (dc_racks_owners_map{
            {"dc2", {{"rack1", {e1_id}}, {"rack2", {e2_id}}}}}));

    // Mutating the original does not affect the clone.
    BOOST_REQUIRE(clone.get_datacenter_token_owners() == (dc_owners_map{{"dc2", {e1_id, e2_id, e3_id}}}));
    clone.clear_gently().get();
}

// The factory reuses the replicas of a map over another token_metadata only if
// that token_metadata has the same vnode ring, and the reused replicas are the
// ones that would be calculated.
SEASTAR_THREAD_TEST_CASE(test_vnode_replicas_reused_only_for_the_same_ring) {
    const auto t1 = dht::token::from_int64(1);
    const auto t10 = dht::token::from_int64(10);
    const auto t100 = dht::token::from_int64(100);
    const auto t500 = dht::token::from_int64(500);
    const auto t600 = dht::token::from_int64(600);
    const auto t1000 = dht::token::from_int64(1000);
    const auto t2000 = dht::token::from_int64(2000);
    const auto t3000 = dht::token::from_int64(3000);
    const auto e1_id = gen_id(1);
    const auto e2_id = gen_id(2);
    const auto e3_id = gen_id(3);
    const auto e4_id = gen_id(4);
    const auto e5_id = gen_id(5);
    const auto e6_id = gen_id(6);

    // Two datacenters of two racks each. dc1 has more token owners than its
    // replication factor, so NTS picks its replicas by rack.
    const std::unordered_map<host_id, endpoint_dc_rack> base_location = {
        {e1_id, {"dc1", "r1"}}, {e2_id, {"dc1", "r2"}}, {e3_id, {"dc2", "r1"}}, {e4_id, {"dc2", "r2"}}, {e5_id, {"dc1", "r1"}},
        {e6_id, {"dc1", "r1"}},
    };

    semaphore sem(1);
    shared_token_metadata stm([&] () noexcept { return get_units(sem, 1); },
            token_metadata::config{topology::config{.this_host_id = e1_id, .local_dc_rack = base_location.at(e1_id)}});
    auto stop_stm = deferred_stop(stm);
    sharded<effective_replication_map_factory> ermf;
    ermf.start().get();
    auto stop_ermf = deferred_stop(ermf);
    auto& factory = ermf.local();

    using location_fn = std::function<endpoint_dc_rack (host_id)>;
    using change_fn = std::function<void (token_metadata&, const location_fn&)>;
    struct ring {
        change_fn change = [] (token_metadata&, const location_fn&) {};
        // Locations which differ from base_location.
        std::unordered_map<host_id, endpoint_dc_rack> location = {};
    };

    auto make_tm = [&] (const ring& r) {
        location_fn location = [&] (host_id id) {
            auto it = r.location.find(id);
            return it != r.location.end() ? it->second : base_location.at(id);
        };
        auto tm = stm.make_token_metadata_ptr();
        tm->invalidate_cached_rings();
        for (auto id : {e1_id, e2_id, e3_id, e4_id, e6_id}) {
            tm->update_topology(id, location(id), node::state::normal);
        }
        tm->update_normal_tokens({t1, t1000}, e1_id).get();
        tm->update_normal_tokens({t10}, e2_id).get();
        tm->update_normal_tokens({t100}, e3_id).get();
        tm->update_normal_tokens({t2000}, e4_id).get();
        tm->update_normal_tokens({t3000}, e6_id).get();
        r.change(*tm, location);
        dc_rack_fn get_dc_rack_fn = [&] (host_id id) -> std::optional<endpoint_dc_rack> { return location(id); };
        tm->update_topology_change_info(get_dc_rack_fn).get();
        return tm;
    };

    using strategy_fn = std::function<replication_strategy_ptr (const topology&)>;
    auto simple = [] (const topology& topo) -> replication_strategy_ptr {
        return seastar::make_shared<simple_strategy>(replication_strategy_params({{"replication_factor", "2"}}, std::nullopt, std::nullopt), &topo);
    };
    auto nts = [] (const topology& topo) -> replication_strategy_ptr {
        return seastar::make_shared<network_topology_strategy>(replication_strategy_params({{"dc1", "2"}, {"dc2", "1"}}, std::nullopt, std::nullopt), &topo);
    };
    auto everywhere = [] (const topology& topo) -> replication_strategy_ptr {
        return seastar::make_shared<everywhere_replication_strategy>(replication_strategy_params({}, std::nullopt, std::nullopt), &topo);
    };
    const std::vector<std::pair<const char*, strategy_fn>> strategies = {{"simple", simple}, {"nts", nts}, {"everywhere", everywhere}};

    // Creates a map over `new_ring` offering a map over `old_ring` for reuse.
    // With `replicas_differ`, the rings must also give different replicas, which
    // proves that the difference is an input of the replicas.
    auto check_with = [&] (const char* what, const ring& old_ring, strategy_fn old_strategy, const ring& new_ring, strategy_fn new_strategy, bool reused,
            bool replicas_differ = false) {
        auto old_tm = make_tm(old_ring);
        auto new_tm = make_tm(new_ring);
        auto old_erm = factory.create_static_effective_replication_map(old_strategy(old_tm->get_topology()), old_tm).get();
        auto rs = new_strategy(new_tm->get_topology());
        auto before = factory.get_stats();
        auto new_erm = factory.create_static_effective_replication_map(rs, new_tm, old_erm).get();
        BOOST_TEST_CONTEXT(what) {
            BOOST_REQUIRE_EQUAL(factory.get_stats().vnode_maps_reused - before.vnode_maps_reused, reused ? 1 : 0);
            BOOST_REQUIRE_EQUAL(&new_erm->get_token_metadata(), new_tm.get());
            if (reused) {
                auto calculated = calculate_vnode_effective_replication_map(rs, new_tm).get();
                BOOST_REQUIRE(new_erm->maybe_as_vnode_effective_replication_map()->has_same_replicas(
                        *calculated->maybe_as_vnode_effective_replication_map()).get());
            } else if (!rs->is_local()) {
                BOOST_REQUIRE_EQUAL(factory.get_stats().vnode_maps_calculated - before.vnode_maps_calculated, 1);
            }
            if (replicas_differ) {
                BOOST_REQUIRE(!new_erm->maybe_as_vnode_effective_replication_map()->has_same_replicas(
                        *old_erm->maybe_as_vnode_effective_replication_map()).get());
            }
        }
    };
    // With `nts_replicas_differ`, the rings must give different NTS replicas. Simple and
    // Everywhere ignore the location, so they may give the same replicas.
    auto check = [&] (const char* what, const ring& old_ring, const ring& new_ring, bool reused, bool nts_replicas_differ = false) {
        for (const auto& [name, strategy] : strategies) {
            check_with(fmt::format("{} ({})", what, name).c_str(), old_ring, strategy, new_ring, strategy, reused,
                    nts_replicas_differ && std::string_view(name) == "nts");
        }
    };

    const ring same;
    auto bootstrap = [&] (host_id id, dht::token t) {
        return [=] (token_metadata& tm, const location_fn& location) {
            tm.update_topology(id, location(id), node::state::bootstrapping);
            tm.add_bootstrap_token(t, id);
        };
    };
    const ring bootstrap_e5{bootstrap(e5_id, t500)};
    const ring leave_e3{[&] (token_metadata& tm, const location_fn&) { tm.add_leaving_endpoint(e3_id); }};
    // e5 replaces e3 and is in the topology with its ring.
    const ring replace_e3{[&] (token_metadata& tm, const location_fn& location) {
        tm.update_topology(e3_id, location(e3_id), node::state::being_replaced);
        tm.update_topology(e5_id, location(e5_id), node::state::replacing);
        tm.add_replacing_endpoint(e3_id, e5_id);
    }};
    // e5 replaces e3, but isn't in the topology yet: its location comes from the change only.
    const ring replace_e3_without_ring{[&] (token_metadata& tm, const location_fn&) { tm.add_replacing_endpoint(e3_id, e5_id); }};

    check("same ring", same, same, true);
    check("same bootstrap", bootstrap_e5, bootstrap_e5, true);
    check("same leave", leave_e3, leave_e3, true);
    check("same replace", replace_e3, replace_e3, true);
    check("same replace without a ring", replace_e3_without_ring, replace_e3_without_ring, true);
    // A node without tokens isn't an input of the vnode replicas.
    auto e5_without_tokens = [&] (token_metadata& tm, const location_fn& location) {
        tm.update_topology(e5_id, location(e5_id), node::state::normal);
    };
    check("other rack of a node without tokens", ring{e5_without_tokens}, ring{e5_without_tokens, {{e5_id, {"dc2", "r2"}}}}, true);
    check("same read_new", ring{[&] (token_metadata& tm, const location_fn& location) {
        bootstrap(e5_id, t500)(tm, location);
        tm.set_read_new(token_metadata::read_new_t::yes);
    }}, ring{[&] (token_metadata& tm, const location_fn& location) {
        bootstrap(e5_id, t500)(tm, location);
        tm.set_read_new(token_metadata::read_new_t::yes);
    }}, true);

    check("new token owner", same, ring{[&] (token_metadata& tm, const location_fn& location) {
        tm.update_topology(e5_id, location(e5_id), node::state::normal);
        tm.update_normal_tokens({t500}, e5_id).get();
    }}, false);
    check("tokens swapped between owners", same, ring{[&] (token_metadata& tm, const location_fn&) {
        tm.update_normal_tokens({t100}, e2_id).get();
        tm.update_normal_tokens({t10}, e3_id).get();
    }}, false);
    check("token moved", same, ring{[&] (token_metadata& tm, const location_fn&) {
        tm.update_normal_tokens({dht::token::from_int64(11)}, e2_id).get();
    }}, false);
    check("bootstrap", same, bootstrap_e5, false);
    check("other bootstrap token", bootstrap_e5, ring{bootstrap(e5_id, t600)}, false);
    check("leave", same, leave_e3, false);
    check("replace", same, replace_e3, false);
    check("read_new", bootstrap_e5, ring{[&] (token_metadata& tm, const location_fn& location) {
        bootstrap(e5_id, t500)(tm, location);
        tm.set_read_new(token_metadata::read_new_t::yes);
    }}, false);
    check("rack of a token owner", same, ring{.location = {{e2_id, {"dc1", "r1"}}}}, false, true);
    check("datacenter of a token owner", same, ring{.location = {{e4_id, {"dc1", "r2"}}}}, false, true);
    check("rack of a bootstrapping node", bootstrap_e5, ring{bootstrap_e5.change, {{e5_id, {"dc1", "r2"}}}}, false, true);
    check("target location of a replacing node without a ring", replace_e3_without_ring,
            ring{replace_e3_without_ring.change, {{e5_id, {"dc2", "r2"}}}}, false, true);

    auto simple_rf3 = [] (const topology& topo) -> replication_strategy_ptr {
        return seastar::make_shared<simple_strategy>(replication_strategy_params({{"replication_factor", "3"}}, std::nullopt, std::nullopt), &topo);
    };
    auto local = [] (const topology& topo) -> replication_strategy_ptr {
        return seastar::make_shared<local_strategy>(replication_strategy_params({}, std::nullopt, std::nullopt), &topo);
    };
    check_with("other options", same, simple, same, simple_rf3, false);
    check_with("other strategy", same, simple, same, everywhere, false);
    check_with("local strategy", same, simple, same, local, false);
}
