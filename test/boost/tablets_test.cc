/*
 * Copyright (C) 2023-present-2020 ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */



#include "utils/UUID.hh"
#include <boost/test/tools/old/interface.hpp>
#include <seastar/core/shard_id.hh>
#include <seastar/coroutine/as_future.hh>
#include <source_location>
#undef SEASTAR_TESTING_MAIN
#include <seastar/testing/test_case.hh>
#include "test/lib/random_utils.hh"
#include "service/topology_mutation.hh"
#include "service/storage_service.hh"
#include "db/system_keyspace.hh"
#include "mutation/atomic_cell.hh"
#include <fmt/ranges.h>
#include <seastar/testing/thread_test_case.hh>
#include <seastar/testing/on_internal_error.hh>
#include <seastar/core/metrics_api.hh>
#include "test/lib/cql_test_env.hh"
#include "message/messaging_service.hh"
#include "test/lib/log.hh"
#include "test/lib/simple_schema.hh"
#include "test/lib/key_utils.hh"
#include "test/lib/test_utils.hh"
#include "test/lib/eventually.hh"
#include "test/lib/error_injection.hh"
#include "test/lib/topology_builder.hh"
#include "db/config.hh"
#include "db/cluster_config_manager.hh"
#include "cql3/util.hh"
#include "db/schema_tables.hh"
#include "schema/schema_builder.hh"
#include "tombstone_gc.hh"

#include "replica/compaction_group.hh"
#include "test/boost/sstable_test.hh"
#include "replica/tablets.hh"
#include "compaction/compaction_manager.hh"
#include "replica/tablet_mutation_builder.hh"
#include "locator/tablets.hh"
#include "cql3/query_options.hh"
#include "service/tablet_allocator.hh"
#include "service/tablet_load_balancer_engine.hh"
#include "locator/tablet_replication_strategy.hh"
#include "locator/tablet_sharder.hh"
#include "locator/load_sketch.hh"
#include "locator/snitch_base.hh"
#include "utils/UUID_gen.hh"
#include "utils/error_injection.hh"
#include "utils/to_string.hh"
#include "service/topology_coordinator.hh"
#include "service/topology_state_machine.hh"
#include "service/migration_manager.hh"
#include "service/strong_consistency/coordinator.hh"
#include "service/strong_consistency/groups_manager.hh"
#include "gms/gossiper.hh"

#include <boost/regex.hpp>
#include <atomic>
#include <random>
#include <set>
#include "utils/assert.hh"
#include "cql3/query_processor.hh"
#include "cql3/statements/ks_prop_defs.hh"
#include "transport/messages/result_message.hh"

namespace service {
// Test access to the private storage_service::topology_state_load()
// (friend declaration in storage_service.hh).
struct topology_state_load_test_access {
    static future<> reload(storage_service& ss, topology_change_hint::scope scope) {
        storage_service::state_change_hint hint;
        hint.topology_hint = topology_change_hint{.reload_scope = scope};
        return ss.topology_state_load(std::move(hint));
    }
};
}

BOOST_AUTO_TEST_SUITE(tablets_test)

using namespace locator;
using namespace replica;
using namespace service;

static inline
future<mutation> tablet_map_to_mutation(const tablet_map& tablets, table_id id, const sstring& keyspace_name, const sstring& table_name,
                       api::timestamp_type ts, const gms::feature_service& features) {
    std::optional<mutation> ret;
    co_await tablet_map_to_mutations(tablets, id, keyspace_name, table_name, ts, features, [&] (mutation m) {
        SCYLLA_ASSERT(!ret.has_value());
        ret = std::move(m);
        return make_ready_future();
    });
    SCYLLA_ASSERT(ret.has_value());
    co_return std::move(*ret);
}

static api::timestamp_type current_timestamp(cql_test_env& e) {
    // Mutations in system.tablets got there via group0, so in order for new
    // mutations to take effect, their timestamp should be "later" than that
    return utils::UUID_gen::micros_timestamp(e.get_system_keyspace().local().get_last_group0_state_id().get()) + 1;
}

static
tablet_metadata verify_tablet_metadata_persistence(cql_test_env& env, const tablet_metadata& tm, api::timestamp_type& ts) {
    save_tablet_metadata(env.local_db(), tm, ts++).get();
    auto tm2 = read_tablet_metadata(env.local_qp()).get();
    BOOST_REQUIRE_EQUAL(tm, tm2);
    return tm2;
}

static
void verify_tablet_metadata_update(cql_test_env& env, tablet_metadata& tm, utils::chunked_vector<mutation> muts) {
    testlog.trace("verify_tablet_metadata_update(): {}", muts);

    auto& db = env.local_db();

    db.apply(freeze(muts), db::no_timeout).get();

    locator::tablet_metadata_change_hint hint;
    for (const auto& mut : muts) {
        update_tablet_metadata_change_hint(hint, mut);
    }

    update_tablet_metadata(db, env.local_qp(), tm, hint).get();

    auto tm_reload = read_tablet_metadata(env.local_qp()).get();
    BOOST_REQUIRE_EQUAL(tm, tm_reload);
}

static
cql_test_config tablet_cql_test_config(db::tablets_mode_t::mode enable_tablets = db::tablets_mode_t::mode::enabled) {
    cql_test_config c;
    c.db_config->tablets_mode_for_new_keyspaces(enable_tablets);
    if (c.db_config->enable_tablets_by_default()) {
        c.initial_tablets = 2;
    }
    return c;
}

static
future<table_id> add_table(cql_test_env& e, sstring test_ks_name = "", std::map<sstring, sstring> tablet_options = {}) {
    auto id = table_id(utils::UUID_gen::get_time_UUID());
    co_await e.create_table([&] (std::string_view ks_name) {
        if (!test_ks_name.empty()) {
            ks_name = test_ks_name;
        }
        auto builder = schema_builder(this_smp_shard_count(), ks_name, id.to_sstring(), id)
                .with_column("p1", utf8_type, column_kind::partition_key)
                .with_column("r1", int32_type);
        if (!tablet_options.empty()) {
            builder.set_tablet_options(std::move(tablet_options));
        }

        return *builder.build();
    });
    co_return id;
}

// Run in a seastar thread
static
sstring do_add_keyspace(cql_test_env& e, std::unordered_map<sstring, std::variant<int, std::vector<sstring>>> dc_rf, int initial_tablets = 0) {
    static std::atomic<int> ks_id = 0;
    auto ks_name = fmt::format("keyspace{}", ks_id.fetch_add(1));

    sstring rf_options;
    for (auto& [dc, rf] : dc_rf) {
        auto rf_fmt = std::visit(overloaded_functor(
            [] (int rf) { return fmt::format("{}", rf); },
            [] (const std::vector<sstring>& racks) {
                return fmt::format("[{}]", fmt::join(racks | std::views::transform(&cql3::util::single_quote), ", "));
            }), rf);
        rf_options += fmt::format(", '{}': {}", dc, rf_fmt);
    }

    testlog.info("Adding keyspace {} with replication factor options: {}", ks_name, rf_options);

    e.execute_cql(fmt::format("create keyspace {} with replication = {{'class': 'NetworkTopologyStrategy'{}}}"
                              " and tablets = {{'enabled': true, 'initial': {}}}",
                              ks_name, rf_options, initial_tablets)).get();

    return ks_name;
}

// Run in a seastar thread
static
sstring add_keyspace(cql_test_env& e, std::unordered_map<sstring, int> dc_rf, int initial_tablets = 0) {
    std::unordered_map<sstring, std::variant<int, std::vector<sstring>>> dc_rf_expanded;
    for (auto& [dc, rf] : dc_rf) {
        dc_rf_expanded[dc] = rf;
    }
    return do_add_keyspace(e, std::move(dc_rf_expanded), initial_tablets);
}

// Run in a seastar thread
static
sstring add_keyspace_racks(cql_test_env& e, std::unordered_map<sstring, std::vector<sstring>> dc_rf, int initial_tablets = 0) {
    std::unordered_map<sstring, std::variant<int, std::vector<sstring>>> dc_rf_expanded;
    for (auto& [dc, rf] : dc_rf) {
        dc_rf_expanded[dc] = rf;
    }
    return do_add_keyspace(e, std::move(dc_rf_expanded), initial_tablets);
}

// Run in a seastar thread
void mutate_tablets(cql_test_env& e, const group0_guard& guard, seastar::noncopyable_function<future<>(tablet_metadata&)> mutator) {
    auto& stm = e.shared_token_metadata().local();
    stm.mutate_token_metadata([&] (token_metadata& tm) -> future<> {
        return mutator(tm.tablets());
    }).get();
    save_tablet_metadata(e.local_db(), stm.get()->tablets(), guard.write_timestamp()).get();
}

// Run in a seastar thread
void mutate_tablets(cql_test_env& e, seastar::noncopyable_function<future<>(tablet_metadata&)> mutator) {
    abort_source as;
    auto guard = e.get_raft_group0_client().start_operation(as).get();
    mutate_tablets(e, guard, std::move(mutator));
}

SEASTAR_TEST_CASE(test_tablet_id_map_different_density_test) {
    // Exercise different density of buckets by scaling token space, out of which we pick only first few tokens.
    for (int num_tokens : {7, 8, 11, 16}) {
        testlog.info("L{}: {} tokens", __LINE__, num_tokens);
        auto tokens = dht::get_uniform_tokens(num_tokens);

        auto map = tablet_id_map(3);
        map.push_back(tokens[1], tablet_id(0));
        map.push_back(tokens[3], tablet_id(1));
        map.push_back(dht::last_token(), tablet_id(2));

        BOOST_REQUIRE_EQUAL(map.get_tablet_id(dht::minimum_token()), tablet_id(0));
        BOOST_REQUIRE_EQUAL(map.get_tablet_id(tokens[0]), tablet_id(0));
        BOOST_REQUIRE_EQUAL(map.get_tablet_id(tokens[1]), tablet_id(0));
        BOOST_REQUIRE_EQUAL(map.get_tablet_id(tokens[2]), tablet_id(1));
        BOOST_REQUIRE_EQUAL(map.get_tablet_id(tokens[3]), tablet_id(1));
        BOOST_REQUIRE_EQUAL(map.get_tablet_id(tokens[4]), tablet_id(2));
        BOOST_REQUIRE_EQUAL(map.get_tablet_id(tokens[5]), tablet_id(2));
        BOOST_REQUIRE_EQUAL(map.get_tablet_id(dht::maximum_token()), tablet_id(2));
    }

    for (int num_tokens : {3, 4, 7, 11}) {
        testlog.info("L{}: {} tokens", __LINE__, num_tokens);
        auto tokens = dht::get_uniform_tokens(num_tokens);

        // Verify tokens concentrated in the front
        {
            auto map = tablet_id_map(3);
            auto last0 = tokens[0];
            auto last1 = tokens[1];
            auto last2 = dht::last_token();
            map.push_back(last0, tablet_id(0));
            map.push_back(last1, tablet_id(1));
            map.push_back(last2, tablet_id(2));

            BOOST_REQUIRE_EQUAL(map.get_tablet_id(dht::minimum_token()), tablet_id(0));
            BOOST_REQUIRE_EQUAL(map.get_tablet_id(dht::token::midpoint(dht::first_token(), last0)), tablet_id(0));
            BOOST_REQUIRE_EQUAL(map.get_tablet_id(last0), tablet_id(0));
            BOOST_REQUIRE_EQUAL(map.get_tablet_id(dht::token::midpoint(last0, last1)), tablet_id(1));
            BOOST_REQUIRE_EQUAL(map.get_tablet_id(last1), tablet_id(1));
            BOOST_REQUIRE_EQUAL(map.get_tablet_id(dht::token::midpoint(last1, last2)), tablet_id(2));
            BOOST_REQUIRE_EQUAL(map.get_tablet_id(dht::maximum_token()), tablet_id(2));
        }

        // Verify tokens concentrated in the back
        {
            auto map = tablet_id_map(3);
            auto last0 = tokens[tokens.size() - 3];
            auto last1 = tokens[tokens.size() - 2];
            auto last2 = tokens[tokens.size() - 1];
            map.push_back(last0, tablet_id(0));
            map.push_back(last1, tablet_id(1));
            map.push_back(last2, tablet_id(2));

            BOOST_REQUIRE_EQUAL(map.get_tablet_id(dht::minimum_token()), tablet_id(0));
            BOOST_REQUIRE_EQUAL(map.get_tablet_id(dht::token::midpoint(dht::first_token(), last0)), tablet_id(0));
            BOOST_REQUIRE_EQUAL(map.get_tablet_id(last0), tablet_id(0));
            BOOST_REQUIRE_EQUAL(map.get_tablet_id(dht::token::midpoint(last0, last1)), tablet_id(1));
            BOOST_REQUIRE_EQUAL(map.get_tablet_id(last1), tablet_id(1));
            BOOST_REQUIRE_EQUAL(map.get_tablet_id(dht::token::midpoint(last1, last2)), tablet_id(2));
            BOOST_REQUIRE_EQUAL(map.get_tablet_id(dht::maximum_token()), tablet_id(2));
        }
    }

    return make_ready_future<>();
}

SEASTAR_TEST_CASE(test_tablet_id_map_building) {
    auto uniform_tokens = dht::get_uniform_tokens(8);

    auto map = tablet_id_map(7);
    auto tablet_0_last = dht::token(uniform_tokens[0]).next().next();
    auto tablet_1_last = dht::token(uniform_tokens[2]).next();
    auto tablet_2_last = tablet_1_last.next(); // tablet 2 owns only 1 token.
    auto tablet_3_last = tablet_2_last.next().next();
    auto tablet_4_last = dht::token(uniform_tokens[3]);
    auto tablet_5_last = dht::token::midpoint(dht::token(uniform_tokens[3]), dht::token(uniform_tokens[4]));
    auto tablet_6_last = dht::last_token();

    map.push_back(dht::raw_token(tablet_0_last), tablet_id(0));
    map.push_back(dht::raw_token(tablet_1_last), tablet_id(1));
    map.push_back(dht::raw_token(tablet_2_last), tablet_id(2));
    map.push_back(dht::raw_token(tablet_3_last), tablet_id(3));
    map.push_back(dht::raw_token(tablet_4_last), tablet_id(4));
    map.push_back(dht::raw_token(tablet_5_last), tablet_id(5));
    map.push_back(dht::raw_token(tablet_6_last), tablet_id(6));

    BOOST_REQUIRE_EQUAL(map.get_tablet_id(uniform_tokens[0]), tablet_id(0));
    BOOST_REQUIRE_EQUAL(map.get_tablet_id(uniform_tokens[1]), tablet_id(1));
    BOOST_REQUIRE_EQUAL(map.get_tablet_id(uniform_tokens[2]), tablet_id(1));
    BOOST_REQUIRE_EQUAL(map.get_tablet_id(uniform_tokens[3]), tablet_id(4));
    BOOST_REQUIRE_EQUAL(map.get_tablet_id(uniform_tokens[4]), tablet_id(6));
    BOOST_REQUIRE_EQUAL(map.get_tablet_id(uniform_tokens[5]), tablet_id(6));
    BOOST_REQUIRE_EQUAL(map.get_tablet_id(uniform_tokens[6]), tablet_id(6));
    BOOST_REQUIRE_EQUAL(map.get_tablet_id(uniform_tokens[7]), tablet_id(6));

    BOOST_REQUIRE_EQUAL(map.get_tablet_id(tablet_0_last), tablet_id(0));
    BOOST_REQUIRE_EQUAL(map.get_tablet_id(tablet_1_last), tablet_id(1));
    BOOST_REQUIRE_EQUAL(map.get_tablet_id(tablet_2_last), tablet_id(2));
    BOOST_REQUIRE_EQUAL(map.get_tablet_id(tablet_3_last), tablet_id(3));
    BOOST_REQUIRE_EQUAL(map.get_tablet_id(tablet_4_last), tablet_id(4));
    BOOST_REQUIRE_EQUAL(map.get_tablet_id(tablet_5_last), tablet_id(5));
    BOOST_REQUIRE_EQUAL(map.get_tablet_id(tablet_6_last), tablet_id(6));

    BOOST_REQUIRE_EQUAL(map.get_tablet_id(tablet_0_last.next()), tablet_id(1));
    BOOST_REQUIRE_EQUAL(map.get_tablet_id(tablet_1_last.next()), tablet_id(2));
    BOOST_REQUIRE_EQUAL(map.get_tablet_id(tablet_2_last.next()), tablet_id(3));
    BOOST_REQUIRE_EQUAL(map.get_tablet_id(tablet_3_last.next()), tablet_id(4));
    BOOST_REQUIRE_EQUAL(map.get_tablet_id(tablet_4_last.next()), tablet_id(5));
    BOOST_REQUIRE_EQUAL(map.get_tablet_id(tablet_5_last.next()), tablet_id(6));

    BOOST_REQUIRE_EQUAL(map.get_tablet_id(dht::minimum_token()), tablet_id(0));
    BOOST_REQUIRE_EQUAL(map.get_tablet_id(dht::maximum_token()), tablet_id(6));

    return make_ready_future<>();
}

static
utils::chunked_vector<dht::raw_token> get_random_tokens(size_t n) {
    utils::chunked_vector<dht::raw_token> last_tokens;
    for (size_t i = 0; i < n; ++i) {
        last_tokens.push_back(dht::raw_token(dht::token::get_random_token()));
    }
    std::sort(last_tokens.begin(), last_tokens.end());
    return last_tokens;
}

SEASTAR_THREAD_TEST_CASE(test_tablet_id_map_cloning) {
    for (int n_tokens : {1, 2, 7, 13, 16}) {
        auto last_tokens = get_random_tokens(n_tokens);
        last_tokens.back() = dht::raw_token(dht::last_token());
        auto map = tablet_id_map(last_tokens);
        auto map_cloned = map.clone_gently().get();

        int t_idx = 0;
        for (auto&& t: last_tokens) {
            testlog.trace("last token {} of tablet {} bucket {}", t, t_idx, dht::compaction_group_of(map.log2_count(), t));
            BOOST_REQUIRE_EQUAL(map.get_tablet_id(t), tablet_id(t_idx));
            BOOST_REQUIRE_EQUAL(map.get_tablet_id(t), map_cloned.get_tablet_id(t));

            if (t < last_tokens.back()) {
                auto next_t = dht::token(t).next();
                BOOST_REQUIRE_EQUAL(map.get_tablet_id(next_t), map_cloned.get_tablet_id(next_t));
                BOOST_REQUIRE_EQUAL(map.get_tablet_id(next_t), tablet_id(t_idx + 1));
            }

            if (t > dht::first_token()) {
                auto prev_t = dht::token(dht::raw_token(t.value - 1));
                BOOST_REQUIRE_EQUAL(map.get_tablet_id(prev_t), map_cloned.get_tablet_id(prev_t));
            }

            ++t_idx;
        }
    }
}

SEASTAR_TEST_CASE(test_tablet_metadata_persistence) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        auto h1 = host_id(utils::UUID_gen::get_time_UUID());
        auto h2 = host_id(utils::UUID_gen::get_time_UUID());
        auto h3 = host_id(utils::UUID_gen::get_time_UUID());

        auto table1 = add_table(e).get();
        auto table2 = add_table(e).get();
        auto ts = current_timestamp(e);

        {
            tablet_metadata tm = read_tablet_metadata(e.local_qp()).get();

            // Add table1
            {
                tablet_map tmap(1);
                tmap.set_tablet(tmap.first_tablet(), tablet_info {
                    tablet_replica_set {
                        tablet_replica {h1, 0},
                        tablet_replica {h2, 3},
                        tablet_replica {h3, 1},
                    },
                    db_clock::now(),
                    std::make_unique<locator::tablet_task_info>(locator::tablet_task_info::make_auto_repair_request({}, {"dc1", "dc2"})),
                    std::make_unique<locator::tablet_task_info>(locator::tablet_task_info::make_intranode_migration_request()),
                    0
                });
                tm.set_tablet_map(table1, std::move(tmap));
            }

            verify_tablet_metadata_persistence(e, tm, ts);

            // Add table2
            {
                tablet_map tmap(4);
                auto tb = tmap.first_tablet();
                tmap.set_tablet(tb, tablet_info {
                    tablet_replica_set {
                        tablet_replica {h1, 0},
                    },
                    {},
                    {},
                    std::make_unique<locator::tablet_task_info>(locator::tablet_task_info::make_migration_request()),
                    0
                });
                tb = *tmap.next_tablet(tb);
                tmap.set_tablet(tb, tablet_info {
                    tablet_replica_set {
                        tablet_replica {h3, 3},
                    }
                });
                tb = *tmap.next_tablet(tb);
                tmap.set_tablet(tb, tablet_info {
                    tablet_replica_set {
                        tablet_replica {h2, 2},
                    },
                    {},
                    {},
                    std::make_unique<locator::tablet_task_info>(locator::tablet_task_info::make_migration_request()),
                    0
                });
                tb = *tmap.next_tablet(tb);
                tmap.set_tablet(tb, tablet_info {
                    tablet_replica_set {
                        tablet_replica {h1, 1},
                    }
                });
                tm.set_tablet_map(table2, std::move(tmap));
            }

            verify_tablet_metadata_persistence(e, tm, ts);

            // Increase RF of table2
            tm.mutate_tablet_map_async(table2, [&] (tablet_map& tmap) {
                auto tb = tmap.first_tablet();
                tb = *tmap.next_tablet(tb);

                tmap.set_tablet_transition_info(tb, tablet_transition_info{
                    tablet_transition_stage::allow_write_both_read_old,
                    tablet_transition_kind::migration,
                    tablet_replica_set {
                        tablet_replica {h3, 3},
                        tablet_replica {h1, 7},
                    },
                    tablet_replica {h1, 7}
                });

                tb = *tmap.next_tablet(tb);
                tmap.set_tablet_transition_info(tb, tablet_transition_info{
                    tablet_transition_stage::use_new,
                    tablet_transition_kind::migration,
                    tablet_replica_set {
                        tablet_replica {h1, 4},
                        tablet_replica {h2, 2},
                    },
                    tablet_replica {h1, 4},
                    session_id(utils::UUID_gen::get_time_UUID())
                });
                return make_ready_future();
            }).get();

            verify_tablet_metadata_persistence(e, tm, ts);

            // Reduce tablet count in table2
            {
                tablet_map tmap(2);
                auto tb = tmap.first_tablet();
                tmap.set_tablet(tb, tablet_info {
                    tablet_replica_set {
                        tablet_replica {h1, 0},
                    }
                });
                tb = *tmap.next_tablet(tb);
                tmap.set_tablet(tb, tablet_info {
                    tablet_replica_set {
                        tablet_replica {h3, 3},
                    }
                });
                tm.set_tablet_map(table2, std::move(tmap));
            }

            verify_tablet_metadata_persistence(e, tm, ts);

            // Reduce RF for table1, increasing tablet count
            {
                tablet_map tmap(2);
                auto tb = tmap.first_tablet();
                tmap.set_tablet(tb, tablet_info {
                    tablet_replica_set {
                        tablet_replica {h3, 7},
                    }
                });
                tb = *tmap.next_tablet(tb);
                tmap.set_tablet(tb, tablet_info {
                    tablet_replica_set {
                        tablet_replica {h1, 3},
                    }
                });
                tm.set_tablet_map(table1, std::move(tmap));
            }

            verify_tablet_metadata_persistence(e, tm, ts);

            // Reduce tablet count for table1
            {
                tablet_map tmap(1);
                auto tb = tmap.first_tablet();
                tmap.set_tablet(tb, tablet_info {
                    tablet_replica_set {
                        tablet_replica {h1, 3},
                    }
                });
                tm.set_tablet_map(table1, std::move(tmap));
            }

            verify_tablet_metadata_persistence(e, tm, ts);

            // Change replica of table1
            {
                tablet_map tmap(1);
                auto tb = tmap.first_tablet();
                tmap.set_tablet(tb, tablet_info {
                    tablet_replica_set {
                        tablet_replica {h3, 7},
                    }
                });
                tm.set_tablet_map(table1, std::move(tmap));
            }

            verify_tablet_metadata_persistence(e, tm, ts);

            // Change resize decision of table1
            {
                tablet_map tmap(1);
                locator::resize_decision decision;
                decision.way = locator::resize_decision::split{},
                decision.sequence_number = 1;
                tmap.set_resize_decision(decision);
                tmap.set_resize_task_info(locator::tablet_task_info::make_split_request());
                tm.set_tablet_map(table1, std::move(tmap));
            }

            verify_tablet_metadata_persistence(e, tm, ts);

            // Change resize decision of table1 to merge
            {
                tablet_map tmap(1);
                tmap.set_resize_decision(locator::resize_decision(locator::resize_decision::merge{}, 2));
                tmap.set_resize_task_info(locator::tablet_task_info::make_merge_request());
                tm.set_tablet_map(table1, std::move(tmap));

                auto tm2 = verify_tablet_metadata_persistence(e, tm, ts);
                auto& decision = tm2.get_tablet_map(table1).resize_decision();
                BOOST_REQUIRE(std::holds_alternative<locator::resize_decision::merge>(decision.way));
                BOOST_REQUIRE_EQUAL(decision.sequence_number, 2);
                BOOST_REQUIRE(std::get<locator::resize_decision::merge>(decision.way).isolated_tablet == std::nullopt);
            }

            // Change resize decision of table1 to merge
            {
                tablet_map tmap(1);
                tmap.set_resize_decision(locator::resize_decision(
                        locator::resize_decision::merge{ .isolated_tablet = tablet_id(7) }, 3));
                tmap.set_resize_task_info(locator::tablet_task_info::make_merge_request());
                tm.set_tablet_map(table1, std::move(tmap));

                auto tm2 = verify_tablet_metadata_persistence(e, tm, ts);
                auto& decision = tm2.get_tablet_map(table1).resize_decision();
                BOOST_REQUIRE(std::holds_alternative<locator::resize_decision::merge>(decision.way));
                BOOST_REQUIRE_EQUAL(decision.sequence_number, 3);
                BOOST_REQUIRE(std::get<locator::resize_decision::merge>(decision.way).isolated_tablet == tablet_id(7));
            }
        }
    }, tablet_cql_test_config());
}

using sibling_map = std::vector<std::pair<tablet_id, std::optional<tablet_id>>>;

static
sibling_map get_siblings(const tablet_map& tmap) {
    sibling_map result;
    tmap.for_each_sibling_tablets([&] (tablet_desc first, std::optional<tablet_desc> second) {
        result.emplace_back(std::make_pair(first.tid, second.transform([] (const tablet_desc& s) { return s.tid; })));
        return make_ready_future<>();
    }).get();
    return result;
}

SEASTAR_THREAD_TEST_CASE(test_siblings) {
    {
        tablet_map tmap(1);
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(0)) == std::make_pair(tablet_id(0), std::nullopt));
        BOOST_REQUIRE(get_siblings(tmap) == sibling_map({
            { tablet_id(0), std::nullopt }
        }));
    }

    {
        tablet_map tmap(2);
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(0)) == std::make_pair(tablet_id(0), std::nullopt));
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(1)) == std::make_pair(tablet_id(1), std::nullopt));
        BOOST_REQUIRE(get_siblings(tmap) == sibling_map({
            { tablet_id(0), std::nullopt },
            { tablet_id(1), std::nullopt }
        }));
    }

    {
        tablet_map tmap(3);
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(0)) == std::make_pair(tablet_id(0), std::nullopt));
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(1)) == std::make_pair(tablet_id(1), std::nullopt));
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(2)) == std::make_pair(tablet_id(2), std::nullopt));
        BOOST_REQUIRE(get_siblings(tmap) == sibling_map({
            { tablet_id(0), std::nullopt },
            { tablet_id(1), std::nullopt },
            { tablet_id(2), std::nullopt }
        }));
    }

    // Merge even count
    {
        tablet_map tmap(4);
        tmap.set_resize_decision(locator::resize_decision{
            locator::resize_decision::merge{},
            1
        });
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(0)) == std::make_pair(tablet_id(0), tablet_id(1)));
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(1)) == std::make_pair(tablet_id(0), tablet_id(1)));
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(2)) == std::make_pair(tablet_id(2), tablet_id(3)));
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(3)) == std::make_pair(tablet_id(2), tablet_id(3)));
        BOOST_REQUIRE(get_siblings(tmap) == sibling_map({
            { tablet_id(0), tablet_id(1) },
            { tablet_id(2), tablet_id(3) }
        }));
    }

    // Isolate middle tablet
    {
        tablet_map tmap(5);
        tmap.set_resize_decision(locator::resize_decision{
            locator::resize_decision::merge{ .isolated_tablet = tablet_id(2) },
            1
        });
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(0)) == std::make_pair(tablet_id(0), tablet_id(1)));
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(1)) == std::make_pair(tablet_id(0), tablet_id(1)));
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(2)) == std::make_pair(tablet_id(2), std::nullopt));
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(3)) == std::make_pair(tablet_id(3), tablet_id(4)));
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(4)) == std::make_pair(tablet_id(3), tablet_id(4)));
        BOOST_REQUIRE(get_siblings(tmap) == sibling_map({
            { tablet_id(0), tablet_id(1) },
            { tablet_id(2), std::nullopt },
            { tablet_id(3), tablet_id(4) }
        }));
    }

    // Isolate first tablet
    {
        tablet_map tmap(5);
        tmap.set_resize_decision(locator::resize_decision{
            locator::resize_decision::merge{ .isolated_tablet = tablet_id(0) },
            1
        });
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(0)) == std::make_pair(tablet_id(0), std::nullopt));
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(1)) == std::make_pair(tablet_id(1), tablet_id(2)));
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(2)) == std::make_pair(tablet_id(1), tablet_id(2)));
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(3)) == std::make_pair(tablet_id(3), tablet_id(4)));
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(4)) == std::make_pair(tablet_id(3), tablet_id(4)));
        BOOST_REQUIRE(get_siblings(tmap) == sibling_map({
            { tablet_id(0), std::nullopt },
            { tablet_id(1), tablet_id(2) },
            { tablet_id(3), tablet_id(4) }
        }));
    }

    // Isolate last tablet
    {
        tablet_map tmap(5);
        tmap.set_resize_decision(locator::resize_decision{
            locator::resize_decision::merge{ .isolated_tablet = tablet_id(4) },
            1
        });
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(0)) == std::make_pair(tablet_id(0), tablet_id(1)));
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(1)) == std::make_pair(tablet_id(0), tablet_id(1)));
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(2)) == std::make_pair(tablet_id(2), tablet_id(3)));
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(3)) == std::make_pair(tablet_id(2), tablet_id(3)));
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(4)) == std::make_pair(tablet_id(4), std::nullopt));
        BOOST_REQUIRE(get_siblings(tmap) == sibling_map({
            { tablet_id(0), tablet_id(1) },
            { tablet_id(2), tablet_id(3) },
            { tablet_id(4), std::nullopt }
        }));
    }

    // Selective merge (first tablet is singleton, last tablet is a pair, has singletons and pairs in between)
    {
        tablet_map tmap(9);
        tmap.set_resize_decision(locator::resize_decision{
            locator::resize_decision::merge{ .selected_left_tablets = {tablet_id(1), tablet_id(5), tablet_id(7)} },
            1
        });
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(0)) == std::make_pair(tablet_id(0), std::nullopt));
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(1)) == std::make_pair(tablet_id(1), tablet_id(2)));
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(2)) == std::make_pair(tablet_id(1), tablet_id(2)));
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(3)) == std::make_pair(tablet_id(3), std::nullopt));
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(4)) == std::make_pair(tablet_id(4), std::nullopt));
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(5)) == std::make_pair(tablet_id(5), tablet_id(6)));
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(6)) == std::make_pair(tablet_id(5), tablet_id(6)));
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(7)) == std::make_pair(tablet_id(7), tablet_id(8)));
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(8)) == std::make_pair(tablet_id(7), tablet_id(8)));
        BOOST_REQUIRE(get_siblings(tmap) == sibling_map({
            { tablet_id(0), std::nullopt },
            { tablet_id(1), tablet_id(2) },
            { tablet_id(3), std::nullopt },
            { tablet_id(4), std::nullopt },
            { tablet_id(5), tablet_id(6) },
            { tablet_id(7), tablet_id(8) }
        }));
    }

    // Selective merge (first tablet is a pair, last tablet is a singleton)
    {
        tablet_map tmap(5);
        tmap.set_resize_decision(locator::resize_decision{
            locator::resize_decision::merge{ .selected_left_tablets = {tablet_id(0), tablet_id(2)} },
            1
        });
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(0)) == std::make_pair(tablet_id(0), tablet_id(1)));
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(1)) == std::make_pair(tablet_id(0), tablet_id(1)));
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(2)) == std::make_pair(tablet_id(2), tablet_id(3)));
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(3)) == std::make_pair(tablet_id(2), tablet_id(3)));
        BOOST_REQUIRE(tmap.sibling_tablets(tablet_id(4)) == std::make_pair(tablet_id(4), std::nullopt));
        BOOST_REQUIRE(get_siblings(tmap) == sibling_map({
            { tablet_id(0), tablet_id(1) },
            { tablet_id(2), tablet_id(3) },
            { tablet_id(4), std::nullopt }
        }));
    }
}

SEASTAR_THREAD_TEST_CASE(test_invalid_colocated_tables) {
    auto cfg = tablet_cql_test_config(db::tablets_mode_t::mode::enforced);
    do_with_cql_env_thread([] (auto& e) {
        auto& sp = e.get_storage_proxy().local();
        auto& mm = e.migration_manager().local();

        topology_builder topo(e);
        topo.add_node(node_state::normal, 1);
        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 1);
        auto ksm = e.local_db().find_keyspace(ks_name).metadata();

        const auto t = schema_builder(this_smp_shard_count(), "ks", "t")
            .with_column("pk", int32_type, column_kind::partition_key)
            .build();
        const auto t_paxos = schema_builder(this_smp_shard_count(), "ks", "t$paxos")
            .with_column("pk", int32_type, column_kind::partition_key)
            .build();
        const auto t_paxos_paxos = schema_builder(this_smp_shard_count(), "ks", "t$paxos$paxos")
            .with_column("pk", int32_type, column_kind::partition_key)
            .build();

        // check we can't colocate a new table with another new colocated table
        // in one prepare_new_column_families_announcement call
        {
            utils::chunked_vector<mutation> muts;
            seastar::testing::scoped_no_abort_on_internal_error abort_guard{};
            BOOST_CHECK_EXCEPTION(service::prepare_new_column_families_announcement(muts,
                    sp, *ksm, {t, t_paxos, t_paxos_paxos},
                    utils::UUID_gen::get_time_UUID().timestamp())
                .get(),
                std::runtime_error,
                [&](const std::runtime_error& e) {
                    const auto expected_message = ::format("Trying to set co-located table {} with base table {} but it's not a base table.",
                        t_paxos_paxos->id(), t_paxos->id());
                    return sstring(e.what()).starts_with(expected_message);
                });
        }

        // create a colocated table
        {
            auto g = mm.start_group0_operation().get();
            utils::chunked_vector<mutation> muts;
            service::prepare_new_column_families_announcement(muts,
                e.get_storage_proxy().local(), 
                *ksm, 
                {t, t_paxos},
                g.write_timestamp()).get();
            mm.announce(std::move(muts), std::move(g), "create test tables").get();
        }

        // check the same with an already existing colocated table
        {
            
            seastar::testing::scoped_no_abort_on_internal_error abort_guard{};
            BOOST_CHECK_EXCEPTION(service::prepare_new_column_family_announcement(
                    e.get_storage_proxy().local(),
                    t_paxos_paxos,
                    utils::UUID_gen::get_time_UUID().timestamp())
                .get(),
                std::runtime_error,
                [&](const std::runtime_error& e) {
                    const auto expected_message = ::format("Trying to set co-located table {} with base table {} but it's not a base table.",
                        t_paxos_paxos->id(), t_paxos->id());
                    return sstring(e.what()).starts_with(expected_message);
                });
        }
    }, tablet_cql_test_config())
    .get();
}

SEASTAR_TEST_CASE(test_paused_rf_change_requests_persistence) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        topology_builder topo(e);

        auto topology = e.get_system_keyspace().local().load_topology_state({}).get();

        // Check scheduled_rf_change_requests.
        std::unordered_set<utils::UUID> current_requests;
        auto new_id1 = utils::make_random_uuid();
        topo.pause_rf_change_request(new_id1);
        current_requests.insert(new_id1);
        auto new_id2 = utils::make_random_uuid();
        topo.pause_rf_change_request(new_id2);
        current_requests.insert(new_id2);
        topology = e.get_system_keyspace().local().load_topology_state({}).get();
        BOOST_REQUIRE_EQUAL(current_requests.size(), topology.paused_rf_change_requests.size());
        for (const auto& request : current_requests) {
            BOOST_REQUIRE(topology.paused_rf_change_requests.contains(request));
        }

        topo.resume_rf_change_request(current_requests, new_id1);
        current_requests.erase(new_id1);
        topology = e.get_system_keyspace().local().load_topology_state({}).get();
        BOOST_REQUIRE_EQUAL(current_requests.size(), topology.paused_rf_change_requests.size());
        for (const auto& request : current_requests) {
            BOOST_REQUIRE(topology.paused_rf_change_requests.contains(request));
        }
    }, tablet_cql_test_config());
}

// A set column is overwritten by emitting a tombstone at timestamp-1 and the surviving
// elements at timestamp, so several overwrites of one column at the same write timestamp
// merge as the union of their elements rather than the later one winning. A caller that
// drops ids one mutation at a time therefore loses every removal. Both sets the topology
// coordinator maintains this way have to be updated with a single overwrite per pass.
SEASTAR_TEST_CASE(test_set_removals_in_one_batch_need_a_single_overwrite) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        topology_builder topo(e);
        auto& sys_ks = e.get_system_keyspace().local();

        // ongoing_restore_requests, as generate_migration_updates() maintains it.
        const auto id1 = utils::UUID_gen::get_time_UUID();
        const auto id2 = utils::UUID_gen::get_time_UUID();
        topo.modify_group0([&] (service::group0_guard& guard, utils::chunked_vector<canonical_mutation>& muts) {
            muts.emplace_back(service::topology_mutation_builder(guard.write_timestamp())
                    .start_restore_request(id1).build());
            muts.emplace_back(service::topology_mutation_builder(guard.write_timestamp())
                    .start_restore_request(id2).build());
        });
        auto topology = sys_ks.load_topology_state({}).get();
        BOOST_REQUIRE_EQUAL(topology.ongoing_restore_requests.size(), 2u);

        // One overwrite per removal, which is what the coordinator used to emit: the two
        // merge as their union and neither removal sticks. Asserted rather than left as a
        // comment, because it is the whole reason the plural builder has to be used.
        const auto ongoing = topology.ongoing_restore_requests;
        topo.modify_group0([&] (service::group0_guard& guard, utils::chunked_vector<canonical_mutation>& muts) {
            muts.emplace_back(service::topology_mutation_builder(guard.write_timestamp())
                    .finish_restore_requests(ongoing, {id1}).build());
            muts.emplace_back(service::topology_mutation_builder(guard.write_timestamp())
                    .finish_restore_requests(ongoing, {id2}).build());
        });
        topology = sys_ks.load_topology_state({}).get();
        BOOST_REQUIRE_EQUAL(topology.ongoing_restore_requests.size(), 2u);

        // One overwrite carrying both removals empties the set.
        topo.modify_group0([&] (service::group0_guard& guard, utils::chunked_vector<canonical_mutation>& muts) {
            muts.emplace_back(service::topology_mutation_builder(guard.write_timestamp())
                    .finish_restore_requests(ongoing, {id1, id2}).build());
        });
        topology = sys_ks.load_topology_state({}).get();
        BOOST_REQUIRE(topology.ongoing_restore_requests.empty());

        // paused_rf_change_requests, as the rack_list colocation path maintains it: one plan
        // can carry both a request to resume and a request to fail.
        const auto p1 = utils::UUID_gen::get_time_UUID();
        const auto p2 = utils::UUID_gen::get_time_UUID();
        topo.pause_rf_change_request(p1);
        topo.pause_rf_change_request(p2);
        topology = sys_ks.load_topology_state({}).get();
        BOOST_REQUIRE_EQUAL(topology.paused_rf_change_requests.size(), 2u);

        const auto paused = topology.paused_rf_change_requests;
        topo.modify_group0([&] (service::group0_guard& guard, utils::chunked_vector<canonical_mutation>& muts) {
            muts.emplace_back(service::topology_mutation_builder(guard.write_timestamp())
                    .resume_rf_change_requests(paused, {p1}).build());
            muts.emplace_back(service::topology_mutation_builder(guard.write_timestamp())
                    .resume_rf_change_requests(paused, {p2}).build());
        });
        topology = sys_ks.load_topology_state({}).get();
        BOOST_REQUIRE_EQUAL(topology.paused_rf_change_requests.size(), 2u);

        topo.modify_group0([&] (service::group0_guard& guard, utils::chunked_vector<canonical_mutation>& muts) {
            muts.emplace_back(service::topology_mutation_builder(guard.write_timestamp())
                    .resume_rf_change_requests(paused, {p1, p2}).build());
        });
        topology = sys_ks.load_topology_state({}).get();
        BOOST_REQUIRE(topology.paused_rf_change_requests.empty());
    }, tablet_cql_test_config());
}

SEASTAR_TEST_CASE(test_tablet_metadata_persistence_with_colocated_tables) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        auto h1 = host_id(utils::UUID_gen::get_time_UUID());
        auto h2 = host_id(utils::UUID_gen::get_time_UUID());
        auto h3 = host_id(utils::UUID_gen::get_time_UUID());

        auto table1 = add_table(e).get();
        auto table2 = add_table(e).get();
        auto ts = current_timestamp(e);

        {
            tablet_metadata tm = read_tablet_metadata(e.local_qp()).get();

            // Add table1
            {
                tablet_map tmap(1);
                tmap.set_tablet(tmap.first_tablet(), tablet_info {
                    tablet_replica_set {
                        tablet_replica {h1, 0},
                        tablet_replica {h2, 3},
                        tablet_replica {h3, 1},
                    },
                    db_clock::now(),
                    std::make_unique<locator::tablet_task_info>(locator::tablet_task_info::make_auto_repair_request({}, {"dc1", "dc2"})),
                    std::make_unique<locator::tablet_task_info>(locator::tablet_task_info::make_intranode_migration_request()),
                    0
                });
                tm.set_tablet_map(table1, std::move(tmap));
            }

            // Add table2 as a co-located table of table1
            tm.set_colocated_table(table2, table1).get();

            const auto& tmap1 = tm.get_tablet_map(table1);
            const auto& tmap2 = tm.get_tablet_map(table2);
            BOOST_REQUIRE_EQUAL(tmap1, tmap2);

            verify_tablet_metadata_persistence(e, tm, ts);

        }
    }, tablet_cql_test_config());
}

SEASTAR_TEST_CASE(test_read_required_hosts) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        auto h1 = host_id(utils::UUID_gen::get_time_UUID());
        auto h2 = host_id(utils::UUID_gen::get_time_UUID());
        auto h3 = host_id(utils::UUID_gen::get_time_UUID());

        tablet_metadata tm = read_tablet_metadata(e.local_qp()).get();

        auto ts = current_timestamp(e);
        verify_tablet_metadata_persistence(e, tm, ts);
        BOOST_REQUIRE_EQUAL(std::unordered_set<locator::host_id>({}),
                            read_required_hosts(e.local_qp()).get());

        // Add table1
        auto table1 = add_table(e).get();
        {
            tablet_map tmap(1);
            tmap.set_tablet(tmap.first_tablet(), tablet_info {
                tablet_replica_set {
                    tablet_replica {h1, 0},
                    tablet_replica {h2, 3},
                }
            });
            tm.set_tablet_map(table1, std::move(tmap));
        }

        ts = current_timestamp(e);
        verify_tablet_metadata_persistence(e, tm, ts);
        BOOST_REQUIRE_EQUAL(std::unordered_set<locator::host_id>({h1, h2}),
                            read_required_hosts(e.local_qp()).get());

        // Add table2
        auto table2 = add_table(e).get();
        {
            tablet_map tmap(2);
            auto tb = tmap.first_tablet();
            tmap.set_tablet(tb, tablet_info {
                tablet_replica_set {
                    tablet_replica {h1, 0},
                }
            });
            tb = *tmap.next_tablet(tb);
            tmap.set_tablet(tb, tablet_info {
                tablet_replica_set {
                    tablet_replica {h2, 0},
                }
            });
            tmap.set_tablet_transition_info(tb, tablet_transition_info{
                tablet_transition_stage::allow_write_both_read_old,
                tablet_transition_kind::migration,
                tablet_replica_set {
                    tablet_replica {h3, 0},
                },
                tablet_replica {h3, 0}
            });
            tm.set_tablet_map(table2, std::move(tmap));
        }

        ts = current_timestamp(e);
        verify_tablet_metadata_persistence(e, tm, ts);
        BOOST_REQUIRE_EQUAL(std::unordered_set<locator::host_id>({h1, h2, h3}),
                            read_required_hosts(e.local_qp()).get());
    }, tablet_cql_test_config());
}

// Check that updating tablet-metadata and reloading only modified parts from
// disk yields the correct metadata.
SEASTAR_TEST_CASE(test_tablet_metadata_update) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        auto h1 = host_id(utils::UUID_gen::get_time_UUID());
        auto h2 = host_id(utils::UUID_gen::get_time_UUID());
        auto h3 = host_id(utils::UUID_gen::get_time_UUID());

        auto& db = e.local_db();

        auto table1 = add_table(e).get();
        auto table1_schema = db.find_schema(table1);
        auto table2 = add_table(e).get();
        auto table2_schema = db.find_schema(table2);

        testlog.trace("table1: {}", table1);
        testlog.trace("table2: {}", table2);

        tablet_metadata tm = read_tablet_metadata(e.local_qp()).get();
        auto ts = current_timestamp(e);

        // Add table1
        {
            testlog.trace("add table1");

            tablet_map tmap(1);
            tmap.set_tablet(tmap.first_tablet(), tablet_info {
                tablet_replica_set {
                    tablet_replica {h1, 0},
                    tablet_replica {h2, 3},
                    tablet_replica {h3, 1},
                }
            });

            verify_tablet_metadata_update(e, tm, {
                    tablet_map_to_mutation(tmap, table1, table1_schema->ks_name(), table1_schema->cf_name(), ++ts, db.features()).get(),
            });
        }

        // Add table2
        {
            testlog.trace("add table2");

            tablet_map tmap(4);
            auto tb = tmap.first_tablet();
            tmap.set_tablet(tb, tablet_info {
                tablet_replica_set {
                    tablet_replica {h1, 0},
                }
            });
            tb = *tmap.next_tablet(tb);
            tmap.set_tablet(tb, tablet_info {
                tablet_replica_set {
                    tablet_replica {h3, 3},
                }
            });
            tb = *tmap.next_tablet(tb);
            tmap.set_tablet(tb, tablet_info {
                tablet_replica_set {
                    tablet_replica {h2, 2},
                }
            });
            tb = *tmap.next_tablet(tb);
            tmap.set_tablet(tb, tablet_info {
                tablet_replica_set {
                    tablet_replica {h1, 1},
                }
            });

            verify_tablet_metadata_update(e, tm, {
                    tablet_map_to_mutation(tmap, table2, table2_schema->ks_name(), table2_schema->cf_name(), ++ts, db.features()).get(),
            });
        }

        // Increase RF of table2
        {
            testlog.trace("increates RF of table2");

            const auto& tmap = tm.get_tablet_map(table2);
            auto tb = tmap.first_tablet();

            replica::tablet_mutation_builder builder(ts++, table2);

            tb = *tmap.next_tablet(tb);
            builder.set_new_replicas(tmap.get_last_token(tb),
                tablet_replica_set {
                    tablet_replica {h1, 7},
                }
            );
            builder.set_stage(tmap.get_last_token(tb), tablet_transition_stage::allow_write_both_read_old);
            builder.set_transition(tmap.get_last_token(tb), tablet_transition_kind::migration);

            tb = *tmap.next_tablet(tb);
            builder.set_new_replicas(tmap.get_last_token(tb),
                tablet_replica_set {
                    tablet_replica {h1, 4},
                }
            );
            builder.set_stage(tmap.get_last_token(tb), tablet_transition_stage::use_new);
            builder.set_transition(tmap.get_last_token(tb), tablet_transition_kind::migration);

            verify_tablet_metadata_update(e, tm, {
                    builder.build(),
            });
        }

        // Reduce RF for table1, increasing tablet count
        {
            testlog.trace("reduce RF for table1, increasing tablet count");

            tablet_map tmap(2);
            auto tb = tmap.first_tablet();
            tmap.set_tablet(tb, tablet_info {
                tablet_replica_set {
                    tablet_replica {h3, 7},
                }
            });
            tb = *tmap.next_tablet(tb);
            tmap.set_tablet(tb, tablet_info {
                tablet_replica_set {
                    tablet_replica {h1, 3},
                }
            });

            verify_tablet_metadata_update(e, tm, {
                    tablet_map_to_mutation(tmap, table1, table1_schema->ks_name(), table1_schema->cf_name(), ++ts, db.features()).get(),
            });
        }


        // Reduce tablet count for table1
        {
            testlog.trace("reduce tablet count for table1");

            tablet_map tmap(1);
            auto tb = tmap.first_tablet();
            tmap.set_tablet(tb, tablet_info {
                tablet_replica_set {
                    tablet_replica {h1, 3},
                }
            });

            verify_tablet_metadata_update(e, tm, {
                    tablet_map_to_mutation(tmap, table1, table1_schema->ks_name(), table1_schema->cf_name(), ++ts, db.features()).get(),
            });
        }

        // Change replica of table1
        {
            testlog.trace("change replica of table1");

            replica::tablet_mutation_builder builder(ts++, table1);

            const auto& tmap = tm.get_tablet_map(table1);
            auto tb = tmap.first_tablet();
            builder.set_replicas(tmap.get_last_token(tb),
                tablet_replica_set {
                    tablet_replica {h3, 7},
                }
            );

            verify_tablet_metadata_update(e, tm, {
                    builder.build(),
            });
        }

        // Migrate all tablets of table2
        {
            testlog.trace("stream all tablets of table2");

            const auto& tmap = tm.get_tablet_map(table2);

            utils::chunked_vector<mutation> muts;
            for (std::optional<tablet_id> tb = tmap.first_tablet(); tb; tb = tmap.next_tablet(*tb)) {
                replica::tablet_mutation_builder builder(ts++, table2);

                const auto token = tmap.get_last_token(*tb);

                builder.set_new_replicas(token,
                    tablet_replica_set {
                        tablet_replica {h2, 7},
                    }
                );
                builder.set_stage(token, tablet_transition_stage::streaming);
                builder.set_transition(token, tablet_transition_kind::rebuild);

                muts.emplace_back(builder.build());
            }

            verify_tablet_metadata_update(e, tm, std::move(muts));
        }

        // Remove transitions from tablets of table2
        {
            testlog.trace("stream all tablets of table2");

            const auto& tmap = tm.get_tablet_map(table2);

            utils::chunked_vector<mutation> muts;
            for (std::optional<tablet_id> tb = tmap.first_tablet(); tb; tb = tmap.next_tablet(*tb)) {
                replica::tablet_mutation_builder builder(ts++, table2);

                const auto token = tmap.get_last_token(*tb);

                builder.set_replicas(token,
                    tablet_replica_set {
                        tablet_replica {h2, 7},
                    }
                );
                builder.del_transition(token, db.features());

                muts.emplace_back(builder.build());
            }

            verify_tablet_metadata_update(e, tm, std::move(muts));
        }

        // Drop table2
        {
            testlog.trace("drop table2");

            verify_tablet_metadata_update(e, tm, {
                    make_drop_tablet_map_mutation(table2, ts++)
            });
        }
    }, tablet_cql_test_config());
}

SEASTAR_TEST_CASE(test_tablet_metadata_hint) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        auto h2 = host_id(utils::UUID_gen::get_time_UUID());
        auto h3 = host_id(utils::UUID_gen::get_time_UUID());

        auto table1 = add_table(e).get();
        auto table2 = add_table(e).get();

        testlog.trace("table1: {}", table1);
        testlog.trace("table2: {}", table2);

        tablet_metadata tm = read_tablet_metadata(e.local_qp()).get();
        auto ts = current_timestamp(e);

        auto check_hint = [&] (locator::tablet_metadata_change_hint& incremental_hint, utils::chunked_vector<canonical_mutation>& muts, mutation new_mut,
                const locator::tablet_metadata_change_hint& expected_hint, std::source_location sl = std::source_location::current()) {
            testlog.info("check_hint() called from {}:{}", sl.file_name(), sl.line());

            replica::update_tablet_metadata_change_hint(incremental_hint, new_mut);

            muts.emplace_back(new_mut);
            auto full_hint = replica::get_tablet_metadata_change_hint(muts);

            BOOST_REQUIRE_EQUAL(bool(full_hint), bool(expected_hint));
            if (expected_hint) {
                BOOST_REQUIRE_EQUAL(full_hint, incremental_hint);
            }
            BOOST_REQUIRE_EQUAL(incremental_hint, expected_hint);
        };

        auto make_hint = [&] (std::initializer_list<std::pair<table_id, std::vector<token>>> tablets) {
            locator::tablet_metadata_change_hint hint;
            for (const auto& [tid, tokens] : tablets) {
                hint.tables.emplace(tid, locator::tablet_metadata_change_hint::table_hint{
                    .table_id = tid, .tokens = tokens, .full_read = tokens.empty()});
            }
            return hint;
        };

        // Unrelated mutation generates no hint
        {
            utils::chunked_vector<canonical_mutation> muts;
            locator::tablet_metadata_change_hint hint;

            simple_schema s;
            auto mut = s.new_mutation("pk1");
            s.add_row(mut, s.make_ckey(1), "v");

            check_hint(hint, muts, std::move(mut), {});
        }

        // Incremental update of hint
        {
            utils::chunked_vector<canonical_mutation> muts;
            locator::tablet_metadata_change_hint hint;

            const auto& tmap = tm.get_tablet_map(table1);
            std::vector<token> tokens;

            for (std::optional<tablet_id> tid = tmap.first_tablet(); tid; tid = tmap.next_tablet(*tid)) {
                const auto token = tmap.get_last_token(*tid);

                tokens.push_back(token);

                replica::tablet_mutation_builder builder(ts++, table1);
                builder.set_replicas(token,
                    tablet_replica_set {
                        tablet_replica {h2, 7},
                    }
                );

                check_hint(hint, muts, builder.build(), make_hint({{table1, tokens}}));
            }
        }
        tm = read_tablet_metadata(e.local_qp()).get();

        // Deletions (and static rows) should generate a partition hint.
        // Furthermore, if the partition had any row hints before, those should
        // be cleared, to force a full partition reload.
        auto check_delete_scenario = [&] (const char* scenario, std::function<void(table_id, mutation&, api::timestamp_type)> apply_delete) {
            testlog.info("check_delete_scenario({})", scenario);

            utils::chunked_vector<canonical_mutation> muts;
            locator::tablet_metadata_change_hint hint;

            // Check that a deletion generates only a partiton hint
            {
                const auto delete_ts = ts++;
                replica::tablet_mutation_builder builder(delete_ts, table1);
                auto mut = builder.build();
                apply_delete(table1, mut, delete_ts);

                check_hint(hint, muts, std::move(mut), make_hint({{table1, {}}}));
            }

            // First add a row, to check that the deletion will clear the tokens
            // vector -- convert the row hints to a partition hint
            {
                // Add a row which will add a row hint
                {
                    const auto tokens = tm.get_tablet_map(table2).get_sorted_tokens().get();

                    replica::tablet_mutation_builder builder(ts++, table2);
                    builder.set_replicas(tokens.front(),
                        tablet_replica_set {
                            tablet_replica {h3, 7},
                        }
                    );

                    check_hint(hint, muts, builder.build(), make_hint({{table1, {}}, {table2, {tokens.front()}}}));
                }

                // Apply the deletion which should clear the row hint, but leave the partition hint
                {
                    const auto delete_ts = ts++;
                    replica::tablet_mutation_builder builder(delete_ts, table2);
                    auto mut = builder.build();
                    apply_delete(table2, mut, delete_ts);

                    check_hint(hint, muts, std::move(mut), make_hint({{table1, {}}, {table2, {}}}));
                }
            }

            tm = read_tablet_metadata(e.local_qp()).get();
        };

        // Not a real deletion, but it should act the same way as a delete.
        check_delete_scenario("static row", [&e] (table_id tbl, mutation& mut, api::timestamp_type delete_ts) {
            auto tbl_s = e.local_db().find_column_family(tbl).schema();
            mut.set_static_cell("keyspace_name", data_value(tbl_s->ks_name()), delete_ts);
        });

        check_delete_scenario("range tombstone", [&tm] (table_id tbl, mutation& mut, api::timestamp_type delete_ts) {
            auto s = db::system_keyspace::tablets();

            const auto tokens = tm.get_tablet_map(tbl).get_sorted_tokens().get();
            BOOST_REQUIRE_GE(tokens.size(), 2);

            const auto ck1 = clustering_key::from_single_value(*s, data_value(dht::token::to_int64(tokens[0])).serialize_nonnull());
            const auto ck2 = clustering_key::from_single_value(*s, data_value(dht::token::to_int64(tokens[1])).serialize_nonnull());

            mut.partition().apply_delete(*s, range_tombstone(ck1, bound_kind::excl_start, ck2, bound_kind::excl_end, tombstone(delete_ts, gc_clock::now())));
        });

        check_delete_scenario("row tombstone", [&tm] (table_id tbl, mutation& mut, api::timestamp_type delete_ts) {
            auto s = db::system_keyspace::tablets();

            const auto tokens = tm.get_tablet_map(tbl).get_sorted_tokens().get();
            const auto ck = clustering_key::from_single_value(*s, data_value(dht::token::to_int64(tokens[0])).serialize_nonnull());

            mut.partition().apply_delete(*s, ck, tombstone(delete_ts, gc_clock::now()));
        });

        // This will effectively drop both tables
        check_delete_scenario("partition tombstone", [] (table_id tbl, mutation& mut, api::timestamp_type delete_ts) {
            auto s = db::system_keyspace::tablets();

            mut.partition().apply(tombstone(delete_ts, gc_clock::now()));
        });
    }, tablet_cql_test_config());
}

SEASTAR_TEST_CASE(test_topology_change_hint) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        using scope = service::topology_change_hint::scope;
        auto ts = current_timestamp(e);

        // version-only mutation -> versions_only, hint has the right value
        {
            service::topology_mutation_builder builder(ts++);
            builder.set_version(7);
            utils::chunked_vector<canonical_mutation> muts{builder.build()};

            auto hint = db::get_topology_change_hint(muts).get();
            BOOST_REQUIRE(hint.reload_scope == scope::versions_only);
            BOOST_REQUIRE_EQUAL(hint.version, 7);
            BOOST_REQUIRE(!hint.fence_version);
        }

        // version + fence_version -> versions_only, both present
        {
            service::topology_mutation_builder builder(ts++);
            builder.set_version(8);
            builder.set_fence_version(8);
            utils::chunked_vector<canonical_mutation> muts{builder.build()};

            auto hint = db::get_topology_change_hint(muts).get();
            BOOST_REQUIRE(hint.reload_scope == scope::versions_only);
            BOOST_REQUIRE_EQUAL(hint.version, 8);
            BOOST_REQUIRE_EQUAL(hint.fence_version, 8);
        }

        // two mutations both setting version -> full (unreachable via the merger; guards the classifier)
        {
            service::topology_mutation_builder b1(ts++);
            b1.set_version(12);
            service::topology_mutation_builder b2(ts++);
            b2.set_version(13);
            utils::chunked_vector<canonical_mutation> muts;
            muts.push_back(b1.build());
            muts.push_back(b2.build());

            BOOST_REQUIRE(db::get_topology_change_hint(muts).get().reload_scope == scope::full);
        }

        // any other static column touched -> full
        {
            service::topology_mutation_builder builder(ts++);
            builder.set_version(9);
            builder.set_transition_state(service::topology::transition_state::commit_cdc_generation);
            utils::chunked_vector<canonical_mutation> muts{builder.build()};

            BOOST_REQUIRE(db::get_topology_change_hint(muts).get().reload_scope == scope::full);
        }

        // a dead cell (deletion) for transition_state -> full, not ignored
        {
            service::topology_mutation_builder builder(ts++);
            builder.set_version(10);
            builder.del_transition_state();
            utils::chunked_vector<canonical_mutation> muts{builder.build()};

            BOOST_REQUIRE(db::get_topology_change_hint(muts).get().reload_scope == scope::full);
        }

        // a dead cell for version itself -> full, not treated as a live version bump
        {
            auto s = db::system_keyspace::topology();
            auto& version_cdef = *s->get_column_definition("version");

            mutation mut(s, partition_key::from_singular(*s, sstring(db::system_keyspace::TOPOLOGY)));
            mut.partition().static_row().maybe_create().apply(*s, version_cdef, atomic_cell::make_dead(ts++, gc_clock::now()));
            utils::chunked_vector<canonical_mutation> muts{canonical_mutation(mut)};

            BOOST_REQUIRE(db::get_topology_change_hint(muts).get().reload_scope == scope::full);
        }

        // clustering row (per-node data) touched -> full
        {
            auto id = raft::server_id::create_random_id();
            service::topology_mutation_builder builder(ts++);
            builder.set_version(11);
            builder.with_node(id).set("node_state", service::node_state::normal);
            utils::chunked_vector<canonical_mutation> muts{builder.build()};

            BOOST_REQUIRE(db::get_topology_change_hint(muts).get().reload_scope == scope::full);
        }

        // no system.topology mutation at all -> tablets_only
        {
            simple_schema s;
            auto mut = s.new_mutation("pk1");
            s.add_row(mut, s.make_ckey(1), "v");
            utils::chunked_vector<canonical_mutation> muts{canonical_mutation(mut)};

            BOOST_REQUIRE(db::get_topology_change_hint(muts).get().reload_scope == scope::tablets_only);
        }
    }, tablet_cql_test_config());
}

// A tablets_only reload with non-empty left_nodes_rs must not do a full reload
// and must drop left_nodes_rs/excluded_tablet_nodes entries without tablet replicas.
SEASTAR_TEST_CASE(test_topology_state_load_tablets_only_reload_with_left_nodes_rs) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        auto h_leaving = raft::server_id::create_random_id();

        auto& topology = e.get_topology_state_machine().local()._topology;
        abort_source as;
        auto holder = e.get_raft_group0_client().hold_read_apply_mutex(as).get();
        // Only a full reload re-reads this from disk, so it staying flipped proves a non-full reload.
        const bool flipped = !topology.tablet_balancing_enabled;
        topology.tablet_balancing_enabled = flipped;
        topology.left_nodes_rs.emplace(h_leaving, replica_state{});
        topology.excluded_tablet_nodes.insert(h_leaving);

        service::topology_state_load_test_access::reload(e.get_storage_service().local(),
                service::topology_change_hint::scope::tablets_only).get();

        BOOST_REQUIRE_EQUAL(topology.tablet_balancing_enabled, flipped);
        BOOST_REQUIRE(!topology.left_nodes_rs.contains(h_leaving));
        BOOST_REQUIRE(!topology.excluded_tablet_nodes.contains(h_leaving));

        // Restore state so token metadata is consistent for teardown.
        topology.tablet_balancing_enabled = !flipped;
        service::topology_state_load_test_access::reload(e.get_storage_service().local(),
                service::topology_change_hint::scope::tablets_only).get();
    }, tablet_cql_test_config());
}

// A reload of a command which changed at most the versions in system.topology reuses
// the vnode replicas instead of calculating them.
SEASTAR_TEST_CASE(test_topology_state_load_reuses_vnode_replicas) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE vnode_ks WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}"
                " AND tablets = {'enabled': false}").get();

        auto& ss = e.get_storage_service().local();
        auto& stats = ss.get_erm_factory().get_stats();
        abort_source as;
        auto holder = e.get_raft_group0_client().hold_read_apply_mutex(as).get();

        auto vnode_erm = [&] {
            return e.local_db().find_keyspace("vnode_ks").get_static_effective_replication_map();
        };
        auto reload = [&] (topology_change_hint::scope scope) {
            service::topology_state_load_test_access::reload(ss, scope).get();
        };

        for (auto scope : {topology_change_hint::scope::versions_only, topology_change_hint::scope::tablets_only}) {
            auto old_erm = vnode_erm();
            auto before = stats;
            reload(scope);
            auto new_erm = vnode_erm();
            BOOST_REQUIRE_GT(stats.vnode_maps_reused, before.vnode_maps_reused);
            BOOST_REQUIRE_EQUAL(stats.vnode_maps_calculated, before.vnode_maps_calculated);
            // A new map over the new token_metadata, not the old one.
            BOOST_REQUIRE_NE(new_erm.get(), old_erm.get());
            BOOST_REQUIRE_GT(new_erm->get_token_metadata().get_ring_version(), old_erm->get_token_metadata().get_ring_version());
        }

        auto before = stats;
        reload(topology_change_hint::scope::full);
        BOOST_REQUIRE_EQUAL(stats.vnode_maps_reused, before.vnode_maps_reused);
        BOOST_REQUIRE_GT(stats.vnode_maps_calculated, before.vnode_maps_calculated);
    }, tablet_cql_test_config());
}

// Regression test: when a partition tombstone or static row is in the first
// split mutation, subsequent split mutations (rows-only) must not re-add tokens
// to the hint, undoing the full-partition-read decision.
SEASTAR_TEST_CASE(test_tablet_metadata_hint_split_with_tombstone) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        auto h2 = host_id(utils::UUID_gen::get_time_UUID());

        auto table1 = add_table(e).get();

        tablet_metadata tm = read_tablet_metadata(e.local_qp()).get();
        auto ts = current_timestamp(e);

        const auto& tmap = tm.get_tablet_map(table1);
        auto tokens = tmap.get_sorted_tokens().get();
        BOOST_REQUIRE_GE(tokens.size(), 2);

        // Simulate what partition_split_builder does: first mutation has a
        // partition tombstone (or static row) but no clustered rows; subsequent
        // mutations have only clustered rows.
        auto s = db::system_keyspace::tablets();

        // First split chunk: partition tombstone only
        mutation mut1(s, partition_key::from_single_value(*s,
                data_value(table1.uuid()).serialize_nonnull()));
        mut1.partition().apply(tombstone(ts++, gc_clock::now()));

        // Second split chunk: rows only (no tombstone, no static row)
        replica::tablet_mutation_builder builder(ts++, table1);
        builder.set_replicas(tokens[0],
            tablet_replica_set {
                tablet_replica {h2, 0},
            }
        );
        builder.set_replicas(tokens[1],
            tablet_replica_set {
                tablet_replica {h2, 1},
            }
        );
        auto mut2 = builder.build();

        // Build hint incrementally, as schema_applier::prepare() does
        locator::tablet_metadata_change_hint hint;
        replica::update_tablet_metadata_change_hint(hint, mut1);
        replica::update_tablet_metadata_change_hint(hint, mut2);

        BOOST_REQUIRE(hint.tables.contains(table1));
        BOOST_REQUIRE(hint.tables.at(table1).tokens.empty());
        BOOST_REQUIRE(hint.tables.at(table1).full_read);
    }, tablet_cql_test_config());
}


// A topology_change command without tablet mutations, like the fence_version bump
// before a tablet barrier, must not rebuild the tablet maps.
SEASTAR_TEST_CASE(test_topology_change_without_tablet_mutations_keeps_tablet_metadata) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        auto table = add_table(e).get();
        auto& client = e.get_raft_group0_client();
        auto disable_balancing = [&] {
            abort_source as;
            auto guard = client.start_operation(as).get();
            topology_mutation_builder builder(guard.write_timestamp());
            builder.set_tablet_balancing_enabled(false);
            auto cmd = client.prepare_command(topology_change{{builder.build()}}, guard, "test: disable tablet balancing");
            client.add_entry(std::move(cmd), std::move(guard), as).get();
        };
        // The first command stops the balancer from replacing tablet maps under the test.
        disable_balancing();
        auto map_before = e.local_token_metadata_ptr()->tablets().all_tables_ungrouped().at(table).get();
        disable_balancing();

        auto tm = e.local_token_metadata_ptr();
        BOOST_REQUIRE_EQUAL(tm->tablets(), read_tablet_metadata(e.local_qp()).get());
        BOOST_REQUIRE(tm->tablets().all_tables_ungrouped().at(table).get() == map_before);
    }, tablet_cql_test_config());
}

// A topology_change command without tablet mutations must still recompute the state
// that depends on the topology alone: the views that are built on every node.
SEASTAR_TEST_CASE(test_topology_change_without_tablet_mutations_updates_built_views) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        // The view building coordinator cannot build tablet views in this environment, so use a vnodes view.
        e.execute_cql("CREATE KEYSPACE ksv WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': false}").get();
        e.execute_cql("CREATE TABLE ksv.t (p int PRIMARY KEY, v int)").get();
        e.execute_cql("CREATE MATERIALIZED VIEW ksv.mv AS SELECT * FROM ksv.t WHERE v IS NOT NULL AND p IS NOT NULL PRIMARY KEY (v, p)").get();
        auto view = e.local_db().find_schema("ksv", "mv")->id();
        auto& gc_state = e.local_db().get_compaction_manager().get_shared_tombstone_gc_state();
        BOOST_REQUIRE(eventually_true([&] { return !gc_state.is_view_being_built(view); }));

        // A new node has no build status for the view yet.
        topology_builder topo(e);
        auto host = topo.add_node();
        BOOST_REQUIRE(gc_state.is_view_being_built(view));

        // Excluded nodes don't count.
        auto& client = e.get_raft_group0_client();
        abort_source as;
        auto guard = client.start_operation(as).get();
        topology_mutation_builder builder(guard.write_timestamp());
        builder.add_ignored_nodes({raft::server_id(host.uuid())});
        auto cmd = client.prepare_command(topology_change{{builder.build()}}, guard, "test: exclude node");
        client.add_entry(std::move(cmd), std::move(guard), as).get();
        BOOST_REQUIRE(!gc_state.is_view_being_built(view));
    }, tablet_cql_test_config());
}

SEASTAR_TEST_CASE(test_get_shard) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        auto h1 = host_id(utils::UUID_gen::get_time_UUID());
        auto h2 = host_id(utils::UUID_gen::get_time_UUID());
        auto h3 = host_id(utils::UUID_gen::get_time_UUID());

        inet_address ip1("192.168.0.1");
        inet_address ip2("192.168.0.2");
        inet_address ip3("192.168.0.3");

        auto table1 = table_id(utils::UUID_gen::get_time_UUID());
        const auto shard_count = 2;

        semaphore sem(1);
        shared_token_metadata stm([&sem] () noexcept { return get_units(sem, 1); }, locator::token_metadata::config{
                locator::topology::config{
                        .this_endpoint = ip1,
                        .this_host_id = h1,
                        .local_dc_rack = locator::endpoint_dc_rack::default_location
                }
        });
        auto stop_stm = deferred_stop(stm);

        tablet_id tid(0);
        tablet_id tid1(0);

        stm.mutate_token_metadata([&] (token_metadata& tm) {
            tm.update_topology(h1, locator::endpoint_dc_rack::default_location, node::state::normal, shard_count);
            tm.update_topology(h2, locator::endpoint_dc_rack::default_location, node::state::normal, shard_count);
            tm.update_topology(h3, locator::endpoint_dc_rack::default_location, node::state::normal, shard_count);

            tablet_metadata tmeta;
            tablet_map tmap(2);
            tid = tmap.first_tablet();
            tmap.set_tablet(tid, tablet_info {
                tablet_replica_set {
                    tablet_replica {h1, 0},
                    tablet_replica {h3, 5},
                }
            });
            tid1 = *tmap.next_tablet(tid);
            tmap.set_tablet(tid1, tablet_info {
                tablet_replica_set {
                    tablet_replica {h1, 2},
                    tablet_replica {h3, 1},
                }
            });
            tmap.set_tablet_transition_info(tid, tablet_transition_info {
                tablet_transition_stage::allow_write_both_read_old,
                tablet_transition_kind::migration,
                tablet_replica_set {
                    tablet_replica {h1, 0},
                    tablet_replica {h2, 3},
                },
                tablet_replica {h2, 3}
            });
            tmeta.set_tablet_map(table1, std::move(tmap));
            tm.set_tablets(std::move(tmeta));
            return make_ready_future<>();
        }).get();

        auto&& tmap = stm.get()->tablets().get_tablet_map(table1);

        auto get_shard = [&] (tablet_id tid, host_id host) {
            tablet_sharder sharder(*stm.get(), table1, host);
            return sharder.shard_for_reads(tmap.get_last_token(tid));
        };

        BOOST_REQUIRE_EQUAL(get_shard(tid1, h1), std::make_optional(shard_id(2)));
        BOOST_REQUIRE(!get_shard(tid1, h2));
        BOOST_REQUIRE_EQUAL(get_shard(tid1, h3), std::make_optional(shard_id(1)));

        BOOST_REQUIRE_EQUAL(get_shard(tid, h1), std::make_optional(shard_id(0)));
        BOOST_REQUIRE_EQUAL(get_shard(tid, h2), std::make_optional(shard_id(3)));
        BOOST_REQUIRE_EQUAL(get_shard(tid, h3), std::make_optional(shard_id(5)));
    }, tablet_cql_test_config());
}

SEASTAR_TEST_CASE(test_mutation_builder) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        auto h1 = host_id(utils::UUID_gen::get_time_UUID());
        auto h2 = host_id(utils::UUID_gen::get_time_UUID());
        auto h3 = host_id(utils::UUID_gen::get_time_UUID());

        auto table1 = add_table(e).get();
        auto ts = current_timestamp(e);

        tablet_metadata tm;
        tablet_id tid(0);
        tablet_id tid1(0);

        {
            tablet_map tmap(2);
            tid = tmap.first_tablet();
            tmap.set_tablet(tid, tablet_info {
                tablet_replica_set {
                    tablet_replica {h1, 0},
                    tablet_replica {h3, 5},
                }
            });
            tid1 = *tmap.next_tablet(tid);
            tmap.set_tablet(tid1, tablet_info {
                tablet_replica_set {
                    tablet_replica {h1, 2},
                    tablet_replica {h3, 1},
                }
            });
            tm.set_tablet_map(table1, std::move(tmap));
        }

        save_tablet_metadata(e.local_db(), tm, ts++).get();

        {
            tablet_mutation_builder b(ts++, table1);
            auto last_token = tm.get_tablet_map(table1).get_last_token(tid1);
            b.set_new_replicas(last_token, tablet_replica_set {
                    tablet_replica {h1, 2},
                    tablet_replica {h2, 3},
            });
            b.set_stage(last_token, tablet_transition_stage::write_both_read_new);
            b.set_transition(last_token, tablet_transition_kind::migration);
            e.local_db().apply({freeze(b.build())}, db::no_timeout).get();
        }

        {
            tablet_map expected_tmap(2);
            tid = expected_tmap.first_tablet();
            expected_tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set {
                            tablet_replica {h1, 0},
                            tablet_replica {h3, 5},
                    }
            });
            tid1 = *expected_tmap.next_tablet(tid);
            expected_tmap.set_tablet(tid1, tablet_info {
                    tablet_replica_set {
                            tablet_replica {h1, 2},
                            tablet_replica {h3, 1},
                    }
            });
            expected_tmap.set_tablet_transition_info(tid1, tablet_transition_info {
                    tablet_transition_stage::write_both_read_new,
                    tablet_transition_kind::migration,
                    tablet_replica_set {
                            tablet_replica {h1, 2},
                            tablet_replica {h2, 3},
                    },
                    tablet_replica {h2, 3}
            });

            auto tm_from_disk = read_tablet_metadata(e.local_qp()).get();
            BOOST_REQUIRE_EQUAL(expected_tmap, tm_from_disk.get_tablet_map(table1));
        }

        {
            tablet_mutation_builder b(ts++, table1);
            auto last_token = tm.get_tablet_map(table1).get_last_token(tid1);
            b.set_stage(last_token, tablet_transition_stage::use_new);
            b.set_transition(last_token, tablet_transition_kind::migration);
            e.local_db().apply({freeze(b.build())}, db::no_timeout).get();
        }

        {
            tablet_map expected_tmap(2);
            tid = expected_tmap.first_tablet();
            expected_tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set {
                            tablet_replica {h1, 0},
                            tablet_replica {h3, 5},
                    }
            });
            tid1 = *expected_tmap.next_tablet(tid);
            expected_tmap.set_tablet(tid1, tablet_info {
                    tablet_replica_set {
                            tablet_replica {h1, 2},
                            tablet_replica {h3, 1},
                    }
            });
            expected_tmap.set_tablet_transition_info(tid1, tablet_transition_info {
                    tablet_transition_stage::use_new,
                    tablet_transition_kind::migration,
                    tablet_replica_set {
                            tablet_replica {h1, 2},
                            tablet_replica {h2, 3},
                    },
                    tablet_replica {h2, 3}
            });

            auto tm_from_disk = read_tablet_metadata(e.local_qp()).get();
            BOOST_REQUIRE_EQUAL(expected_tmap, tm_from_disk.get_tablet_map(table1));
        }

        {
            tablet_mutation_builder b(ts++, table1);
            auto last_token = tm.get_tablet_map(table1).get_last_token(tid1);
            b.set_replicas(last_token, tablet_replica_set {
                tablet_replica {h1, 2},
                tablet_replica {h2, 3},
            });
            b.del_transition(last_token, e.local_db().features());
            e.local_db().apply({freeze(b.build())}, db::no_timeout).get();
        }

        {
            tablet_map expected_tmap(2);
            tid = expected_tmap.first_tablet();
            expected_tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set {
                            tablet_replica {h1, 0},
                            tablet_replica {h3, 5},
                    }
            });
            tid1 = *expected_tmap.next_tablet(tid);
            expected_tmap.set_tablet(tid1, tablet_info {
                    tablet_replica_set {
                            tablet_replica {h1, 2},
                            tablet_replica {h2, 3},
                    }
            });

            auto tm_from_disk = read_tablet_metadata(e.local_qp()).get();
            BOOST_REQUIRE_EQUAL(expected_tmap, tm_from_disk.get_tablet_map(table1));
        }

        static const auto resize_decision = locator::resize_decision(locator::resize_decision::split(), 1);

        {
            tablet_mutation_builder b(ts++, table1);
            auto last_token = tm.get_tablet_map(table1).get_last_token(tid1);
            b.set_replicas(last_token, tablet_replica_set {
                    tablet_replica {h1, 2},
                    tablet_replica {h2, 3},
            });
            b.del_transition(last_token, e.local_db().features());
            b.set_resize_decision(resize_decision, e.local_db().features());
            e.local_db().apply({freeze(b.build())}, db::no_timeout).get();
        }

        {
            tablet_map expected_tmap(2);
            tid = expected_tmap.first_tablet();
            expected_tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set {
                            tablet_replica {h1, 0},
                            tablet_replica {h3, 5},
                    }
            });
            tid1 = *expected_tmap.next_tablet(tid);
            expected_tmap.set_tablet(tid1, tablet_info {
                    tablet_replica_set {
                            tablet_replica {h1, 2},
                            tablet_replica {h2, 3},
                    }
            });
            expected_tmap.set_resize_decision(resize_decision);

            auto tm_from_disk = read_tablet_metadata(e.local_qp()).get();
            expected_tmap.set_resize_task_info(tm_from_disk.get_tablet_map(table1).resize_task_info());
            BOOST_REQUIRE_EQUAL(expected_tmap, tm_from_disk.get_tablet_map(table1));
        }
    }, tablet_cql_test_config());
}

SEASTAR_TEST_CASE(test_sharder) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        auto h1 = host_id(utils::UUID_gen::get_time_UUID());
        auto h2 = host_id(utils::UUID_gen::get_time_UUID());
        auto h3 = host_id(utils::UUID_gen::get_time_UUID());

        auto table1 = table_id(utils::UUID_gen::get_time_UUID());

        token_metadata tokm(e.shared_token_metadata().local(), token_metadata::config{ .topo_cfg{ .this_host_id = h1, .local_dc_rack = locator::endpoint_dc_rack::default_location } });
        tokm.update_topology(h1, std::nullopt);

        std::vector<tablet_id> tablet_ids;
        {
            tablet_map tmap(8);
            auto tid = tmap.first_tablet();

            tablet_ids.push_back(tid);
            tmap.set_tablet(tid, tablet_info {
                tablet_replica_set {
                    tablet_replica {h1, 3},
                    tablet_replica {h3, 5},
                }
            });

            tid = *tmap.next_tablet(tid);
            tablet_ids.push_back(tid);
            tmap.set_tablet(tid, tablet_info {
                tablet_replica_set {
                    tablet_replica {h2, 3},
                    tablet_replica {h3, 1},
                }
            });

            tid = *tmap.next_tablet(tid);
            tablet_ids.push_back(tid);
            tmap.set_tablet(tid, tablet_info {
                tablet_replica_set {
                    tablet_replica {h3, 2},
                    tablet_replica {h1, 1},
                }
            });
            tmap.set_tablet_transition_info(tid, tablet_transition_info {
                tablet_transition_stage::use_new,
                tablet_transition_kind::migration,
                tablet_replica_set {
                    tablet_replica {h1, 1},
                    tablet_replica {h2, 3},
                },
                tablet_replica {h2, 3}
            });

            tid = *tmap.next_tablet(tid);
            tablet_ids.push_back(tid);
            tmap.set_tablet(tid, tablet_info {
                tablet_replica_set {
                    tablet_replica {h3, 7},
                    tablet_replica {h2, 3},
                }
            });

            // tablet_ids[4]
            // h1 is leaving, h3 is pending
            tid = *tmap.next_tablet(tid);
            tablet_ids.push_back(tid);
            tmap.set_tablet(tid, tablet_info {
                tablet_replica_set {
                    tablet_replica {h1, 5},
                    tablet_replica {h2, 1},
                }
            });
            tmap.set_tablet_transition_info(tid, tablet_transition_info {
                    tablet_transition_stage::allow_write_both_read_old,
                    tablet_transition_kind::migration,
                    tablet_replica_set {
                            tablet_replica {h3, 7},
                            tablet_replica {h2, 1},
                    },
                    tablet_replica {h3, 7}
            });

            // tablet_ids[5]
            // h1 is leaving, h3 is pending
            tid = *tmap.next_tablet(tid);
            tablet_ids.push_back(tid);
            tmap.set_tablet(tid, tablet_info {
                tablet_replica_set {
                    tablet_replica {h1, 5},
                    tablet_replica {h2, 1},
                }
            });
            tmap.set_tablet_transition_info(tid, tablet_transition_info {
                    tablet_transition_stage::write_both_read_old,
                    tablet_transition_kind::migration,
                    tablet_replica_set {
                            tablet_replica {h3, 7},
                            tablet_replica {h2, 1},
                    },
                    tablet_replica {h3, 7}
            });

            // tablet_ids[6]
            // h1 is leaving, h3 is pending
            tid = *tmap.next_tablet(tid);
            tablet_ids.push_back(tid);
            tmap.set_tablet(tid, tablet_info {
                tablet_replica_set {
                    tablet_replica {h1, 5},
                    tablet_replica {h2, 1},
                }
            });
            tmap.set_tablet_transition_info(tid, tablet_transition_info {
                    tablet_transition_stage::write_both_read_new,
                    tablet_transition_kind::migration,
                    tablet_replica_set {
                            tablet_replica {h3, 7},
                            tablet_replica {h2, 1},
                    },
                    tablet_replica {h3, 7}
            });

            // tablet_ids[7]
            // h1 is leaving, h3 is pending
            tid = *tmap.next_tablet(tid);
            tablet_ids.push_back(tid);
            tmap.set_tablet(tid, tablet_info {
                tablet_replica_set {
                    tablet_replica {h1, 5},
                    tablet_replica {h2, 1},
                }
            });
            tmap.set_tablet_transition_info(tid, tablet_transition_info {
                    tablet_transition_stage::use_new,
                    tablet_transition_kind::migration,
                    tablet_replica_set {
                            tablet_replica {h3, 7},
                            tablet_replica {h2, 1},
                    },
                    tablet_replica {h3, 7}
            });

            tablet_metadata tm;
            tm.set_tablet_map(table1, std::move(tmap));
            tokm.set_tablets(std::move(tm));
        }

        auto& tm = tokm.tablets().get_tablet_map(table1);
        tablet_sharder sharder(tokm, table1); // for h1
        tablet_sharder sharder_h3(tokm, table1, h3);

        BOOST_REQUIRE_EQUAL(sharder.shard_for_reads(tm.get_last_token(tablet_ids[0])), 3);
        BOOST_REQUIRE_EQUAL(sharder.shard_for_reads(tm.get_last_token(tablet_ids[1])), 0); // missing
        BOOST_REQUIRE_EQUAL(sharder.shard_for_reads(tm.get_last_token(tablet_ids[2])), 1);
        BOOST_REQUIRE_EQUAL(sharder.shard_for_reads(tm.get_last_token(tablet_ids[3])), 0); // missing

        BOOST_REQUIRE_EQUAL(sharder.shard_for_writes(tm.get_last_token(tablet_ids[0])), dht::shard_replica_set{3});
        BOOST_REQUIRE_EQUAL(sharder.shard_for_writes(tm.get_last_token(tablet_ids[1])), dht::shard_replica_set{});
        BOOST_REQUIRE_EQUAL(sharder.shard_for_writes(tm.get_last_token(tablet_ids[2])), dht::shard_replica_set{1});
        BOOST_REQUIRE_EQUAL(sharder.shard_for_writes(tm.get_last_token(tablet_ids[3])), dht::shard_replica_set{});

        // Shard for read should be stable across stages of migration. The coordinator may route
        // requests to the leaving replica even if the stage on the replica side is use_new.
        BOOST_REQUIRE_EQUAL(sharder.shard_for_reads(tm.get_last_token(tablet_ids[4])), 5);
        BOOST_REQUIRE_EQUAL(sharder.shard_for_reads(tm.get_last_token(tablet_ids[5])), 5);
        BOOST_REQUIRE_EQUAL(sharder.shard_for_reads(tm.get_last_token(tablet_ids[6])), 5);
        BOOST_REQUIRE_EQUAL(sharder.shard_for_reads(tm.get_last_token(tablet_ids[7])), 5);
        BOOST_REQUIRE_EQUAL(sharder.shard_for_writes(tm.get_last_token(tablet_ids[4])), dht::shard_replica_set{5});
        BOOST_REQUIRE_EQUAL(sharder.shard_for_writes(tm.get_last_token(tablet_ids[5])), dht::shard_replica_set{5});
        BOOST_REQUIRE_EQUAL(sharder.shard_for_writes(tm.get_last_token(tablet_ids[6])), dht::shard_replica_set{5});
        BOOST_REQUIRE_EQUAL(sharder.shard_for_writes(tm.get_last_token(tablet_ids[7])), dht::shard_replica_set{5});

        // On pending host
        BOOST_REQUIRE_EQUAL(sharder_h3.shard_for_reads(tm.get_last_token(tablet_ids[4])), 7);
        BOOST_REQUIRE_EQUAL(sharder_h3.shard_for_reads(tm.get_last_token(tablet_ids[5])), 7);
        BOOST_REQUIRE_EQUAL(sharder_h3.shard_for_reads(tm.get_last_token(tablet_ids[6])), 7);
        BOOST_REQUIRE_EQUAL(sharder_h3.shard_for_reads(tm.get_last_token(tablet_ids[7])), 7);
        BOOST_REQUIRE_EQUAL(sharder_h3.shard_for_writes(tm.get_last_token(tablet_ids[4])), dht::shard_replica_set{7});
        BOOST_REQUIRE_EQUAL(sharder_h3.shard_for_writes(tm.get_last_token(tablet_ids[5])), dht::shard_replica_set{7});
        BOOST_REQUIRE_EQUAL(sharder_h3.shard_for_writes(tm.get_last_token(tablet_ids[6])), dht::shard_replica_set{7});
        BOOST_REQUIRE_EQUAL(sharder_h3.shard_for_writes(tm.get_last_token(tablet_ids[7])), dht::shard_replica_set{7});

        BOOST_REQUIRE_EQUAL(sharder.token_for_next_shard_for_reads(tm.get_last_token(tablet_ids[1]), 0), tm.get_first_token(tablet_ids[3]));
        BOOST_REQUIRE_EQUAL(sharder.token_for_next_shard_for_reads(tm.get_last_token(tablet_ids[1]), 1), tm.get_first_token(tablet_ids[2]));
        BOOST_REQUIRE_EQUAL(sharder.token_for_next_shard_for_reads(tm.get_last_token(tablet_ids[1]), 3), dht::maximum_token());

        BOOST_REQUIRE_EQUAL(sharder.token_for_next_shard_for_reads(tm.get_first_token(tablet_ids[1]), 0), tm.get_first_token(tablet_ids[3]));
        BOOST_REQUIRE_EQUAL(sharder.token_for_next_shard_for_reads(tm.get_first_token(tablet_ids[1]), 1), tm.get_first_token(tablet_ids[2]));
        BOOST_REQUIRE_EQUAL(sharder.token_for_next_shard_for_reads(tm.get_first_token(tablet_ids[1]), 3), dht::maximum_token());

        {
            auto shard_opt = sharder.next_shard_for_reads(tm.get_last_token(tablet_ids[0]));
            BOOST_REQUIRE(shard_opt);
            BOOST_REQUIRE_EQUAL(shard_opt->shard, 0);
            BOOST_REQUIRE_EQUAL(shard_opt->token, tm.get_first_token(tablet_ids[1]));
        }

        {
            auto shard_opt = sharder.next_shard_for_reads(tm.get_last_token(tablet_ids[1]));
            BOOST_REQUIRE(shard_opt);
            BOOST_REQUIRE_EQUAL(shard_opt->shard, 1);
            BOOST_REQUIRE_EQUAL(shard_opt->token, tm.get_first_token(tablet_ids[2]));
        }

        {
            auto shard_opt = sharder.next_shard_for_reads(tm.get_last_token(tablet_ids[2]));
            BOOST_REQUIRE(shard_opt);
            BOOST_REQUIRE_EQUAL(shard_opt->shard, 0);
            BOOST_REQUIRE_EQUAL(shard_opt->token, tm.get_first_token(tablet_ids[3]));
        }

        {
            auto shard_opt = sharder.next_shard_for_reads(tm.get_last_token(tablet_ids[tablet_ids.size() - 1]));
            BOOST_REQUIRE(!shard_opt);
        }
    }, tablet_cql_test_config());
}

SEASTAR_TEST_CASE(test_intranode_sharding) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        auto h1 = host_id(utils::UUID_gen::get_time_UUID());
        auto h2 = host_id(utils::UUID_gen::get_time_UUID());

        auto table1 = table_id(utils::UUID_gen::get_time_UUID());

        locator::token_metadata::config tm_cfg;
        tm_cfg.topo_cfg.this_host_id = h1;
        tm_cfg.topo_cfg.local_dc_rack = endpoint_dc_rack::default_location;
        semaphore sem(1);
        shared_token_metadata stm([&] () noexcept { return get_units(sem, 1); }, tm_cfg);
        auto stop_stm = deferred_stop(stm);
        auto tmptr = stm.make_token_metadata_ptr();
        auto& tokm = *tmptr;
        tokm.update_topology(h1, std::nullopt);

        auto leaving_replica = tablet_replica{h1, 5};
        auto pending_replica = tablet_replica{h1, 7};
        auto const_replica = tablet_replica{h2, 1};

        // Prepare a tablet map with different tablets being in intra-node migration at different stages.
        std::vector<tablet_id> tablet_ids;
        {
            tablet_map tmap(4);
            auto tid = tmap.first_tablet();

            auto set_tablet = [&] (tablet_id tid, tablet_transition_stage stage) {
                tablet_ids.push_back(tid);
                tmap.set_tablet(tid, tablet_info{
                    tablet_replica_set{leaving_replica, const_replica}
                });
                tmap.set_tablet_transition_info(tid, tablet_transition_info {
                    stage,
                    tablet_transition_kind::intranode_migration,
                    tablet_replica_set{pending_replica, const_replica},
                    pending_replica
                });
            };

            // tablet_ids[0]
            set_tablet(tid, tablet_transition_stage::allow_write_both_read_old);

            // tablet_ids[1]
            tid = *tmap.next_tablet(tid);
            set_tablet(tid, tablet_transition_stage::write_both_read_old);

            // tablet_ids[2]
            tid = *tmap.next_tablet(tid);
            set_tablet(tid, tablet_transition_stage::write_both_read_new);

            // tablet_ids[3]
            tid = *tmap.next_tablet(tid);
            set_tablet(tid, tablet_transition_stage::use_new);

            tablet_metadata tm;
            tm.set_tablet_map(table1, std::move(tmap));
            tokm.set_tablets(std::move(tm));
        }

        auto& tm = tokm.tablets().get_tablet_map(table1);
        tablet_sharder sharder(tokm, table1); // for h1

        BOOST_REQUIRE_EQUAL(sharder.shard_for_reads(tm.get_last_token(tablet_ids[0])), 5);
        BOOST_REQUIRE_EQUAL(sharder.shard_for_reads(tm.get_last_token(tablet_ids[1])), 5);
        BOOST_REQUIRE_EQUAL(sharder.shard_for_reads(tm.get_last_token(tablet_ids[2])), 7);
        BOOST_REQUIRE_EQUAL(sharder.shard_for_reads(tm.get_last_token(tablet_ids[3])), 7);

        BOOST_REQUIRE_EQUAL(sharder.shard_for_writes(tm.get_last_token(tablet_ids[0])), dht::shard_replica_set{5});
        BOOST_REQUIRE_EQUAL(sharder.shard_for_writes(tm.get_last_token(tablet_ids[1])), dht::shard_replica_set({7, 5}));
        BOOST_REQUIRE_EQUAL(sharder.shard_for_writes(tm.get_last_token(tablet_ids[2])), dht::shard_replica_set({7, 5}));
        BOOST_REQUIRE_EQUAL(sharder.shard_for_writes(tm.get_last_token(tablet_ids[3])), dht::shard_replica_set{7});

        // On const replica
        tablet_sharder sharder_h2(tokm, table1, const_replica.host);
        for (auto id : tablet_ids) {
            BOOST_REQUIRE_EQUAL(sharder_h2.shard_for_reads(tm.get_last_token(id)), const_replica.shard);
            BOOST_REQUIRE_EQUAL(sharder_h2.shard_for_writes(tm.get_last_token(id)), dht::shard_replica_set{const_replica.shard});
        }
    }, tablet_cql_test_config());
}

SEASTAR_TEST_CASE(test_large_tablet_metadata) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        tablet_metadata tm;

        auto h1 = host_id(utils::UUID_gen::get_time_UUID());
        auto h2 = host_id(utils::UUID_gen::get_time_UUID());
        auto h3 = host_id(utils::UUID_gen::get_time_UUID());

        const int nr_tables = 1'00;
        const int tablets_per_table = 1024;

        for (int i = 0; i < nr_tables; ++i) {
            tablet_map tmap(tablets_per_table);

            for (tablet_id j : tmap.tablet_ids()) {
                tmap.set_tablet(j, tablet_info {
                    tablet_replica_set {{h1, 0}, {h2, 1}, {h3, 2},}
                });
            }

            auto id = add_table(e).get();
            tm.set_tablet_map(id, std::move(tmap));
        }

        auto ts = current_timestamp(e);
        verify_tablet_metadata_persistence(e, tm, ts);
    }, tablet_cql_test_config());
}

SEASTAR_THREAD_TEST_CASE(test_token_ownership_splitting) {
    const auto real_min_token = dht::token::first();
    const auto real_max_token = dht::token::last();

    for (auto&& tmap : {
        tablet_map(1),
        tablet_map(2),
        tablet_map(4),
        tablet_map(16),
        tablet_map(1024),
    }) {
        testlog.debug("tmap: {}", tmap);

        BOOST_REQUIRE_EQUAL(real_min_token, tmap.get_first_token(tmap.first_tablet()));
        BOOST_REQUIRE_EQUAL(real_max_token, tmap.get_last_token(tmap.last_tablet()));

        std::optional<tablet_id> prev_tb;
        for (tablet_id tb : tmap.tablet_ids()) {
            testlog.debug("first: {}, last: {}", tmap.get_first_token(tb), tmap.get_last_token(tb));
            BOOST_REQUIRE_EQUAL(tb, tmap.get_tablet_id(tmap.get_first_token(tb)));
            BOOST_REQUIRE_EQUAL(tb, tmap.get_tablet_id(tmap.get_last_token(tb)));
            if (prev_tb) {
                BOOST_REQUIRE_EQUAL(dht::next_token(tmap.get_last_token(*prev_tb)), tmap.get_first_token(tb));
            }
            prev_tb = tb;
        }
    }
}

static
future<> apply_resize_plan(token_metadata& tm, const migration_plan& plan) {
    for (auto [table_id, resize_decision] : plan.resize_plan().resize) {
        co_await tm.tablets().mutate_tablet_map_async(table_id, [&] (tablet_map& tmap) {
            resize_decision.sequence_number = tmap.resize_decision().sequence_number + 1;
            tmap.set_resize_decision(resize_decision);
            return make_ready_future();
        });
    }
}

static
future<group0_guard> save_token_metadata(cql_test_env& e, group0_guard guard,
        locator::tablet_metadata_change_hint hint = {}) {
    auto tm = e.local_token_metadata_ptr();

    e.get_topology_state_machine().local()._topology.version = tm->get_version();

    co_await save_tablet_metadata(e.local_db(), tm->tablets(), guard.write_timestamp());

    utils::chunked_vector<frozen_mutation> muts;
    muts.push_back(freeze(topology_mutation_builder(guard.write_timestamp())
                                  .set_version(tm->get_version())
                                  .build().to_mutation(db::system_keyspace::topology())));
    co_await e.local_db().apply(muts, db::no_timeout);
    co_await e.get_storage_service().local().update_tablet_metadata(hint);

    // Need a new guard to make sure later changes use later timestamp.
    // Also, so that the table layer processes the changes we persisted, which is important for splits.
    // Before we can finalize a split, the storage group needs to process the split by creating split-ready compaction groups.
    release_guard(std::move(guard));
    abort_source as;
    co_return co_await e.get_raft_group0_client().start_operation(as);
}

static
future<> handle_resize_finalize(cql_test_env& e, group0_guard& guard, const migration_plan& plan,
        shared_load_stats* load_stats, bool use_resize_hint = false) {
    auto& talloc = e.get_tablet_allocator().local();
    auto& stm = e.shared_token_metadata().local();
    auto old_tm = stm.get();
    bool changed = false;

    for (auto table_id : plan.resize_plan().finalize_resize) {
        auto tm = stm.get();
        const auto& old_tmap = tm->tablets().get_tablet_map(table_id);

        auto new_tmap = co_await talloc.resize_tablets(tm, table_id);
        auto new_resize_decision = locator::resize_decision{};
        new_resize_decision.sequence_number = old_tmap.resize_decision().next_sequence_number();
        new_tmap.set_resize_decision(std::move(new_resize_decision));

        co_await stm.mutate_token_metadata([table_id, &new_tmap, &changed] (token_metadata& tm) {
            changed = true;
            tm.tablets().set_tablet_map(table_id, std::move(new_tmap));
            tm.set_version(tm.get_version() + 1);
            return make_ready_future<>();
        });
    }

    if (changed) {
        // Need to reload on each resize because table object expects tablet count to change by a factor of 2.
        locator::tablet_metadata_change_hint hint;
        if (use_resize_hint) {
            // Avoid a full re-read of all tablet metadata by hinting only the resized tables.
            for (auto id : plan.resize_plan().finalize_resize) {
                hint.tables[id] = {id, {}, true};
            }
        }
        guard = co_await save_token_metadata(e, std::move(guard), std::move(hint));

        if (load_stats) {
            auto new_tm = stm.get();
            auto reconciled_stats = load_stats->stats.reconcile_tablets_resize(plan.resize_plan().finalize_resize, *old_tm, *new_tm);
            if (reconciled_stats) {
                load_stats->stats = *reconciled_stats;
            }
        }

        testlog.debug("Calling local_topology_barrier()");
        old_tm = nullptr;
        co_await e.get_storage_service().local().local_topology_barrier();
        testlog.debug("Finished local_topology_barrier()");
    }
}

static future<> apply_repair_transitions(token_metadata& tm, const migration_plan& plan) {
    for (const auto& [repair, _] : plan.repair_plan().repairs()) {
        co_await tm.tablets().mutate_tablet_map_async(repair.table, [&] (tablet_map& tmap) {
            auto tablet_info = tmap.get_tablet_info(repair.tablet);
            tmap.set_tablet_transition_info(repair.tablet, tablet_transition_info{
                tablet_transition_stage::repair,
                tablet_transition_kind::repair,
                tablet_info.replicas,
                std::nullopt,
            });
            return make_ready_future();
        });
    }
}

// Reflects the plan in a given token metadata as if the migrations were fully executed.
static
future<> apply_plan(token_metadata& tm, const migration_plan& plan, service::topology& topology, shared_load_stats* load_stats) {
    for (auto&& mig : plan.migrations()) {
        co_await tm.tablets().mutate_tablet_map_async(mig.tablet.table, [&] (tablet_map& tmap) {
            if (load_stats && mig.src && mig.dst) {
                global_tablet_id gid {mig.tablet.table, mig.tablet.tablet};
                dht::token_range trange {tmap.get_token_range(mig.tablet.tablet)};
                auto new_stats = load_stats->stats.migrate_tablet_size(mig.src->host, mig.dst->host, gid, trange, tm.tablets().get_table_group(gid.table));
                if (new_stats) {
                    load_stats->stats = std::move(*new_stats);
                }
            }
            auto tinfo = tmap.get_tablet_info(mig.tablet.tablet);
            testlog.trace("Replacing tablet {} replica from {} to {}", mig.tablet.tablet, mig.src, mig.dst);
            tinfo.replicas = replace_replica(tinfo.replicas, mig.src, mig.dst);
            tmap.set_tablet(mig.tablet.tablet, tinfo);
            return make_ready_future();
        });
    }
    co_await apply_resize_plan(tm, plan);
    if (auto request_id = plan.rack_list_colocation_plan().request_to_resume(); request_id) {
        topology.paused_rf_change_requests.erase(request_id);
    }
    if (const auto& failure = plan.rack_list_colocation_plan().request_to_fail(); failure) {
        topology.paused_rf_change_requests.erase(failure->request_id);
    }
    co_await apply_repair_transitions(tm, plan);
}

// Reflects the plan in a given token metadata as if the migrations were started but not yet executed.
static
future<> apply_plan_as_in_progress(token_metadata& tm, const migration_plan& plan) {
    for (auto&& mig : plan.migrations()) {
        co_await tm.tablets().mutate_tablet_map_async(mig.tablet.table, [&] (tablet_map& tmap) {
            auto tinfo = tmap.get_tablet_info(mig.tablet.tablet);
            tmap.set_tablet_transition_info(mig.tablet.tablet, migration_to_transition_info(tinfo, mig));
            return make_ready_future();
        });
    }
    co_await apply_resize_plan(tm, plan);
}

static
size_t get_tablet_count(const tablet_metadata& tm) {
    size_t count = 0;
    for (const auto& [table, tmap] : tm.all_tables_ungrouped()) {
        count += std::accumulate(tmap->tablets().begin(), tmap->tablets().end(), size_t(0),
             [] (size_t accumulator, const locator::tablet_info& info) {
                 return accumulator + info.replicas.size();
             });
    }
    return count;
}

static
void check_tablet_invariants(const tablet_metadata& tmeta);

static
void do_rebalance_tablets(cql_test_env& e,
                          group0_guard& guard,
                          shared_load_stats* load_stats = nullptr,
                          std::unordered_set<host_id> skiplist = {},
                          std::function<bool(const migration_plan&)> stop = nullptr,
                          bool auto_split = false,
                          bool use_resize_hint = false)
{
    auto& talloc = e.get_tablet_allocator().local();
    auto& stm = e.shared_token_metadata().local();
    auto& sys_ks = e.get_system_keyspace().local();
    auto& topology = e.get_topology_state_machine().local()._topology;

    // Sanity limit to avoid infinite loops.
    // The x10 factor is arbitrary, it's there to account for more complex schedules than direct migration.
    auto max_iterations = 1 + get_tablet_count(stm.get()->tablets()) * 10;

    for (size_t i = 0; i < max_iterations; ++i) {
        auto plan = talloc.balance_tablets(stm.get(), &topology, &sys_ks, load_stats ? load_stats->get() : nullptr, skiplist).get();
        if (plan.empty()) {
            return;
        }
        if (stop && stop(plan)) {
            return;
        }
        stm.mutate_token_metadata([&] (token_metadata& tm) {
            return apply_plan(tm, plan, e.get_topology_state_machine().local()._topology, load_stats);
        }).get();

        if (auto_split && load_stats) {
            bool reload = false;
            locator::tablet_metadata_change_hint hint;
            auto& tm = *stm.get();
            for (const auto& [table, tmap]: tm.tablets().all_tables_ungrouped()) {
                if (std::holds_alternative<resize_decision::split>(tmap->resize_decision().way)) {
                    if (load_stats->stats.tables[table].split_ready_seq_number != tmap->resize_decision().sequence_number) {
                        testlog.debug("set_split_ready_seq_number({}, {})", table, tmap->resize_decision().sequence_number);
                        load_stats->set_split_ready_seq_number(table, tmap->resize_decision().sequence_number);
                        reload = true;
                        if (use_resize_hint) {
                            hint.tables[table] = {table, {}, true};
                        }
                    }
                }
            }

            // Need to order split-ack before split finalization, storage_group assumes that.
            // When use_resize_hint=false, hint is empty → full re-read (default).
            // When use_resize_hint=true, hint covers only changed tables → fast incremental update.
            if (reload) {
                guard = save_token_metadata(e, std::move(guard), std::move(hint)).get();
            }
        }

        handle_resize_finalize(e, guard, plan, load_stats, use_resize_hint).get();
    }
    throw std::runtime_error("rebalance_tablets(): convergence not reached within limit");
}

static
void apply_resize_decisions(cql_test_env& e, shared_load_stats& stats) {
    testlog.debug("apply_resize_decisions(): start");

    abort_source as;
    auto guard = e.get_raft_group0_client().start_operation(as).get();

    auto& talloc = e.get_tablet_allocator().local();
    auto& stm = e.shared_token_metadata().local();
    auto plan = talloc.balance_tablets(stm.get(),
                                       &e.get_topology_state_machine().local()._topology,
                                       &e.get_system_keyspace().local(),
                                       stats.get()).get();

    stm.mutate_token_metadata([&] (token_metadata& tm) {
        return apply_resize_plan(tm, plan);
    }).get();

    // We should not introduce inconsistency between on-disk state and in-memory state
    // as that may violate invariants and cause failures in later operations
    // causing test flakiness.
    save_tablet_metadata(e.local_db(), stm.get()->tablets(), guard.write_timestamp()).get();
    e.get_storage_service().local().update_tablet_metadata({}).get();

    testlog.debug("apply_resize_decisions(): done");
}

// Invokes the tablet scheduler and executes its plan, continuously until it emits an empty plan.
// Simulates topology coordinator but doesn't perform actual migration,
// only reflects it in the metadata.
// Run in a seastar thread.
void rebalance_tablets(cql_test_env& e,
                       shared_load_stats* load_stats = nullptr,
                       std::unordered_set<host_id> skiplist = {},
                       std::function<bool(const migration_plan&)> stop = nullptr,
                       bool auto_split = true,
                       bool use_resize_hint = false) {
    abort_source as;
    testlog.debug("rebalance_tablets(): start");

    auto guard = e.get_raft_group0_client().start_operation(as).get();
    testlog.debug("rebalance_tablets(): took group0 guard");

    shared_load_stats local_stats;
    if (!load_stats) {
        // Provide default capacity for each node.
        e.local_token_metadata_ptr()->get_topology().for_each_node([&] (const auto& node) {
            local_stats.set_capacity(node.host_id(), default_target_tablet_size * node.get_shard_count());
        });
        load_stats = &local_stats;
    }

    do_rebalance_tablets(e, guard, load_stats, std::move(skiplist), std::move(stop), auto_split, use_resize_hint);
    testlog.debug("rebalance_tablets(): rebalanced");

    // We should not introduce inconsistency between on-disk state and in-memory state
    // as that may violate invariants and cause failures in later operations
    // causing test flakiness.
    save_tablet_metadata(e.local_db(), e.local_token_metadata_ptr()->tablets(), guard.write_timestamp()).get();
    e.get_storage_service().local().update_tablet_metadata({}).get();

    testlog.debug("rebalance_tablets(): done");
}

static
void rebalance_tablets_as_in_progress(cql_test_env& env, shared_load_stats& stats,
                                      std::function<bool(const migration_plan&)> stop = nullptr) {
    auto& stm = env.shared_token_metadata().local();
    auto& talloc = env.get_tablet_allocator().local();
    auto& topology = env.get_topology_state_machine().local()._topology;
    auto& sys_ks = env.get_system_keyspace().local();
    while (true) {
        auto plan = talloc.balance_tablets(stm.get(), &topology, &sys_ks, stats.get()).get();
        if (plan.empty() || (stop && stop(plan))) {
            break;
        }
        stm.mutate_token_metadata([&] (token_metadata& tm) {
            return apply_plan_as_in_progress(tm, plan);
        }).get();
    }
}

// Completes any in progress tablet migrations.
static
void execute_transitions(shared_token_metadata& stm) {
    stm.mutate_token_metadata([&] (token_metadata& tm) -> future<> {
        for (auto&& [table, tables] : tm.tablets().all_table_groups()) {
            co_await tm.tablets().mutate_tablet_map_async(table, [&] (tablet_map& tmap) {
                for (auto&& [tablet, trinfo]: tmap.transitions()) {
                    auto ti = tmap.get_tablet_info(tablet);
                    ti.replicas = trinfo.next;
                    tmap.set_tablet(tablet, ti);
                }
                tmap.clear_transitions();
                return make_ready_future();
            });
        }
    }).get();
}

SEASTAR_THREAD_TEST_CASE(test_load_balancing_with_empty_node) {
  do_with_cql_env_thread([] (auto& e) {
    // Tests the scenario of bootstrapping a single node
    // Verifies that load balancer sees it and moves tablets to that node.
    topology_builder topo(e);

    unsigned shard_count = 2;
    auto host1 = topo.add_node(node_state::normal, shard_count);
    auto host2 = topo.add_node(node_state::normal, shard_count);
    auto host3 = topo.add_node(node_state::normal, shard_count);

    auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 4);
    auto table1 = add_table(e, ks_name).get();

    mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
        tablet_map tmap(4);
        auto tid = tmap.first_tablet();
        tmap.set_tablet(tid, tablet_info {
                tablet_replica_set {
                        tablet_replica {host1, 0},
                        tablet_replica {host2, 1},
                }
        });
        tid = *tmap.next_tablet(tid);
        tmap.set_tablet(tid, tablet_info {
                tablet_replica_set {
                        tablet_replica {host1, 0},
                        tablet_replica {host2, 1},
                }
        });
        tid = *tmap.next_tablet(tid);
        tmap.set_tablet(tid, tablet_info {
                tablet_replica_set {
                        tablet_replica {host1, 0},
                        tablet_replica {host2, 0},
                }
        });
        tid = *tmap.next_tablet(tid);
        tmap.set_tablet(tid, tablet_info {
                tablet_replica_set {
                        tablet_replica {host1, 1},
                        tablet_replica {host2, 0},
                }
        });
        tmeta.set_tablet_map(table1, std::move(tmap));
        co_return;
    });

    auto& stm = e.shared_token_metadata().local();

    // Sanity check
    {
        load_sketch load(stm.get());
        load.populate().get();
        BOOST_REQUIRE_EQUAL(load.get_load(host1), 4);
        BOOST_REQUIRE_EQUAL(load.get_avg_tablet_count(host1), 2);
        BOOST_REQUIRE_EQUAL(load.get_load(host2), 4);
        BOOST_REQUIRE_EQUAL(load.get_avg_tablet_count(host2), 2);
        BOOST_REQUIRE_EQUAL(load.get_load(host3), 0);
        BOOST_REQUIRE_EQUAL(load.get_avg_tablet_count(host3), 0);
    }

    shared_load_stats& load_stats = topo.get_shared_load_stats();
    load_stats.set_default_tablet_sizes(stm.get());

    rebalance_tablets(e, &load_stats);

    {
        load_sketch load(stm.get());
        load.populate().get();

        for (auto h : {host1, host2, host3}) {
            testlog.debug("Checking host {}", h);
            BOOST_REQUIRE_LE(load.get_load(h), 3);
            BOOST_REQUIRE_GT(load.get_load(h), 1);
            BOOST_REQUIRE_LE(load.get_avg_tablet_count(h), 2);
            BOOST_REQUIRE_GT(load.get_avg_tablet_count(h), 0);
        }
    }
  }).get();
}

SEASTAR_THREAD_TEST_CASE(test_no_conflicting_migrations_in_the_plan) {
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);

        unsigned shard_count = 1;
        auto dc1 = topo.dc();
        [[maybe_unused]] auto host1 = topo.add_node(node_state::normal, shard_count);
        [[maybe_unused]] auto host2 = topo.add_node(node_state::normal, shard_count);
        topo.start_new_rack();
        [[maybe_unused]] auto host3 = topo.add_node(node_state::normal, shard_count);
        [[maybe_unused]] auto host4 = topo.add_node(node_state::normal, shard_count);
        auto dc2 = topo.start_new_dc().dc;
        [[maybe_unused]] auto host5 = topo.add_node(node_state::normal, shard_count);
        [[maybe_unused]] auto host6 = topo.add_node(node_state::normal, shard_count);

        auto ks_name = add_keyspace(e, {{dc1, 2}, {dc2, 1}}, 2);
        auto table1 = add_table(e, ks_name).get();

        // Create imbalance in dc1::rack1, dc1::rack2, and dc2::rack1
        mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(2);
            auto tid = tmap.first_tablet();
            tmap.set_tablet(tid, tablet_info {
                tablet_replica_set {
                    tablet_replica{host1, 0},
                    tablet_replica{host3, 0},
                    tablet_replica{host5, 0},
                }
            });
            tid = *tmap.next_tablet(tid);
            tmap.set_tablet(tid, tablet_info {
                tablet_replica_set {
                    tablet_replica{host1, 0},
                    tablet_replica{host3, 0},
                    tablet_replica{host5, 0},
                }
            });
            tmeta.set_tablet_map(table1, std::move(tmap));
            co_return;
        });

        auto& stm = e.shared_token_metadata().local();
        auto& talloc = e.get_tablet_allocator().local();
        topo.get_shared_load_stats().set_default_tablet_sizes(stm.get());
        talloc.set_load_stats(topo.get_load_stats());
        migration_plan plan = talloc.balance_tablets(stm.get(), nullptr, nullptr).get();

        BOOST_REQUIRE(!plan.empty());
        std::set<global_tablet_id> tablets;
        for (auto&& mig : plan.migrations()) {
            BOOST_REQUIRE(!tablets.contains(mig.tablet));
            tablets.insert(mig.tablet);
        }
    }).get();
}

SEASTAR_THREAD_TEST_CASE(test_no_conflicting_internode_and_intra_merge_colocation) {
    // 1. The cluster has two racks, RackA and RackB, and the plan is per-rack.
    // 2. Two sibling tablets, T1 and T2, are marked for merge.
    // 3. In RackA, the replicas of T1 and T2 are co-located on an overloaded node,
    //    making them a candidate for inter-node migration to achieve load balancing.
    // 4. In RackB, the replicas of T1 and T2 are on the same node but on different
    //    shards, making them a candidate for intra-node migration to fix merge co-location.
    //
    // Verify that the load balancer's plan does not include conflicting migrations.
    // If the tablets T1 and T2 were chosen to be migrated between node in RackA, the merge
    // co-location plan should not generate migrations in RackB for the same tablets.

    cql_test_config cfg{};
    cfg.db_config->rf_rack_valid_keyspaces.set(true);

    do_with_cql_env_thread([] (auto& e) {
        scoped_logger_level lb_log("load_balancer", seastar::log_level::trace);
        topology_builder topo(e);

        // RackA: NodeA (overloaded), NodeB (underloaded)
        // RackB: NodeC (balanced, with intra-node misalignment for co-location)
        auto rackA = topo.rack();
        auto hostA = topo.add_node(node_state::normal, 2, rackA);
        topo.add_node(node_state::normal, 2, rackA);

        auto rackB = topo.start_new_rack();
        auto hostC = topo.add_node(node_state::normal, 2, rackB);

        // Create a table with 2 tablets that will be marked for merge.
        auto ks_name = add_keyspace_racks(e, {{topo.dc(), {rackA.rack, rackB.rack}}}, 2);
        auto table1 = add_table(e, ks_name).get();
        // Add more tables to create a clear load imbalance that can be resolved.
        auto table_for_load_1 = add_table(e, ks_name).get();
        auto table_for_load_2 = add_table(e, ks_name).get();

        mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap_merge(2);
            auto t1 = tmap_merge.first_tablet();
            auto t2 = *tmap_merge.next_tablet(t1);

            tmap_merge.set_tablet(t1, tablet_info {
                tablet_replica_set {
                    tablet_replica{hostA, 0}, // RackA
                    tablet_replica{hostC, 0}, // RackB
                }
            });
            tmap_merge.set_tablet(t2, tablet_info {
                tablet_replica_set {
                    tablet_replica{hostA, 0}, // RackA
                    tablet_replica{hostC, 1}, // RackB
                }
            });
            tmeta.set_tablet_map(table1, std::move(tmap_merge));

            // Add more tablets to hostA to make it clearly overloaded.
            // Total load on hostA will be 4, hostB is 0. Avg is 2.
            // Moving the {t1,t2} set (load 2) from A->B makes loads {2, 2}, which is balanced.
            tablet_map tmap_load(1);
            tmap_load.set_tablet(tmap_load.first_tablet(), tablet_info{tablet_replica_set{tablet_replica{hostA, 0}}});

            tablet_map tmap_load_clone = co_await tmap_load.clone_gently();
            tmeta.set_tablet_map(table_for_load_1, std::move(tmap_load));
            tmeta.set_tablet_map(table_for_load_2, std::move(tmap_load_clone));
            co_return;
        });

        // Mark the tablets for merge to create a co-location plan.
        mutate_tablets(e, [&] (tablet_metadata& tmeta) {
            return tmeta.mutate_tablet_map_async(table1, [] (tablet_map& tmap) {
                locator::resize_decision decision;
                decision.way = locator::resize_decision::merge{};
                decision.sequence_number = tmap.resize_decision().sequence_number + 1;
                tmap.set_resize_decision(std::move(decision));
                return make_ready_future<>();
            });
        });

        auto& stm = e.shared_token_metadata().local();
        topo.get_shared_load_stats().set_default_tablet_sizes(stm.get());
        auto& talloc = e.get_tablet_allocator().local();
        talloc.set_load_stats(topo.get_load_stats());
        migration_plan plan = talloc.balance_tablets(stm.get(), nullptr, nullptr).get();

        // The plan should contain non-conflicting migrations.
        BOOST_REQUIRE(!plan.empty());
        std::set<global_tablet_id> tablets;
        for (auto&& mig : plan.migrations()) {
            BOOST_REQUIRE(!tablets.contains(mig.tablet));
            tablets.insert(mig.tablet);
        }

    }, cfg).get();
}

void set_tablet_opts(cql_test_env& e, table_id table, const std::map<sstring, sstring>& opts) {
    auto s = e.local_db().find_column_family(table).schema();
    auto opts_string = fmt::to_string(fmt::join(opts | std::views::transform([] (auto&& e) {
        return fmt::format("'{}': '{}'", e.first, e.second);
    }), ", "));
    e.execute_cql(fmt::format("alter table \"{}\".\"{}\" with tablets = {{{}}}",
                         s->ks_name(), s->cf_name(), opts_string)).get();
}

SEASTAR_THREAD_TEST_CASE(test_merge_chooses_best_replica_with_odd_count) {
    auto cfg = cql_test_config{};
    cfg.db_config->tablets_per_shard_goal.set(10000); // Inhibit scaling-down of the count.
    do_with_cql_env_thread([](auto& e) {
        auto& stm = e.shared_token_metadata().local();

        auto loc = stm.get()->get_topology().get_location();
        topology_builder topo(e);
        topo.add_node(node_state::normal, 1, loc);

        // Choose the count so that it is even, but halving it repeatedly will produce odd numbers.
        // In this case: 258 = binary 100000010
        // Each merge does div_ceil() on the count, so the sequence will be:
        // 258 -> 129 -> 65 -> 33 -> 17 -> 9 -> 5 -> 3 -> 2 -> 1
        // This is the hard case for whole-table merge, which has to pick the right tablet to isolate
        // to prevent large deviation of tablet sizes. If merge always chooses the last tablet to be isolated,
        // it will be tiny after all merges are done.
        size_t initial_count = 258;
        auto ks_name = add_keyspace(e, {{loc.dc, 1}}, 1);
        auto opts = std::map<sstring, sstring>({
            {"min_tablet_count", std::to_string(initial_count)},
            {"pow2_count", "false"}
        });
        auto table1 = add_table(e, ks_name, opts).get();

        // Set sizes, small enough to allow for arbitrary merging.
        topo.get_shared_load_stats().set_tablet_sizes(stm.get(), table1, 1);

        {
            auto& tmap = stm.get()->tablets().get_tablet_map(table1);
            BOOST_REQUIRE(tmap.tablet_count() == initial_count);
        }

        // Pick a count which will make the table go through several merges,
        // but is large enough so that we can assess imbalance.
        size_t final_count = 5;
        opts["min_tablet_count"] = std::to_string(final_count);
        set_tablet_opts(e, table1, opts);
        rebalance_tablets(e, &topo.get_shared_load_stats());

        auto& tmap = stm.get()->tablets().get_tablet_map(table1);
        BOOST_REQUIRE(tmap.tablet_count() == final_count);

        min_max_tracker<uint64_t> size_minmax;
        tmap.for_each_tablet([&] (tablet_id tid, const locator::tablet_info& tinfo) {
            auto tablet_size = topo.get_shared_load_stats().get()->get_avg_tablet_size(tmap, global_tablet_id{table1, tid});
            BOOST_REQUIRE(tablet_size.has_value());
            testlog.info("Tablet {} size: {}", tid, *tablet_size);
            size_minmax.update(*tablet_size);
            return make_ready_future<>();
        }).get();

        // The largest tablet should be no smaller than the average tablet size (sanity check).
        BOOST_REQUIRE_GE(size_minmax.max(), initial_count / final_count);

        // The smallest tablet should be no smaller than half of the largest tablet.
        BOOST_REQUIRE_GE(size_minmax.min(), size_minmax.max() / 2);
    }, std::move(cfg)).get();
}

SEASTAR_THREAD_TEST_CASE(test_merge_stale_isolated_tablet_reproducer_odd_even_even) {
    auto cfg = cql_test_config{};
    cfg.db_config->tablets_per_shard_goal.set(10000); // Inhibit scaling-down of the count.
    do_with_cql_env_thread([](auto& e) {
        auto& stm = e.shared_token_metadata().local();

        topology_builder topo(e);
        topo.add_node(node_state::normal, 2);
        topo.add_node(node_state::normal, 2);
        topo.add_node(node_state::normal, 2);

        const size_t initial_count = 7; // odd -> even -> even merge sequence starts here
        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 1);
        auto opts = std::map<sstring, sstring>({
            {"min_tablet_count", std::to_string(initial_count)},
            {"pow2_count", "false"}
        });
        auto table1 = add_table(e, ks_name, opts).get();

        auto& load_stats = topo.get_shared_load_stats();
        load_stats.set_tablet_sizes(stm.get(), table1, 1);

        // Make tablet 0 the largest so odd-count merge should isolate tablet 0.
        auto& tmap = stm.get()->tablets().get_tablet_map(table1);
        auto tid0 = tmap.first_tablet();
        locator::range_based_tablet_id rb_tid0{table1, tmap.get_token_range(tid0)};
        for (auto& r : tmap.get_tablet_info(tid0).replicas) {
            load_stats.set_tablet_size(r.host, rb_tid0, 100);
        }

        // First stage: force exactly one odd->even merge: 7 -> 4.
        opts["min_tablet_count"] = "4";
        set_tablet_opts(e, table1, opts);

        // Apply exactly one balancing iteration so the merge decision is emitted but not finalized.
        bool first_iteration_done = false;
        rebalance_tablets(e, &load_stats, {}, [&] (const migration_plan&) {
            if (first_iteration_done) {
                return true;
            }
            first_iteration_done = true;
            return false;
        });

        {
            auto& decision = stm.get()->tablets().get_tablet_map(table1).resize_decision();
            BOOST_REQUIRE(decision.is_merge());
            BOOST_REQUIRE(std::get<locator::resize_decision::merge>(decision.way).isolated_tablet == tablet_id(0));
        }

        // Finalize first merge fully, reaching even count 4.
        rebalance_tablets(e, &load_stats);
        BOOST_REQUIRE(stm.get()->tablets().get_tablet_map(table1).tablet_count() == 4);

        // Second stage: another merge request on an even count, 4 -> 2.
        opts["min_tablet_count"] = "2";
        set_tablet_opts(e, table1, opts);

        bool second_iteration_done = false;
        rebalance_tablets(e, &load_stats, {}, [&] (const migration_plan&) {
            if (second_iteration_done) {
                return true;
            }
            second_iteration_done = true;
            return false;
        });

        auto tm_from_disk = read_tablet_metadata(e.local_qp()).get();
        auto& decision = tm_from_disk.get_tablet_map(table1).resize_decision();
        BOOST_REQUIRE(std::holds_alternative<locator::resize_decision::merge>(decision.way));

        // Expected for the second (even-count) merge: no isolated tablet.
        // This assertion reproduces the current bug by failing with stale tablet_id(0).
        BOOST_REQUIRE(std::get<locator::resize_decision::merge>(decision.way).isolated_tablet == std::nullopt);
    }, std::move(cfg)).get();
}

SEASTAR_THREAD_TEST_CASE(test_rack_list_conversion) {
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);

        unsigned shard_count = 1;
        auto dc1 = topo.dc();
        auto rack1 = topo.rack();
        [[maybe_unused]] auto host1 = topo.add_node(node_state::normal, shard_count);
        [[maybe_unused]] auto host2 = topo.add_node(node_state::normal, shard_count);
        auto rack2 = topo.start_new_rack();
        [[maybe_unused]] auto host3 = topo.add_node(node_state::normal, shard_count);
        [[maybe_unused]] auto host4 = topo.add_node(node_state::normal, shard_count);
        auto rack3 = topo.start_new_rack();
        [[maybe_unused]] auto host5 = topo.add_node(node_state::normal, shard_count);
        [[maybe_unused]] auto host6 = topo.add_node(node_state::normal, shard_count);
        auto dc2 = topo.start_new_dc().dc;
        [[maybe_unused]] auto host7 = topo.add_node(node_state::normal, shard_count);
        [[maybe_unused]] auto host8 = topo.add_node(node_state::normal, shard_count);

        auto ks_name = add_keyspace(e, {{dc1, 2}}, 4);
        auto table1 = add_table(e, ks_name).get();

        // rack1: host1: A D    host2: C
        // rack2: host3: A      host4: B
        // rack3: host5: C      host6: B D
        tablet_id A{0}, B{0};
        mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(4);
            auto tid = tmap.first_tablet();
            A = tid;
            tmap.set_tablet(tid, tablet_info {  // A
                tablet_replica_set {
                    tablet_replica{host1, 0},
                    tablet_replica{host3, 0},
                }
            });
            tid = *tmap.next_tablet(tid);
            B = tid;
            tmap.set_tablet(tid, tablet_info {  // B
                tablet_replica_set {
                    tablet_replica{host4, 0},
                    tablet_replica{host6, 0},
                }
            });
            tid = *tmap.next_tablet(tid);
            tmap.set_tablet(tid, tablet_info {  // C
                tablet_replica_set {
                    tablet_replica{host2, 0},
                    tablet_replica{host5, 0},
                }
            });
            tid = *tmap.next_tablet(tid);
            tmap.set_tablet(tid, tablet_info {  // D
                tablet_replica_set {
                    tablet_replica{host1, 0},
                    tablet_replica{host6, 0},
                }
            });
            tmeta.set_tablet_map(table1, std::move(tmap));
            co_return;
        });

        auto id = utils::UUID_gen::get_time_UUID();
        // Build the map literal for CQL
        auto rf_change_data_cql = format("{{'replication:class': 'NetworkTopologyStrategy', 'replication:{}:0': '{}', 'replication:{}:1': '{}'}}",
            dc1, rack1.rack, dc1, rack3.rack);

        e.execute_cql(format("INSERT INTO system.topology_requests (id, request_type, done, new_keyspace_rf_change_ks_name, new_keyspace_rf_change_data) VALUES ({}, 'keyspace_rf_change', False, '{}', {})",
            id, ks_name, rf_change_data_cql)).get();
        auto& stm = e.shared_token_metadata().local();
        topo.get_shared_load_stats().set_default_tablet_sizes(stm.get());
        auto& talloc = e.get_tablet_allocator().local();
        talloc.set_load_stats(topo.get_load_stats());
        auto& sys_ks = e.get_system_keyspace().local();
        auto& topology = e.get_topology_state_machine().local()._topology;
        topology.paused_rf_change_requests.insert(id);
        migration_plan plan = talloc.balance_tablets(stm.get(), &topology, &sys_ks).get();

        BOOST_REQUIRE(!plan.empty());
        // A : host3 -> host5 / host6
        // B : host4 -> host1 / host2
        for (auto& mig : plan.migrations()) {
            testlog.info("Rack list colocation migration: {}", mig);
            BOOST_REQUIRE(mig.kind == locator::tablet_transition_kind::migration);
            BOOST_REQUIRE(mig.src && (mig.src->host == host3 || mig.src->host == host4));
            if (mig.src->host == host3) {
                BOOST_REQUIRE(mig.tablet.tablet == A);
                BOOST_REQUIRE(mig.dst && (mig.dst->host == host5 || mig.dst->host == host6));
            } else {
                BOOST_REQUIRE(mig.tablet.tablet == B);
                BOOST_REQUIRE(mig.dst && (mig.dst->host == host1 || mig.dst->host == host2));
            }
        }
    }).get();
}

SEASTAR_THREAD_TEST_CASE(test_tablet_map_layout) {
    auto cfg = cql_test_config{};
    cfg.db_config->tablets_per_shard_goal.set(10000); // Inhibit scaling-down of the count.
    do_with_cql_env_thread([](auto& e) {
        auto& stm = e.shared_token_metadata().local();

        topology_builder topo(e);
        topo.add_node(node_state::normal, 1);

        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 1);
        auto min_10 = std::map<sstring, sstring>({{"min_tablet_count", "10"}, {"pow2_count", "false"}}); // 10 -> 5 -> 3 -> 2
        auto min_8 = std::map<sstring, sstring>({{"min_tablet_count", "8"}, {"pow2_count", "false"}});
        auto min_2 = std::map<sstring, sstring>({{"min_tablet_count", "2"}, {"pow2_count", "false"}});
        auto table1 = add_table(e, ks_name, min_10).get();
        auto table2 = add_table(e, ks_name, min_8).get();
        auto table3 = add_table(e, ks_name, min_8).get();

        BOOST_REQUIRE(stm.get()->tablets().get_tablet_map(table1).tablet_count() == 10);
        BOOST_REQUIRE(stm.get()->tablets().get_tablet_map(table2).tablet_count() == 8);
        BOOST_REQUIRE(stm.get()->tablets().get_tablet_map(table3).tablet_count() == 8);

        BOOST_REQUIRE(tablet_layout::arbitrary == stm.get()->tablets().get_tablet_map(table1).get_layout());
        BOOST_REQUIRE(tablet_layout::pow_of_2 == stm.get()->tablets().get_tablet_map(table2).get_layout());
        BOOST_REQUIRE(tablet_layout::pow_of_2 == stm.get()->tablets().get_tablet_map(table3).get_layout());

        topo.get_shared_load_stats().set_tablet_sizes(stm.get(), table1, 1);

        set_tablet_opts(e, table1, min_2);
        rebalance_tablets(e, &topo.get_shared_load_stats());

        // Even though the count is a power-of-two, boundaries are not aligned due to odd-count merge,
        // so the layout should remain arbitrary.
        BOOST_REQUIRE(stm.get()->tablets().get_tablet_map(table1).tablet_count() == 2);
        BOOST_REQUIRE(tablet_layout::arbitrary == stm.get()->tablets().get_tablet_map(table1).get_layout());
        return make_ready_future<>();
    }, std::move(cfg)).get();
}

SEASTAR_THREAD_TEST_CASE(test_rack_list_conversion_shard_distribution) {
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);

        unsigned shard_count = 2;
        auto dc1 = topo.dc();
        auto rack1 = topo.rack();
        [[maybe_unused]] auto host1 = topo.add_node(node_state::normal, shard_count);
        [[maybe_unused]] auto rack2 = topo.start_new_rack();
        [[maybe_unused]] auto host2 = topo.add_node(node_state::normal, shard_count);
        auto rack3 = topo.start_new_rack();
        [[maybe_unused]] auto host3 = topo.add_node(node_state::normal, shard_count);

        auto ks_name = add_keyspace(e, {{dc1, 2}}, 2);
        auto table1 = add_table(e, ks_name).get();

        // shard         0 1
        // rack1: host1:
        // rack2: host2: A B
        // rack3: host3: B A
        tablet_id A{0}, B{0};
        mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(2);
            auto tid = tmap.first_tablet();
            A = tid;
            tmap.set_tablet(tid, tablet_info {  // A
                tablet_replica_set {
                    tablet_replica{host2, 0},
                    tablet_replica{host3, 1},
                }
            });
            tid = *tmap.next_tablet(tid);
            B = tid;
            tmap.set_tablet(tid, tablet_info {  // B
                tablet_replica_set {
                    tablet_replica{host2, 1},
                    tablet_replica{host3, 0},
                }
            });
            tmeta.set_tablet_map(table1, std::move(tmap));
            co_return;
        });

        auto id = utils::UUID_gen::get_time_UUID();
        // Build the map literal for CQL
        auto rf_change_data_cql = format("{{'replication:class': 'NetworkTopologyStrategy', 'replication:{}:0': '{}', 'replication:{}:1': '{}'}}",
            dc1, rack1.rack, dc1, rack3.rack);

        e.execute_cql(format("INSERT INTO system.topology_requests (id, request_type, done, new_keyspace_rf_change_ks_name, new_keyspace_rf_change_data) VALUES ({}, 'keyspace_rf_change', False, '{}', {})",
            id, ks_name, rf_change_data_cql)).get();
        auto& stm = e.shared_token_metadata().local();
        topo.get_shared_load_stats().set_default_tablet_sizes(stm.get());
        auto& talloc = e.get_tablet_allocator().local();
        talloc.set_load_stats(topo.get_load_stats());
        auto& sys_ks = e.get_system_keyspace().local();
        auto& topology = e.get_topology_state_machine().local()._topology;
        topology.paused_rf_change_requests.insert(id);
        migration_plan plan = talloc.balance_tablets(stm.get(), &topology, &sys_ks).get();

        BOOST_REQUIRE_EQUAL(plan.migrations().size(), 2);
        // A and B both move host2 -> host1. They must land on different shards
        // so that host1's shards are loaded evenly. Count migrations per shard.
        std::unordered_map<shard_id, unsigned> shard_migrations;
        for (auto& mig : plan.migrations()) {
            testlog.info("Rack list colocation migration: {}", mig);
            BOOST_REQUIRE(mig.kind == locator::tablet_transition_kind::migration);
            BOOST_REQUIRE(mig.src->host == host2);
            BOOST_REQUIRE(mig.dst->host == host1);
            shard_migrations[mig.dst->shard] += 1;
        }
        // Each of host1's two shards receives exactly one tablet.
        BOOST_REQUIRE_EQUAL(shard_migrations[0], 1);
        BOOST_REQUIRE_EQUAL(shard_migrations[1], 1);
    }).get();
}

using racks_per_dc = std::map<sstring, std::vector<sstring>>;

// Starts an RF change of ks_name from old_racks to old_racks + new_racks and
// returns the plan of one load balancer round made while it is in progress.
static migration_plan balance_during_rf_change(cql_test_env& e, topology_builder& topo, const sstring& ks_name,
        racks_per_dc old_racks, const racks_per_dc& new_racks) {
    auto all_racks = std::move(old_racks);
    for (auto& [dc, racks] : new_racks) {
        all_racks[dc].insert(all_racks[dc].end(), racks.begin(), racks.end());
    }
    auto id = utils::UUID_gen::get_time_UUID();
    sstring rf_change_data_cql = "{'replication:class': 'NetworkTopologyStrategy'";
    for (auto& [dc, racks] : all_racks) {
        for (size_t i = 0; i < racks.size(); i++) {
            rf_change_data_cql += format(", 'replication:{}:{}': '{}'", dc, i, racks[i]);
        }
    }
    rf_change_data_cql += "}";
    e.execute_cql(format("INSERT INTO system.topology_requests (id, request_type, done, new_keyspace_rf_change_ks_name, new_keyspace_rf_change_data) VALUES ({}, 'keyspace_rf_change', False, '{}', {})",
        id, ks_name, rf_change_data_cql)).get();
    locator::replication_strategy_config_options next_options;
    for (auto& [dc, racks] : all_racks) {
        next_options.emplace(dc, std::move(racks));
    }
    e.local_db().find_keyspace(ks_name).metadata()->set_next_strategy_options(std::move(next_options));

    auto& stm = e.shared_token_metadata().local();
    topo.get_shared_load_stats().set_default_tablet_sizes(stm.get());
    auto& talloc = e.get_tablet_allocator().local();
    talloc.set_load_stats(topo.get_load_stats());
    auto& sys_ks = e.get_system_keyspace().local();
    auto& topology = e.get_topology_state_machine().local()._topology;
    topology.ongoing_rf_changes.insert(id);
    return talloc.balance_tablets(stm.get(), &topology, &sys_ks).get();
}

SEASTAR_THREAD_TEST_CASE(test_rf_change_respects_source_streaming_concurrency) {
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);

        auto dc = topo.dc();
        auto rack_s1 = topo.rack();
        auto host_s1 = topo.add_node(node_state::normal, 1);
        auto rack_s2 = topo.start_new_rack();
        auto host_s2 = topo.add_node(node_state::normal, 1);
        auto rack_t1 = topo.start_new_rack();
        topo.add_node(node_state::normal, 4);
        auto rack_t2 = topo.start_new_rack();
        topo.add_node(node_state::normal, 4);

        auto ks_name = add_keyspace_racks(e, {{dc, {rack_s1.rack, rack_s2.rack}}}, 4);
        auto table1 = add_table(e, ks_name).get();

        // All 4 tablets have their replicas on the only shard of host_s1 and host_s2.
        mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(4);
            for (auto tid : tmap.tablet_ids()) {
                tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set {
                        tablet_replica{host_s1, 0},
                        tablet_replica{host_s2, 0},
                    }
                });
            }
            tmeta.set_tablet_map(table1, std::move(tmap));
            co_return;
        });

        // Ongoing RF change extending the keyspace into rack_t1 and rack_t2.
        migration_plan plan = balance_during_rf_change(e, topo, ks_name, {{dc, {rack_s1.rack, rack_s2.rack}}}, {{dc, {rack_t1.rack, rack_t2.rack}}});

        // Every rebuild_v2 streams from the single shard of host_s1 and host_s2 with
        // tablet_migration_stream_weight_repair (2), and the per-shard cap
        // (tablet_streaming_read_concurrency_per_shard) defaults to 2, so only one rebuild
        // may be admitted per round, across both extended racks. The write cap binds on the
        // same shards, since a rebuild also writes to the surviving replicas; the target
        // nodes never bind, each has 4 idle shards.
        unsigned rebuilds = 0;
        for (auto& mig : plan.migrations()) {
            testlog.info("Migration: {}", mig);
            if (mig.kind == locator::tablet_transition_kind::rebuild_v2) {
                rebuilds++;
            }
        }
        BOOST_REQUIRE_EQUAL(rebuilds, 1);
    }).get();
}

// Rebuilds of two racks extended at once compete for the streaming caps of the same sources.
SEASTAR_THREAD_TEST_CASE(test_concurrent_rack_rebuilds_share_streaming_caps) {
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);

        auto dc = topo.dc();
        auto rack_s1 = topo.rack();
        auto host_s1 = topo.add_node(node_state::normal, 2);
        auto rack_s2 = topo.start_new_rack();
        auto host_s2 = topo.add_node(node_state::normal, 2);
        auto rack_t1 = topo.start_new_rack();
        topo.add_node(node_state::normal, 4);
        auto rack_t2 = topo.start_new_rack();
        topo.add_node(node_state::normal, 4);

        auto ks_name = add_keyspace_racks(e, {{dc, {rack_s1.rack, rack_s2.rack}}}, 4);
        auto table1 = add_table(e, ks_name).get();

        // Tablets alternate between the two shards of host_s1 and host_s2.
        mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(4);
            shard_id shard = 0;
            for (auto tid : tmap.tablet_ids()) {
                tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set {
                        tablet_replica{host_s1, shard},
                        tablet_replica{host_s2, shard},
                    }
                });
                shard = (shard + 1) % 2;
            }
            tmeta.set_tablet_map(table1, std::move(tmap));
            co_return;
        });

        // Ongoing RF change extending the keyspace into rack_t1 and rack_t2.
        migration_plan plan = balance_during_rf_change(e, topo, ks_name, {{dc, {rack_s1.rack, rack_s2.rack}}}, {{dc, {rack_t1.rack, rack_t2.rack}}});

        // Each source shard admits one rebuild per round, and each rack wants one per shard,
        // so the two admitted rebuilds must be shared between the racks.
        BOOST_REQUIRE_EQUAL(plan.tablet_migration_count(), 2);
        std::unordered_map<sstring, unsigned> rebuilds_per_rack;
        for (auto& mig : plan.migrations()) {
            testlog.info("Migration: {}", mig);
            BOOST_REQUIRE(mig.kind == locator::tablet_transition_kind::rebuild_v2);
            BOOST_REQUIRE(mig.dst);
            rebuilds_per_rack[e.shared_token_metadata().local().get()->get_topology().get_rack(mig.dst->host)]++;
        }
        BOOST_REQUIRE_EQUAL(rebuilds_per_rack[rack_t1.rack], 1);
        BOOST_REQUIRE_EQUAL(rebuilds_per_rack[rack_t2.rack], 1);
    }).get();
}

// Rebuilds of two DCs added at once compete for the streaming caps of the same sources.
SEASTAR_THREAD_TEST_CASE(test_concurrent_dc_rebuilds_share_streaming_caps) {
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);

        auto dc_s = topo.dc();
        auto rack_s1 = topo.rack();
        auto host_s1 = topo.add_node(node_state::normal, 2);
        auto rack_s2 = topo.start_new_rack();
        auto host_s2 = topo.add_node(node_state::normal, 2);
        auto rack_t1 = topo.start_new_dc();
        topo.add_node(node_state::normal, 4);
        auto rack_t2 = topo.start_new_dc();
        topo.add_node(node_state::normal, 4);

        auto ks_name = add_keyspace_racks(e, {{dc_s, {rack_s1.rack, rack_s2.rack}}}, 4);
        auto table1 = add_table(e, ks_name).get();

        // Tablets alternate between the two shards of host_s1 and host_s2.
        mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(4);
            shard_id shard = 0;
            for (auto tid : tmap.tablet_ids()) {
                tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set {
                        tablet_replica{host_s1, shard},
                        tablet_replica{host_s2, shard},
                    }
                });
                shard = (shard + 1) % 2;
            }
            tmeta.set_tablet_map(table1, std::move(tmap));
            co_return;
        });

        // Ongoing RF change extending the keyspace into the DCs of rack_t1 and rack_t2.
        migration_plan plan = balance_during_rf_change(e, topo, ks_name, {{dc_s, {rack_s1.rack, rack_s2.rack}}},
                {{rack_t1.dc, {rack_t1.rack}}, {rack_t2.dc, {rack_t2.rack}}});

        // Each source shard admits one rebuild per round, and each DC wants one per shard,
        // so the two admitted rebuilds must be shared between the DCs.
        BOOST_REQUIRE_EQUAL(plan.tablet_migration_count(), 2);
        std::unordered_map<sstring, unsigned> rebuilds_per_dc;
        for (auto& mig : plan.migrations()) {
            testlog.info("Migration: {}", mig);
            BOOST_REQUIRE(mig.kind == locator::tablet_transition_kind::rebuild_v2);
            BOOST_REQUIRE(mig.dst);
            rebuilds_per_dc[e.shared_token_metadata().local().get()->get_topology().get_datacenter(mig.dst->host)]++;
        }
        BOOST_REQUIRE_EQUAL(rebuilds_per_dc[rack_t1.dc], 1);
        BOOST_REQUIRE_EQUAL(rebuilds_per_dc[rack_t2.dc], 1);
    }).get();
}

// Rebuilds of two racks, each losing a node to removenode, compete for the streaming caps of the same source node.
SEASTAR_THREAD_TEST_CASE(test_concurrent_removenodes_share_streaming_caps) {
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);

        auto dc = topo.dc();
        auto rack1 = topo.rack();
        auto host1 = topo.add_node(node_state::normal, 1);
        topo.add_node(node_state::normal, 4);
        auto rack2 = topo.start_new_rack();
        auto host2 = topo.add_node(node_state::normal, 1);
        topo.add_node(node_state::normal, 4);
        auto rack3 = topo.start_new_rack();
        auto host3 = topo.add_node(node_state::normal, 2);
        // Only one node can be in a transition state, so concurrent removenodes are
        // represented by remove requests of excluded nodes.
        e.get_storage_service().local().mark_excluded({host1, host2}).get();
        topo.add_draining_request(host1);
        topo.add_draining_request(host2);

        auto ks_name = add_keyspace_racks(e, {{dc, {rack1.rack, rack2.rack, rack3.rack}}}, 8);
        auto table1 = add_table(e, ks_name).get();

        // Every tablet loses its rack1 and rack2 replicas, so all rebuilds stream from host3.
        mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(8);
            shard_id shard = 0;
            for (auto tid : tmap.tablet_ids()) {
                tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set {
                        tablet_replica{host1, 0},
                        tablet_replica{host2, 0},
                        tablet_replica{host3, shard},
                    }
                });
                shard = (shard + 1) % 2;
            }
            tmeta.set_tablet_map(table1, std::move(tmap));
            co_return;
        });

        auto& stm = e.shared_token_metadata().local();
        topo.get_shared_load_stats().set_default_tablet_sizes(stm.get());
        auto& talloc = e.get_tablet_allocator().local();
        talloc.set_load_stats(topo.get_load_stats());
        auto& sys_ks = e.get_system_keyspace().local();
        auto& topology = e.get_topology_state_machine().local()._topology;
        auto stats_before = *talloc.stats().for_dc(dc);
        migration_plan plan = talloc.balance_tablets(stm.get(), &topology, &sys_ks).get();
        auto stats = *talloc.stats().for_dc(dc) - stats_before;

        // Each shard of host3 admits one rebuild per round, so the two admitted rebuilds
        // must be shared between the racks.
        BOOST_REQUIRE_EQUAL(plan.tablet_migration_count(), 2);
        std::unordered_map<sstring, unsigned> rebuilds_per_rack;
        for (auto& mig : plan.migrations()) {
            testlog.info("Migration: {}", mig);
            BOOST_REQUIRE(mig.kind == locator::tablet_transition_kind::rebuild_v2);
            BOOST_REQUIRE(mig.dst);
            rebuilds_per_rack[stm.get()->get_topology().get_rack(mig.dst->host)]++;
        }
        BOOST_REQUIRE_EQUAL(rebuilds_per_rack[rack1.rack], 1);
        BOOST_REQUIRE_EQUAL(rebuilds_per_rack[rack2.rack], 1);
        BOOST_REQUIRE_EQUAL(stats.migrations_produced, 2);
        BOOST_REQUIRE_EQUAL(stats.rebuilds_produced, 2);
    }).get();
}

// A tablet with replicas in two racks is a candidate of both rack scopes, but is scheduled once.
SEASTAR_THREAD_TEST_CASE(test_tablet_drained_in_two_racks_is_scheduled_once) {
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);

        auto dc = topo.dc();
        auto rack1 = topo.rack();
        auto host1 = topo.add_node(node_state::normal, 1);
        topo.add_node(node_state::normal, 2);
        auto rack2 = topo.start_new_rack();
        auto host2 = topo.add_node(node_state::normal, 1);
        topo.add_node(node_state::normal, 2);
        auto rack3 = topo.start_new_rack();
        auto host3 = topo.add_node(node_state::normal, 1);
        // The drained nodes are not excluded, so that the migrations stream from them,
        // and not all from host3, whose streaming cap would limit the plan.
        topo.add_draining_request(host1);
        topo.add_draining_request(host2);

        auto ks_name = add_keyspace_racks(e, {{dc, {rack1.rack, rack2.rack, rack3.rack}}}, 2);
        auto table1 = add_table(e, ks_name).get();

        mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(2);
            for (auto tid : tmap.tablet_ids()) {
                tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set {
                        tablet_replica{host1, 0},
                        tablet_replica{host2, 0},
                        tablet_replica{host3, 0},
                    }
                });
            }
            tmeta.set_tablet_map(table1, std::move(tmap));
            co_return;
        });

        auto& stm = e.shared_token_metadata().local();
        topo.get_shared_load_stats().set_default_tablet_sizes(stm.get());
        auto& talloc = e.get_tablet_allocator().local();
        talloc.set_load_stats(topo.get_load_stats());
        auto& sys_ks = e.get_system_keyspace().local();
        auto& topology = e.get_topology_state_machine().local()._topology;
        migration_plan plan = talloc.balance_tablets(stm.get(), &topology, &sys_ks).get();

        // The rack scope which schedules first takes one tablet. The other scope collects
        // its candidates after that, so it takes the other tablet. The first scope collected
        // both tablets as its candidates, and its target has a free slot for the second one.
        BOOST_REQUIRE_EQUAL(plan.tablet_migration_count(), 2);
        std::unordered_set<global_tablet_id> tablets;
        std::unordered_map<sstring, unsigned> migrations_per_rack;
        for (auto& mig : plan.migrations()) {
            testlog.info("Migration: {}", mig);
            BOOST_REQUIRE(tablets.insert(mig.tablet).second);
            BOOST_REQUIRE(mig.src && mig.dst);
            BOOST_REQUIRE(mig.src->host == host1 || mig.src->host == host2);
            auto& rack = stm.get()->get_topology().get_rack(mig.dst->host);
            BOOST_REQUIRE_EQUAL(stm.get()->get_topology().get_rack(mig.src->host), rack);
            migrations_per_rack[rack]++;
        }
        BOOST_REQUIRE_EQUAL(migrations_per_rack[rack1.rack], 1);
        BOOST_REQUIRE_EQUAL(migrations_per_rack[rack2.rack], 1);
    }).get();
}

SEASTAR_THREAD_TEST_CASE(test_colocation_skipped_on_excluded_nodes) {
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);

        auto rack1 = topo.rack();
        auto rack2 = topo.start_new_rack();

        auto host1 = topo.add_node(node_state::normal, 2, rack1);

        // host2 has 1 shard so that rack2 doesn't need co-location and if any, it will be on host1
        topo.add_node(node_state::normal, 1, rack2);

        auto ks_name = add_keyspace_racks(e, {{topo.dc(), {rack1.rack, rack2.rack}}}, 8);
        auto table1 = add_table(e, ks_name).get();
        topo.get_shared_load_stats().set_size(table1, 0);

        auto& stm = e.shared_token_metadata().local();

        topo.add_node(node_state::normal, 1, rack1); // So that balancer doesn't exit early due to no candidate nodes.
        e.get_storage_service().local().mark_excluded({host1}).get();
        topo.add_draining_request(host1);

        // trigger merge
        e.execute_cql(fmt::format("alter keyspace {} with tablets = {{'enabled': true, 'initial': 1}}", ks_name)).get();
        apply_resize_decisions(e, topo.get_shared_load_stats());

        // Sanity check, to verify that co-location was attempted.
        BOOST_REQUIRE(stm.get()->tablets().get_tablet_map(table1).needs_merge());

        abort_source as;
        auto guard = e.get_raft_group0_client().start_operation(as).get();
        rebalance_tablets_as_in_progress(e, topo.get_shared_load_stats(), [&] (const migration_plan& plan) {
            // Verify that only rebuilding migrations involve the excluded host.
            for (auto&& mig : plan.migrations()) {
                BOOST_REQUIRE(mig.src && mig.dst);
                BOOST_REQUIRE_NE(mig.dst->host, host1);
                if (mig.src->host == host1) {
                    BOOST_REQUIRE(mig.kind == tablet_transition_kind::rebuild_v2);
                }
            }
            return false;
        });

        // Restore consistency between stm and system tables before releasing group0 guard.
        save_tablet_metadata(e.local_db(), stm.get()->tablets(), guard.write_timestamp()).get();
    }, tablet_cql_test_config()).get();
}

SEASTAR_THREAD_TEST_CASE(test_no_intranode_migration_on_draining_node) {
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);

        auto rack1 = topo.rack();
        auto rack2 = topo.start_new_rack();

        // host which is decommissioned has more shards so that it has spare streaming capacity
        // to be used by potential intra-node migration.
        auto host1 = topo.add_node(node_state::normal, 5, rack1);
        topo.add_node(node_state::normal, 1, rack1);

        auto ks_name = add_keyspace_racks(e, {{topo.dc(), {rack1.rack}}}, 16);
        auto table1 = add_table(e, ks_name).get();
        topo.get_shared_load_stats().set_size(table1, 0);

        topo.add_draining_request(host1);

        auto& stm = e.shared_token_metadata().local();

        // trigger merge to exercise co-location
        e.execute_cql(fmt::format("alter keyspace {} with tablets = {{'enabled': true, 'initial': 1}}", ks_name)).get();
        apply_resize_decisions(e, topo.get_shared_load_stats());

        // Sanity check, to verify that co-location was attempted.
        BOOST_REQUIRE(stm.get()->tablets().get_tablet_map(table1).needs_merge());

        abort_source as;
        auto guard = e.get_raft_group0_client().start_operation(as).get();
        rebalance_tablets_as_in_progress(e, topo.get_shared_load_stats(), [&] (const migration_plan& plan) {
            // Verify no intra-node migrations on the draining host.
            for (auto&& mig : plan.migrations()) {
                BOOST_REQUIRE(mig.src && mig.dst);
                if (mig.src->host == host1) {
                    BOOST_REQUIRE_NE(mig.dst->host, host1);
                }
            }
            return false;
        });

        // Restore consistency between stm and system tables before releasing group0 guard.
        save_tablet_metadata(e.local_db(), stm.get()->tablets(), guard.write_timestamp()).get();
    }, tablet_cql_test_config()).get();
}

// Throws if tablets have more than 1 replica in a given rack.
// Run in seastar thread.
void check_no_rack_overload(const token_metadata& tm) {
    auto& topo = tm.get_topology();
    for (const auto& [table, tmap_p] : tm.tablets().all_tables_ungrouped()) {
        const tablet_map& tmap = *tmap_p;
        tmap.for_each_tablet([&] (tablet_id tid, const tablet_info& tinfo) {
            std::unordered_map<sstring, std::unordered_set<sstring>> racks_by_dc;
            auto replicas = tinfo.replicas;
            for (auto& r : tinfo.replicas) {
                auto& rack = topo.get_rack(r.host);
                auto& racks = racks_by_dc[topo.get_datacenter(r.host)];
                if (racks.contains(rack)) {
                    throw std::runtime_error("rack overloaded");
                }
                racks.insert(rack);
            }
            return make_ready_future<>();
        }).get();
    }
}

// Verifies that all tablets in the tablet_map are replicated to a given set of racks
// and not placed on any of the bad_nodes.
void check_rack_list(const locator::topology& topo, const tablet_map& tmap, sstring dc, rack_list racks, std::set<host_id> bad_nodes = {}) {
    std::sort(racks.begin(), racks.end());
    tmap.for_each_tablet([&] (tablet_id tid, const tablet_info& tinfo) {
        std::unordered_map<sstring, std::unordered_set<sstring>> racks_by_dc;
        auto replicas = tinfo.replicas;
        rack_list actual_racks;
        for (auto& r : tinfo.replicas) {
            if (bad_nodes.contains(r.host)) {
                throw std::runtime_error(fmt::format("Bad node {} found in tablet {}", r.host, tid));
            }
            if (topo.get_datacenter(r.host) == dc) {
                actual_racks.push_back(topo.get_rack(r.host));
            }
        }
        std::sort(actual_racks.begin(), actual_racks.end());
        if (actual_racks != racks) {
            throw std::runtime_error(fmt::format("Bad racks for tablet {}: expected {}, got {}", tid, racks, actual_racks));
        }
        return make_ready_future<>();
    }).get();
}

SEASTAR_THREAD_TEST_CASE(test_rack_list_conversion_with_two_replicas_in_rack) {
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);

        unsigned shard_count = 1;
        auto dc1 = topo.dc();
        auto rack1 = topo.rack();
        [[maybe_unused]] auto host1 = topo.add_node(node_state::normal, shard_count);
        [[maybe_unused]] auto host2 = topo.add_node(node_state::normal, shard_count);
        auto rack2 = topo.start_new_rack();
        [[maybe_unused]] auto host3 = topo.add_node(node_state::normal, shard_count);
        [[maybe_unused]] auto host4 = topo.add_node(node_state::normal, shard_count);
        auto rack3 = topo.start_new_rack();
        [[maybe_unused]] auto host5 = topo.add_node(node_state::normal, shard_count);
        [[maybe_unused]] auto host6 = topo.add_node(node_state::normal, shard_count);

        auto ks_name = add_keyspace(e, {{dc1, 2}}, 2);
        auto table1 = add_table(e, ks_name).get();

        tablet_id A{0}, B{0};
        mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(2);
            auto tid = tmap.first_tablet();
            A = tid;
            tmap.set_tablet(tid, tablet_info {
                tablet_replica_set {
                    tablet_replica{host1, 0},
                    tablet_replica{host2, 0},
                }
            });
            tid = *tmap.next_tablet(tid);
            B = tid;
            tmap.set_tablet(tid, tablet_info {
                tablet_replica_set {
                    tablet_replica{host5, 0},
                    tablet_replica{host6, 0},
                }
            });
            tmeta.set_tablet_map(table1, std::move(tmap));
            co_return;
        });

        auto id = utils::UUID_gen::get_time_UUID();
        // Build the map literal for CQL
        auto rf_change_data_cql = format("{{'replication:class': 'NetworkTopologyStrategy', 'replication:{}:0': '{}', 'replication:{}:1': '{}'}}",
            dc1, rack1.rack, dc1, rack2.rack);

        e.execute_cql(format("INSERT INTO system.topology_requests (id, request_type, done, new_keyspace_rf_change_ks_name, new_keyspace_rf_change_data) VALUES ({}, 'keyspace_rf_change', False, '{}', {})",
            id, ks_name, rf_change_data_cql)).get();
        auto& stm = e.shared_token_metadata().local();
        topo.get_shared_load_stats().set_default_tablet_sizes(stm.get());
        auto& topology = e.get_topology_state_machine().local()._topology;
        topology.paused_rf_change_requests.insert(id);
        rebalance_tablets(e, &topo.get_shared_load_stats());
        check_rack_list(stm.get()->get_topology(), stm.get()->tablets().get_tablet_map(table1), dc1, {rack1.rack, rack2.rack});
    }).get();
}

struct alter_result {
    tablet_map new_tablet_map;
    replication_strategy_config_options opts;
};

// Invokes tablet reallocation which is done on ALTER KEYSPACE.
static
alter_result alter_replication(cql_test_env& e,
                               const sstring& ks_name,
                               table_id table,
                               replication_strategy_config_options alter_options)
{
    auto tmptr = e.local_token_metadata_ptr();
    auto& old_tablets = tmptr->tablets().get_tablet_map(table);
    auto& ks = e.local_db().find_keyspace(ks_name);
    auto& rs = ks.get_replication_strategy();

    alter_options["class"] = sstring("NetworkTopologyStrategy");
    cql3::statements::ks_prop_defs new_ks_props;
    new_ks_props.add_property("replication", alter_options);
    new_ks_props.validate(e.local_db().features());
    BOOST_REQUIRE(new_ks_props.get_replication_strategy_class().has_value());
    auto ks_md = new_ks_props.as_ks_metadata_update(ks.metadata(), *tmptr, e.local_db().features(), e.local_db().get_config());
    auto new_options = ks_md->strategy_options();

    testlog.info("Altering {} from {} using {} to {}", ks_name, rs.get_config_options(), alter_options, new_options);
    locator::replication_strategy_params params{new_options, old_tablets.tablet_count(), std::nullopt};
    auto new_strategy = locator::abstract_replication_strategy::create_replication_strategy(
            "NetworkTopologyStrategy", params, tmptr->get_topology());
    auto s = e.local_db().find_schema(table);
    auto new_tablet_map = new_strategy->maybe_as_tablet_aware()->reallocate_tablets(s, tmptr, old_tablets.clone_gently().get()).get();
    return alter_result{std::move(new_tablet_map), std::move(new_options)};
}

SEASTAR_THREAD_TEST_CASE(test_replica_allocation_with_rack_list_rf) {
    cql_test_config cfg{};
    cfg.db_config->rf_rack_valid_keyspaces.set(true);

    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);
        std::set<host_id> bad_nodes; // No replicas should be allocated there

        // dc1
        auto rack1 = topo.rack();
        auto rack2 = topo.start_new_rack();
        auto rack3 = topo.start_new_rack();

        // dc2
        auto rack4 = topo.start_new_dc();
        auto rack5 = topo.start_new_rack();

        auto dc1 = rack1.dc;
        auto dc2 = rack4.dc;

        // dc1
        topo.add_node(node_state::normal, 1, rack1);
        topo.add_node(node_state::normal, 1, rack2);
        topo.add_node(node_state::normal, 1, rack3);
        topo.add_node(node_state::normal, 1, rack3);
        bad_nodes.insert(topo.add_node(node_state::left, 1, rack3));

        // dc2
        topo.add_node(node_state::normal, 1, rack4);
        bad_nodes.insert(topo.add_node(node_state::decommissioning, 1, rack4));
        topo.add_node(node_state::normal, 1, rack5);

        auto test_alter = [&] (rack_list dc1_racks, rack_list dc2_racks,
                               replication_strategy_config_options alter_opts,
                               std::unordered_map<sstring, rack_list> expected_rf) {
            auto ks1 = add_keyspace_racks(e, {{dc1, dc1_racks}, {dc2, dc2_racks}});
            auto table1 = add_table(e, ks1).get();

            rebalance_tablets(e);

            auto tmptr = e.local_token_metadata_ptr();
            auto& tm_topo = tmptr->get_topology();

            check_rack_list(tm_topo, tmptr->tablets().get_tablet_map(table1), dc1, dc1_racks, bad_nodes);
            check_rack_list(tm_topo, tmptr->tablets().get_tablet_map(table1), dc2, dc2_racks, bad_nodes);

            auto [new_tablet_map, new_opts] = alter_replication(e, ks1, table1, alter_opts);

            for (auto&& [dc, rf] : expected_rf) {
                check_rack_list(tm_topo, new_tablet_map, dc, rf, bad_nodes);
            }
        };

        // dc1: 0 -> [rack1, rack2]
        {
            auto ks1 = add_keyspace(e, {{dc2, 1}});
            auto table1 = add_table(e, ks1).get();

            rebalance_tablets(e);

            auto tmptr = e.local_token_metadata_ptr();
            auto& tm_topo = tmptr->get_topology();

            check_rack_list(tm_topo, tmptr->tablets().get_tablet_map(table1), dc1, rack_list{}, bad_nodes);

            auto dc1_new_racks = rack_list{rack1.rack, rack2.rack};
            replication_strategy_config_options alter_opts;
            alter_opts[dc1] = dc1_new_racks;
            alter_opts[dc2] = "1";
            auto [new_tablet_map, new_opts] = alter_replication(e, ks1, table1, alter_opts);

            check_rack_list(tm_topo, new_tablet_map, dc1, dc1_new_racks, bad_nodes);
        }

        // dc1: [rack1] -> 0
        {
            auto ks1 = add_keyspace_racks(e, {{dc1, {rack1.rack}}});
            auto table1 = add_table(e, ks1).get();

            rebalance_tablets(e);

            auto tmptr = e.local_token_metadata_ptr();
            auto& tm_topo = tmptr->get_topology();

            check_rack_list(tm_topo, tmptr->tablets().get_tablet_map(table1), dc1, rack_list{rack1.rack}, bad_nodes);

            replication_strategy_config_options alter_opts;
            alter_opts[dc1] = sstring("0");
            auto [new_tablet_map, new_opts] = alter_replication(e, ks1, table1, alter_opts);

            check_rack_list(tm_topo, new_tablet_map, dc1, rack_list{}, bad_nodes);
        }

        test_alter({rack1.rack, rack2.rack}, {},
                   {{dc1, rack_list{rack1.rack, rack2.rack, rack3.rack}}},
                   {{dc1, rack_list{rack1.rack, rack2.rack, rack3.rack}}, {dc2, rack_list{}}});

        test_alter({rack1.rack, rack2.rack, rack3.rack}, {},
                   {{dc1, rack_list{rack1.rack, rack3.rack}}},
                   {{dc1, rack_list{rack1.rack, rack3.rack}}, {dc2, rack_list{}}});

        BOOST_REQUIRE_THROW(test_alter({rack1.rack}, {rack4.rack},
                    {{dc2, rack_list{}}},
                    {{dc1, rack_list{rack1.rack}}, {dc2, rack_list{}}}),
        exceptions::configuration_exception);

        test_alter({rack1.rack, rack2.rack}, {rack4.rack},
                   {{dc1, rack_list{rack2.rack}}, {dc2, rack_list{rack4.rack}}},
                   {{dc1, rack_list{rack2.rack}}, {dc2, rack_list{rack4.rack}}});

        test_alter({rack2.rack}, {rack4.rack},
                   {{dc1, rack_list{rack2.rack}}, {dc2, rack_list{rack4.rack}}},
                   {{dc1, rack_list{rack2.rack}}, {dc2, rack_list{rack4.rack}}});

        BOOST_REQUIRE_THROW(test_alter({rack2.rack}, {rack4.rack},
                   {{dc1, rack_list{rack2.rack}}},
                   {{dc1, rack_list{rack2.rack}}, {dc2, rack_list{rack4.rack}}}),
        exceptions::configuration_exception);

        test_alter({rack2.rack}, {rack4.rack},
                   {{dc1, rack_list{rack2.rack}}, {dc2, rack_list{rack4.rack, rack5.rack}}},
                   {{dc1, rack_list{rack2.rack}}, {dc2, rack_list{rack4.rack, rack5.rack}}});

        test_alter({rack1.rack, rack2.rack, rack3.rack}, {},
                   {{dc1, rack_list{rack1.rack, rack2.rack, rack3.rack}}, {dc2, rack_list{rack4.rack}}},
                   {{dc1, rack_list{rack1.rack, rack2.rack, rack3.rack}}, {dc2, rack_list{rack4.rack}}});

        BOOST_REQUIRE_THROW(test_alter({rack1.rack, rack2.rack, rack3.rack}, {},
                   {{dc2, rack_list{rack4.rack}}},
                   {{dc1, rack_list{rack1.rack, rack2.rack, rack3.rack}}, {dc2, rack_list{rack4.rack}}}),
        exceptions::configuration_exception);
    }, cfg).get();
}

SEASTAR_THREAD_TEST_CASE(test_per_shard_count_respected_with_rack_list) {
    cql_test_config cfg{};
    cfg.db_config->tablets_initial_scale_factor.set(10);

    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);
        std::set<host_id> bad_nodes; // No replicas should be allocated there

        auto rack1 = topo.rack();
        auto rack2 = topo.start_new_rack();
        auto rack3 = topo.start_new_rack();
        auto dc = topo.dc();

        auto host1 = topo.add_node(node_state::normal, 1, rack1);
        topo.add_node(node_state::normal, 1, rack2);
        topo.add_node(node_state::normal, 1, rack3);
        topo.add_node(node_state::normal, 1, rack3);

        auto ks_name = add_keyspace_racks(e, {{dc, {rack1.rack}}});
        auto table = add_table(e, ks_name).get();

        rebalance_tablets(e);

        auto tmptr = e.local_token_metadata_ptr();
        auto& tm_topo = tmptr->get_topology();

        // Check that we respect the 10 tablets/shard goal when using a subset of racks.
        {
            load_sketch load(tmptr);
            load.populate_dc(dc).get();
            auto l = load.get_shard_minmax(host1);
            // At least 10 because of tablets_initial_scale_factor.
            // At most 16 due to rounding to power-of-two.
            BOOST_REQUIRE_GE(l.min(), 10);
            BOOST_REQUIRE_GE(l.max(), 10);
            BOOST_REQUIRE_LE(l.min(), 16);
            BOOST_REQUIRE_LE(l.max(), 16);
        }

        check_rack_list(tm_topo, tmptr->tablets().get_tablet_map(table), dc, rack_list{rack1.rack}, bad_nodes);
    }, cfg).get();
}

// Reproduces https://github.com/scylladb/scylladb/issues/26768
SEASTAR_THREAD_TEST_CASE(test_replacing_last_node_in_rack_with_rack_list_rf) {
    cql_test_config cfg{};
    cfg.db_config->tablets_initial_scale_factor.set(10);

    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);

        auto rack1 = topo.rack();
        auto rack2 = topo.start_new_rack();
        auto dc = topo.dc();

        topo.add_node(node_state::normal, 1, rack1);
        auto host2 = topo.add_node(node_state::normal, 1, rack2);

        auto ks_name = add_keyspace_racks(e, {{dc, {rack1.rack, rack2.rack}}});
        add_table(e, ks_name).get();

        topo.set_node_state(host2, node_state::left);

        rebalance_tablets(e);
    }, cfg).get();
}

SEASTAR_THREAD_TEST_CASE(test_per_shard_goal_shrinks_respecting_rack_allocation) {
    cql_test_config cfg{};
    cfg.db_config->tablets_per_shard_goal.set(10);
    cfg.db_config->tablets_initial_scale_factor.set(8);

    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);
        std::set<host_id> bad_nodes; // No replicas should be allocated there

        auto rack1 = topo.rack();
        auto rack2 = topo.start_new_rack();
        auto rack3 = topo.start_new_rack();
        auto dc = topo.dc();

        topo.add_node(node_state::normal, 1, rack1);
        topo.add_node(node_state::normal, 1, rack2);
        topo.add_node(node_state::normal, 1, rack3);

        auto& stats = topo.get_shared_load_stats();
        auto ks1 = add_keyspace_racks(e, {{dc, {rack1.rack}}});
        // We start with 8 tablets per table. per_shard_goal / 5 = 2
        // Should shrink to 2 tablets per table.
        auto t1_1 = add_table(e, ks1).get();
        auto t1_2 = add_table(e, ks1).get();
        auto t1_3 = add_table(e, ks1).get();
        auto t1_4 = add_table(e, ks1).get();
        auto t1_5 = add_table(e, ks1).get();

        // This table doesn't violate the per shard goal in this rack, should not be shrunk.
        auto ks2 = add_keyspace_racks(e, {{dc, {rack2.rack}}});
        auto t2_1 = add_table(e, ks2).get();

        // Those tables violate the goal, but due to rounding up, the count won't change.
        auto ks3 = add_keyspace_racks(e, {{dc, {rack3.rack}}});
        auto t3_1 = add_table(e, ks3).get();
        auto t3_2 = add_table(e, ks3).get();

        auto& stm = e.shared_token_metadata().local();

        {
            auto tmptr = stm.get();
            stats.set_tablet_sizes(tmptr, t1_1, 1);
            stats.set_tablet_sizes(tmptr, t1_2, 1);
            stats.set_tablet_sizes(tmptr, t1_3, 1);
            stats.set_tablet_sizes(tmptr, t1_4, 1);
            stats.set_tablet_sizes(tmptr, t1_5, 1);
            stats.set_tablet_sizes(tmptr, t2_1, 1);
            stats.set_tablet_sizes(tmptr, t3_1, 1);
            stats.set_tablet_sizes(tmptr, t3_2, 1);
        }

        rebalance_tablets(e, &stats);

        auto& tmeta = stm.get()->tablets();
        BOOST_REQUIRE_EQUAL(2, tmeta.get_tablet_map(t1_1).tablet_count());
        BOOST_REQUIRE_EQUAL(2, tmeta.get_tablet_map(t1_2).tablet_count());
        BOOST_REQUIRE_EQUAL(2, tmeta.get_tablet_map(t1_3).tablet_count());
        BOOST_REQUIRE_EQUAL(2, tmeta.get_tablet_map(t1_4).tablet_count());
        BOOST_REQUIRE_EQUAL(2, tmeta.get_tablet_map(t1_5).tablet_count());

        BOOST_REQUIRE_EQUAL(8, tmeta.get_tablet_map(t2_1).tablet_count());

        BOOST_REQUIRE_EQUAL(8, tmeta.get_tablet_map(t3_1).tablet_count());

        // When pow2_count is switched to false, this should be changed to 6. Rationale:
        // Both tables want 16 tablets/shard due to min_tablets_per_shard.
        // They will be scaled down by 10/16 = 5/8 due to per-shard limit.
        // The first table which already has 8 tablets, would have to shrink to 5, but can't - it's higher than 8/2.
        // So it stays at 8.
        // The second table receives the desired count at creation time, so can start with 5.
        // Rounded up to an even number, so 6.
        // Once we make splits per-tablet, we will be able to even out the count.
        BOOST_REQUIRE_EQUAL(8, tmeta.get_tablet_map(t3_2).tablet_count());
    }, cfg).get();
}

SEASTAR_THREAD_TEST_CASE(test_per_shard_goal_size_scaling_is_not_order_dependent) {
    auto run_scenario = [] (bool large_table_first) {
        cql_test_config cfg{};
        cfg.db_config->tablets_per_shard_goal.set(10);
        cfg.db_config->tablets_initial_scale_factor.set(1);

        size_t large_tablet_count = 0;

        do_with_cql_env_thread([&] (auto& e) {
            topology_builder topo(e);
            topo.add_node(node_state::normal, 1);

            auto& load_stats = topo.get_shared_load_stats();
            auto ks_name = add_keyspace(e, {{topo.dc(), 1}});

            auto add_small_tables = [&] (size_t count) {
                while (count--) {
                    auto table = add_table(e, ks_name).get();
                    load_stats.set_size(table, 0);
                }
            };

            table_id large_table;
            if (large_table_first) {
                large_table = add_table(e, ks_name).get();
                load_stats.set_size(large_table, service::default_target_tablet_size * 64);
                rebalance_tablets(e, &load_stats);
                add_small_tables(9);
            } else {
                add_small_tables(9);
                rebalance_tablets(e, &load_stats);
                large_table = add_table(e, ks_name).get();
                load_stats.set_size(large_table, service::default_target_tablet_size * 64);
            }

            rebalance_tablets(e, &load_stats);

            large_tablet_count = e.local_token_metadata_ptr()->tablets().get_tablet_map(large_table).tablet_count();
        }, std::move(cfg)).get();

        return large_tablet_count;
    };

    const auto large_first_count = run_scenario(true);
    const auto large_last_count = run_scenario(false);

    // The large table wants 64 tablets from size alone. With 9 empty 1-tablet tables
    // and tablets_per_shard_goal=10, proportional scaling should converge to 8 tablets
    // regardless of whether the large table appears before or after the small tables.
    BOOST_REQUIRE_EQUAL(large_first_count, 8);
    BOOST_REQUIRE_EQUAL(large_first_count, large_last_count);
}

SEASTAR_THREAD_TEST_CASE(test_merge_does_not_overload_racks) {
    cql_test_config cfg{};
    // This test relies on the fact that we use an RF strictly smaller than the number of racks.
    // Because of that, we cannot enable `rf_rack_valid_keyspaces` in this test because we won't
    // be able to create a keyspace.
    cfg.db_config->rf_rack_valid_keyspaces.set(false);
    // SCYLLA_TABLET_LB_ALGORITHM=pressure turns on enforce_rack_list, which this test cannot run with.
    cfg.db_config->enforce_rack_list.set(false);

    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);

        auto rack1 = topo.rack();
        auto rack2 = topo.start_new_rack();
        auto rack3 = topo.start_new_rack();

        auto host1 = topo.add_node(node_state::normal, 1, rack3);
        auto host2 = topo.add_node(node_state::normal, 1, rack2);
        auto host3 = topo.add_node(node_state::normal, 1, rack1);
        auto host4 = topo.add_node(node_state::normal, 1, rack3);

        auto ks_name = add_keyspace(e, {{topo.dc(), 2}}, 2); // RF=2
        auto table1 = add_table(e, ks_name).get();

        mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(2);
            auto tid = tmap.first_tablet();
            tmap.set_tablet(tid, tablet_info {
                tablet_replica_set {
                    tablet_replica{host1, 0},
                    tablet_replica{host3, 0},
                }
            });
            tid = *tmap.next_tablet(tid);
            tmap.set_tablet(tid, tablet_info {
                tablet_replica_set {
                    tablet_replica{host2, 0},
                    tablet_replica{host4, 0},
                }
            });
            tmeta.set_tablet_map(table1, std::move(tmap));
            co_return;
        });

        // Trigger merge
        e.execute_cql(fmt::format("alter keyspace {} with tablets = {{'enabled': true, 'initial': 1}}", ks_name)).get();

        auto& stm = e.shared_token_metadata().local();
        topo.get_shared_load_stats().set_size(table1, 0);
        topo.get_shared_load_stats().set_default_tablet_sizes(stm.get());
        rebalance_tablets(e, &topo.get_shared_load_stats(), {}, [&] (const migration_plan& plan) {
            check_no_rack_overload(*stm.get());
            return false;
        });

        BOOST_REQUIRE_EQUAL(1, stm.get()->tablets().get_tablet_map(table1).tablet_count());
    }, cfg).get();
}

SEASTAR_THREAD_TEST_CASE(test_load_sketch_with_load_stats_uses_tablet_sizes) {
    auto cfg = tablet_cql_test_config();

    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);

        auto& stm = e.shared_token_metadata().local();

        const uint64_t tablet_count = 16;
        const size_t shard_count = 2;

        auto host = topo.add_node(node_state::normal, shard_count, topo.rack());

        auto ks = add_keyspace(e, {{topo.dc(), 1}}, tablet_count);
        auto table = add_table(e, ks).get();

        auto& shared_stats = topo.get_shared_load_stats();
        shared_stats.stats.tablet_stats[host].effective_capacity = service::default_target_tablet_size * shard_count;
        auto& tmap = stm.get()->tablets().get_tablet_map(table);

        // Set load on shard 0 to 0 (all tablet sizes are 0),
        // and set all tablet sizes on shard 1 to default_target_tablet_size
        tmap.for_each_tablet([&] (tablet_id tid, const tablet_info& tinfo) {
            dht::token_range trange { tmap.get_token_range(tid) };
            size_t tablet_size = 0;
            if (tinfo.replicas[0].shard == 1) {
                tablet_size = service::default_target_tablet_size;
            }
            shared_stats.stats.tablet_stats[host].tablet_sizes[table][trange] = tablet_size;
            return make_ready_future<>();
        }).get();

        load_sketch load(stm.get(), shared_stats.get());
        load.populate().get();

        // Add new tablets to shard 0 until the load is equal
        for (size_t cnt = 0; cnt < tablet_count / shard_count; cnt++) {
            BOOST_REQUIRE_EQUAL(load.get_least_loaded_shard(host), 0);
            BOOST_REQUIRE_EQUAL(load.get_most_loaded_shard(host), 1);

            auto shard_minmax = load.get_shard_minmax(host);
            BOOST_REQUIRE_EQUAL(shard_minmax.min(), cnt);
            BOOST_REQUIRE_EQUAL(shard_minmax.max(), tablet_count / 2);

            // Add a tablet of size default_target_tablet_size to the least loaded shard (shard 0)
            load.next_shard(host, 1, service::default_target_tablet_size);
        }

        // Check the load on both shards is equal
        auto shard_minmax = load.get_shard_minmax(host);
        BOOST_REQUIRE_EQUAL(shard_minmax.min(), shard_minmax.max());
    }, cfg).get();
}

SEASTAR_THREAD_TEST_CASE(test_load_sketch_uses_correct_disk_capacity) {
    auto cfg = tablet_cql_test_config();

    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);

        auto& stm = e.shared_token_metadata().local();

        locator::host_id local_host = e.local_token_metadata_ptr()->get_my_id();
        locator::host_id host1 = topo.add_node(node_state::normal, 1);

        load_stats stats;

        // Check that load_sketch throws when it didn't get the node capacity from load_stats
        {
            load_sketch load(stm.get(), make_lw_shared(stats));
            load.populate().get();
            BOOST_REQUIRE_THROW(load.get_load(local_host), std::runtime_error);
        }

        // Check that load_sketch falls back to the gross capacity when effective_capacity is not present
        {
            stats.capacity[local_host] = 10;
            load_sketch load(stm.get(), make_lw_shared(stats));
            load.populate().get();
            BOOST_REQUIRE_EQUAL(load.get_capacity(local_host), 10);
        }

        // Check that load_sketch uses effective_capacity when gross disk capacity is also present
        {
            stats.capacity[local_host] = 10;
            stats.tablet_stats[local_host].effective_capacity = 20;
            load_sketch load(stm.get(), make_lw_shared(stats));
            load.populate().get();
            BOOST_REQUIRE_EQUAL(load.get_capacity(local_host), 20);
        }

        // Check that load_sketch uses gross disk capacity on all nodes when force_capacity_based_load is set
        {
            stats.capacity[host1] = 5;
            stats.capacity[local_host] = 10;
            stats.tablet_stats[local_host].effective_capacity = 20;
            load_sketch load(stm.get(), make_lw_shared(stats));
            load.set_force_capacity_based_load(true);
            load.populate().get();
            BOOST_REQUIRE_EQUAL(load.get_capacity(local_host), 10);
            BOOST_REQUIRE_EQUAL(load.get_capacity(host1), 5);
        }
    }, cfg).get();
}

SEASTAR_THREAD_TEST_CASE(test_load_sketch_without_all_tablet_sizes_throws) {
    auto cfg = tablet_cql_test_config();

    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);

        auto& stm = e.shared_token_metadata().local();

        const uint64_t tablet_count = 16;
        const size_t shard_count = 2;

        auto host = topo.add_node(node_state::normal, shard_count, topo.rack());

        auto ks = add_keyspace(e, {{topo.dc(), 1}}, tablet_count);
        auto table = add_table(e, ks).get();

        auto& shared_stats = topo.get_shared_load_stats();
        auto& tmap = stm.get()->tablets().get_tablet_map(table);

        // Set all tablet sizes except for tablet_id == 0
        tmap.for_each_tablet([&] (tablet_id tid, const tablet_info& tinfo) {
            if (tid.id != 0) {
                dht::token_range trange { tmap.get_token_range(tid) };
                shared_stats.stats.tablet_stats[host].tablet_sizes[table][trange] = service::default_target_tablet_size;
            }
            return make_ready_future<>();
        }).get();

        load_sketch load(stm.get(), shared_stats.get());
        load.populate().get();

        BOOST_REQUIRE_THROW(load.get_load(host), std::runtime_error);
    }, cfg).get();
}

SEASTAR_THREAD_TEST_CASE(test_load_sketch_minimal_tablet_size) {
    auto cfg = tablet_cql_test_config();

    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);

        auto& stm = e.shared_token_metadata().local();

        const uint64_t tablet_count = 16;
        const size_t shard_count = 2;
        const uint64_t GB = 1024L * 1024L * 1024L;

        auto host = topo.add_node(node_state::normal, shard_count, topo.rack());

        auto ks = add_keyspace(e, {{topo.dc(), 1}}, tablet_count);
        auto table = add_table(e, ks).get();

        auto& shared_stats = topo.get_shared_load_stats();
        shared_stats.stats.tablet_stats[host].effective_capacity = GB;
        auto& tmap = stm.get()->tablets().get_tablet_map(table);

        // Set all tablet sizes to 1 byte
        tmap.for_each_tablet([&] (tablet_id tid, const tablet_info& tinfo) {
            dht::token_range trange { tmap.get_token_range(tid) };
            shared_stats.stats.tablet_stats[host].tablet_sizes[table][trange] = GB / 2;
            return make_ready_future<>();
        }).get();

        // Check that load_sketch computes correct load with reported tablet sizes
        {
            load_sketch load(stm.get(), shared_stats.get());
            load.populate().get();
            BOOST_REQUIRE_EQUAL(load.get_load(host), tablet_count / 2);
        }

        // Check that load_sketch uses minimal_tablet_sizes
        {
            load_sketch load(stm.get(), shared_stats.get());
            load.set_minimal_tablet_size(GB);
            load.populate().get();
            BOOST_REQUIRE_EQUAL(load.get_load(host), tablet_count);
        }
    }, cfg).get();
}

SEASTAR_THREAD_TEST_CASE(test_load_balancing_with_skiplist) {
  do_with_cql_env_thread([] (auto& e) {
    // Tests the scenario of balacning cluster with DOWN node
    // Verifies that load balancer doesn't moves tablets to that node.

    unsigned shard_count = 2;

    topology_builder topo(e);
    auto host1 = topo.add_node(node_state::normal, shard_count);
    auto host2 = topo.add_node(node_state::normal, shard_count);
    auto host3 = topo.add_node(node_state::normal, shard_count);

    auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 4);
    auto table1 = add_table(e, ks_name).get();

    mutate_tablets(e, [&] (tablet_metadata& tmeta) {
        tablet_map tmap(4);
        auto tid = tmap.first_tablet();
        tmap.set_tablet(tid, tablet_info {
                tablet_replica_set {
                        tablet_replica {host1, 0},
                        tablet_replica {host2, 1},
                }
        });
        tid = *tmap.next_tablet(tid);
        tmap.set_tablet(tid, tablet_info {
                tablet_replica_set {
                        tablet_replica {host1, 0},
                        tablet_replica {host2, 1},
                }
        });
        tid = *tmap.next_tablet(tid);
        tmap.set_tablet(tid, tablet_info {
                tablet_replica_set {
                        tablet_replica {host1, 0},
                        tablet_replica {host2, 0},
                }
        });
        tid = *tmap.next_tablet(tid);
        tmap.set_tablet(tid, tablet_info {
                tablet_replica_set {
                        tablet_replica {host1, 1},
                        tablet_replica {host2, 0},
                }
        });
        tmeta.set_tablet_map(table1, std::move(tmap));
        return make_ready_future<>();
    });

    auto& stm = e.shared_token_metadata().local();

    // Sanity check
    {
        load_sketch load(stm.get());
        load.populate().get();
        BOOST_REQUIRE_EQUAL(load.get_load(host1), 4);
        BOOST_REQUIRE_EQUAL(load.get_avg_tablet_count(host1), 2);
        BOOST_REQUIRE_EQUAL(load.get_load(host2), 4);
        BOOST_REQUIRE_EQUAL(load.get_avg_tablet_count(host2), 2);
        BOOST_REQUIRE_EQUAL(load.get_load(host3), 0);
        BOOST_REQUIRE_EQUAL(load.get_avg_tablet_count(host3), 0);
    }

    rebalance_tablets(e, &topo.get_shared_load_stats(), {host3});

    {
        load_sketch load(stm.get());
        load.populate().get();
        BOOST_REQUIRE_EQUAL(load.get_load(host3), 0);
        BOOST_REQUIRE_EQUAL(load.get_avg_tablet_count(host3), 0);
    }
  }).get();
}

SEASTAR_THREAD_TEST_CASE(test_load_balancing_with_colocated_tablets) {
  do_with_cql_env_thread([] (auto& e) {
    // Tests that co-located tablets remain co-located during load balancing.
    // table1 and table2 are co-located
    // table3 and table4 are co-located
    // initially they all start with one tablet on the same host and shard.
    // load balancing is expected to move one pair of co-located tablets to the
    // other host while maintaining co-location of each pair.

    scoped_logger_level lb_log("load_balancer", seastar::log_level::trace);

    unsigned shard_count = 2;

    topology_builder topo(e);
    auto host1 = topo.add_node(node_state::normal, shard_count);
    auto host2 = topo.add_node(node_state::normal, shard_count);

    auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 1);
    auto table1 = add_table(e, ks_name).get();
    auto table2 = add_table(e, ks_name).get();
    auto table3 = add_table(e, ks_name).get();
    auto table4 = add_table(e, ks_name).get();

    mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
        tablet_map tmap(1);
        auto tid = tmap.first_tablet();
        tmap.set_tablet(tid, tablet_info {
                tablet_replica_set {
                        tablet_replica {host1, 0},
                }
        });

        tablet_map tmap1 = co_await tmap.clone_gently();
        tmeta.set_tablet_map(table1, std::move(tmap1));
        co_await tmeta.set_colocated_table(table2, table1);

        tablet_map tmap3 = co_await tmap.clone_gently();
        tmeta.set_tablet_map(table3, std::move(tmap3));
        co_await tmeta.set_colocated_table(table4, table3);
    });

    auto& stm = e.shared_token_metadata().local();

    // Sanity check
    {
        load_sketch load(stm.get());
        load.populate().get();
        BOOST_REQUIRE_EQUAL(load.get_load(host1), 4);
        BOOST_REQUIRE_EQUAL(load.get_load(host2), 0);
    }

    topo.get_shared_load_stats().set_default_tablet_sizes(stm.get());

    rebalance_tablets(e, &topo.get_shared_load_stats());

    {
        load_sketch load(stm.get());
        load.populate().get();

        BOOST_REQUIRE_EQUAL(load.get_load(host1), 2);
        BOOST_REQUIRE_EQUAL(load.get_load(host2), 2);

        auto& tmap1 = stm.get()->tablets().get_tablet_map(table1);
        auto& tmap2 = stm.get()->tablets().get_tablet_map(table2);
        auto& tmap3 = stm.get()->tablets().get_tablet_map(table3);
        auto& tmap4 = stm.get()->tablets().get_tablet_map(table4);

        BOOST_REQUIRE_EQUAL(tmap1.get_tablet_info(tmap1.first_tablet()).replicas, tmap2.get_tablet_info(tmap2.first_tablet()).replicas);
        BOOST_REQUIRE_EQUAL(tmap3.get_tablet_info(tmap3.first_tablet()).replicas, tmap4.get_tablet_info(tmap4.first_tablet()).replicas);
    }
  }).get();
}

// A tablet with replicas on two drained nodes is migrated once, even though both
// replicas are parked in the skip lists before either of them is migrated.
SEASTAR_THREAD_TEST_CASE(test_tablet_skipped_on_two_drained_nodes_is_scheduled_once) {
    cql_test_config cfg{};
    // Keeps all nodes in one rack, so that both drained nodes are in the same plan.
    cfg.db_config->rf_rack_valid_keyspaces.set(false);
    // SCYLLA_TABLET_LB_ALGORITHM=pressure turns on enforce_rack_list, which this test cannot run with.
    cfg.db_config->enforce_rack_list.set(false);

    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);

        auto host1 = topo.add_node(node_state::normal, 1);
        auto host2 = topo.add_node(node_state::normal, 1);
        // host3 is the least loaded target, but it already holds a replica, so both drained
        // replicas are parked in the skip lists with host4 as the only viable target.
        auto host3 = topo.add_node(node_state::normal, 4);
        auto host4 = topo.add_node(node_state::normal, 2);

        auto ks1 = add_keyspace(e, {{topo.dc(), 3}}, 1);
        auto table1 = add_table(e, ks1).get();
        auto ks2 = add_keyspace(e, {{topo.dc(), 1}}, 1);
        auto table2 = add_table(e, ks2).get();

        mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap1(1);
            tmap1.set_tablet(tmap1.first_tablet(), tablet_info {
                tablet_replica_set {
                    tablet_replica{host1, 0},
                    tablet_replica{host2, 0},
                    tablet_replica{host3, 0},
                }
            });
            tmeta.set_tablet_map(table1, std::move(tmap1));
            // Loads host4 more than host3.
            tablet_map tmap2(1);
            tmap2.set_tablet(tmap2.first_tablet(), tablet_info {
                tablet_replica_set {
                    tablet_replica{host4, 0},
                }
            });
            tmeta.set_tablet_map(table2, std::move(tmap2));
            co_return;
        });

        // Draining nodes get no replicas of new tables, so drain after the tables are created.
        topo.add_draining_request(host1);
        topo.add_draining_request(host2);

        auto& stm = e.shared_token_metadata().local();
        topo.get_shared_load_stats().set_default_tablet_sizes(stm.get());
        auto& talloc = e.get_tablet_allocator().local();
        talloc.set_load_stats(topo.get_load_stats());
        // Otherwise the replicas would go straight to host4, as it holds no replica of table1.
        talloc.set_use_table_aware_balancing(false);
        auto& sys_ks = e.get_system_keyspace().local();
        auto& topology = e.get_topology_state_machine().local()._topology;
        auto plan = talloc.balance_tablets(stm.get(), &topology, &sys_ks).get();

        size_t migrations = 0;
        for (auto& mig : plan.migrations()) {
            testlog.info("Migration: {}", mig);
            if (mig.tablet.table == table1) {
                migrations++;
                BOOST_REQUIRE(mig.dst && mig.dst->host == host4);
            }
        }
        BOOST_REQUIRE_EQUAL(migrations, 1);
    }, std::move(cfg)).get();
}

SEASTAR_THREAD_TEST_CASE(test_decommission_rf_met) {
    // Verifies that load balancer moves tablets out of the decommissioned node.
    // The scenario is such that replication factor of tablets can be satisfied after decommission.
    do_with_cql_env_thread([](auto& e) {
        unsigned shard_count = 2;

        topology_builder topo(e);
        auto host1 = topo.add_node(node_state::normal, shard_count);
        auto host2 = topo.add_node(node_state::normal, shard_count);
        auto host3 = topo.add_node(node_state::decommissioning, shard_count);

        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 4);
        auto table1 = add_table(e, ks_name).get();

        mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(4);
            auto tid = tmap.first_tablet();
            tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set {
                            tablet_replica {host1, 0},
                            tablet_replica {host2, 1},
                    }
            });
            tid = *tmap.next_tablet(tid);
            tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set {
                            tablet_replica {host1, 0},
                            tablet_replica {host2, 1},
                    }
            });
            tid = *tmap.next_tablet(tid);
            tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set {
                            tablet_replica {host1, 0},
                            tablet_replica {host3, 0},
                    }
            });
            tid = *tmap.next_tablet(tid);
            tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set {
                            tablet_replica {host2, 1},
                            tablet_replica {host3, 1},
                    }
            });
            tmeta.set_tablet_map(table1, std::move(tmap));
            co_return;
        });

        auto& stm = e.shared_token_metadata().local();
        shared_load_stats& load_stats = topo.get_shared_load_stats();
        load_stats.set_default_tablet_sizes(stm.get());

        rebalance_tablets(e, &load_stats);

        {
            load_sketch load(stm.get(), load_stats.get());
            load.populate().get();
            BOOST_REQUIRE_EQUAL(load.get_avg_tablet_count(host1), 2);
            BOOST_REQUIRE_EQUAL(load.get_avg_tablet_count(host2), 2);
            BOOST_REQUIRE_EQUAL(load.get_avg_tablet_count(host3), 0);
        }

        topo.set_node_state(host3, node_state::left);

        rebalance_tablets(e, &load_stats);

        {
            load_sketch load(stm.get(), load_stats.get());
            load.populate().get();
            BOOST_REQUIRE_EQUAL(load.get_avg_tablet_count(host1), 2);
            BOOST_REQUIRE_EQUAL(load.get_avg_tablet_count(host2), 2);
            BOOST_REQUIRE_EQUAL(load.get_avg_tablet_count(host3), 0);
        }
    }).get();
}

SEASTAR_THREAD_TEST_CASE(test_table_creation_during_decommission) {
    // Verifies that new table doesn't get tablets allocated on a node being decommissioned
    // which may leave them on replicas absent in topology post decommission.
    // Also verifies that the allocated tablet count doesn't take into account nodes being decommissioned
    // to achieve the desired tablet count per shard in a DC.
    auto cfg = tablet_cql_test_config();
    cfg.db_config->tablets_initial_scale_factor(1);
    do_with_cql_env_thread([](auto& e) {
        topology_builder topo(e);
        topo.add_node(node_state::normal);
        topo.add_node(node_state::normal);
        auto host3 = topo.add_node(node_state::decommissioning);
        auto host4 = topo.add_node(node_state::left);

        auto ks_name = add_keyspace(e, {{topo.dc(), 1}});
        auto table1 = add_table(e, ks_name).get();
        auto s = e.local_db().find_schema(table1);

        auto& tmap = e.local_token_metadata_ptr()->tablets().get_tablet_map(table1);

        // Verify we do not treat leaving nodes as having capacity.
        BOOST_REQUIRE_EQUAL(tmap.tablet_count(), 2);

        tmap.for_each_tablet([&](auto tid, auto& tinfo) {
            for (auto& replica : tinfo.replicas) {
                BOOST_REQUIRE_NE(replica.host, host3);
                BOOST_REQUIRE_NE(replica.host, host4);
            }
            return make_ready_future<>();
        }).get();
    }, cfg).get();
}

SEASTAR_THREAD_TEST_CASE(test_table_creation_during_rack_decommission) {
    // Reproduces #22625
    // The problematic scenario happens when allocating tablets for a new table
    // when there is a rack with only non-normal nodes.
    do_with_cql_env_thread([](auto& e) {
        topology_builder topo(e);
        topo.add_node();
        topo.add_node();
        topo.start_new_rack();
        auto host3 = topo.add_node(node_state::decommissioning);
        auto host4 = topo.add_node(node_state::left);

        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 8);
        auto table1 = add_table(e, ks_name).get();

        rebalance_tablets(e);

        auto& tmap = e.local_token_metadata_ptr()->tablets().get_tablet_map(table1);

        tmap.for_each_tablet([&](auto tid, auto& tinfo) {
            for (auto& replica : tinfo.replicas) {
                BOOST_REQUIRE_NE(replica.host, host3);
                BOOST_REQUIRE_NE(replica.host, host4);
            }
            return make_ready_future<>();
        }).get();
    }, tablet_cql_test_config()).get();
}

SEASTAR_THREAD_TEST_CASE(test_decommission_two_racks) {
    // Verifies that load balancer moves tablets out of the decommissioned node.
    // The scenario is such that replication constraints of tablets can be satisfied after decommission.
    do_with_cql_env_thread([](auto& e) {
        std::vector<endpoint_dc_rack> racks;

        topology_builder topo(e);
        racks.push_back(topo.rack());
        auto host1 = topo.add_node(node_state::normal);
        auto host3 = topo.add_node(node_state::normal);
        topo.start_new_rack();
        racks.push_back(topo.rack());
        auto host2 = topo.add_node(node_state::normal);
        auto host4 = topo.add_node(node_state::decommissioning);

        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 4);
        auto table1 = add_table(e, ks_name).get();

        mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(4);
            auto tid = tmap.first_tablet();
            tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set {
                            tablet_replica {host1, 0},
                            tablet_replica {host2, 0},
                    }
            });
            tid = *tmap.next_tablet(tid);
            tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set {
                            tablet_replica {host2, 0},
                            tablet_replica {host3, 0},
                    }
            });
            tid = *tmap.next_tablet(tid);
            tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set {
                            tablet_replica {host3, 0},
                            tablet_replica {host4, 0},
                    }
            });
            tid = *tmap.next_tablet(tid);
            tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set {
                            tablet_replica {host1, 0},
                            tablet_replica {host2, 0},
                    }
            });
            tmeta.set_tablet_map(table1, std::move(tmap));
            co_return;
        });

        auto& stm = e.shared_token_metadata().local();
        shared_load_stats& load_stats = topo.get_shared_load_stats();
        load_stats.set_default_tablet_sizes(stm.get());

        rebalance_tablets(e, &load_stats);

        {
            load_sketch load(stm.get(), load_stats.get());
            load.populate().get();
            BOOST_REQUIRE_GE(load.get_avg_tablet_count(host1), 2);
            BOOST_REQUIRE_GE(load.get_avg_tablet_count(host2), 2);
            BOOST_REQUIRE_GE(load.get_avg_tablet_count(host3), 2);
            BOOST_REQUIRE_EQUAL(load.get_avg_tablet_count(host4), 0);
        }

        // Verify replicas are not collocated on racks
        {
            auto tm = stm.get();
            auto& tmap = tm->tablets().get_tablet_map(table1);
            tmap.for_each_tablet([&](auto tid, auto& tinfo) -> future<> {
                auto rack1 = tm->get_topology().get_rack(tinfo.replicas[0].host);
                auto rack2 = tm->get_topology().get_rack(tinfo.replicas[1].host);
                BOOST_REQUIRE_NE(rack1, rack2);
                return make_ready_future<>();
            }).get();
        }
    }).get();
}

SEASTAR_THREAD_TEST_CASE(test_decommission_rack_load_failure) {
    // Verifies that load balancer moves tablets out of the decommissioned node.
    // The scenario is such that it is impossible to distribute replicas without violating rack uniqueness.
    do_with_cql_env_thread([](auto& e) {
        std::vector<endpoint_dc_rack> racks;

        topology_builder topo(e);
        racks.push_back(topo.rack());
        auto host1 = topo.add_node(node_state::normal);
        auto host2 = topo.add_node(node_state::normal);
        auto host3 = topo.add_node(node_state::normal);
        auto rack2 = topo.start_new_rack();
        racks.push_back(topo.rack());
        auto host4 = topo.add_node(node_state::normal);

        auto ks_name = add_keyspace_racks(e, {{rack2.dc, {rack2.rack}}}, 4);
        auto table1 = add_table(e, ks_name).get();

        topo.set_node_state(host4, node_state::decommissioning);

        mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(4);
            auto tid = tmap.first_tablet();
            tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set {
                            tablet_replica {host1, 0},
                            tablet_replica {host4, 0},
                    }
            });
            tid = *tmap.next_tablet(tid);
            tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set {
                            tablet_replica {host2, 0},
                            tablet_replica {host4, 0},
                    }
            });
            tid = *tmap.next_tablet(tid);
            tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set {
                            tablet_replica {host3, 0},
                            tablet_replica {host4, 0},
                    }
            });
            tid = *tmap.next_tablet(tid);
            tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set {
                            tablet_replica {host1, 0},
                            tablet_replica {host4, 0},
                    }
            });
            tmeta.set_tablet_map(table1, std::move(tmap));
            co_return;
        });

        topo.get_shared_load_stats().set_default_tablet_sizes(e.local_token_metadata_ptr());

        BOOST_REQUIRE_THROW(rebalance_tablets(e, &topo.get_shared_load_stats()), std::runtime_error);
    }).get();
}

SEASTAR_THREAD_TEST_CASE(test_decommission_rf_not_met) {
    // Verifies that load balancer moves tablets out of the decommissioned node.
    // The scenario is such that replication factor of tablets can be satisfied after decommission.
    do_with_cql_env_thread([](auto& e) {
        topology_builder topo(e);
        auto host1 = topo.add_node(node_state::normal, 2);
        auto host2 = topo.add_node(node_state::normal, 2);
        auto host3 = topo.add_node(node_state::decommissioning, 2);

        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 1);
        auto table1 = add_table(e, ks_name).get();

        mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(1);
            auto tid = tmap.first_tablet();
            tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set {
                            tablet_replica {host1, 0},
                            tablet_replica {host2, 0},
                            tablet_replica {host3, 0},
                    }
            });
            tmeta.set_tablet_map(table1, std::move(tmap));
            co_return;
        });

        topo.get_shared_load_stats().set_default_tablet_sizes(e.local_token_metadata_ptr());

        BOOST_REQUIRE_THROW(rebalance_tablets(e, &topo.get_shared_load_stats()), std::runtime_error);
    }).get();
}

SEASTAR_THREAD_TEST_CASE(test_load_balancing_works_with_in_progress_transitions) {
  do_with_cql_env_thread([] (auto& e) {
    // Tests the scenario of bootstrapping a single node.
    // Verifies that the load balancer balances tablets on that node
    // even though there is already an active migration.
    // The test verifies that the load balancer creates a plan
    // which when executed will achieve perfect balance,
    // which is a proof that it doesn't stop due to active migrations.

    topology_builder topo(e);
    auto host1 = topo.add_node(node_state::normal, 2);
    topo.start_new_rack();
    auto host2 = topo.add_node(node_state::normal, 1);
    auto host3 = topo.add_node(node_state::normal, 1);
    // Room for 100 tablets per shard, so that no node is above 100% utilization.
    topo.get_shared_load_stats().set_capacity(host1, 200 * default_target_tablet_size);
    topo.get_shared_load_stats().set_capacity(host2, 100 * default_target_tablet_size);
    topo.get_shared_load_stats().set_capacity(host3, 100 * default_target_tablet_size);

    auto ks_name = add_keyspace(e, {{topo.dc(), 2}}, 4);
    auto table1 = add_table(e, ks_name).get();

    mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
        tablet_map tmap(4);
        std::optional<tablet_id> tid = tmap.first_tablet();
        for (int i = 0; i < 4; ++i) {
            tmap.set_tablet(*tid, tablet_info {
                    tablet_replica_set {
                            tablet_replica {host1, 0},
                            tablet_replica {host2, 0},
                    }
            });
            tid = tmap.next_tablet(*tid);
        }
        tmap.set_tablet_transition_info(tmap.first_tablet(), tablet_transition_info {
                tablet_transition_stage::allow_write_both_read_old,
                tablet_transition_kind::migration,
                tablet_replica_set {
                        tablet_replica {host1, 0},
                        tablet_replica {host3, 0},
                },
                tablet_replica {host3, 0}
        });
        tmeta.set_tablet_map(table1, std::move(tmap));
        co_return;
    });

    abort_source as;
    auto guard = e.get_raft_group0_client().start_operation(as).get();
    auto& stm = e.shared_token_metadata().local();

    topo.get_shared_load_stats().set_default_tablet_sizes(stm.get());

    rebalance_tablets_as_in_progress(e, topo.get_shared_load_stats());
    execute_transitions(stm);

    {
        load_sketch load(stm.get());
        load.populate().get();

        for (auto h : {host1, host2, host3}) {
            testlog.debug("Checking host {}", h);
            BOOST_REQUIRE_EQUAL(load.get_avg_tablet_count(h), 2);
        }
    }

    // Restore consistency between stm and system tables before releasing group0 guard.
    save_tablet_metadata(e.local_db(), stm.get()->tablets(), guard.write_timestamp()).get();
  }).get();
}

// Reproduces SCYLLADB-3937.
SEASTAR_THREAD_TEST_CASE(test_load_balancing_counts_restore_as_streaming_load) {
  do_with_cql_env_thread([] (auto& e) {
    topology_builder topo(e);
    auto host1 = topo.add_node(node_state::normal, 1);
    topo.start_new_rack();
    auto host2 = topo.add_node(node_state::normal, 1);
    auto host3 = topo.add_node(node_state::normal, 1);
    // Room for 100 tablets per shard, so that no node is above 100% utilization.
    for (auto h : {host1, host2, host3}) {
        topo.get_shared_load_stats().set_capacity(h, 100 * default_target_tablet_size);
    }

    // host2 holds 4 tablets of the migrated table and host3 holds 2 of the restored one,
    // so balancing the second rack moves migrated tablets to host3.
    auto migrated = add_table(e, add_keyspace(e, {{topo.dc(), 2}}, 4)).get();
    auto restored = add_table(e, add_keyspace(e, {{topo.dc(), 2}}, 2)).get();

    auto set_tablets = [&] (bool restoring) {
        mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map migrated_map(4);
            for (auto tid : migrated_map.tablet_ids()) {
                migrated_map.set_tablet(tid, tablet_info {tablet_replica_set {tablet_replica {host1, 0}, tablet_replica {host2, 0}}});
            }
            tmeta.set_tablet_map(migrated, std::move(migrated_map));

            tablet_map restored_map(2);
            for (auto tid : restored_map.tablet_ids()) {
                tablet_replica_set replicas {tablet_replica {host1, 0}, tablet_replica {host3, 0}};
                restored_map.set_tablet(tid, tablet_info {replicas});
                if (restoring) {
                    restored_map.set_tablet_transition_info(tid, tablet_transition_info {
                            tablet_transition_stage::restore,
                            tablet_transition_kind::restore,
                            replicas,
                            std::nullopt
                    });
                }
            }
            tmeta.set_tablet_map(restored, std::move(restored_map));
            co_return;
        });
    };

    auto& stm = e.shared_token_metadata().local();
    auto migrations_to_host3 = [&] {
        topo.get_shared_load_stats().set_default_tablet_sizes(stm.get());
        auto plan = e.get_tablet_allocator().local().balance_tablets(stm.get(), nullptr, nullptr, topo.get_load_stats()).get();
        return std::ranges::count_if(plan.migrations(), [&] (const tablet_migration_info& mig) {
            return mig.dst && mig.dst->host == host3;
        });
    };

    set_tablets(false);
    BOOST_REQUIRE_GT(migrations_to_host3(), 0);

    // Two restoring tablets fill host3's write budget (tablet_streaming_write_concurrency_per_shard = 2).
    set_tablets(true);
    BOOST_REQUIRE_EQUAL(migrations_to_host3(), 0);
  }).get();
}

#ifdef SCYLLA_ENABLE_ERROR_INJECTION
SEASTAR_THREAD_TEST_CASE(test_load_balancer_shuffle_mode) {
  do_with_cql_env_thread([] (auto& e) {
    topology_builder topo(e);

    auto host1 = topo.add_node(node_state::normal, 1);
    topo.start_new_rack();
    auto host2 = topo.add_node(node_state::normal, 1);
    topo.add_node(node_state::normal, 2);

    auto ks_name = add_keyspace(e, {{topo.dc(), 2}}, 4);
    auto table1 = add_table(e, ks_name).get();

    mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
        tablet_map tmap(4);
        std::optional<tablet_id> tid = tmap.first_tablet();
        for (int i = 0; i < 4; ++i) {
            tmap.set_tablet(*tid, tablet_info {
                    tablet_replica_set {
                            tablet_replica {host1, 0},
                            tablet_replica {host2, 0},
                    }
            });
            tid = tmap.next_tablet(*tid);
        }
        tmeta.set_tablet_map(table1, std::move(tmap));
        co_return;
    });

    auto& stm = e.shared_token_metadata().local();
    topo.get_shared_load_stats().set_default_tablet_sizes(stm.get());

    rebalance_tablets(e, &topo.get_shared_load_stats());

    BOOST_REQUIRE(e.get_tablet_allocator().local().balance_tablets(stm.get(), nullptr, nullptr, topo.get_load_stats()).get().empty());

    utils::get_local_injector().enable("tablet_allocator_shuffle");
    auto disable_injection = seastar::defer([&] noexcept {
        utils::get_local_injector().disable("tablet_allocator_shuffle");
    });

    BOOST_REQUIRE(!e.get_tablet_allocator().local().balance_tablets(stm.get(), nullptr, nullptr,topo.get_load_stats()).get().empty());
  }).get();
}
#endif

SEASTAR_THREAD_TEST_CASE(test_load_balancing_with_two_empty_nodes) {
  do_with_cql_env_thread([] (auto& e) {
    topology_builder topo(e);

    const auto shard_count = 2;
    auto rack1 = topo.rack();
    auto rack2 = topo.start_new_rack();

    auto host1 = topo.add_node(node_state::normal, shard_count, rack1);
    auto host2 = topo.add_node(node_state::normal, shard_count, rack2);
    auto host3 = topo.add_node(node_state::normal, shard_count, rack1);
    auto host4 = topo.add_node(node_state::normal, shard_count, rack2);
    // Room for 100 tablets per shard, so that no node is above 100% utilization.
    for (auto h : {host1, host2, host3, host4}) {
        topo.get_shared_load_stats().set_capacity(h, 100 * shard_count * default_target_tablet_size);
    }

    auto ks_name = add_keyspace(e, {{topo.dc(), 2}}, 16);
    auto table1 = add_table(e, ks_name).get();

    mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
        tablet_map tmap(16);
        for (auto tid : tmap.tablet_ids()) {
            tmap.set_tablet(tid, tablet_info {
                tablet_replica_set {
                    tablet_replica {host1, tests::random::get_int<shard_id>(0, shard_count - 1)},
                    tablet_replica {host2, tests::random::get_int<shard_id>(0, shard_count - 1)},
                }
            });
        }
        tmeta.set_tablet_map(table1, std::move(tmap));
        co_return;
    });

    auto& stm = e.shared_token_metadata().local();

    shared_load_stats& load_stats = topo.get_shared_load_stats();
    load_stats.set_default_tablet_sizes(stm.get());

    rebalance_tablets(e, &load_stats);

    {
        load_sketch load(stm.get());
        load.populate().get();

        for (auto h : {host1, host2, host3, host4}) {
            testlog.debug("Checking host {}", h);
            BOOST_REQUIRE_EQUAL(load.get_avg_tablet_count(h), 4);
            BOOST_REQUIRE_LE(load.get_shard_tablet_count_imbalance(h), 1);
        }
    }
  }).get();
}

SEASTAR_THREAD_TEST_CASE(test_load_balancing_with_asymmetric_node_capacity) {
    do_with_cql_env_thread([](auto& e) {
        topology_builder topo(e);

        auto host1 = topo.add_node(node_state::decommissioning, 8);
        auto host2 = topo.add_node(node_state::normal, 1);
        auto host3 = topo.add_node(node_state::normal, 7);

        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 16);
        auto table1 = add_table(e, ks_name).get();

        mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(16);
            for (auto tid: tmap.tablet_ids()) {
                tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set {
                        tablet_replica {host1, 0},
                    }
              });
            }
            tmeta.set_tablet_map(table1, std::move(tmap));
            co_return;
        });

        auto until_nodes_drained = [] (const migration_plan& plan) {
            return !plan.has_nodes_to_drain();
        };

        auto& stm = e.shared_token_metadata().local();
        topo.get_shared_load_stats().set_default_tablet_sizes(stm.get());

        rebalance_tablets(e, &topo.get_shared_load_stats(), {}, until_nodes_drained);

        {
          load_sketch load(stm.get());
          load.populate().get();

          for (auto h: {host2, host3}) {
              testlog.debug("Checking host {}", h);
              BOOST_REQUIRE_EQUAL(load.get_avg_tablet_count(h), 2); // 16 tablets / 8 shards = 2 tablets / shard
              BOOST_REQUIRE_EQUAL(load.get_shard_tablet_count_imbalance(h), 0);
          }
        }
    }).get();
}

SEASTAR_THREAD_TEST_CASE(test_drain_with_forced_capacity_based_balancing_with_incomplete_data) {
    auto cfg = tablet_cql_test_config();
    cfg.db_config->force_capacity_based_balancing.set(true);

    do_with_cql_env_thread([] (auto& e) {
        scoped_logger_level lb_log("load_balancer", seastar::log_level::debug);
        topology_builder topo(e);

        auto host1 = topo.add_node(node_state::removing, 8);
        e.get_storage_service().local().mark_excluded({host1}).get();
        auto host2 = topo.add_node(node_state::normal, 1);
        auto host3 = topo.add_node(node_state::normal, 7);

        const uint64_t capacity_unit = 100UL * 1024UL * 1024UL * 1024UL;
        topo.get_shared_load_stats().set_capacity(host2, capacity_unit);
        topo.get_shared_load_stats().set_capacity(host3, capacity_unit * 7);

        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 16);
        auto table1 = add_table(e, ks_name).get();

        mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(16);
            for (auto tid: tmap.tablet_ids()) {
                tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set {
                        tablet_replica {host1, 0},
                    }
                });
            }
            tmeta.set_tablet_map(table1, std::move(tmap));
            co_return;
        });

        auto until_nodes_drained = [] (const migration_plan& plan) {
            return !plan.has_nodes_to_drain();
        };

        auto& stm = e.shared_token_metadata().local();

        rebalance_tablets(e, &topo.get_shared_load_stats(), {}, until_nodes_drained);

        load_sketch load(stm.get());
        load.populate().get();

        for (auto h: {host2, host3}) {
            testlog.info("Checking host {}", h);
            BOOST_REQUIRE_EQUAL(load.get_avg_tablet_count(h), 2); // 16 tablets / 8 shards = 2 tablets / shard
            BOOST_REQUIRE_EQUAL(load.get_shard_tablet_count_imbalance(h), 0);
        }
    }, std::move(cfg)).get();
}

SEASTAR_THREAD_TEST_CASE(test_load_balancer_disabling) {
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);
        auto host1 = topo.add_node(node_state::normal, 2);
        topo.add_node(node_state::normal, 2);

        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 16);
        auto table1 = add_table(e, ks_name).get();

        abort_source as;
        auto guard = e.get_raft_group0_client().start_operation(as).get();
        auto& stm = e.shared_token_metadata().local();

        // host1 is loaded and host2 is empty, resulting in an imbalance.
        // host1's shard 0 is loaded and shard 1 is empty, resulting in intra-node imbalance.
        mutate_tablets(e, guard, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(16);
            for (auto tid : tmap.tablet_ids()) {
                tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set {
                        tablet_replica {host1, 0},
                    }
                });
            }
            tmeta.set_tablet_map(table1, std::move(tmap));
            co_return;
        });

        topo.get_shared_load_stats().set_default_tablet_sizes(stm.get());

        {
            auto plan = e.get_tablet_allocator().local().balance_tablets(stm.get(), nullptr, nullptr, topo.get_load_stats()).get();
            BOOST_REQUIRE(!plan.empty());
        }

        // Disable load balancing
        stm.mutate_token_metadata([&] (token_metadata& tm) {
            tm.tablets().set_balancing_enabled(false);
            return make_ready_future<>();
        }).get();

        {
            auto plan = e.get_tablet_allocator().local().balance_tablets(stm.get(), nullptr, nullptr, topo.get_load_stats()).get();
            BOOST_REQUIRE(plan.empty());
        }

        // Check that cloning preserves the setting
        stm.mutate_token_metadata([&] (token_metadata& tm) {
            return make_ready_future<>();
        }).get();

        {
            auto plan = e.get_tablet_allocator().local().balance_tablets(stm.get(), nullptr, nullptr, topo.get_load_stats()).get();
            BOOST_REQUIRE(plan.empty());
        }

        // Enable load balancing back
        stm.mutate_token_metadata([&] (token_metadata& tm) {
            tm.tablets().set_balancing_enabled(true);
            return make_ready_future<>();
        }).get();

        {
            auto plan = e.get_tablet_allocator().local().balance_tablets(stm.get(), nullptr, nullptr, topo.get_load_stats()).get();
            BOOST_REQUIRE(!plan.empty());
        }

        // Check that cloning preserves the setting
        stm.mutate_token_metadata([&] (token_metadata& tm) {
            return make_ready_future<>();
        }).get();

        {
            auto plan = e.get_tablet_allocator().local().balance_tablets(stm.get(), nullptr, nullptr, topo.get_load_stats()).get();
            BOOST_REQUIRE(!plan.empty());
        }
  }).get();
}

SEASTAR_THREAD_TEST_CASE(test_drained_node_is_not_balanced_internally) {
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);
        auto host1 = topo.add_node(node_state::removing, 2);
        topo.add_node(node_state::normal, 2);

        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 16);
        auto table1 = add_table(e, ks_name).get();

        abort_source as;
        auto guard = e.get_raft_group0_client().start_operation(as).get();
        auto& stm = e.shared_token_metadata().local();

        mutate_tablets(e, guard, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(16);
            for (auto tid : tmap.tablet_ids()) {
                tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set {
                        tablet_replica {host1, 0},
                    }
                });
            }
            tmeta.set_tablet_map(table1, std::move(tmap));
            co_return;
        });

        migration_plan plan = e.get_tablet_allocator().local().balance_tablets(stm.get(), nullptr, nullptr, topo.get_load_stats()).get();
        BOOST_REQUIRE(plan.has_nodes_to_drain());
        for (auto&& mig : plan.migrations()) {
            BOOST_REQUIRE(mig.kind != tablet_transition_kind::intranode_migration);
        }
  }).get();
}

SEASTAR_THREAD_TEST_CASE(test_plan_fails_when_removing_last_replica) {
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);
        auto host1 = topo.add_node();

        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 1);
        auto table1 = add_table(e, ks_name).get();

        topo.set_node_state(host1, node_state::removing);

        mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(1);
            for (auto tid : tmap.tablet_ids()) {
                tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set{tablet_replica{host1, 0}}
                });
            }
            tmeta.set_tablet_map(table1, std::move(tmap));
            co_return;
        });

        std::unordered_set<host_id> skiplist = {host1};
        topo.get_shared_load_stats().set_default_tablet_sizes(e.local_token_metadata_ptr());
        BOOST_REQUIRE_THROW(rebalance_tablets(e, &topo.get_shared_load_stats(), skiplist), std::runtime_error);
    }).get();
}

SEASTAR_THREAD_TEST_CASE(test_skiplist_is_ignored_when_draining) {
    // When doing normal load balancing, we can ignore DOWN nodes in the node set
    // and just balance the UP nodes among themselves because it's ok to equalize
    // load in that set.
    // It's dangerous to do that when draining because that can lead to overloading of the UP nodes.
    // In the worst case, we can have only one non-drained node in the UP set, which would receive
    // all the tablets of the drained node, doubling its load.
    // It's safer to let the drain fail/stall.
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);

        auto host1 = topo.add_node(node_state::removing);
        auto host2 = topo.add_node(node_state::normal);
        auto host3 = topo.add_node(node_state::normal);

        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 2);
        auto table1 = add_table(e, ks_name).get();

        mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(2);
            auto tid = tmap.first_tablet();
            tmap.set_tablet(tid, tablet_info {
                tablet_replica_set{tablet_replica{host1, 0}}
            });
            tid = *tmap.next_tablet(tid);
            tmap.set_tablet(tid, tablet_info {
                tablet_replica_set{tablet_replica{host1, 0}}
            });
            tmeta.set_tablet_map(table1, std::move(tmap));
            co_return;
        });

        auto& stm = e.shared_token_metadata().local();
        std::unordered_set<host_id> skiplist = {host2};
        topo.get_shared_load_stats().set_default_tablet_sizes(stm.get());
        rebalance_tablets(e, &topo.get_shared_load_stats(), skiplist);

        {
            load_sketch load(stm.get());
            load.populate().get();

            for (auto h : {host2, host3}) {
                testlog.debug("Checking host {}", h);
                BOOST_REQUIRE_EQUAL(load.get_avg_tablet_count(h), 1);
            }
        }
    }).get();
}

static
void check_tablet_invariants(const tablet_metadata& tmeta) {
    for (const auto& [table, tmap] : tmeta.all_tables_ungrouped()) {
        tmap->for_each_tablet([&](auto tid, const tablet_info& tinfo) -> future<> {
            std::unordered_set<host_id> hosts;
            // Uniqueness of hosts
            for (const auto& replica: tinfo.replicas) {
                auto ret = hosts.insert(replica.host).second;
                if (!ret) {
                    testlog.error("Failed tablet invariant check for tablet {}: {}", tid, tinfo.replicas);
                }
                BOOST_REQUIRE(ret);
            }
            return make_ready_future<>();
        }).get();
    }
}

static
std::vector<host_id>
allocate_replicas_in_racks(const std::vector<endpoint_dc_rack>& racks, int rf,
                           const std::unordered_map<sstring, std::vector<host_id>>& hosts_by_rack) {
    // Choose replicas randomly while loading racks evenly.
    std::vector<host_id> replica_hosts;
    for (int i = 0; i < rf; ++i) {
        auto rack = racks[i % racks.size()];
        auto& rack_hosts = hosts_by_rack.at(rack.rack);
        while (true) {
            auto candidate_host = rack_hosts[tests::random::get_int<shard_id>(0, rack_hosts.size() - 1)];
            if (std::find(replica_hosts.begin(), replica_hosts.end(), candidate_host) == replica_hosts.end()) {
                replica_hosts.push_back(candidate_host);
                break;
            }
        }
    }
    return replica_hosts;
}

SEASTAR_THREAD_TEST_CASE(test_load_balancing_with_random_load) {
  auto do_test_case = [] (const shard_id rf) {
    cql_test_config cfg;
    cfg.need_remote_proxy = true;
    return do_with_cql_env_thread([rf] (auto& e) {
        topology_builder topo(e);
        const int n_hosts = 6;
        auto shard_count = 2;

        // Sanity check just in case someone modifies the caller of this lambda
        // and starts providing RF > n_hosts. In that case, we wouldn't be able
        // to create an RF-rack-valid keyspace.
        SCYLLA_ASSERT(rf <= n_hosts);

        std::vector<host_id> hosts;
        std::unordered_map<sstring, std::vector<host_id>> hosts_by_rack;

        std::vector<endpoint_dc_rack> racks{topo.rack()};
        for (shard_id i = 1; i < rf; ++i) {
            racks.push_back(topo.start_new_rack());
        }

        for (int i = 0; i < n_hosts; ++i) {
            auto rack = racks[(i + 1) % racks.size()];
            auto h = topo.add_node(node_state::normal, shard_count, rack);
            if (i) {
                // Leave the first host empty by making it invisible to allocation algorithm.
                hosts_by_rack[rack.rack].push_back(h);
            }
        }

        auto& stm = e.shared_token_metadata().local();

        size_t total_tablet_count = 0;
        std::vector<sstring> keyspaces;
        size_t tablet_count_bits = 8;
        for (size_t log2_tablets = 0; log2_tablets < tablet_count_bits; ++log2_tablets) {
            if (tests::random::get_bool()) {
                continue;
            }
            auto initial_tablets = 1 << log2_tablets;
            keyspaces.push_back(add_keyspace(e, {{topo.dc(), rf}}, initial_tablets));
            auto table = add_table(e, keyspaces.back()).get();
            mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
                tablet_map tmap = tmeta.get_tablet_map(table).clone();
                for (auto tid : tmap.tablet_ids()) {
                    // Choose replicas randomly while loading racks evenly.
                    std::vector<host_id> replica_hosts = allocate_replicas_in_racks(racks, rf, hosts_by_rack);
                    tablet_replica_set replicas;
                    for (auto h : replica_hosts) {
                        auto shard = tests::random::get_int<shard_id>(0, shard_count - 1);
                        replicas.push_back(tablet_replica {h, shard});
                    }
                    tmap.set_tablet(tid, tablet_info {std::move(replicas)});
                }
                total_tablet_count += tmap.tablet_count();
                tmeta.set_tablet_map(table, std::move(tmap));
                return make_ready_future<>();
            });
        }

        testlog.debug("tablet metadata: {}", stm.get()->tablets());
        testlog.info("Total tablet count: {}, hosts: {}", total_tablet_count, hosts.size());

        check_tablet_invariants(stm.get()->tablets());

        rebalance_tablets(e);

        check_tablet_invariants(stm.get()->tablets());

        {
            load_sketch load(stm.get());
            load.populate().get();

            min_max_tracker<unsigned> min_max_load;
            for (auto h: hosts) {
                auto l = load.get_avg_tablet_count(h);
                testlog.info("Load on host {}: {}", h, l);
                min_max_load.update(l);
                BOOST_REQUIRE_LE(load.get_shard_tablet_count_imbalance(h), 1);
            }

            testlog.debug("tablet metadata: {}", stm.get()->tablets());
            testlog.debug("Min load: {}, max load: {}", min_max_load.min(), min_max_load.max());

//          FIXME: The algorithm cannot achieve balance in all cases yet, so we only check that it stops.
//          For example, if we have an overloaded node in one rack and target underloaded node in a different rack,
//          we won't be able to reduce the load gap by moving tablets between the two. We have to balance the overloaded
//          rack first, which is unconstrained.
//          Uncomment the following line when the algorithm is improved.
//          BOOST_REQUIRE(min_max_load.max() - min_max_load.min() <= 1);
        }

        seastar::parallel_for_each(keyspaces, [&] (const sstring& ks) {
            return e.execute_cql(fmt::format("DROP KEYSPACE {}", ks)).discard_result();
        }).get();
    }, std::move(cfg));
  };

  const int test_case_number = 13;
  for (int i = 0; i < test_case_number; ++i) {
    const shard_id rf = tests::random::get_int<shard_id>(2, 4);
    testlog.info("{}: Starting test case {} for RF={}", std::source_location::current().function_name(), i + 1, rf);
    do_test_case(rf).get();
  }
}

// Adds a table of `tablet_count` single-replica tablets: tablet i on replica_of(i), with the
// reported size size_of(i), and in the transition transition_of(i) if that is given.
static table_id add_placed_table(cql_test_env& e, topology_builder& topo, size_t tablet_count,
        std::function<tablet_replica(size_t)> replica_of, std::function<uint64_t(size_t)> size_of,
        std::function<std::optional<tablet_transition_info>(size_t)> transition_of = {}) {
    auto& load_stats = topo.get_shared_load_stats();
    auto ks = add_keyspace(e, {{topo.dc(), 1}}, tablet_count);
    auto table = add_table(e, ks).get();
    uint64_t table_size = 0;
    mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
        tablet_map tmap = tmeta.get_tablet_map(table).clone();
        for (auto tid : tmap.tablet_ids()) {
            const size_t i = tid.value();
            const auto replica = replica_of(i);
            load_stats.set_tablet_size(replica.host, range_based_tablet_id{table, tmap.get_token_range(tid)}, size_of(i));
            table_size += size_of(i);
            tmap.set_tablet(tid, tablet_info{tablet_replica_set{replica}});
            if (transition_of) {
                if (auto tr = transition_of(i)) {
                    tmap.set_tablet_transition_info(tid, std::move(*tr));
                }
            }
        }
        tmeta.set_tablet_map(table, std::move(tmap));
        co_return;
    });
    load_stats.set_size(table, table_size);
    return table;
}

// A configuration which selects the pressure engine.
static cql_test_config pressure_engine_test_config() {
    cql_test_config cfg;
    cfg.db_config->enforce_rack_list(true);
    cfg.db_config->tablet_load_balancer_algorithm("pressure");
    return cfg;
}

// Runs the pressure engine on two racks with one empty node each, two tables
// with RF=2 and uneven tablet sizes. With enforce_rack_list the planner works per rack,
// with one replica per tablet in scope.
//
// Checks that no plan has conflicting migrations, puts two replicas of a tablet on one
// node or moves one across racks, that intra-node migrations are used exactly for moves
// within a node, and that the rounds converge to per-shard table balance.
SEASTAR_THREAD_TEST_CASE(test_load_balancing_with_pressure_engine) {
    auto cfg = pressure_engine_test_config();
    do_with_cql_env_thread([&] (cql_test_env& e) {
        topology_builder topo(e);
        auto& stm = e.shared_token_metadata().local();
        auto& load_stats = topo.get_shared_load_stats();

        constexpr unsigned shard_count = 2;
        constexpr uint64_t gib = uint64_t(1) << 30;
        constexpr uint64_t capacity = 200 * gib;
        constexpr unsigned nodes_per_rack = 3;
        const std::vector<endpoint_dc_rack> racks{topo.rack(), topo.start_new_rack()};

        std::vector<host_id> hosts;
        std::unordered_map<host_id, sstring> rack_of;
        std::vector<std::vector<host_id>> loaded(racks.size()); // the first two nodes of each rack
        for (size_t r = 0; r < racks.size(); ++r) {
            for (unsigned i = 0; i < nodes_per_rack; ++i) {
                auto h = topo.add_node(node_state::normal, shard_count, racks[r]);
                load_stats.set_capacity(h, capacity);
                hosts.push_back(h);
                rack_of[h] = racks[r].rack;
                if (i + 1 < nodes_per_rack) {
                    loaded[r].push_back(h);
                }
            }
        }

        std::vector<table_id> tables;
        for (int tablet_count : {32, 8}) {
            auto ks = add_keyspace(e, {{topo.dc(), int(racks.size())}}, tablet_count);
            auto table = add_table(e, ks).get();
            tables.push_back(table);
            mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
                tablet_map tmap = tmeta.get_tablet_map(table).clone();
                for (auto tid : tmap.tablet_ids()) {
                    const size_t i = tid.value();
                    tablet_replica_set replicas;
                    for (const auto& rack_hosts : loaded) {
                        replicas.push_back(tablet_replica{rack_hosts[i % rack_hosts.size()], shard_id((i / 2) % shard_count)});
                    }
                    const range_based_tablet_id rb_tid{table, tmap.get_token_range(tid)};
                    for (const auto& r : replicas) {
                        load_stats.set_tablet_size(r.host, rb_tid, (3 + i % 4) * gib);
                    }
                    tmap.set_tablet(tid, tablet_info{std::move(replicas)});
                }
                tmeta.set_tablet_map(table, std::move(tmap));
                co_return;
            });
            load_stats.set_size(table, tablet_count * 9 * gib / 2);
        }

        size_t migrations = 0;
        size_t rounds = 0;
        auto check_plan = [&] (const migration_plan& plan) {
            auto tm = stm.get();
            std::unordered_set<global_tablet_id> scheduled;
            for (const auto& mig : plan.migrations()) {
                BOOST_REQUIRE(scheduled.insert(mig.tablet).second);
                BOOST_REQUIRE(mig.src && mig.dst);
                BOOST_REQUIRE_EQUAL(mig.kind == tablet_transition_kind::intranode_migration, mig.src->host == mig.dst->host);
                if (mig.src->host != mig.dst->host) {
                    BOOST_REQUIRE_EQUAL(rack_of.at(mig.src->host), rack_of.at(mig.dst->host));
                    const auto& ti = tm->tablets().get_tablet_map(mig.tablet.table).get_tablet_info(mig.tablet.tablet);
                    for (const auto& r : ti.replicas) {
                        BOOST_REQUIRE(r.host != mig.dst->host);
                    }
                }
                ++migrations;
            }
            ++rounds;
            return false;
        };
        auto& lb_stats = *e.get_tablet_allocator().local().stats().for_dc(topo.dc());
        const auto engine_plans = lb_stats.engine_plans;
        rebalance_tablets(e, &load_stats, {}, check_plan);
        testlog.info("{} migrations in {} rounds", migrations, rounds);
        BOOST_REQUIRE_GT(migrations, 0);
        BOOST_REQUIRE_GT(lb_stats.engine_plans, engine_plans);

        auto tm = stm.get();
        check_tablet_invariants(tm->tablets());

        // Per-shard table balance: each replica counts once, shards have equal capacity.
        const size_t total_shards = hosts.size() * shard_count;
        std::unordered_map<host_id, uint64_t> used;
        for (auto table : tables) {
            const auto& tmap = tm->tablets().get_tablet_map(table);
            std::map<tablet_replica, size_t> count;
            tmap.for_each_tablet([&] (tablet_id tid, const tablet_info& ti) -> future<> {
                const range_based_tablet_id rb_tid{table, tmap.get_token_range(tid)};
                for (const auto& r : ti.replicas) {
                    count[r]++;
                    used[r.host] += load_stats.stats.get_tablet_size(r.host, rb_tid).value();
                }
                return make_ready_future<>();
            }).get();
            const size_t replicas = tmap.tablet_count() * racks.size();
            const size_t lo = replicas / total_shards;
            const size_t hi = (replicas + total_shards - 1) / total_shards;
            for (auto h : hosts) {
                for (shard_id s = 0; s < shard_count; ++s) {
                    auto c = count[tablet_replica{h, s}];
                    testlog.info("table {} shard {}:{}: {} tablets, fair share [{}, {}]", table, h, s, c, lo, hi);
                    BOOST_REQUIRE_GE(c, lo);
                    BOOST_REQUIRE_LE(c, hi);
                }
            }
        }

        min_max_tracker<double> util;
        for (auto h : hosts) {
            util.update(double(used[h]) / capacity);
        }
        testlog.info("Node utilization: min {:.4f}, max {:.4f}", util.min(), util.max());
        BOOST_REQUIRE_LE(util.max() - util.min(), 0.1);
    }, std::move(cfg)).get();
}

// The size-based planner balances instead of the selected pressure engine: with
// capacity-based balancing, where a node's load is a tablet count and not bytes, and
// without enforce_rack_list, where a planning scope can be a whole DC.
static void do_test_pressure_engine_not_used(bool capacity_based, bool enforce_rack_list) {
    testlog.info("capacity_based={}, enforce_rack_list={}", capacity_based, enforce_rack_list);
    cql_test_config cfg;
    cfg.db_config->tablet_load_balancer_algorithm("pressure");
    cfg.db_config->enforce_rack_list.set(bool(enforce_rack_list));
    cfg.db_config->force_capacity_based_balancing.set(bool(capacity_based));
    do_with_cql_env_thread([&] (cql_test_env& e) {
        topology_builder topo(e);
        auto& load_stats = topo.get_shared_load_stats();
        constexpr unsigned shard_count = 2;
        auto h1 = topo.add_node(node_state::normal, shard_count);
        load_stats.set_capacity(h1, 100 * default_target_tablet_size);
        auto ks = add_keyspace(e, {{topo.dc(), 1}}, 16);
        auto table = add_table(e, ks).get();
        // Byte-based balancing needs the size of every tablet.
        {
            auto tm = e.shared_token_metadata().local().get();
            const auto& tmap = tm->tablets().get_tablet_map(table);
            for (auto tid : tmap.tablet_ids()) {
                load_stats.set_tablet_size(h1, range_based_tablet_id{table, tmap.get_token_range(tid)}, default_target_tablet_size);
            }
            load_stats.set_size(table, tmap.tablet_count() * default_target_tablet_size);
        }
        auto h2 = topo.add_node(node_state::normal, shard_count);
        load_stats.set_capacity(h2, 100 * default_target_tablet_size);

        auto& lb_stats = *e.get_tablet_allocator().local().stats().for_dc(topo.dc());
        const auto engine_plans = lb_stats.engine_plans;
        rebalance_tablets(e, &load_stats);
        BOOST_REQUIRE_EQUAL(lb_stats.engine_plans, engine_plans);

        size_t on_h2 = 0;
        auto tm = e.shared_token_metadata().local().get();
        tm->tablets().get_tablet_map(table).for_each_tablet([&] (tablet_id, const tablet_info& ti) -> future<> {
            on_h2 += std::ranges::count(ti.replicas, h2, &tablet_replica::host);
            return make_ready_future<>();
        }).get();
        BOOST_REQUIRE_EQUAL(on_h2, 8);
    }, std::move(cfg)).get();
}

SEASTAR_THREAD_TEST_CASE(test_pressure_engine_not_used_with_capacity_based_balancing) {
    do_test_pressure_engine_not_used(true, true);
}

SEASTAR_THREAD_TEST_CASE(test_pressure_engine_not_used_without_enforce_rack_list) {
    do_test_pressure_engine_not_used(false, false);
}

// A rack whose disks are balanced, while one shard holds almost all the tablets of a
// small table: 61 of its 64, where the fair share of a shard is 4. A big table fills the
// nodes to 72%, 8 tablets on every shard. The crowded shard has less of the big table, by
// what the small tablets its node has more than the other nodes count for, so the nodes
// start with the same load and bytes ask for no move. The small tablets are either far
// below minimal_tablet_size_for_balancing, which the engine does not apply, or above it.
//
// Checks that the small table is spread to its fair share on every shard with the fewest
// migrations, which move only its own tablets, and that in every round the utilization of
// each node stays within tablet_load_balancer_utilization_tolerance of the mean.
static void do_test_engine_spreads_table_crowded_on_one_shard(uint64_t small_tablet_size) {
    testlog.info("small_tablet_size={}", small_tablet_size);
    auto cfg = pressure_engine_test_config();
    do_with_cql_env_thread([&] (cql_test_env& e) {
        topology_builder topo(e);
        auto& stm = e.shared_token_metadata().local();
        auto& load_stats = topo.get_shared_load_stats();
        const auto& db_cfg = e.local_db().get_config();

        constexpr unsigned node_count = 4;
        constexpr unsigned shard_count = 4;
        constexpr unsigned total_shards = node_count * shard_count;
        constexpr size_t big_tablet_count = 128;
        constexpr size_t small_tablet_count = 64;
        constexpr size_t crowded = small_tablet_count - (node_count - 1); // on shard 0 of the first node
        constexpr uint64_t gib = uint64_t(1) << 30;
        constexpr uint64_t capacity = 200 * gib;

        std::vector<host_id> hosts;
        for (unsigned i = 0; i < node_count; ++i) {
            hosts.push_back(topo.add_node(node_state::normal, shard_count));
            load_stats.set_capacity(hosts.back(), capacity);
        }

        // Creates a table with one replica per tablet, placed and sized by tablet index.

        // The first node has `crowded - 1` small tablets more than the other nodes; one of
        // the big tablets of the crowded shard is smaller by their size.
        const auto big = add_placed_table(e, topo, big_tablet_count, [&] (size_t i) {
            const unsigned shard = i % total_shards;
            return tablet_replica{hosts[shard / shard_count], shard_id(shard % shard_count)};
        }, [&] (size_t i) {
            // 3, 4, 5 and 6 GiB, twice on every shard: 36 GiB.
            const uint64_t size = (3 + (i / total_shards) % 4) * gib;
            return i == big_tablet_count - total_shards ? size - (crowded - 1) * small_tablet_size : size;
        });
        const auto small = add_placed_table(e, topo, small_tablet_count, [&] (size_t i) {
            return tablet_replica{hosts[i < node_count - 1 ? i + 1 : 0], shard_id(0)};
        }, [&] (size_t) {
            return small_tablet_size;
        });

        auto per_shard = [&] (table_id table) {
            std::map<tablet_replica, size_t> count;
            const auto tm = stm.get();
            const auto& tmap = tm->tablets().get_tablet_map(table);
            for (auto tid : tmap.tablet_ids()) {
                for (const auto& r : tmap.get_tablet_info(tid).replicas) {
                    count[r]++;
                }
            }
            return count;
        };
        // The bytes on every node.
        auto node_bytes = [&] {
            std::unordered_map<host_id, uint64_t> used;
            const auto tm = stm.get();
            for (auto table : {big, small}) {
                const auto& tmap = tm->tablets().get_tablet_map(table);
                for (auto tid : tmap.tablet_ids()) {
                    const range_based_tablet_id rb_tid{table, tmap.get_token_range(tid)};
                    for (const auto& r : tmap.get_tablet_info(tid).replicas) {
                        used[r.host] += load_stats.stats.get_tablet_size(r.host, rb_tid).value();
                    }
                }
            }
            std::vector<uint64_t> bytes;
            for (auto h : hosts) {
                bytes.push_back(used[h]);
            }
            return bytes;
        };
        // How far the utilization of a node is from the mean, at most.
        auto utilization_deviation = [&] {
            const auto used = node_bytes();
            const double mean = double(std::accumulate(used.begin(), used.end(), uint64_t(0))) / (double(capacity) * node_count);
            double deviation = 0;
            for (auto bytes : used) {
                deviation = std::max(deviation, std::abs(double(bytes) / capacity - mean));
            }
            return deviation;
        };

        const auto crowded_shard = tablet_replica{hosts[0], shard_id(0)};
        BOOST_REQUIRE_EQUAL(per_shard(small)[crowded_shard], crowded);
        // The nodes hold the same bytes.
        const auto start_bytes = node_bytes();
        for (auto bytes : start_bytes) {
            BOOST_REQUIRE_EQUAL(bytes, start_bytes.front());
        }

        const double tolerance = db_cfg.tablet_load_balancer_utilization_tolerance();
        std::unordered_set<global_tablet_id> moved;
        size_t rounds = 0;
        double max_deviation = 0;
        // Called with every plan before it is applied, so the first call sees the start.
        auto check_round = [&] (const migration_plan& plan) {
            for (const auto& mig : plan.migrations()) {
                BOOST_REQUIRE_EQUAL(mig.tablet.table, small);
                // No tablet is moved twice.
                BOOST_REQUIRE(moved.insert(mig.tablet).second);
            }
            const double deviation = utilization_deviation();
            max_deviation = std::max(max_deviation, deviation);
            BOOST_REQUIRE_LE(deviation, tolerance);
            ++rounds;
            return false;
        };
        auto& lb_stats = *e.get_tablet_allocator().local().stats().for_dc(topo.dc());
        const auto engine_plans = lb_stats.engine_plans;
        rebalance_tablets(e, &load_stats, {}, check_round);

        const double end_deviation = utilization_deviation();
        testlog.info("{} migrations in {} rounds; node utilization from the mean: at most {:.4f}, at the end {:.4f}",
                moved.size(), rounds, std::max(max_deviation, end_deviation), end_deviation);

        auto small_count = per_shard(small);
        auto big_count = per_shard(big);
        for (auto h : hosts) {
            for (shard_id s = 0; s < shard_count; ++s) {
                const tablet_replica shard{h, s};
                BOOST_REQUIRE_EQUAL(small_count[shard], small_tablet_count / total_shards);
                BOOST_REQUIRE_EQUAL(big_count[shard], big_tablet_count / total_shards);
            }
        }
        // The crowded shard gives away all but its share, and nothing else moves.
        BOOST_REQUIRE_EQUAL(moved.size(), crowded - small_tablet_count / total_shards);
        BOOST_REQUIRE_LE(end_deviation, tolerance);
        BOOST_REQUIRE_GT(lb_stats.engine_plans, engine_plans);
    }, std::move(cfg)).get();
}

SEASTAR_THREAD_TEST_CASE(test_engine_spreads_table_crowded_on_one_shard) {
    constexpr uint64_t mib = uint64_t(1) << 20;
    for (uint64_t small_tablet_size : {1 * mib, 64 * mib}) {
        do_test_engine_spreads_table_crowded_on_one_shard(small_tablet_size);
    }
}

// Two nodes with small disks and 1 MiB tablets: table x has all its 64 tablets on the first
// node, table y is at its fair share. Counted at minimal_tablet_size_for_balancing, the
// tablets would fill both disks past critical_disk_utilization_level and no destination
// would be allowed. The engine takes the reported sizes, so the nodes are about 10% full.
//
// Checks that the engine spreads table x to its fair share on every shard.
SEASTAR_THREAD_TEST_CASE(test_engine_uses_reported_tablet_sizes) {
    auto cfg = pressure_engine_test_config();
    do_with_cql_env_thread([&] (cql_test_env& e) {
        topology_builder topo(e);
        auto& stm = e.shared_token_metadata().local();
        auto& load_stats = topo.get_shared_load_stats();
        const auto& db_cfg = e.local_db().get_config();

        constexpr unsigned shard_count = 2;
        constexpr size_t tablet_count = 64;
        constexpr uint64_t mib = uint64_t(1) << 20;
        constexpr uint64_t tablet_size = 1 * mib;
        constexpr uint64_t capacity = 1024 * mib;
        // As the size-based planner counts them, one table on one node would not fit.
        BOOST_REQUIRE_GT(tablet_count * db_cfg.minimal_tablet_size_for_balancing(),
                uint64_t(capacity * db_cfg.critical_disk_utilization_level()));

        std::vector<host_id> hosts;
        for (unsigned i = 0; i < 2; ++i) {
            hosts.push_back(topo.add_node(node_state::normal, shard_count));
            load_stats.set_capacity(hosts.back(), capacity);
        }

        auto size_of = [&] (size_t) { return tablet_size; };
        const auto x = add_placed_table(e, topo, tablet_count, [&] (size_t) {
            return tablet_replica{hosts[0], shard_id(0)};
        }, size_of);
        const auto y = add_placed_table(e, topo, tablet_count, [&] (size_t i) {
            return tablet_replica{hosts[i % 2], shard_id(i / 2 % shard_count)};
        }, size_of);

        auto& lb_stats = *e.get_tablet_allocator().local().stats().for_dc(topo.dc());
        const auto engine_plans = lb_stats.engine_plans;
        rebalance_tablets(e, &load_stats);
        BOOST_REQUIRE_GT(lb_stats.engine_plans, engine_plans);

        const auto tm = stm.get();
        for (auto table : {x, y}) {
            std::map<tablet_replica, size_t> count;
            const auto& tmap = tm->tablets().get_tablet_map(table);
            for (auto tid : tmap.tablet_ids()) {
                for (const auto& r : tmap.get_tablet_info(tid).replicas) {
                    count[r]++;
                }
            }
            for (auto h : hosts) {
                for (shard_id s = 0; s < shard_count; ++s) {
                    const tablet_replica shard{h, s};
                    BOOST_REQUIRE_EQUAL(count[shard], tablet_count / (2 * shard_count));
                }
            }
        }
    }, std::move(cfg)).get();
}

// Two 100 GiB nodes. Table x has 8 tablets of 8.5 GiB on the first node, table y 8 tablets of
// 10 GiB on the second. Table x wants half of its tablets on the second node, which holds
// 80 GiB, and one more x tablet there would make it 88.5% full.
//
// With in_flight, one x tablet is already migrating to the second node. It counts there, so
// the node counts as 88.5% full, and another x tablet would take it to 97%, past a critical
// utilization of 95%: no migration to it may be planned. Without the migration in flight, or
// with a critical utilization of 100%, the move is planned. The safety threshold is at its
// maximum, and the utilization tolerance wide, so that only the critical level stops it.
static void do_test_engine_counts_inbound_migrations(bool in_flight, float critical) {
    auto cfg = pressure_engine_test_config();
    cfg.db_config->tablet_load_balancer_safety_threshold(0.99);
    cfg.db_config->tablet_load_balancer_utilization_tolerance(0.9);
    cfg.db_config->critical_disk_utilization_level(critical);
    do_with_cql_env_thread([&] (cql_test_env& e) {
        topology_builder topo(e);
        auto& stm = e.shared_token_metadata().local();
        auto& load_stats = topo.get_shared_load_stats();

        constexpr uint64_t gib = uint64_t(1) << 30;
        constexpr size_t tablet_count = 8;
        const host_id h1 = topo.add_node(node_state::normal, 2);
        const host_id h2 = topo.add_node(node_state::normal, 2);
        for (auto h : {h1, h2}) {
            load_stats.set_capacity(h, 100 * gib);
        }

        auto migrating_to_h2 = [&] (size_t i) -> std::optional<tablet_transition_info> {
            if (!in_flight || i != 0) {
                return std::nullopt;
            }
            const tablet_replica dst{h2, 0};
            return tablet_transition_info{tablet_transition_stage::streaming, tablet_transition_kind::migration,
                                          tablet_replica_set{dst}, dst};
        };
        add_placed_table(e, topo, tablet_count, [&] (size_t i) { return tablet_replica{h1, shard_id(i % 2)}; },
                         [&] (size_t) { return 17 * gib / 2; }, migrating_to_h2);
        add_placed_table(e, topo, tablet_count, [&] (size_t i) { return tablet_replica{h2, shard_id(i % 2)}; },
                         [&] (size_t) { return 10 * gib; });

        auto& talloc = e.get_tablet_allocator().local();
        auto& lb_stats = *talloc.stats().for_dc(topo.dc());
        const auto engine_plans = lb_stats.engine_plans;
        auto& topology = e.get_topology_state_machine().local()._topology;
        auto& sys_ks = e.get_system_keyspace().local();
        auto plan = talloc.balance_tablets(stm.get(), &topology, &sys_ks, load_stats.get()).get();
        BOOST_REQUIRE_GT(lb_stats.engine_plans, engine_plans);

        const auto to_h2 = std::ranges::count_if(plan.migrations(), [&] (const auto& mig) {
            return mig.dst->host == h2;
        });
        if (in_flight && critical < 1) {
            BOOST_REQUIRE_EQUAL(to_h2, 0);
        } else {
            BOOST_REQUIRE_GE(to_h2, 1);
        }
    }, std::move(cfg)).get();
}

SEASTAR_THREAD_TEST_CASE(test_engine_counts_inbound_migrations_toward_critical) {
    do_test_engine_counts_inbound_migrations(false, 0.95);
    do_test_engine_counts_inbound_migrations(true, 0.95);
    do_test_engine_counts_inbound_migrations(true, 1.0);
}

// What the load stats show of the replica leaving the second node.
enum class leaving_report {
    size,           // its size, as until cleanup
    other_files,    // no size, and the effective capacity is lower by it, as in cleanup
    nothing,        // no size, and the effective capacity is not lower by it, as once the data is deleted
};

// Two 100 GiB nodes. Table x has 8 tablets of 8.5 GiB on the first node, table y 8 tablets of
// 10 GiB on the second, one of which is migrating to the first. The node loads count the
// migration as done, so the second node counts as 70% full, and one x tablet would make it
// 78.5%. But it keeps the migrating tablet until cleanup, so its disk would be 88.5% full,
// past a critical utilization of 85%: no migration to it may be planned. With a critical
// utilization of 100%, the move is planned. The allocator adds the leaving replica while
// the load stats report its size, in any stage, since the stats may be older than the
// stage. Once they stop, the effective capacity no longer counts the tablet, and the node's
// other files do: the disk would still be 88.5% full, so the move is planned below a
// critical utilization of 90%, but not of 85%. If the stats show neither, the disk would be
// 78.5% full, and the move is planned with a critical utilization of 80%. Counting the
// tablet at the default tablet size instead would block it.
static void do_test_engine_counts_outbound_migrations(float critical, tablet_transition_stage stage, leaving_report report, bool planned) {
    auto cfg = pressure_engine_test_config();
    cfg.db_config->tablet_load_balancer_safety_threshold(0.99);
    cfg.db_config->tablet_load_balancer_utilization_tolerance(0.9);
    cfg.db_config->critical_disk_utilization_level(critical);
    do_with_cql_env_thread([&] (cql_test_env& e) {
        topology_builder topo(e);
        auto& stm = e.shared_token_metadata().local();
        auto& load_stats = topo.get_shared_load_stats();

        constexpr uint64_t gib = uint64_t(1) << 30;
        constexpr size_t tablet_count = 8;
        const host_id h1 = topo.add_node(node_state::normal, 2);
        const host_id h2 = topo.add_node(node_state::normal, 2);
        for (auto h : {h1, h2}) {
            load_stats.set_capacity(h, 100 * gib);
        }

        auto migrating_to_h1 = [&] (size_t i) -> std::optional<tablet_transition_info> {
            if (i != 0) {
                return std::nullopt;
            }
            const tablet_replica dst{h1, 0};
            return tablet_transition_info{stage, tablet_transition_kind::migration, tablet_replica_set{dst}, dst};
        };
        add_placed_table(e, topo, tablet_count, [&] (size_t i) { return tablet_replica{h1, shard_id(i % 2)}; },
                         [&] (size_t) { return 17 * gib / 2; });
        const auto y = add_placed_table(e, topo, tablet_count, [&] (size_t i) { return tablet_replica{h2, shard_id(i % 2)}; },
                         [&] (size_t) { return 10 * gib; }, migrating_to_h1);
        if (report != leaving_report::size) {
            const range_based_tablet_id migrating{y, stm.get()->tablets().get_tablet_map(y).get_token_range(tablet_id(0))};
            load_stats.stats.tablet_stats[h2].tablet_sizes[y].erase(migrating.range);
            load_stats.set_tablet_size(h1, migrating, 10 * gib);
            if (report == leaving_report::other_files) {
                load_stats.stats.tablet_stats[h2].effective_capacity = 90 * gib;
            }
        }

        auto& talloc = e.get_tablet_allocator().local();
        auto& lb_stats = *talloc.stats().for_dc(topo.dc());
        const auto engine_plans = lb_stats.engine_plans;
        auto& topology = e.get_topology_state_machine().local()._topology;
        auto& sys_ks = e.get_system_keyspace().local();
        auto plan = talloc.balance_tablets(stm.get(), &topology, &sys_ks, load_stats.get()).get();
        BOOST_REQUIRE_GT(lb_stats.engine_plans, engine_plans);

        const auto to_h2 = std::ranges::count_if(plan.migrations(), [&] (const auto& mig) {
            return mig.dst->host == h2;
        });
        if (planned) {
            BOOST_REQUIRE_GE(to_h2, 1);
        } else {
            BOOST_REQUIRE_EQUAL(to_h2, 0);
        }
    }, std::move(cfg)).get();
}

SEASTAR_THREAD_TEST_CASE(test_engine_counts_outbound_migrations_toward_critical) {
    do_test_engine_counts_outbound_migrations(0.85, tablet_transition_stage::streaming, leaving_report::size, false);
    do_test_engine_counts_outbound_migrations(1.0, tablet_transition_stage::streaming, leaving_report::size, true);
    do_test_engine_counts_outbound_migrations(0.85, tablet_transition_stage::cleanup, leaving_report::size, false);
    do_test_engine_counts_outbound_migrations(0.85, tablet_transition_stage::cleanup, leaving_report::other_files, false);
    do_test_engine_counts_outbound_migrations(0.9, tablet_transition_stage::cleanup, leaving_report::other_files, true);
    do_test_engine_counts_outbound_migrations(0.8, tablet_transition_stage::cleanup, leaving_report::nothing, true);
}

// One 100 GiB node with two shards. Table x has 8 tablets of 8.5 GiB on another node, table
// y 8 tablets of 10 GiB on this one, so one x tablet would make it 88.5% full, below a
// critical utilization of 90%. One y tablet moves between the node's shards. The move
// hard-links the sstables, but from write_both_read_new on both shards may report the
// tablet, and the effective capacity counts it twice. The load stats do not tell whether
// both did, so the allocator counts the tablet once more to the end of the move, and the
// node would be 98.5% full: nothing is planned to it. While the tablet streams, only the
// leaving shard reports it, and the move is planned.
static void do_test_engine_counts_intranode_migrations(tablet_transition_stage stage) {
    auto cfg = pressure_engine_test_config();
    cfg.db_config->tablet_load_balancer_safety_threshold(0.99);
    cfg.db_config->tablet_load_balancer_utilization_tolerance(0.9);
    cfg.db_config->critical_disk_utilization_level(0.9);
    do_with_cql_env_thread([&] (cql_test_env& e) {
        topology_builder topo(e);
        auto& stm = e.shared_token_metadata().local();
        auto& load_stats = topo.get_shared_load_stats();

        constexpr uint64_t gib = uint64_t(1) << 30;
        constexpr size_t tablet_count = 8;
        const host_id h1 = topo.add_node(node_state::normal, 2);
        const host_id h2 = topo.add_node(node_state::normal, 2);
        for (auto h : {h1, h2}) {
            load_stats.set_capacity(h, 100 * gib);
        }

        auto moving_to_shard_1 = [&] (size_t i) -> std::optional<tablet_transition_info> {
            if (i != 0) {
                return std::nullopt;
            }
            const tablet_replica dst{h2, 1};
            return tablet_transition_info{stage, tablet_transition_kind::intranode_migration, tablet_replica_set{dst}, dst};
        };
        add_placed_table(e, topo, tablet_count, [&] (size_t i) { return tablet_replica{h1, shard_id(i % 2)}; },
                         [&] (size_t) { return 17 * gib / 2; });
        add_placed_table(e, topo, tablet_count, [&] (size_t i) { return tablet_replica{h2, shard_id(i % 2)}; },
                         [&] (size_t) { return 10 * gib; }, moving_to_shard_1);

        auto& talloc = e.get_tablet_allocator().local();
        auto& lb_stats = *talloc.stats().for_dc(topo.dc());
        const auto engine_plans = lb_stats.engine_plans;
        auto& topology = e.get_topology_state_machine().local()._topology;
        auto& sys_ks = e.get_system_keyspace().local();
        auto plan = talloc.balance_tablets(stm.get(), &topology, &sys_ks, load_stats.get()).get();
        BOOST_REQUIRE_GT(lb_stats.engine_plans, engine_plans);

        const auto to_h2 = std::ranges::count_if(plan.migrations(), [&] (const auto& mig) {
            return mig.dst->host == h2 && mig.src->host != h2;
        });
        if (stage != tablet_transition_stage::streaming) {
            BOOST_REQUIRE_EQUAL(to_h2, 0);
        } else {
            BOOST_REQUIRE_GE(to_h2, 1);
        }
    }, std::move(cfg)).get();
}

SEASTAR_THREAD_TEST_CASE(test_engine_counts_intranode_migrations_toward_critical) {
    do_test_engine_counts_intranode_migrations(tablet_transition_stage::streaming);
    do_test_engine_counts_intranode_migrations(tablet_transition_stage::write_both_read_new);
    do_test_engine_counts_intranode_migrations(tablet_transition_stage::use_new);
    do_test_engine_counts_intranode_migrations(tablet_transition_stage::cleanup);
    do_test_engine_counts_intranode_migrations(tablet_transition_stage::end_migration);
}

// Two 100 MiB nodes with two shards each. Table x has 8 tablets of 8.5 MiB on the first node,
// table y 8 tablets of 10 MiB on the second, so one x tablet would make the second node 88.5%
// full, below a critical utilization of 95%, and the move is planned. With a raw disk of 300
// MiB, the second node has 200 MiB of other files, and its disk would be 96.2% full: no move
// to it is planned. Nor is one when the second node reports its disk above the critical
// utilization.
enum class disk_report { plain, other_files, critical };

static void do_test_engine_counts_disk_reports(disk_report report) {
    auto cfg = pressure_engine_test_config();
    cfg.db_config->tablet_load_balancer_safety_threshold(0.99);
    cfg.db_config->tablet_load_balancer_utilization_tolerance(0.9);
    cfg.db_config->critical_disk_utilization_level(0.95);
    do_with_cql_env_thread([&] (cql_test_env& e) {
        topology_builder topo(e);
        auto& stm = e.shared_token_metadata().local();
        auto& load_stats = topo.get_shared_load_stats();

        constexpr uint64_t mib = uint64_t(1) << 20;
        constexpr size_t tablet_count = 8;
        const host_id h1 = topo.add_node(node_state::normal, 2);
        const host_id h2 = topo.add_node(node_state::normal, 2);
        for (auto h : {h1, h2}) {
            load_stats.set_capacity(h, 100 * mib);
        }
        if (report == disk_report::other_files) {
            load_stats.stats.capacity[h2] = 300 * mib;
        }
        if (report == disk_report::critical) {
            load_stats.stats.critical_disk_utilization[h2] = true;
        }
        add_placed_table(e, topo, tablet_count, [&] (size_t i) { return tablet_replica{h1, shard_id(i % 2)}; },
                         [&] (size_t) { return 17 * mib / 2; });
        add_placed_table(e, topo, tablet_count, [&] (size_t i) { return tablet_replica{h2, shard_id(i % 2)}; },
                         [&] (size_t) { return 10 * mib; });

        auto& talloc = e.get_tablet_allocator().local();
        auto& lb_stats = *talloc.stats().for_dc(topo.dc());
        const auto engine_plans = lb_stats.engine_plans;
        auto& topology = e.get_topology_state_machine().local()._topology;
        auto& sys_ks = e.get_system_keyspace().local();
        auto plan = talloc.balance_tablets(stm.get(), &topology, &sys_ks, load_stats.get()).get();
        BOOST_REQUIRE_GT(lb_stats.engine_plans, engine_plans);

        const auto to_h2 = std::ranges::count_if(plan.migrations(), [&] (const auto& mig) {
            return mig.dst->host == h2;
        });
        if (report == disk_report::plain) {
            BOOST_REQUIRE_GE(to_h2, 1);
        } else {
            BOOST_REQUIRE_EQUAL(to_h2, 0);
        }
    }, std::move(cfg)).get();
}

SEASTAR_THREAD_TEST_CASE(test_engine_counts_disk_reports_toward_critical) {
    do_test_engine_counts_disk_reports(disk_report::plain);
    do_test_engine_counts_disk_reports(disk_report::other_files);
    do_test_engine_counts_disk_reports(disk_report::critical);
}

// Drives the engine directly (sblb::make_plan()), round by round with its moves applied:
// a rack of nodes with capacities, two shards each, and single-replica tablets.
namespace {

struct engine_rack {
    struct tablet {
        table_id table;
        tablet_id id;
        uint64_t size;
        unsigned node;
        unsigned shard;
        bool movable = true; // false: counted, but not offered to the engine
        uint32_t count = 1;  // 2: the co-located replicas of two sibling tablets, moved together
    };
    std::vector<host_id> hosts;
    std::vector<uint64_t> capacity;
    std::vector<uint64_t> other; // per node, disk bytes which are not tablet data; none if empty
    std::vector<bool> critical; // per node, reported above the critical utilization; none if empty
    unsigned shards_per_node = 2;
    std::vector<unsigned> node_shards; // per node, overrides shards_per_node
    std::vector<tablet> tablets;
    std::set<table_id> strongly_consistent;
    // Streams in flight per (node, shard): reads, writes.
    std::map<std::pair<unsigned, unsigned>, std::pair<size_t, size_t>> streams;
    // Replication constraint: may the tablet go to the node? All may by default.
    std::function<bool(const tablet&, unsigned node)> may_go = [] (const tablet&, unsigned) { return true; };

    unsigned shards_of(unsigned n) const {
        return node_shards.empty() ? shards_per_node : node_shards[n];
    }

    static engine_rack make(std::vector<uint64_t> capacities) {
        engine_rack r;
        for (size_t n = 0; n < capacities.size(); ++n) {
            r.hosts.push_back(host_id(utils::UUID(0, n + 1)));
        }
        r.capacity = std::move(capacities);
        return r;
    }

    static table_id table(unsigned i) {
        return table_id(utils::UUID(1, i + 1));
    }

    std::vector<sblb::node_input> input() const {
        std::vector<sblb::node_input> out;
        for (unsigned n = 0; n < hosts.size(); ++n) {
            sblb::node_input ni{.id = hosts[n], .capacity = capacity[n], .other_used = other.empty() ? 0 : other[n],
                    .critical = !critical.empty() && critical[n]};
            ni.shards.resize(shards_of(n));
            for (const auto& [where, load] : streams) {
                if (where.first == n) {
                    ni.shards[where.second].streaming_read_load = load.first;
                    ni.shards[where.second].streaming_write_load = load.second;
                }
            }
            for (uint32_t i = 0; i < tablets.size(); ++i) {
                const auto& t = tablets[i];
                if (t.node != n) {
                    continue;
                }
                auto& si = ni.shards[t.shard];
                si.used += t.size;
                ni.used += t.size;
                si.tablet_count += t.count;
                auto pt = std::ranges::find(si.tablet_count_per_table, t.table, &std::pair<table_id, uint64_t>::first);
                if (pt == si.tablet_count_per_table.end()) {
                    si.tablet_count_per_table.emplace_back(t.table, t.count);
                } else {
                    pt->second += t.count;
                }
                if (!t.movable) {
                    continue;
                }
                auto ct = std::ranges::find(si.candidates, t.table, &sblb::table_candidates::table);
                if (ct == si.candidates.end()) {
                    si.candidates.push_back(sblb::table_candidates{.table = t.table,
                                                                   .no_intranode_moves = strongly_consistent.contains(t.table)});
                    ct = std::prev(si.candidates.end());
                }
                sblb::candidate c{.handle = i, .size = t.size, .count = t.count, .tablets = {global_tablet_id{t.table, t.id}}};
                if (t.count == 2) {
                    c.tablets.push_back(global_tablet_id{t.table, tablet_id(t.id.value() + 1)});
                }
                ct->candidates.push_back(std::move(c));
            }
            out.push_back(std::move(ni));
        }
        return out;
    }

    // One round, not applied.
    std::vector<sblb::planned_move> plan(const sblb::engine_config& cfg, sblb::persistent_state& st) const {
        return sblb::make_plan(cfg, st, input(), [this] (uint32_t handle, tablet_replica, tablet_replica dst) {
            return may_go(tablets[handle], unsigned(std::ranges::find(hosts, dst.host) - hosts.begin()));
        }).get();
    }

    void apply(const std::vector<sblb::planned_move>& moves) {
        for (const auto& m : moves) {
            auto& t = tablets[m.handle];
            BOOST_REQUIRE(hosts[t.node] == m.src.host && t.shard == m.src.shard);
            t.node = unsigned(std::ranges::find(hosts, m.dst.host) - hosts.begin());
            t.shard = m.dst.shard;
        }
    }

    // Plans and applies rounds until the engine plans nothing; the number of moves.
    size_t converge(const sblb::engine_config& cfg, size_t limit = 100) {
        sblb::persistent_state st;
        size_t moves = 0;
        for (size_t round = 0; round < limit; ++round) {
            auto moved = plan(cfg, st);
            if (moved.empty()) {
                return moves;
            }
            apply(moved);
            moves += moved.size();
        }
        BOOST_FAIL("the engine did not converge");
        return moves;
    }

    // Tablet count per (node, shard), of one table or of all.
    std::map<std::pair<unsigned, unsigned>, size_t> per_shard(std::optional<table_id> only = std::nullopt) const {
        std::map<std::pair<unsigned, unsigned>, size_t> out;
        for (unsigned n = 0; n < hosts.size(); ++n) {
            for (unsigned s = 0; s < shards_of(n); ++s) {
                out[{n, s}] = 0;
            }
        }
        for (const auto& t : tablets) {
            if (!only || t.table == *only) {
                out[{t.node, t.shard}]++;
            }
        }
        return out;
    }

    size_t on_node(table_id table, unsigned n) const {
        return std::ranges::count_if(tablets, [&] (const tablet& t) { return t.table == table && t.node == n; });
    }

    double util(unsigned n) const {
        uint64_t used = 0;
        for (const auto& t : tablets) {
            used += t.node == n ? t.size : 0;
        }
        return double(used) / double(capacity[n]);
    }
};

using shard_counts = std::map<std::pair<unsigned, unsigned>, size_t>;

} // anonymous namespace

// 3 tables of 16 empty tablets on a 100 GB and a 50 GB node, all on the big one. Per
// table the fair shares are 5.33 and 2.67, bands [5, 6] and [2, 3]. The totals bring the shards to their
// capacity shares 16/16/8/8.
SEASTAR_THREAD_TEST_CASE(test_engine_totals_follow_capacity_across_tables) {
    constexpr uint64_t gib = uint64_t(1) << 30;
    auto make = [] {
        auto r = engine_rack::make({100 * gib, 50 * gib});
        for (unsigned t = 0; t < 3; ++t) {
            for (unsigned i = 0; i < 16; ++i) {
                r.tablets.push_back({engine_rack::table(t), tablet_id(i), 0, 0, i % 2});
            }
        }
        return r;
    };
    {
        sblb::engine_config cfg;
        auto r = make();
        auto moves = r.converge(cfg);
        testlog.info("{} moves, per shard {}", moves, r.per_shard());
        BOOST_REQUIRE(r.per_shard() == shard_counts({{{0, 0}, 16}, {{0, 1}, 16}, {{1, 0}, 8}, {{1, 1}, 8}}));
        for (unsigned t = 0; t < 3; ++t) {
            auto cells = r.per_shard(engine_rack::table(t));
            for (unsigned s = 0; s < 2; ++s) {
                const auto on_big = cells[{0, s}];
                const auto on_small = cells[{1, s}];
                BOOST_REQUIRE(on_big >= 5 && on_big <= 6);
                BOOST_REQUIRE(on_small >= 2 && on_small <= 3);
            }
        }
    }
}

// 2 tablets and a second node joins. Every per-table
// band is [0, 1] on four shards, so only the node totals (band [1, 1]) move one.
SEASTAR_THREAD_TEST_CASE(test_engine_totals_spread_two_tablets_over_a_new_node) {
    constexpr uint64_t gib = uint64_t(1) << 30;
    auto r = engine_rack::make({100 * gib, 100 * gib});
    for (unsigned i = 0; i < 2; ++i) {
        r.tablets.push_back({engine_rack::table(0), tablet_id(i), 0, 0, i});
    }
    sblb::engine_config cfg;
    sblb::persistent_state st;
    auto plan = sblb::make_plan(cfg, st, r.input(), [] (uint32_t, tablet_replica, tablet_replica) { return true; }).get();
    BOOST_REQUIRE_EQUAL(plan.size(), 1);
    BOOST_REQUIRE(plan.front().dst.host == r.hosts[1]);
}

// Every shard total exactly at its share: a one-tablet cell fix unsettles two totals
// and still wins; the totals are then restored by a move of another table.
SEASTAR_THREAD_TEST_CASE(test_engine_cell_repair_is_not_blocked_by_exact_totals) {
    constexpr uint64_t gib = uint64_t(1) << 30;
    auto r = engine_rack::make({100 * gib, 100 * gib});
    const auto big = engine_rack::table(0);
    const std::array<unsigned, 4> counts{3, 3, 3, 1}; // of the 10-tablet table, per shard
    unsigned i = 0;
    unsigned j = 0;
    for (unsigned s = 0; s < 4; ++s) {
        for (unsigned k = 0; k < counts[s]; ++k) {
            r.tablets.push_back({big, tablet_id(i++), gib, s / 2, s % 2});
        }
        for (unsigned k = counts[s]; k < 10; ++k) {
            r.tablets.push_back({engine_rack::table(1 + j), tablet_id(0), gib, s / 2, s % 2});
            ++j;
        }
    }
    r.converge(sblb::engine_config{});
    auto cells = r.per_shard(big);
    for (const auto& [k, c] : cells) {
        BOOST_REQUIRE_GE(c, size_t(2));
    }
    BOOST_REQUIRE(r.per_shard() == shard_counts({{{0, 0}, 10}, {{0, 1}, 10}, {{1, 0}, 10}, {{1, 1}, 10}}));
}

// Two nodes with equal disk utilization. Table 0 is all on node 0, table 1 all on
// node 1, table 2 is spread evenly. Bytes justify no move; the per-table counts do.
SEASTAR_THREAD_TEST_CASE(test_engine_spreads_tables_concentrated_on_opposite_nodes) {
    constexpr uint64_t gib = uint64_t(1) << 30;
    auto r = engine_rack::make({100 * gib, 100 * gib});
    for (unsigned i = 0; i < 16; ++i) {
        r.tablets.push_back({engine_rack::table(0), tablet_id(i), gib, 0, i % 2});
        r.tablets.push_back({engine_rack::table(1), tablet_id(i), gib, 1, i % 2});
        r.tablets.push_back({engine_rack::table(2), tablet_id(i), gib, i % 2, (i / 2) % 2});
    }
    auto moves = r.converge(sblb::engine_config{});
    testlog.info("{} moves", moves);
    for (unsigned t = 0; t < 3; ++t) {
        BOOST_REQUIRE(r.per_shard(engine_rack::table(t)) == shard_counts({{{0, 0}, 4}, {{0, 1}, 4}, {{1, 0}, 4}, {{1, 1}, 4}}));
    }
}

// A small table with all its tablets on one shard, next to a large balanced table.
// Its bytes are negligible; it is spread over all the shards anyway.
SEASTAR_THREAD_TEST_CASE(test_engine_spreads_small_table_from_one_shard) {
    constexpr uint64_t gib = uint64_t(1) << 30;
    auto r = engine_rack::make({100 * gib, 100 * gib, 100 * gib});
    for (unsigned i = 0; i < 60; ++i) {
        r.tablets.push_back({engine_rack::table(0), tablet_id(i), gib, i % 3, (i / 3) % 2});
    }
    for (unsigned i = 0; i < 6; ++i) {
        r.tablets.push_back({engine_rack::table(1), tablet_id(i), uint64_t(1) << 20, 0, 0});
    }
    r.converge(sblb::engine_config{});
    for (const auto& [shard, count] : r.per_shard(engine_rack::table(1))) {
        BOOST_REQUIRE_EQUAL(count, 1);
    }
    for (const auto& [shard, count] : r.per_shard(engine_rack::table(0))) {
        BOOST_REQUIRE_EQUAL(count, 10);
    }
}

// From a converged placement, tablet sizes drifting by up to 5% and a node reporting
// 2% less capacity plan nothing.
SEASTAR_THREAD_TEST_CASE(test_engine_ignores_noise_within_tolerance) {
    constexpr uint64_t gib = uint64_t(1) << 30;
    auto r = engine_rack::make({100 * gib, 100 * gib, 100 * gib});
    for (unsigned t = 0; t < 2; ++t) {
        for (unsigned i = 0; i < 30; ++i) {
            r.tablets.push_back({engine_rack::table(t), tablet_id(i), gib, i % 3, (i / 3) % 2});
        }
    }
    sblb::engine_config cfg;
    sblb::persistent_state st;
    BOOST_REQUIRE(r.plan(cfg, st).empty());

    auto jittered = r;
    std::mt19937 gen(1);
    std::uniform_real_distribution<double> factor(0.95, 1.05);
    for (auto& t : jittered.tablets) {
        t.size = uint64_t(double(t.size) * factor(gen));
    }
    BOOST_REQUIRE(jittered.plan(cfg, st).empty());

    auto dipped = r;
    dipped.capacity[0] = dipped.capacity[0] * 98 / 100;
    BOOST_REQUIRE(dipped.plan(cfg, st).empty());
}

// Data added to one node takes it outside the utilization tolerance: the engine moves
// bytes off it until every node is inside the tolerance again.
SEASTAR_THREAD_TEST_CASE(test_engine_brings_node_back_inside_tolerance) {
    constexpr uint64_t gib = uint64_t(1) << 30;
    auto r = engine_rack::make({100 * gib, 100 * gib, 100 * gib});
    for (unsigned t = 0; t < 2; ++t) {
        for (unsigned i = 0; i < 30; ++i) {
            r.tablets.push_back({engine_rack::table(t), tablet_id(i), gib, i % 3, (i / 3) % 2});
        }
    }
    sblb::engine_config cfg;
    sblb::persistent_state st;
    BOOST_REQUIRE(r.plan(cfg, st).empty());

    // The disks are equal, so the mean utilization is the plain mean.
    auto mean = [&] {
        double u = 0;
        for (unsigned n = 0; n < r.hosts.size(); ++n) {
            u += r.util(n);
        }
        return u / r.hosts.size();
    };
    // Node 0 grows from 20% to 40%, 13.3 points above the mean.
    for (auto& t : r.tablets) {
        if (t.node == 0) {
            t.size *= 2;
        }
    }
    BOOST_REQUIRE_GT(r.util(0) - mean(), cfg.disk_high);
    BOOST_REQUIRE(!r.plan(cfg, st).empty());

    r.converge(cfg);
    for (unsigned n = 0; n < r.hosts.size(); ++n) {
        BOOST_REQUIRE_LE(std::abs(r.util(n) - mean()), cfg.disk_high);
    }
}

// Tablet counts are balanced, but node 0 holds bigger tablets and is at 93%, above the
// safety threshold. It is brought below the threshold.
SEASTAR_THREAD_TEST_CASE(test_engine_relieves_node_above_safety_threshold) {
    constexpr uint64_t mib = uint64_t(1) << 20;
    auto r = engine_rack::make({100000 * mib, 100000 * mib, 100000 * mib});
    for (unsigned i = 0; i < 60; ++i) {
        const unsigned node = i % 3;
        r.tablets.push_back({engine_rack::table(0), tablet_id(i), (node == 0 ? 4650 : 4000) * mib, node, (i / 3) % 2});
    }
    sblb::engine_config cfg;
    BOOST_REQUIRE_GT(r.util(0), cfg.u_high);
    auto moves = r.converge(cfg);
    testlog.info("{} moves, utilization {} {} {}", moves, r.util(0), r.util(1), r.util(2));
    BOOST_REQUIRE_GT(moves, 0);
    for (unsigned n = 0; n < 3; ++n) {
        BOOST_REQUIRE_LE(r.util(n), cfg.u_high);
    }
}

// Node 0 is at 91%, node 1 at 90.5%. Table 1 is all on node 0, so its counts ask for
// moves to node 1. Such a move relieves the fuller node, so safe() allows it, but it
// raises the safety measure: node 1 ends further above the threshold than node 0 was.
// Nothing is planned. With the threshold raised out of the way, the table is spread.
SEASTAR_THREAD_TEST_CASE(test_engine_does_not_trade_safety_for_counts) {
    constexpr uint64_t mib = uint64_t(1) << 20;
    auto make = [&] {
        auto r = engine_rack::make({100000 * mib, 100000 * mib});
        for (unsigned i = 0; i < 10; ++i) {
            r.tablets.push_back({engine_rack::table(0), tablet_id(i), 8300 * mib, 0, i % 2, false});
            r.tablets.push_back({engine_rack::table(0), tablet_id(10 + i), 9050 * mib, 1, i % 2, false});
        }
        for (unsigned i = 0; i < 8; ++i) {
            r.tablets.push_back({engine_rack::table(1), tablet_id(i), 1000 * mib, 0, i % 2});
        }
        return r;
    };
    sblb::engine_config cfg;
    {
        auto r = make();
        sblb::persistent_state st;
        BOOST_REQUIRE(r.plan(cfg, st).empty());
    }
    {
        auto r = make();
        cfg.u_high = 0.96;
        r.converge(cfg);
        BOOST_REQUIRE_GT(r.on_node(engine_rack::table(1), 1), 0);
    }
}

// The safety threshold set to 0.97, 0.99 and 1.0 (which counts as 0.99): a node at 99.5%
// with balanced counts is still relieved below it. It is above the critical utilization, so
// it takes part in no swap, which would bring bytes into it: it is relieved by single moves.
// Node-disk balancing is out of the way.
SEASTAR_THREAD_TEST_CASE(test_engine_relieves_node_with_high_safety_threshold) {
    constexpr uint64_t mib = uint64_t(1) << 20;
    for (double u_high : {0.97, 0.99, 1.0}) {
        auto r = engine_rack::make({100000 * mib, 100000 * mib, 100000 * mib});
        for (unsigned i = 0; i < 60; ++i) {
            const unsigned node = i % 3;
            r.tablets.push_back({engine_rack::table(0), tablet_id(i), (node == 0 ? 4975 : 4000) * mib, node, (i / 3) % 2});
        }
        sblb::engine_config cfg;
        cfg.u_high = u_high;
        cfg.disk_high = 10.0;
        auto moves = r.converge(cfg);
        testlog.info("u_high {}: {} moves, utilization {} {} {}", u_high, moves, r.util(0), r.util(1), r.util(2));
        BOOST_REQUIRE_LE(r.util(0), std::min(u_high, 0.99));
    }
}

// A node without capacity gets no share and takes no tablets.
SEASTAR_THREAD_TEST_CASE(test_engine_skips_node_without_capacity) {
    constexpr uint64_t gib = uint64_t(1) << 30;
    auto r = engine_rack::make({100 * gib, 0, 100 * gib});
    for (unsigned i = 0; i < 40; ++i) {
        r.tablets.push_back({engine_rack::table(0), tablet_id(i), gib, 0, i % 2});
    }
    r.converge(sblb::engine_config{});
    BOOST_REQUIRE_EQUAL(r.on_node(engine_rack::table(0), 1), 0);
    BOOST_REQUIRE_EQUAL(r.on_node(engine_rack::table(0), 0), 20);
    BOOST_REQUIRE_EQUAL(r.on_node(engine_rack::table(0), 2), 20);
    // The node without capacity does not turn byte balancing on.
    sblb::persistent_state st;
    BOOST_REQUIRE(r.plan(sblb::engine_config{}, st).empty());
    BOOST_REQUIRE(!st.disk_trigger_active);
}

// Tablet 0 may not go to node 2. Equal sizes make it both the smallest and the largest
// candidate of the overloaded shard, so another tablet of that shard must move.
SEASTAR_THREAD_TEST_CASE(test_engine_moves_another_tablet_when_one_may_not_go) {
    constexpr uint64_t gib = uint64_t(1) << 30;
    auto r = engine_rack::make({100 * gib, 100 * gib, 100 * gib});
    const std::array<unsigned, 6> counts{4, 2, 2, 2, 2, 0}; // per (node, shard)
    unsigned i = 0;
    for (unsigned s = 0; s < counts.size(); ++s) {
        for (unsigned k = 0; k < counts[s]; ++k) {
            r.tablets.push_back({engine_rack::table(0), tablet_id(i++), gib, s / 2, s % 2});
        }
    }
    r.may_go = [] (const engine_rack::tablet& t, unsigned node) { return !(t.id == tablet_id(0) && node == 2); };
    r.converge(sblb::engine_config{});
    for (const auto& [shard, count] : r.per_shard()) {
        BOOST_REQUIRE_EQUAL(count, 2);
    }
    BOOST_REQUIRE_EQUAL(r.tablets[0].node, 0);
}

// One node, every table with one tablet, all on shard 0. The smallest tablet belongs to a
// strongly consistent table, which may not change shard; the shard totals are balanced
// with the other tables.
SEASTAR_THREAD_TEST_CASE(test_engine_balances_totals_around_strongly_consistent_tablets) {
    constexpr uint64_t mib = uint64_t(1) << 20;
    auto r = engine_rack::make({100000 * mib});
    r.tablets.push_back({engine_rack::table(0), tablet_id(0), mib, 0, 0});
    for (unsigned t = 1; t < 4; ++t) {
        r.tablets.push_back({engine_rack::table(t), tablet_id(0), 1000 * mib, 0, 0});
    }
    r.strongly_consistent.insert(engine_rack::table(0));
    r.converge(sblb::engine_config{});
    BOOST_REQUIRE(r.per_shard() == shard_counts({{{0, 0}, 2}, {{0, 1}, 2}}));
    BOOST_REQUIRE_EQUAL(r.tablets[0].shard, 0);
}

// Streams in flight use up the streaming limits of their shards. Node 0 has two shards, and
// its shard 0 holds all 8 tablets of a table; node 1 has one shard and no tablets. With 2
// reads in flight on node 0's shard 0, the default limit, no move leaves it; with 1, one
// more may. With 2 writes in flight on node 1's shard, no move goes to node 1, while node 0
// may still spread the table over its own shards.
SEASTAR_THREAD_TEST_CASE(test_engine_counts_streams_in_flight) {
    constexpr uint64_t gib = uint64_t(1) << 30;
    struct test_case {
        size_t src_reads;
        size_t dst_writes;
    };
    for (auto [src_reads, dst_writes] : {test_case{0, 0}, test_case{1, 0}, test_case{2, 0}, test_case{0, 2}}) {
        auto r = engine_rack::make({100 * gib, 100 * gib});
        r.node_shards = {2, 1};
        r.streams[{0, 0}] = {src_reads, 0};
        r.streams[{1, 0}] = {0, dst_writes};
        for (unsigned i = 0; i < 8; ++i) {
            r.tablets.push_back({engine_rack::table(0), tablet_id(i), gib, 0, 0});
        }
        sblb::persistent_state st;
        const auto moves = r.plan(sblb::engine_config{}, st);
        const auto from_src = std::ranges::count_if(moves, [&] (const sblb::planned_move& m) {
            return m.src == tablet_replica{r.hosts[0], 0};
        });
        const auto into_node1 = std::ranges::count_if(moves, [&] (const sblb::planned_move& m) {
            return m.dst.host == r.hosts[1];
        });
        if (src_reads == 2) {
            BOOST_REQUIRE_EQUAL(from_src, 0);
        } else if (src_reads == 1) {
            BOOST_REQUIRE_EQUAL(from_src, 1);
        } else {
            BOOST_REQUIRE_GE(from_src, 1);
        }
        if (dst_writes == 2) {
            BOOST_REQUIRE_EQUAL(into_node1, 0);
        } else if (src_reads == 0) {
            BOOST_REQUIRE_GE(into_node1, 1);
        }
    }
}

// The co-located replicas of two sibling tablets move as one candidate, which counts as two
// tablets and streams twice. Node 0 holds 4 such pairs, and node 1 is empty: a pair moves to
// node 1. With one write in flight on node 1's only shard, a pair may not go there, though a
// single tablet still may.
enum class sibling_case {
    pairs,       // pairs, no stream in flight
    busy_pairs,  // pairs, one write in flight on node 1
    busy_single, // single tablets, one write in flight on node 1
};

static void do_test_engine_moves_sibling_pairs_together(sibling_case sc) {
    constexpr uint64_t gib = uint64_t(1) << 30;
    auto r = engine_rack::make({100 * gib, 100 * gib});
    r.shards_per_node = 1;
    if (sc != sibling_case::pairs) {
        r.streams[{1, 0}] = {0, 1};
    }
    for (unsigned i = 0; i < 4; ++i) {
        if (sc == sibling_case::busy_single) {
            r.tablets.push_back({engine_rack::table(0), tablet_id(i), gib, 0, 0});
        } else {
            r.tablets.push_back({.table = engine_rack::table(0), .id = tablet_id(2 * i), .size = 2 * gib, .node = 0, .shard = 0, .count = 2});
        }
    }
    sblb::persistent_state st;
    const auto moves = r.plan(sblb::engine_config{}, st);
    const auto into_node1 = std::ranges::count_if(moves, [&] (const sblb::planned_move& m) {
        return m.dst.host == r.hosts[1];
    });
    if (sc == sibling_case::busy_pairs) {
        BOOST_REQUIRE_EQUAL(into_node1, 0);
    } else {
        BOOST_REQUIRE_GE(into_node1, 1);
    }
}

SEASTAR_THREAD_TEST_CASE(test_engine_moves_sibling_pairs_together) {
    do_test_engine_moves_sibling_pairs_together(sibling_case::pairs);
    do_test_engine_moves_sibling_pairs_together(sibling_case::busy_pairs);
    do_test_engine_moves_sibling_pairs_together(sibling_case::busy_single);
}

// Node 1 has 100 GiB of tablet capacity. With 4900 GiB of other files its disk is 98% full,
// and a tablet moved there would take it past critical_disk_utilization_level, though its
// tablets would fill 1% of their capacity. The same holds when node 1 reports itself above
// the critical utilization. Without other files, or with 95 GiB of them, the table is spread.
SEASTAR_THREAD_TEST_CASE(test_engine_counts_other_files_toward_critical) {
    constexpr uint64_t gib = uint64_t(1) << 30;
    struct test_case {
        uint64_t other;
        bool critical;
        unsigned spread;
    };
    for (auto [other, critical, spread] : {test_case{0, false, 4}, test_case{95 * gib, false, 4},
                                          test_case{4900 * gib, false, 0}, test_case{0, true, 0}}) {
        auto r = engine_rack::make({100 * gib, 100 * gib});
        r.other = {0, other};
        r.critical = {false, critical};
        for (unsigned i = 0; i < 8; ++i) {
            r.tablets.push_back({engine_rack::table(0), tablet_id(i), gib, 0, i % 2});
        }
        r.converge(sblb::engine_config{});
        BOOST_REQUIRE_EQUAL(r.on_node(engine_rack::table(0), 1), spread);
    }
}

// Where each node of a swap lacks room for its incoming tablet.
enum class swap_room {
    both,           // both nodes have room
    not_on_source,  // the node relieved by the swap has none
    not_on_target,  // the node taking the bigger tablet has none
};

// Node 0 holds 8 tablets of 10500 MiB, 84% of its capacity, and node 1 8 tablets of 7000 MiB,
// 56%. The counts are balanced, so the engine relieves node 0 with swaps. The tablets of a
// swap stream before either source is cleaned up, so each node briefly holds its incoming
// tablet in full: node 0 would be 91% full and node 1 66.5%. With a critical utilization of
// 90%, node 0 cannot take a 7000 MiB tablet. With 1800000 MiB of other files, node 1's disk
// is 97.7% full and cannot take a 10500 MiB tablet, though it gains only 3500 MiB net. Either
// way nothing may move into that node, and each node's check is tested on its own.
static void do_test_engine_counts_swap_inbound_toward_critical(swap_room room) {
    constexpr uint64_t mib = uint64_t(1) << 20;
    auto r = engine_rack::make({100000 * mib, 100000 * mib});
    sblb::engine_config cfg;
    if (room == swap_room::not_on_source) {
        cfg.critical = 0.9;
    } else if (room == swap_room::not_on_target) {
        r.other = {0, 1800000 * mib};
    }
    for (unsigned i = 0; i < 8; ++i) {
        r.tablets.push_back({engine_rack::table(0), tablet_id(i), 10500 * mib, 0, i % 2});
        r.tablets.push_back({engine_rack::table(0), tablet_id(8 + i), 7000 * mib, 1, i % 2});
    }
    sblb::persistent_state st;
    const auto moves = r.plan(cfg, st);
    auto into = [&] (unsigned n) {
        return std::ranges::count_if(moves, [&] (const sblb::planned_move& m) {
            return m.dst.host == r.hosts[n] && m.src.host != r.hosts[n];
        });
    };
    switch (room) {
    case swap_room::both:
        BOOST_REQUIRE_GE(into(0), 1);
        BOOST_REQUIRE_GE(into(1), 1);
        break;
    case swap_room::not_on_source:
        BOOST_REQUIRE_EQUAL(into(0), 0);
        break;
    case swap_room::not_on_target:
        BOOST_REQUIRE_EQUAL(into(0), 0);
        BOOST_REQUIRE_EQUAL(into(1), 0);
        break;
    }
}

SEASTAR_THREAD_TEST_CASE(test_engine_counts_swap_inbound_toward_critical) {
    do_test_engine_counts_swap_inbound_toward_critical(swap_room::both);
    do_test_engine_counts_swap_inbound_toward_critical(swap_room::not_on_source);
    do_test_engine_counts_swap_inbound_toward_critical(swap_room::not_on_target);
}

// Node 0's disk is full with other files but for 0.5 GiB, too little for a 1 GiB tablet.
// Table 0 is all on node 0 and table 1 all on node 1, so the counts ask for moves both
// ways. A move off node 0 does not make room for one into it in the same round: the moves
// of a round stream before any source is cleaned up. So only table 0 moves.
SEASTAR_THREAD_TEST_CASE(test_engine_counts_bytes_sent_in_the_round_toward_critical) {
    constexpr uint64_t gib = uint64_t(1) << 30;
    auto r = engine_rack::make({100 * gib, 100 * gib});
    r.other = {4475 * gib, 0};
    for (unsigned i = 0; i < 8; ++i) {
        r.tablets.push_back({engine_rack::table(0), tablet_id(i), gib, 0, i % 2});
        r.tablets.push_back({engine_rack::table(1), tablet_id(i), gib, 1, i % 2});
    }
    sblb::persistent_state st;
    const auto moves = r.plan(sblb::engine_config{}, st);
    BOOST_REQUIRE(!moves.empty());
    for (const auto& m : moves) {
        BOOST_REQUIRE(m.dst.host == r.hosts[1]);
    }
}

// One node whose disk is full with other files but for 0.5 GiB. Its table is all on shard 0,
// so the counts ask for moves to shard 1. A move between the shards of a node takes no more
// space on its disk, so it is planned.
SEASTAR_THREAD_TEST_CASE(test_engine_moves_between_shards_of_a_full_node) {
    constexpr uint64_t gib = uint64_t(1) << 30;
    auto r = engine_rack::make({100 * gib});
    r.other = {4475 * gib};
    for (unsigned i = 0; i < 8; ++i) {
        r.tablets.push_back({engine_rack::table(0), tablet_id(i), gib, 0, 0});
    }
    sblb::persistent_state st;
    BOOST_REQUIRE(!r.plan(sblb::engine_config{}, st).empty());
}

// Node 1 is at 97%. With the safety and node-disk measures out of the way, the counts
// of table 1 ask for a move to it, which would end above the critical utilization.
// Nothing is planned. With the critical limit lifted, the move is planned.
SEASTAR_THREAD_TEST_CASE(test_engine_does_not_fill_a_node_past_critical) {
    constexpr uint64_t mib = uint64_t(1) << 20;
    auto r = engine_rack::make({100000 * mib, 100000 * mib});
    for (unsigned i = 0; i < 2; ++i) {
        r.tablets.push_back({engine_rack::table(0), tablet_id(i), 48500 * mib, 1, i, false});
    }
    for (unsigned i = 0; i < 8; ++i) {
        r.tablets.push_back({engine_rack::table(1), tablet_id(i), 2000 * mib, 0, i % 2});
    }
    sblb::engine_config cfg;
    cfg.u_high = 1.0;
    cfg.disk_high = 10.0;
    sblb::persistent_state st;
    BOOST_REQUIRE(r.plan(cfg, st).empty());
    cfg.critical = 1.0;
    auto moves = r.plan(cfg, st);
    BOOST_REQUIRE(!moves.empty());
    BOOST_REQUIRE(moves.front().dst.host == r.hosts[1]);
}

// Random placement of four tables with different tablet sizes on nodes with different
// capacities. With frozen inputs no placement occurs twice, and the rounds end with an
// empty plan.
SEASTAR_THREAD_TEST_CASE(test_engine_converges_without_repeating_a_placement) {
    constexpr uint64_t mib = uint64_t(1) << 20;
    auto r = engine_rack::make({100000 * mib, 150000 * mib, 200000 * mib});
    std::mt19937 gen(7);
    const std::array<unsigned, 4> tablet_counts{20, 7, 33, 1};
    const std::array<uint64_t, 4> tablet_sizes{500, 3000, 1500, 100};
    std::uniform_real_distribution<double> factor(0.5, 1.5);
    std::uniform_int_distribution<unsigned> node(0, 2);
    std::uniform_int_distribution<unsigned> shard(0, 1);
    for (unsigned t = 0; t < tablet_counts.size(); ++t) {
        for (unsigned i = 0; i < tablet_counts[t]; ++i) {
            r.tablets.push_back({engine_rack::table(t), tablet_id(i), uint64_t(double(tablet_sizes[t] * mib) * factor(gen)), node(gen), shard(gen)});
        }
    }
    auto placement = [&] {
        std::vector<std::pair<unsigned, unsigned>> p;
        for (const auto& t : r.tablets) {
            p.emplace_back(t.node, t.shard);
        }
        return p;
    };
    sblb::engine_config cfg;
    sblb::persistent_state st;
    std::set<std::vector<std::pair<unsigned, unsigned>>> seen{placement()};
    size_t rounds = 0;
    while (true) {
        auto moves = r.plan(cfg, st);
        if (moves.empty()) {
            break;
        }
        r.apply(moves);
        BOOST_REQUIRE(seen.insert(placement()).second);
        BOOST_REQUIRE_LT(++rounds, 200);
    }
    testlog.info("converged in {} rounds", rounds);
}

// Disk capacities 1 : 2.7, equal tablet sizes, everything on the small node. Counts
// follow the capacity shares and the utilization is equal within the tolerance.
SEASTAR_THREAD_TEST_CASE(test_engine_counts_follow_unequal_disks) {
    constexpr uint64_t gib = uint64_t(1) << 30;
    auto r = engine_rack::make({100 * gib, 270 * gib});
    for (unsigned i = 0; i < 75; ++i) {
        r.tablets.push_back({engine_rack::table(0), tablet_id(i), gib, 0, i % 2});
    }
    sblb::engine_config cfg;
    r.converge(cfg);
    auto cells = r.per_shard();
    testlog.info("per shard {}, utilization {} {}", cells, r.util(0), r.util(1));
    for (unsigned s = 0; s < 2; ++s) {
        BOOST_REQUIRE_EQUAL((cells[{0, s}]), 10);
        BOOST_REQUIRE((cells[{1, s}]) >= 27 && (cells[{1, s}]) <= 28);
    }
    BOOST_REQUIRE_LE(std::abs(r.util(0) - r.util(1)), cfg.disk_high);
}

// Equal disks, 8 and 16 shards. The nodes get equal counts, so a shard of the 8-shard
// node holds twice the tablets of a shard of the 16-shard node.
SEASTAR_THREAD_TEST_CASE(test_engine_counts_follow_unequal_shard_counts) {
    constexpr uint64_t gib = uint64_t(1) << 30;
    auto r = engine_rack::make({100 * gib, 100 * gib});
    r.node_shards = {8, 16};
    for (unsigned i = 0; i < 96; ++i) {
        r.tablets.push_back({engine_rack::table(0), tablet_id(i), gib / 2, 0, i % 8});
    }
    r.converge(sblb::engine_config{});
    for (const auto& [shard, count] : r.per_shard()) {
        BOOST_REQUIRE_EQUAL(count, shard.first == 0 ? 6 : 3);
    }
}

// Node 0 is at 93% and node 1, ten times bigger, at 94%. The counts of table 1 ask for
// moves from node 0 to node 1. A byte counts less on the bigger node, so the safety
// measure would fall, but node 1 is the fuller one and would end fuller. Nothing is
// planned. With node 1 at 85% the moves are planned.
SEASTAR_THREAD_TEST_CASE(test_engine_does_not_fill_a_fuller_node_above_the_safety_threshold) {
    constexpr uint64_t mib = uint64_t(1) << 20;
    auto make = [&] (uint64_t node1_filler) {
        auto r = engine_rack::make({100000 * mib, 1000000 * mib});
        for (unsigned i = 0; i < 2; ++i) {
            r.tablets.push_back({engine_rack::table(0), tablet_id(i), 44500 * mib, 0, i % 2, false});
        }
        for (unsigned i = 0; i < 10; ++i) {
            r.tablets.push_back({engine_rack::table(0), tablet_id(2 + i), node1_filler * mib, 1, i % 2, false});
        }
        for (unsigned i = 0; i < 4; ++i) {
            r.tablets.push_back({engine_rack::table(1), tablet_id(i), 1000 * mib, 0, i % 2});
        }
        return r;
    };
    sblb::engine_config cfg;
    {
        auto r = make(94000);
        sblb::persistent_state st;
        BOOST_REQUIRE(r.plan(cfg, st).empty());
    }
    {
        auto r = make(85000);
        r.converge(cfg);
        BOOST_REQUIRE_GT(r.on_node(engine_rack::table(1), 1), 0);
    }
}

// Node 0 is at 95%, node 1 at 85%, and nodes 2 and 3 at 20%. The tablets of node 0 may
// only go to node 1. Node 1 is above the mean utilization, but below the safety
// threshold, so node 0 is relieved to it.
SEASTAR_THREAD_TEST_CASE(test_engine_relieves_node_above_safety_threshold_to_a_node_above_the_mean) {
    constexpr uint64_t mib = uint64_t(1) << 20;
    auto r = engine_rack::make({100000 * mib, 100000 * mib, 100000 * mib, 100000 * mib});
    const uint64_t filler[] = {42500, 40500, 8000, 8000};
    for (unsigned n = 0; n < 4; ++n) {
        for (unsigned i = 0; i < 2; ++i) {
            r.tablets.push_back({engine_rack::table(0), tablet_id(2 * n + i), filler[n] * mib, n, i, false});
        }
        // The counts of table 1 are balanced: 2 per shard. Only node 0's may move.
        for (unsigned i = 0; i < 4; ++i) {
            r.tablets.push_back({engine_rack::table(1), tablet_id(4 * n + i), (n == 0 ? 2500 : 1000) * mib, n, i % 2, n == 0});
        }
    }
    r.may_go = [] (const engine_rack::tablet&, unsigned node) { return node < 2; };
    sblb::engine_config cfg;
    BOOST_REQUIRE_GT(r.util(0), cfg.u_high);

    r.converge(cfg);

    BOOST_REQUIRE_LE(r.util(0), cfg.u_high);
    BOOST_REQUIRE_LE(r.util(1), cfg.u_high);
}

// Node 0 is at 60% and node 1 at 10%, with balanced counts, so only bytes ask for moves.
// The tablets of the six fullest shards of node 0 may not go to node 1; those of its
// other two shards may. The fullest shards do not use up the shortlist of sources.
SEASTAR_THREAD_TEST_CASE(test_engine_balances_bytes_past_shards_whose_tablets_may_not_go) {
    constexpr uint64_t mib = uint64_t(1) << 20;
    auto r = engine_rack::make({100000 * mib, 100000 * mib});
    r.shards_per_node = 8;
    for (unsigned i = 0; i < 16; ++i) {
        const unsigned shard = i / 2;
        r.tablets.push_back({engine_rack::table(1), tablet_id(i), (shard < 6 ? 4000 : 3000) * mib, 0, shard});
        r.tablets.push_back({engine_rack::table(1), tablet_id(16 + i), 625 * mib, 1, shard});
    }
    r.may_go = [] (const engine_rack::tablet& t, unsigned node) {
        return node == 0 || t.id.value() >= 12;
    };
    sblb::engine_config cfg;
    sblb::persistent_state st;
    const double before = r.util(0);

    auto moves = r.plan(cfg, st);

    BOOST_REQUIRE(!moves.empty());
    r.apply(moves);
    BOOST_REQUIRE_LT(r.util(0), before);
}

// Whether the pressure engine plans the balancing: it is selected and enforce_rack_list is on.
static bool pressure_engine_in_use(const db::config& cfg) {
    return cfg.tablet_load_balancer_algorithm() == "pressure" && cfg.enforce_rack_list();
}

SEASTAR_THREAD_TEST_CASE(test_balancing_heterogeneous_cluster) {
    // 3 racks, RF=3. 1 table with 90% space.
    // We start with 1 i4i_2xlarge per rack, then add i4i_large to each rack.
    // We want utilization to be balanced.
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);
        shared_load_stats& load_stats = topo.get_shared_load_stats();

        auto rack1 = topo.rack();
        auto rack2 = topo.start_new_rack();
        auto rack3 = topo.start_new_rack();

        topo.add_i4i_2xlarge(rack1);
        topo.add_i4i_2xlarge(rack2);
        topo.add_i4i_2xlarge(rack3);

        auto& stm = e.shared_token_metadata().local();

        auto ks_name = add_keyspace(e, {{topo.dc(), 3}});
        auto table1 = add_table(e, ks_name).get();

        load_stats.set_default_tablet_sizes(stm.get());
        load_stats.set_size(table1, 0.9 * topo.get_capacity() / 3);
        rebalance_tablets(e, &load_stats);
        testlog.info("Initial cluster ready");

        std::unordered_map<host_id, double> initial_utilization;
        auto& hosts = topo.hosts();
        {
            load_sketch load(stm.get(), load_stats.get());
            load.populate().get();
            for (auto h: hosts) {
                auto u = load.get_allocated_utilization(h);
                BOOST_REQUIRE(u);
                initial_utilization[h] = *u;
            }
        }

        topo.add_i4i_large(rack1);
        rebalance_tablets(e, &load_stats);
        testlog.info("Expanded capacity in rack1");

        {
            load_sketch load(stm.get(), load_stats.get());
            load.populate().get();
            auto u0 = *load.get_allocated_utilization(hosts[0]);
            BOOST_REQUIRE_LT(u0, initial_utilization[hosts[0]]);
            initial_utilization[hosts[0]] = u0;
            // rack2 and rack3 are not changed, to keep racks not overloaded (RF=rack_count)
            BOOST_REQUIRE_EQUAL(*load.get_allocated_utilization(hosts[1]), initial_utilization[hosts[1]]);
            BOOST_REQUIRE_EQUAL(*load.get_allocated_utilization(hosts[2]), initial_utilization[hosts[2]]);
        }

        topo.add_i4i_large(rack2);
        rebalance_tablets(e, &load_stats);
        testlog.info("Expanded capacity in rack2");

        {
            load_sketch load(stm.get(), load_stats.get());
            load.populate().get();
            BOOST_REQUIRE_EQUAL(*load.get_allocated_utilization(hosts[0]), initial_utilization[hosts[0]]);
            auto u1 = *load.get_allocated_utilization(hosts[1]);
            BOOST_REQUIRE_LT(u1, initial_utilization[hosts[1]]);
            initial_utilization[hosts[1]] = u1;
            BOOST_REQUIRE_EQUAL(*load.get_allocated_utilization(hosts[2]), initial_utilization[hosts[2]]);
        }

        topo.add_i4i_large(rack3);
        rebalance_tablets(e, &load_stats);
        testlog.info("Expanded capacity in rack3");

        {
            load_sketch load(stm.get(), load_stats.get());
            load.populate().get();
            BOOST_REQUIRE_EQUAL(*load.get_allocated_utilization(hosts[0]), initial_utilization[hosts[0]]);
            BOOST_REQUIRE_EQUAL(*load.get_allocated_utilization(hosts[1]), initial_utilization[hosts[1]]);
            auto u2 = *load.get_allocated_utilization(hosts[2]);
            BOOST_REQUIRE_LT(u2, initial_utilization[hosts[2]]);
            initial_utilization[hosts[2]] = u2;

            // Check that utilization difference is < 1%, or within the tolerance of the
            // pressure engine, which does not balance bytes inside it.
            const auto& cfg = e.local_db().get_config();
            const double max_diff = pressure_engine_in_use(cfg) ? cfg.tablet_load_balancer_utilization_tolerance() : 0.01;
            min_max_tracker<double> node_utilization;
            for (auto h: hosts) {
                auto u = load.get_allocated_utilization(h);
                BOOST_REQUIRE(u);
                node_utilization.update(*u);
            }
            BOOST_REQUIRE_LT(node_utilization.max() - node_utilization.min(), max_diff);
        }
    }).get();
}

SEASTAR_THREAD_TEST_CASE(test_imbalance_in_hetero_cluster_with_two_tables) {
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);
        shared_load_stats& load_stats = topo.get_shared_load_stats();

        auto rack1 = topo.rack();
        auto rack2 = topo.start_new_rack();
        auto rack3 = topo.start_new_rack();

        topo.add_i4i_2xlarge(rack1);
        topo.add_i4i_2xlarge(rack2);
        topo.add_i4i_2xlarge(rack3);

        auto& stm = e.shared_token_metadata().local();

        auto ks_name = add_keyspace(e, {{topo.dc(), 3}}, 128);
        auto table1 = add_table(e, ks_name).get();
        load_stats.set_size(table1, 0);
        load_stats.set_default_tablet_sizes(stm.get());
        testlog.info("Initial cluster ready");

        topo.add_i4i_large(rack1);
        topo.add_i4i_large(rack2);
        topo.add_i4i_large(rack3);
        rebalance_tablets(e, &load_stats);
        testlog.info("Expanded capacity");

        auto ks2_name = add_keyspace(e, {{topo.dc(), 3}}, 128);
        auto table2 = add_table(e, ks2_name).get();

        auto& hosts = topo.hosts();

        {
            load_sketch load(stm.get(), load_stats.get());
            load.populate(std::nullopt, table2).get();

            // Check that utilization difference is < 4%
            min_max_tracker<double> node_utilization;
            for (auto h: hosts) {
                auto u = load.get_allocated_utilization(h);
                BOOST_REQUIRE(u);
                testlog.info("table2: {}: {}", h, u);
                node_utilization.update(*u);
            }
            // Initial allocation is not capacity-aware so we're still not perfect here.
            // See https://github.com/scylladb/scylladb/issues/23378
            BOOST_REQUIRE_LT(node_utilization.max() - node_utilization.min(), 0.13);
        }
    }).get();
}

// Reproduces https://github.com/scylladb/scylladb/issues/23631
SEASTAR_THREAD_TEST_CASE(test_imbalance_in_hetero_cluster_with_two_tables_imbalanced) {
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);
        shared_load_stats& load_stats = topo.get_shared_load_stats();

        auto rack1 = topo.rack();
        auto rack2 = topo.start_new_rack();
        auto rack3 = topo.start_new_rack();

        topo.add_i4i_2xlarge(rack1);
        topo.add_i4i_2xlarge(rack2);
        topo.add_i4i_2xlarge(rack3);

        auto& stm = e.shared_token_metadata().local();

        auto ks_name = add_keyspace(e, {{topo.dc(), 3}}, 512);
        auto table1 = add_table(e, ks_name).get();
        load_stats.set_size(table1, topo.get_capacity() * 0.8 / 3);
        testlog.info("Initial cluster ready");

        topo.add_i4i_large(rack1);
        topo.add_i4i_large(rack2);
        topo.add_i4i_large(rack3);
        testlog.info("Expanded capacity");

        auto ks2_name = add_keyspace(e, {{topo.dc(), 3}});
        auto table2 = add_table(e, ks2_name).get();

        auto& hosts = topo.hosts();

        {
            load_sketch load(stm.get(), load_stats.get());
            load.populate(std::nullopt, table2).get();

            min_max_tracker<double> node_utilization;
            for (auto h : hosts) {
                auto u = load.get_allocated_utilization(h);
                testlog.info("table2: {}: {}", h, u);
                node_utilization.update(u.value_or(0));
            }
            BOOST_REQUIRE_LT(node_utilization.max() - node_utilization.min(), 0.13);
        }
    }).get();
}

static table_id create_table_and_set_tablet_sizes(cql_test_env& e, topology_builder& topo, sstring ks_name, size_t tablet_count, uint64_t table_size_bytes) {
    const uint64_t tablet_size = table_size_bytes / tablet_count;

    std::map<sstring, sstring> tablet_options = {{"min_tablet_count", to_sstring(tablet_count)}};
    auto table = add_table(e, ks_name, tablet_options).get();

    auto& load_stats = topo.get_shared_load_stats();
    load_stats.set_size(table, table_size_bytes);

    auto& tmap = e.local_token_metadata_ptr()->tablets().get_tablet_map(table);
    tmap.for_each_tablet([&] (tablet_id tid, const tablet_info& tinfo) {
        auto replicas = tinfo.replicas;
        for (auto& r : tinfo.replicas) {
            locator::range_based_tablet_id rb_tid {table, tmap.get_token_range(tid)};
            load_stats.set_tablet_size(r.host, rb_tid, tablet_size);
        }
        return make_ready_future<>();
    }).get();

    testlog.info("Created table {} of size {:i} with {} tablets and tablet size of {:i}",
                table, utils::pretty_printed_data_size(table_size_bytes), tablet_count, utils::pretty_printed_data_size(tablet_size));

    return table;
}

SEASTAR_THREAD_TEST_CASE(test_size_based_load_balancing_table_load) {
    // This test validates the table balance in size based load balancing.
    // The initial tablet allocation during table creation is non-deterministic because of
    // shuffle in network_topology_strategy.cc. This means that the tablet balancer will work on a different
    // initial setup on every run, and that the final tablet distribution will also be different.
    // With max_imbalance_threshold set to 1.4 and running the test 10000 times there were no failures.
    // 1.5 was selected as a safety buffer to avoid flakyness.
    //
    // The following is a table of max_imbalance_threshold and failure rates for 10000 runs:
    //
    // threshold | # runs | # failures
    // ----------+--------+------------
    //     1.4   |  10000 |          0
    //     1.3   |  10000 |          57
    //     1.2   |  10000 |          539
    auto cfg = tablet_cql_test_config();
    do_with_cql_env_thread([&] (auto& e) {
        scoped_logger_level lb_log("load_balancer", seastar::log_level::debug);

        topology_builder topo(e);

        endpoint_dc_rack dc_rack;
        const uint64_t shard_capacity = 250UL * 1024UL * 1024UL * 1024UL;
        const size_t tablet_count = 512;
        const double max_imbalance_threshold = 1.5;
        const double min_imbalance_threshold = 1 / max_imbalance_threshold;
        uint64_t total_capacity = 0;

        std::vector<host_id> hosts;

        // Add disk capacity for the default node. Add all subsequent nodes to the same DC/rack
        e.local_token_metadata_ptr()->get_topology().for_each_node([&] (const auto& node) {
            dc_rack = node.dc_rack();
            auto host = node.host_id();
            auto num_shards = node.get_shard_count();
            auto node_capacity = shard_capacity * num_shards;
            topo.get_shared_load_stats().set_capacity(host, node_capacity);
            total_capacity += node_capacity;
            testlog.info("Default node {} has {} shards and {:i} disk capacity", host, num_shards, utils::pretty_printed_data_size(node_capacity));
            hosts.push_back(host);
        });

        auto create_node = [&] (size_t num_shards) {
            auto host = topo.add_node(node_state::normal, num_shards, dc_rack);
            auto node_capacity = shard_capacity * num_shards;
            topo.get_shared_load_stats().set_capacity(host, node_capacity);
            total_capacity += node_capacity;
            testlog.info("Added node {} with {} shards and {:i} disk capacity", host, num_shards, utils::pretty_printed_data_size(node_capacity));
            hosts.push_back(host);
        };

        create_node(10);
        create_node(8);

        auto ks_name = add_keyspace(e, {{dc_rack.dc, 1}});

        // Add 3 tables: 0.5 of the current total storage, 0.25 of the total storage and 0.125 of the total storage
        std::map<table_id, uint64_t> table_sizes;
        uint64_t table_size = total_capacity / 2;
        for (int c = 0; c < 3; c++) {
            auto table_id = create_table_and_set_tablet_sizes(e, topo, ks_name, tablet_count, table_size);
            table_sizes[table_id] = table_size;
            table_size /= 2;
        }
        // Add another table with 4 bytes per tablet
        // Should be larger than 1 to account for potential splits when capacity increases.
        // If it had 1 byte per tablet, splits would turn tablet size into 0 on subdivision, which brings table load to 0.
        table_size = tablet_count * 4;
        auto table_id = create_table_and_set_tablet_sizes(e, topo, ks_name, tablet_count, table_size);
        table_sizes[table_id] = table_size;

        auto& stm = e.shared_token_metadata().local();

        auto check_balance = [&] {
            for (auto& [table, table_size] : table_sizes) {
                load_sketch load(stm.get(), topo.get_shared_load_stats().get());
                load.populate(std::nullopt, table).get();

                const double ideal_table_load = double(table_size) / total_capacity;
                min_max_tracker<double> table_load;
                for (auto h : hosts) {
                    auto shard_minmax_load = load.get_shard_minmax(h);
                    table_load.update(shard_minmax_load);
                    testlog.info("Table: {} ideal_load: {} host: {} load: {} min_shard_load: {} max_shard_load: {}",
                                    table, ideal_table_load, h, load.get_load(h), shard_minmax_load.min(), shard_minmax_load.max());

                    BOOST_REQUIRE_LT(min_imbalance_threshold, shard_minmax_load.min() / ideal_table_load);
                    BOOST_REQUIRE_GT(max_imbalance_threshold, shard_minmax_load.max() / ideal_table_load);
                }
            }
        };

        rebalance_tablets(e, &topo.get_shared_load_stats());

        check_balance();

        create_node(8);

        rebalance_tablets(e, &topo.get_shared_load_stats());

        check_balance();

    }, std::move(cfg)).get();
}

static future<> run_imbalance_when_creating_plenty_of_tables_test(bool rf_rack_valid_keyspaces) {
    cql_test_config cfg{};
    cfg.db_config->rf_rack_valid_keyspaces.set(std::move(rf_rack_valid_keyspaces));

    return do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);

        auto rack1 = topo.rack();
        auto rack2 = topo.start_new_rack();
        auto rack3 = topo.start_new_rack();

        topo.add_i4i_2xlarge(rack1);
        topo.add_i4i_2xlarge(rack2);
        topo.add_i4i_2xlarge(rack3);

        auto& stm = e.shared_token_metadata().local();
        auto ks_name = add_keyspace(e, {{topo.dc(), 3}}, 1);

        for (int _ : std::views::iota(1, 100)) {
            add_table(e, ks_name, {{"min_per_shard_tablet_count", "10.0"}}).get();
        }
        testlog.info("Initial cluster ready");

        {
            load_sketch load(stm.get());
            load.populate().get();

            for (auto h: topo.hosts()) {
                auto node_utilization = load.get_shard_minmax_tablet_count(h);
                testlog.info("host {}: min={}, max={}", h, node_utilization.min(), node_utilization.max());
                BOOST_REQUIRE_LT(node_utilization.max() - node_utilization.min(), 1.1);
            }
        }
    }, std::move(cfg));
}

// Reproduces https://github.com/scylladb/scylladb/issues/27620
SEASTAR_THREAD_TEST_CASE(test_imbalance_when_creating_plenty_of_tables_with_RF_rack_valid_keyspaces_enforced) {
    run_imbalance_when_creating_plenty_of_tables_test(true).get();
}

SEASTAR_THREAD_TEST_CASE(test_imbalance_when_creating_plenty_of_tables_with_RF_rack_valid_keyspaces_disabled) {
    run_imbalance_when_creating_plenty_of_tables_test(false).get();
}

SEASTAR_THREAD_TEST_CASE(test_per_shard_goal_mixed_dc_rf) {
    cql_test_config cfg = tablet_cql_test_config();

    do_with_cql_env_thread([] (auto& e) {
        auto per_shard_goal = e.local_db().get_config().tablets_per_shard_goal();

        topology_builder topo(e);
        shared_load_stats& load_stats = topo.get_shared_load_stats();

        std::vector<host_id> hosts;
        sstring dc1 = topo.dc();
        hosts.push_back(topo.add_node(node_state::normal, 2));
        topo.start_new_rack();
        hosts.push_back(topo.add_node(node_state::normal, 2));
        topo.start_new_rack();
        hosts.push_back(topo.add_node(node_state::normal, 2));

        auto dc2 = topo.start_new_dc().dc;
        hosts.push_back(topo.add_node(node_state::normal, 1));
        topo.start_new_rack();
        hosts.push_back(topo.add_node(node_state::normal, 1));

        auto ks_name1 = add_keyspace(e, {{dc1, 3}});
        auto ks_name2 = add_keyspace(e, {{dc2, 2}});

        // table1 overflows per-shard goal in dc1, should be scaled down.
        // wants 400 tablets (3 nodes * 2 shards * 200 tablets/shard / rf=3 = 400 tablets)
        // which will be scaled down by a factor of 0.5 to achieve 100 tablets/shard, giving
        // 200 tablets, scaled up to the nearest power of 2, which is 256.
        e.execute_cql(fmt::format("CREATE TABLE {}.table1 (p1 text, r1 int, PRIMARY KEY (p1)) "
                                  "WITH tablets = {{'min_per_shard_tablet_count': 200}}", ks_name1)).get();
        auto table1 = e.local_db().find_schema(ks_name1, "table1")->id();

        // table2 has 64 tablets/shard in dc2, should not be scaled down.
        e.execute_cql(fmt::format("CREATE TABLE {}.table2 (p1 text, r1 int, PRIMARY KEY (p1)) "
                                  "WITH tablets = {{'min_per_shard_tablet_count': 64}}", ks_name2)).get();
        auto table2 = e.local_db().find_schema(ks_name2, "table2")->id();

        rebalance_tablets(e);

        {
            auto tm = e.local_token_metadata_ptr();
            // When pow2_count is switched to false, 256 should be changed to 200.
            BOOST_REQUIRE_EQUAL(tm->tablets().get_tablet_map(table1).tablet_count(), 256);
            BOOST_REQUIRE_EQUAL(tm->tablets().get_tablet_map(table2).tablet_count(), 64);

            load_sketch load(tm, load_stats.get());
            load.populate().get();

            for (auto h: hosts) {
                auto l = load.get_shard_minmax_tablet_count(h);
                testlog.info("Tablet count on host {}: min={}, max={}", h, l.min(), l.max());
                BOOST_REQUIRE_LE(l.max(), 2 * per_shard_goal);
            }
        }
    }, cfg).get();
}

SEASTAR_THREAD_TEST_CASE(test_load_balancer_ignores_hosts_with_incomplete_stats) {
    // This checks that nodes with incomplete stats are not included in load balancing.
    do_with_cql_env_thread([] (auto& e) {

        scoped_logger_level lb_log("load_balancer", seastar::log_level::debug);

        topology_builder topo(e);
        topo.add_node(node_state::normal, 2);
        auto host2 = topo.add_node(node_state::normal, 2);
        topo.add_node(node_state::normal, 2);

        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 16);
        auto table1 = add_table(e, ks_name).get();

        abort_source as;
        auto guard = e.get_raft_group0_client().start_operation(as).get();
        auto& stm = e.shared_token_metadata().local();

        // Move all tablets to shard 0 of host2
        mutate_tablets(e, guard, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(16);
            for (auto tid : tmap.tablet_ids()) {
                tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set {
                        tablet_replica {host2, 0},
                    }
                });
            }
            tmeta.set_tablet_map(table1, std::move(tmap));
            co_return;
        });

        // Set tablet sizes, then erase a tablet size from load_stats for host2
        auto& shared_stats = topo.get_shared_load_stats();
        shared_stats.set_default_tablet_sizes(stm.get());
        auto tablet_size_i = shared_stats.stats.tablet_stats.at(host2).tablet_sizes.at(table1).begin();
        shared_stats.stats.tablet_stats.at(host2).tablet_sizes.at(table1).erase(tablet_size_i);

        // Balancing should not issue any migrations because host2 will be ignored
        // due to incomplete tablet sizes in load_stats
        {
            auto plan = e.get_tablet_allocator().local().balance_tablets(stm.get(), nullptr, nullptr, topo.get_load_stats()).get();
            BOOST_REQUIRE(plan.empty());
        }

        // Balancing should issue migrations with host2 having all tablet sizes
        shared_stats.set_default_tablet_sizes(stm.get());
        {
            auto plan = e.get_tablet_allocator().local().balance_tablets(stm.get(), nullptr, nullptr, topo.get_load_stats()).get();
            BOOST_REQUIRE(!plan.empty());
            BOOST_REQUIRE(!plan.migrations().empty());
            for (auto&& mig : plan.migrations()) {
                BOOST_REQUIRE(mig.src);
                BOOST_REQUIRE_EQUAL(mig.src->host, host2);
            }
        }
    }).get();
}

SEASTAR_THREAD_TEST_CASE(test_load_balancer_does_not_balance_with_missing_tablet_sizes) {
    // This checks that the balancer will not issue migrations with incomplete tablet sizes
    do_with_cql_env_thread([] (auto& e) {

        scoped_logger_level lb_log("load_balancer", seastar::log_level::debug);

        topology_builder topo(e);
        auto host1 = topo.add_node(node_state::normal, 2);
        auto host2 = topo.add_node(node_state::normal, 2);

        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 64);
        auto table1 = add_table(e, ks_name).get();

        auto& stm = e.shared_token_metadata().local();

        // Decommission host2
        topo.set_node_state(host2, node_state::decommissioning);

        // Set tablet sizes, then erase a tablet size from load_stats for host1 and host2
        auto& shared_stats = topo.get_shared_load_stats();
        shared_stats.set_default_tablet_sizes(stm.get());

        auto erase_tablet_size = [&] (host_id host) {
            auto tablet_size_i = shared_stats.stats.tablet_stats.at(host).tablet_sizes.at(table1).begin();
            shared_stats.stats.tablet_stats.at(host).tablet_sizes.at(table1).erase(tablet_size_i);
        };

        erase_tablet_size(host1);
        erase_tablet_size(host2);

        // Balancing should not issue migrations due to missing tablet sizes
        {
            auto plan = e.get_tablet_allocator().local().balance_tablets(stm.get(), nullptr, nullptr, topo.get_load_stats()).get();
            BOOST_REQUIRE(plan.empty());
        }
    }).get();
}

SEASTAR_THREAD_TEST_CASE(test_load_balancer_drains_with_missing_sizes_of_a_migrating_table) {
    // A node which keeps a table under vnodes-to-tablets migration in vnodes storage reports
    // no tablet sizes for it. That must not keep the balancer from draining another node.
    do_with_cql_env_thread([] (auto& e) {

        scoped_logger_level lb_log("load_balancer", seastar::log_level::debug);

        topology_builder topo(e);
        auto host1 = topo.add_node(node_state::normal, 2);
        auto host2 = topo.add_node(node_state::normal, 2);

        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 16);
        auto table1 = add_table(e, ks_name).get();

        // A table under vnodes-to-tablets migration: its keyspace uses vnodes, but it has a tablet map.
        e.execute_cql(fmt::format("create keyspace vnode_ks with replication = {{'class': 'NetworkTopologyStrategy', '{}': 1}}"
                                  " and tablets = {{'enabled': false}}", topo.dc())).get();
        e.execute_cql("create table vnode_ks.t (pk int primary key)").get();
        auto migrating = e.local_db().find_schema("vnode_ks", "t")->id();

        auto& stm = e.shared_token_metadata().local();

        {
            abort_source as;
            auto guard = e.get_raft_group0_client().start_operation(as).get();
            mutate_tablets(e, guard, [&] (tablet_metadata& tmeta) -> future<> {
                tablet_map tmap(4);
                for (auto tid : tmap.tablet_ids()) {
                    tmap.set_tablet(tid, tablet_info {
                        tablet_replica_set {
                            tablet_replica {host1, 0},
                        }
                    });
                }
                tmeta.set_tablet_map(migrating, std::move(tmap));
                co_return;
            });
        }

        topo.set_node_state(host2, node_state::decommissioning);

        // host1 keeps the migrating table in vnodes storage: no tablet sizes for it.
        auto& shared_stats = topo.get_shared_load_stats();
        shared_stats.set_default_tablet_sizes(stm.get());
        shared_stats.stats.tablet_stats.at(host1).tablet_sizes.erase(migrating);

        auto plan = e.get_tablet_allocator().local().balance_tablets(stm.get(), nullptr, nullptr, topo.get_load_stats()).get();
        BOOST_REQUIRE(!plan.migrations().empty());
        for (auto&& mig : plan.migrations()) {
            BOOST_REQUIRE_EQUAL(mig.tablet.table, table1);
            BOOST_REQUIRE(mig.src);
            BOOST_REQUIRE_EQUAL(mig.src->host, host2);
        }
    }).get();
}

SEASTAR_THREAD_TEST_CASE(test_split_and_merge_of_colocated_tables) {
    do_with_cql_env_thread([] (auto& e) {
        scoped_logger_level lb_log("load_balancer", seastar::log_level::trace);
        topology_builder topo(e);

        unsigned shard_count = 2;

        auto host1 = topo.add_node(node_state::normal, shard_count);

        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 1);
        auto table1 = add_table(e, ks_name).get();
        auto table2 = add_table(e, ks_name).get();

        mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(1);
            auto tid = tmap.first_tablet();
            tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set {
                            tablet_replica {host1, 0},
                    }
            });

            tablet_map tmap1 = co_await tmap.clone_gently();
            tmeta.set_tablet_map(table1, std::move(tmap1));
            co_await tmeta.set_colocated_table(table2, table1);
        });

        auto& stm = e.shared_token_metadata().local();

        BOOST_REQUIRE_EQUAL(1, stm.get()->tablets().get_tablet_map(table1).tablet_count());
        BOOST_REQUIRE_EQUAL(1, stm.get()->tablets().get_tablet_map(table2).tablet_count());

        // the target tablet size for a group of co-located tablets is the default
        // target divided by the group size. see make_sizing_plan
        const uint64_t target_tablet_size = service::default_target_tablet_size / 2;

        shared_load_stats& load_stats = topo.get_shared_load_stats();

        // avg tablet size = 3.5 * target > 2 * target
        load_stats.set_size(table1, 3*target_tablet_size);
        load_stats.set_size(table2, 4*target_tablet_size);

        rebalance_tablets(e, &load_stats);

        auto tablet_count_after_split = stm.get()->tablets().get_tablet_map(table1).tablet_count();
        BOOST_REQUIRE_EQUAL(tablet_count_after_split, stm.get()->tablets().get_tablet_map(table2).tablet_count());
        BOOST_REQUIRE_EQUAL(tablet_count_after_split, 2);

        // avg tablet size = (0.6 / 2) * target = 0.3 * target < 0.5 * target
        load_stats.set_size(table1, 1.1*target_tablet_size);
        load_stats.set_size(table2, 0.1*target_tablet_size);

        rebalance_tablets(e, &load_stats);

        auto tablet_count_after_merge = stm.get()->tablets().get_tablet_map(table1).tablet_count();
        BOOST_REQUIRE_EQUAL(tablet_count_after_merge, stm.get()->tablets().get_tablet_map(table2).tablet_count());
        BOOST_REQUIRE_EQUAL(tablet_count_after_merge, 1);
    }).get();
}

// Returns true when load_stats holds a size for every tablet replica of the
// given tables, so that load_sketch has complete data for every host that
// holds their replicas. Logs what is missing.
static bool load_stats_complete(token_metadata_ptr tmptr, const shared_load_stats& load_stats, const std::vector<table_id>& tables) {
    bool complete = true;
    std::unordered_set<host_id> hosts;
    for (auto table : tables) {
        auto& tmap = tmptr->tablets().get_tablet_map(table);
        tmap.for_each_tablet([&] (tablet_id tid, const tablet_info& tinfo) -> future<> {
            range_based_tablet_id rb_tid {table, tmap.get_token_range(tid)};
            for (auto& replica : tinfo.replicas) {
                hosts.insert(replica.host);
                if (!load_stats.stats.get_tablet_size(replica.host, rb_tid)) {
                    testlog.info("load_stats has no size for tablet {} on host {}", rb_tid, replica.host);
                    complete = false;
                }
            }
            return make_ready_future<>();
        }).get();
    }
    load_sketch load(tmptr, load_stats.get());
    load.populate().get();
    for (auto host : hosts) {
        if (!load.has_complete_data(host)) {
            testlog.info("load_sketch has incomplete data for host {}", host);
            complete = false;
        }
    }
    return complete;
}

// Regression test for SCYLLADB-5244.
//
// A co-located table shares the tablet map of its base table, so a resize
// driven by the balancer must leave its tablet sizes complete too.
SEASTAR_THREAD_TEST_CASE(test_load_stats_complete_for_colocated_tables_after_resize) {
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);

        auto host1 = topo.add_node(node_state::normal, 2);

        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 1);
        auto table1 = add_table(e, ks_name).get();
        auto table2 = add_table(e, ks_name).get();

        mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(1);
            auto tid = tmap.first_tablet();
            tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set {
                            tablet_replica {host1, 0},
                    }
            });

            tablet_map tmap1 = co_await tmap.clone_gently();
            tmeta.set_tablet_map(table1, std::move(tmap1));
            co_await tmeta.set_colocated_table(table2, table1);
        });

        auto& stm = e.shared_token_metadata().local();
        auto tablet_count_of = [&] (table_id table) {
            return stm.get()->tablets().get_tablet_map(table).tablet_count();
        };
        BOOST_REQUIRE_EQUAL(1, tablet_count_of(table1));
        BOOST_REQUIRE_EQUAL(1, tablet_count_of(table2));

        // The sizing follows test_split_and_merge_of_colocated_tables.
        const uint64_t target_tablet_size = service::default_target_tablet_size / 2;

        shared_load_stats& load_stats = topo.get_shared_load_stats();

        // Replaces the sizes of a table with the given size for every tablet
        // of its current tablet map, like a load stats refresh from the
        // replicas would.
        auto refresh_tablet_sizes = [&] (table_id table, uint64_t tablet_size) {
            for (auto& tls : load_stats.stats.tablet_stats | std::views::values) {
                tls.tablet_sizes.erase(table);
            }
            load_stats.set_tablet_sizes(stm.get(), table, tablet_size);
        };

        // avg tablet size = 3.5 * target > 2 * target
        refresh_tablet_sizes(table1, 3 * target_tablet_size);
        refresh_tablet_sizes(table2, 4 * target_tablet_size);

        rebalance_tablets(e, &load_stats);

        BOOST_REQUIRE_EQUAL(2, tablet_count_of(table1));
        BOOST_REQUIRE_EQUAL(2, tablet_count_of(table2));
        bool complete_after_split = load_stats_complete(stm.get(), load_stats, {table1, table2});

        // avg tablet size = (0.6 / 2) * target = 0.3 * target < 0.5 * target
        refresh_tablet_sizes(table1, target_tablet_size * 55 / 100);
        refresh_tablet_sizes(table2, target_tablet_size * 5 / 100);

        rebalance_tablets(e, &load_stats);

        BOOST_REQUIRE_EQUAL(1, tablet_count_of(table1));
        BOOST_REQUIRE_EQUAL(1, tablet_count_of(table2));
        bool complete_after_merge = load_stats_complete(stm.get(), load_stats, {table1, table2});

        BOOST_CHECK_MESSAGE(complete_after_split && complete_after_merge,
                fmt::format("load stats complete after split: {}, after merge: {}", complete_after_split, complete_after_merge));
    }).get();
}

// Regression test for SCYLLADB-5244.
//
// A migration of a co-located group driven by the balancer must leave the
// tablet sizes of every table complete on the new host.
SEASTAR_THREAD_TEST_CASE(test_load_stats_complete_for_colocated_tables_after_migration) {
    do_with_cql_env_thread([] (auto& e) {
        // The setup follows test_load_balancing_with_colocated_tablets:
        // two co-located groups start on host1, and the balancer is expected
        // to move one of them to host2.
        unsigned shard_count = 2;

        topology_builder topo(e);
        auto host1 = topo.add_node(node_state::normal, shard_count);
        auto host2 = topo.add_node(node_state::normal, shard_count);

        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 1);
        auto table1 = add_table(e, ks_name).get();
        auto table2 = add_table(e, ks_name).get();
        auto table3 = add_table(e, ks_name).get();
        auto table4 = add_table(e, ks_name).get();

        mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(1);
            auto tid = tmap.first_tablet();
            tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set {
                            tablet_replica {host1, 0},
                    }
            });

            tablet_map tmap1 = co_await tmap.clone_gently();
            tmeta.set_tablet_map(table1, std::move(tmap1));
            co_await tmeta.set_colocated_table(table2, table1);

            tablet_map tmap3 = co_await tmap.clone_gently();
            tmeta.set_tablet_map(table3, std::move(tmap3));
            co_await tmeta.set_colocated_table(table4, table3);
        });

        auto& stm = e.shared_token_metadata().local();
        shared_load_stats& load_stats = topo.get_shared_load_stats();
        load_stats.set_default_tablet_sizes(stm.get());

        rebalance_tablets(e, &load_stats);

        {
            load_sketch load(stm.get());
            load.populate().get();
            BOOST_REQUIRE_EQUAL(load.get_load(host1), 2);
            BOOST_REQUIRE_EQUAL(load.get_load(host2), 2);
        }

        BOOST_CHECK(load_stats_complete(stm.get(), load_stats, {table1, table2, table3, table4}));
    }).get();
}

SEASTAR_THREAD_TEST_CASE(test_per_shard_goal_uses_correct_desired_count_for_colocated_tables) {
    cql_test_config cfg{};
    cfg.db_config->tablets_per_shard_goal.set(4);
    cfg.db_config->tablets_initial_scale_factor.set(1);

    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);

        auto host1 = topo.add_node(node_state::normal, 1);

        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 1);
        auto table1 = add_table(e, ks_name).get();
        auto table2 = add_table(e, ks_name).get();
        auto small1 = add_table(e, ks_name).get();
        auto small2 = add_table(e, ks_name).get();
        auto small3 = add_table(e, ks_name).get();

        mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(1);
            auto tid = tmap.first_tablet();
            tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set {
                            tablet_replica {host1, 0},
                    }
            });

            tablet_map tmap1 = co_await tmap.clone_gently();
            tmeta.set_tablet_map(table1, std::move(tmap1));
            co_await tmeta.set_colocated_table(table2, table1);
        });

        auto& stm = e.shared_token_metadata().local();
        BOOST_REQUIRE_EQUAL(1, stm.get()->tablets().get_tablet_map(table1).tablet_count());
        BOOST_REQUIRE_EQUAL(1, stm.get()->tablets().get_tablet_map(table2).tablet_count());

        // For a 2-table colocated group, sizing thresholds use default_target_tablet_size / 2,
        // but the desired tablet count must still be based on the whole group's migration-unit
        // target of default_target_tablet_size. The total size below is 5 * default_target_tablet_size,
        // so the correct desired count for the colocated group is 5, not 10.
        //
        // We add 3 empty tables and set tablets_per_shard_goal=4 to make this observable:
        //  - total desired count before scaling is 5 + 1 + 1 + 1 = 8
        //  - scale factor is 4 / 8
        //  - colocated group scaled desired count is 5 * 4 / 8 = 2.5
        //
        // So it will give 2 tablets to the group.
        //
        // The buggy colocated math advertises 10, which scales to 10 * 4/13 > 3 and then rounds up to 4.
        const uint64_t colocated_target_tablet_size = service::default_target_tablet_size / 2;

        shared_load_stats& load_stats = topo.get_shared_load_stats();
        load_stats.set_size(table1, 4 * colocated_target_tablet_size);
        load_stats.set_size(table2, 6 * colocated_target_tablet_size);
        load_stats.set_size(small1, 0);
        load_stats.set_size(small2, 0);
        load_stats.set_size(small3, 0);

        rebalance_tablets(e, &load_stats);

        BOOST_REQUIRE_EQUAL(2, stm.get()->tablets().get_tablet_map(table1).tablet_count());
        BOOST_REQUIRE_EQUAL(2, stm.get()->tablets().get_tablet_map(table2).tablet_count());
        BOOST_REQUIRE_EQUAL(1, stm.get()->tablets().get_tablet_map(small1).tablet_count());
        BOOST_REQUIRE_EQUAL(1, stm.get()->tablets().get_tablet_map(small2).tablet_count());
        BOOST_REQUIRE_EQUAL(1, stm.get()->tablets().get_tablet_map(small3).tablet_count());
    }, cfg).get();
}

SEASTAR_THREAD_TEST_CASE(test_expected_data_size_in_gb_set_post_creation_affects_desired_count) {
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);
        topo.add_node(node_state::normal, 1);

        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 1);
        auto table = add_table(e, ks_name).get();

        auto& stm = e.shared_token_metadata().local();
        BOOST_REQUIRE_EQUAL(1, stm.get()->tablets().get_tablet_map(table).tablet_count());

        // default_target_tablet_size is 5 GiB, so expected_data_size_in_gb=15 wants 3 tablets,
        // which rounds up to 4 with pow2_count=true.
        set_tablet_opts(e, table, {{"expected_data_size_in_gb", "15"}});
        topo.get_shared_load_stats().set_size(table, service::default_target_tablet_size);

        rebalance_tablets(e, &topo.get_shared_load_stats());

        BOOST_REQUIRE_EQUAL(4, stm.get()->tablets().get_tablet_map(table).tablet_count());
    }).get();
}

// This test verifies that per-table tablet count is adjusted
// in reaction to changes of relevant config and schema options.
SEASTAR_THREAD_TEST_CASE(test_tablet_option_and_config_changes) {
    auto cfg = tablet_cql_test_config();
    cfg.db_config->tablets_initial_scale_factor(10.0);
    cfg.need_remote_proxy = true;

    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);
        auto dc = topo.dc();

        // 3 shards. default initial scale wants 30 (32) tablets.
        // keyspace 'initial' wants 2 tablets.
        topo.add_node(node_state::normal, 3);

        auto ks_name1 = add_keyspace(e, {{dc, 1}}, 2);
        e.execute_cql(fmt::format("CREATE TABLE {}.table1 (p1 text, r1 int, PRIMARY KEY (p1))", ks_name1)).get();
        auto table1 = e.local_db().find_schema(ks_name1, "table1")->id();

        auto& stm = e.shared_token_metadata().local();
        auto get_tablet_count = [&] {
            auto tm = stm.get();
            return tm->tablets().get_tablet_map(table1).tablet_count();
        };

        shared_load_stats& load_stats = topo.get_shared_load_stats();
        load_stats.set_size(table1, 0);

        rebalance_tablets(e, &load_stats);
        BOOST_REQUIRE_EQUAL(get_tablet_count(), 2);

        // min_per_shard_tablet_count wants 5 * 3 = 15 (16) tablets
        e.execute_cql(fmt::format("ALTER TABLE {}.table1 "
                                  "WITH tablets = {{'min_per_shard_tablet_count': 5}}", ks_name1)).get();
        rebalance_tablets(e, &load_stats);
        BOOST_REQUIRE_EQUAL(get_tablet_count(), 16);

        // Check that hint can be dropped.
        e.execute_cql(fmt::format("ALTER TABLE {}.table1 WITH tablets = {{}}", ks_name1)).get();
        rebalance_tablets(e, &load_stats);
        BOOST_REQUIRE_EQUAL(get_tablet_count(), 2);

        // Default kicks in if keyspace setting and hint are missing.
        e.execute_cql(format("ALTER KEYSPACE {} with tablets = {{'enabled': true}}", ks_name1, dc)).get();
        rebalance_tablets(e, &load_stats);
        BOOST_REQUIRE_EQUAL(get_tablet_count(), 32);

        // initial scale can be live-updated.
        auto& cfg = e.db_config();
        cfg.tablets_initial_scale_factor(5);
        rebalance_tablets(e, &load_stats);
        BOOST_REQUIRE_EQUAL(get_tablet_count(), 16);

        // per-shard goal can be live-updated.

        // merge
        cfg.tablets_per_shard_goal(1);
        rebalance_tablets(e, &load_stats);
        BOOST_REQUIRE_EQUAL(get_tablet_count(), 4);

        // split
        cfg.tablets_per_shard_goal(100);
        rebalance_tablets(e, &load_stats);
        BOOST_REQUIRE_EQUAL(get_tablet_count(), 16);

        // initial scale can be smaller than 1.
        // 0.5 tablet/shard * 3 shards = 1.5 tablets =~ 2 tablets.
        cfg.tablets_initial_scale_factor(0.5);
        rebalance_tablets(e, &load_stats);
        BOOST_REQUIRE_EQUAL(get_tablet_count(), 2);
    }, cfg).get();
}

SEASTAR_THREAD_TEST_CASE(test_creating_lots_of_tables_doesnt_overflow_metadata) {
    auto cfg = tablet_cql_test_config();
    cfg.db_config->tablets_initial_scale_factor(10.0);
    cfg.db_config->tablets_per_shard_goal(100);

    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);
        auto dc = topo.dc();

        // 10 tablets/shard (initial_scale) * 16 shards = 160 tablets, rounded up to 256.
        // That's 16 tablet replicas per shard per table.
        // Creating 100 tables without scaling would give 1'600 tablets per shard,
        // which would overshoot the per-shard limit significantly.
        // This test verifies that scaling kicks in sooner as more tables are created,
        // and we end up with fewer tablets even before tablet merging is executed.

        auto host1 = topo.add_node(node_state::normal, 16);

        auto ks_name1 = add_keyspace(e, {{dc, 1}});
        std::vector<table_id> tables;
        shared_load_stats& load_stats = topo.get_shared_load_stats();

        const auto nr_tables = 100u;
        parallel_for_each(std::views::iota(0u, nr_tables), [&] (auto i) -> future<> {
            auto table_name = fmt::format("table_{}", i);
            co_await e.execute_cql(fmt::format("CREATE TABLE {}.{} (p1 text, r1 int, PRIMARY KEY (p1))",
                                               ks_name1, table_name));
            table_id table = e.local_db().find_schema(ks_name1, table_name)->id();
            tables.push_back(table);
            load_stats.set_size(table, 0);
        }).get();

        auto& stm = e.shared_token_metadata().local();

        load_stats.set_default_tablet_sizes(stm.get());

        {
            load_sketch load(stm.get(), load_stats.get());
            load.populate().get();
            testlog.info("max tablet count: {}", load.get_shard_minmax_tablet_count(host1).max());
            // The value 415 was determined empirically. If there was lack of scaling, it would be 1'600.
            BOOST_REQUIRE(load.get_shard_minmax_tablet_count(host1).max() <= 415);
        }

        rebalance_tablets(e, &load_stats, {}, nullptr, true, /* use_resize_hint= */ true);

        {
            load_sketch load(stm.get(), load_stats.get());
            load.populate().get();
            testlog.info("max tablet count: {}", load.get_shard_minmax_tablet_count(host1).max());
            BOOST_REQUIRE(load.get_shard_minmax_tablet_count(host1).max() <= 200);
        }
    }, cfg).get();
}

SEASTAR_THREAD_TEST_CASE(test_load_stats_tablet_reconcile) {
    auto cfg = tablet_cql_test_config();

    // This test checks the correctness of the load_stats reconciliation algorithm.
    // We only attempt to reconcile tablet_sizes after a merge or a split.
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);
        auto dc = topo.dc();
        const size_t tablet_count = 16;

        auto host = topo.add_node(node_state::normal, 4);
        auto ks_name = add_keyspace(e, {{dc, 1}}, tablet_count);

        sstring table_name = "table_1";
        e.execute_cql(fmt::format("CREATE TABLE {}.{} (p1 text, r1 int, PRIMARY KEY (p1))", ks_name, table_name)).get();
        table_id table = e.local_db().find_schema(ks_name, table_name)->id();

        auto& stm = e.shared_token_metadata().local();
        token_metadata_ptr old_tmptr = stm.get();
        auto& tmap = stm.get()->tablets().get_tablet_map(table);

        auto set_tablet_count = [&] (size_t new_tablet_count) {
            mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
                tablet_map new_tmap(new_tablet_count);
                tmeta.set_tablet_map(table, std::move(new_tmap));
                return make_ready_future<>();
            });
        };

        // This checks if the tablet sizes have been correctly reconciled after a merge
        {
            locator::load_stats stats;
            locator::tablet_load_stats& tls = stats.tablet_stats[host];
            for (size_t i = 0; i < tablet_count; ++i) {
                const dht::token_range range {tmap.get_token_range(tablet_id(i))};
                tls.tablet_sizes[table][range] = i;
            }

            size_t tablet_count_after_merge = tablet_count / 2;
            set_tablet_count(tablet_count_after_merge);

            auto reconciled_stats_ptr = stats.reconcile_tablets_resize({ table }, *old_tmptr, *stm.get());
            BOOST_REQUIRE(reconciled_stats_ptr);
            locator::tablet_load_stats& reconciled_tls = reconciled_stats_ptr->tablet_stats[host];

            BOOST_REQUIRE_EQUAL(reconciled_tls.tablet_sizes.at(table).size(), tablet_count_after_merge);

            locator::tablet_map tmap_after_merge(tablet_count_after_merge);
            for (size_t i = 0; i < tablet_count_after_merge; ++i) {
                dht::token_range trange {tmap_after_merge.get_token_range(locator::tablet_id{i})};
                const uint64_t reconciled_tablet_size = reconciled_tls.tablet_sizes.at(table).at(trange);
                uint64_t expected_sum = 0;
                for (uint64_t i_sum = 0; i_sum < 2; ++i_sum) {
                    expected_sum += i * 2 + i_sum;
                }
                BOOST_REQUIRE_EQUAL(reconciled_tablet_size, expected_sum);
            }
        }

        // This checks if the tablet sizes have been correctly reconciled after a split
        {
            locator::load_stats stats;
            locator::tablet_load_stats& tls = stats.tablet_stats[host];
            for (size_t i = 0; i < tablet_count; ++i) {
                const dht::token_range range {tmap.get_token_range(tablet_id(i))};
                tls.tablet_sizes[table][range] = i * 2;
            }

            size_t tablet_count_after_split = tablet_count * 2;
            set_tablet_count(tablet_count_after_split);

            auto reconciled_stats_ptr = stats.reconcile_tablets_resize({ table }, *old_tmptr, *stm.get());
            BOOST_REQUIRE(reconciled_stats_ptr);
            locator::tablet_load_stats& reconciled_tls = reconciled_stats_ptr->tablet_stats[host];

            BOOST_REQUIRE_EQUAL(reconciled_tls.tablet_sizes.at(table).size(), tablet_count_after_split);

            locator::tablet_map tmap_after_split(tablet_count_after_split);
            for (size_t i = 0; i < tablet_count_after_split; ++i) {
                dht::token_range trange {tmap_after_split.get_token_range(locator::tablet_id{i})};
                const uint64_t reconciled_tablet_size = reconciled_tls.tablet_sizes.at(table).at(trange);
                BOOST_REQUIRE_EQUAL(reconciled_tablet_size, i / 2);
            }
        }
    }, cfg).get();
}

SEASTAR_THREAD_TEST_CASE(test_load_stats_tablet_reconcile_tablet_not_found) {
    auto cfg = tablet_cql_test_config();

    // This test checks if the reconcile tablet algorithm returns nullptr when it
    // can't find all the tablet sizes in load_stats
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);
        auto dc = topo.dc();
        const size_t tablet_count = 16;

        auto host = topo.add_node(node_state::normal, 4);
        auto ks_name = add_keyspace(e, {{dc, 1}}, tablet_count);

        sstring table_name = "table_1";
        e.execute_cql(fmt::format("CREATE TABLE {}.{} (p1 text, r1 int, PRIMARY KEY (p1))", ks_name, table_name)).get();
        table_id table = e.local_db().find_schema(ks_name, table_name)->id();

        auto& stm = e.shared_token_metadata().local();
        auto& tmap = stm.get()->tablets().get_tablet_map(table);

        locator::load_stats stats;
        locator::tablet_load_stats& tls = stats.tablet_stats[host];
        // Add all tablet sizes except the last one. This will cause reconcile to return a nullptr
        for (size_t i = 0; i < tablet_count - 1; ++i) {
            const dht::token_range range {tmap.get_token_range(tablet_id(i))};
            tls.tablet_sizes[table][range] = i;
        }

        token_metadata_ptr old_tm { stm.get() };

        auto set_tablet_count = [&] (size_t new_tablet_count) {
            mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
                tablet_map new_tmap(new_tablet_count);
                tmeta.set_tablet_map(table, std::move(new_tmap));
                return make_ready_future<>();
            });
        };

        // Test if merge reconcile detects a missing sibling tablet in load_stats
        set_tablet_count(tablet_count / 2);
        auto reconciled_stats_ptr = stats.reconcile_tablets_resize({ table }, *old_tm, *stm.get());
        BOOST_REQUIRE_EQUAL(reconciled_stats_ptr.get(), nullptr);

        // Test if split reconcile detects a missing tablet in load_stats
        set_tablet_count(tablet_count * 2);
        reconciled_stats_ptr = stats.reconcile_tablets_resize({ table }, *old_tm, *stm.get());
        BOOST_REQUIRE_EQUAL(reconciled_stats_ptr.get(), nullptr);
    }, cfg).get();
}

// Regression test for SCYLLADB-5244.
//
// The coordinator passes only base tables to the reconciliation, so it must
// rewrite the sizes of their co-located tables too.
SEASTAR_THREAD_TEST_CASE(test_load_stats_tablet_reconcile_colocated) {
    auto cfg = tablet_cql_test_config();

    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);
        auto dc = topo.dc();
        const size_t tablet_count = 16;

        auto host = topo.add_node(node_state::normal, 4);
        auto ks_name = add_keyspace(e, {{dc, 1}}, tablet_count);
        auto base = add_table(e, ks_name).get();
        auto colocated = add_table(e, ks_name).get();

        mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
            co_await tmeta.set_colocated_table(colocated, base);
        });

        auto& stm = e.shared_token_metadata().local();
        token_metadata_ptr old_tmptr = stm.get();
        auto& tmap = old_tmptr->tablets().get_tablet_map(base);
        BOOST_REQUIRE_EQUAL(tmap.tablet_count(), tablet_count);

        auto set_tablet_count = [&] (size_t new_tablet_count) {
            mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
                tablet_map new_tmap(new_tablet_count);
                tmeta.set_tablet_map(base, std::move(new_tmap));
                return make_ready_future<>();
            });
        };

        // The sizes of the co-located table are offset from those of the
        // base table, so that mixing up the two tables is detected.
        const uint64_t colocated_offset = 100;
        auto make_stats = [&] (uint64_t multiplier) {
            locator::load_stats stats;
            locator::tablet_load_stats& tls = stats.tablet_stats[host];
            for (size_t i = 0; i < tablet_count; ++i) {
                const dht::token_range range {tmap.get_token_range(tablet_id(i))};
                tls.tablet_sizes[base][range] = i * multiplier;
                tls.tablet_sizes[colocated][range] = colocated_offset + i * multiplier;
            }
            return stats;
        };

        using tablet_sizes_map = std::unordered_map<dht::token_range, uint64_t>;
        auto sizes_of = [] (const locator::load_stats& stats, host_id h, table_id table) -> tablet_sizes_map {
            auto& tablet_sizes = stats.tablet_stats.at(h).tablet_sizes;
            if (auto it = tablet_sizes.find(table); it != tablet_sizes.end()) {
                return it->second;
            }
            return {};
        };

        // Merge: old tablets 2i and 2i+1 form new tablet i.
        bool merge_reconciled;
        {
            size_t tablet_count_after_merge = tablet_count / 2;
            set_tablet_count(tablet_count_after_merge);

            auto stats = make_stats(1);
            auto reconciled = stats.reconcile_tablets_resize({ base }, *old_tmptr, *stm.get());
            BOOST_REQUIRE(reconciled);

            tablet_sizes_map expected_base;
            tablet_sizes_map expected_colocated;
            locator::tablet_map tmap_after_merge(tablet_count_after_merge);
            for (size_t i = 0; i < tablet_count_after_merge; ++i) {
                dht::token_range trange {tmap_after_merge.get_token_range(locator::tablet_id{i})};
                expected_base[trange] = (2 * i) + (2 * i + 1);
                expected_colocated[trange] = (colocated_offset + 2 * i) + (colocated_offset + 2 * i + 1);
            }
            BOOST_REQUIRE(sizes_of(*reconciled, host, base) == expected_base);
            merge_reconciled = sizes_of(*reconciled, host, colocated) == expected_colocated;
        }

        // Split: old tablet i forms new tablets 2i and 2i+1, each with half the size.
        bool split_reconciled;
        {
            size_t tablet_count_after_split = tablet_count * 2;
            set_tablet_count(tablet_count_after_split);

            auto stats = make_stats(2);
            auto reconciled = stats.reconcile_tablets_resize({ base }, *old_tmptr, *stm.get());
            BOOST_REQUIRE(reconciled);

            tablet_sizes_map expected_base;
            tablet_sizes_map expected_colocated;
            locator::tablet_map tmap_after_split(tablet_count_after_split);
            for (size_t i = 0; i < tablet_count_after_split; ++i) {
                dht::token_range trange {tmap_after_split.get_token_range(locator::tablet_id{i})};
                expected_base[trange] = i / 2;
                expected_colocated[trange] = (colocated_offset + 2 * (i / 2)) / 2;
            }
            BOOST_REQUIRE(sizes_of(*reconciled, host, base) == expected_base);
            split_reconciled = sizes_of(*reconciled, host, colocated) == expected_colocated;
        }

        BOOST_CHECK_MESSAGE(merge_reconciled && split_reconciled,
                fmt::format("co-located table reconciled after merge: {}, after split: {}", merge_reconciled, split_reconciled));
    }, cfg).get();
}

SEASTAR_TEST_CASE(test_load_stats_migrate_tablet_size) {

    auto table = table_id(utils::UUID_gen::get_time_UUID());
    auto host1 = host_id(utils::UUID_gen::get_time_UUID());
    auto host2 = host_id(utils::UUID_gen::get_time_UUID());

    tablet_map tmap(8);
    tablet_id tid(1);
    const uint64_t tablet_size = 42;
    const table_group_set tables {table};
    range_based_tablet_id rb_tid{table, tmap.get_token_range(tid)};
    global_tablet_id gid{table, tid};

    // Check tablet size is correctly migrated
    {
        load_stats stats;
        stats.tablet_stats[host1].tablet_sizes[table][rb_tid.range] = tablet_size;
        stats.tablet_stats[host2] = {};

        auto new_load_stats = stats.migrate_tablet_size(host1, host2, gid, rb_tid.range, tables);
        BOOST_REQUIRE(new_load_stats);

        // Check tablet size is on host2
        auto tablet_size_opt = new_load_stats->get_tablet_size(host2, rb_tid);
        BOOST_REQUIRE(tablet_size_opt);
        BOOST_REQUIRE(*tablet_size_opt == tablet_size);

        // Check tablet size is not on host1
        tablet_size_opt = new_load_stats->get_tablet_size(host1, rb_tid);
        BOOST_REQUIRE(!tablet_size_opt);

        // Check the migration removed the entry for the table after removing the last tablet size
        BOOST_REQUIRE(!new_load_stats->tablet_stats.at(host1).tablet_sizes.contains(table));
    }

    // Check migrate_tablet_size() returns nullptr when tablet is not found on leaving replica
    {
        load_stats stats;
        stats.tablet_stats[host1] = {};
        stats.tablet_stats[host2] = {};

        auto new_load_stats = stats.migrate_tablet_size(host1, host2, gid, rb_tid.range, tables);
        BOOST_REQUIRE(!new_load_stats);
    }

    // Check migrate_tablet_size() returns nullptr when tablet is already on pending replica
    {
        load_stats stats;
        stats.tablet_stats[host1].tablet_sizes[table][rb_tid.range] = tablet_size;
        stats.tablet_stats[host2].tablet_sizes[table][rb_tid.range] = tablet_size;

        auto new_load_stats = stats.migrate_tablet_size(host1, host2, gid, rb_tid.range, tables);
        BOOST_REQUIRE(!new_load_stats);
    }

    // Check migrate_tablet_size() returns nullptr when leaving and pending replicas are equal
    {
        load_stats stats;
        stats.tablet_stats[host1].tablet_sizes[table][rb_tid.range] = tablet_size;
        stats.tablet_stats[host2] = {};

        auto new_load_stats = stats.migrate_tablet_size(host1, host1, gid, rb_tid.range, tables);
        BOOST_REQUIRE(!new_load_stats);
    }

    // Check migrate_tablet_size() returns nullptr when pending host is not found in load_stats
    {
        load_stats stats;
        stats.tablet_stats[host1].tablet_sizes[table][rb_tid.range] = tablet_size;

        auto new_load_stats = stats.migrate_tablet_size(host1, host2, gid, rb_tid.range, tables);
        BOOST_REQUIRE(!new_load_stats);
    }

    return make_ready_future<>();
}

SEASTAR_TEST_CASE(test_load_stats_rebuild_tablet_size) {
    auto table = table_id(utils::UUID_gen::get_time_UUID());
    auto host1 = host_id(utils::UUID_gen::get_time_UUID());
    auto host2 = host_id(utils::UUID_gen::get_time_UUID());
    auto host3 = host_id(utils::UUID_gen::get_time_UUID());

    tablet_map tmap(8);
    tablet_id tid(1);
    range_based_tablet_id rb_tid{table, tmap.get_token_range(tid)};
    global_tablet_id gid{table, tid};
    const std::unordered_set<tablet_replica> read_from {tablet_replica{host1, 0}, tablet_replica{host2, 0}};
    const table_group_set tables {table};

    // Check the rebuilt tablet gets the average size of the replicas it was rebuilt from
    {
        load_stats stats;
        stats.tablet_stats[host1].tablet_sizes[table][rb_tid.range] = 40;
        stats.tablet_stats[host2].tablet_sizes[table][rb_tid.range] = 60;
        stats.tablet_stats[host3] = {};

        auto new_load_stats = stats.rebuild_tablet_size(host3, read_from, gid, rb_tid.range, tables);
        BOOST_REQUIRE(new_load_stats);
        BOOST_REQUIRE(new_load_stats->get_tablet_size(host3, rb_tid) == 50);
        BOOST_REQUIRE(new_load_stats->get_tablet_size(host1, rb_tid) == 40);
        BOOST_REQUIRE(new_load_stats->get_tablet_size(host2, rb_tid) == 60);
    }

    // Check rebuild_tablet_size() returns nullptr when a source replica lacks the tablet size
    {
        load_stats stats;
        stats.tablet_stats[host1].tablet_sizes[table][rb_tid.range] = 40;
        stats.tablet_stats[host2] = {};
        stats.tablet_stats[host3] = {};

        auto new_load_stats = stats.rebuild_tablet_size(host3, read_from, gid, rb_tid.range, tables);
        BOOST_REQUIRE(!new_load_stats);
    }

    // Check rebuild_tablet_size() returns nullptr when pending host is not found in load_stats
    {
        load_stats stats;
        stats.tablet_stats[host1].tablet_sizes[table][rb_tid.range] = 40;
        stats.tablet_stats[host2].tablet_sizes[table][rb_tid.range] = 60;

        auto new_load_stats = stats.rebuild_tablet_size(host3, read_from, gid, rb_tid.range, tables);
        BOOST_REQUIRE(!new_load_stats);
    }

    return make_ready_future<>();
}

// Regression test for SCYLLADB-5244.
//
// The sizes of the co-located tables must move along with the base table's.
SEASTAR_TEST_CASE(test_load_stats_migrate_tablet_size_colocated) {
    auto base = table_id(utils::UUID_gen::get_time_UUID());
    auto colocated = table_id(utils::UUID_gen::get_time_UUID());
    auto host1 = host_id(utils::UUID_gen::get_time_UUID());
    auto host2 = host_id(utils::UUID_gen::get_time_UUID());

    tablet_map tmap(8);
    tablet_id tid(1);
    const dht::token_range trange = tmap.get_token_range(tid);
    range_based_tablet_id base_rb_tid{base, trange};
    range_based_tablet_id colocated_rb_tid{colocated, trange};
    global_tablet_id gid{base, tid};
    const table_group_set tables {base, colocated};

    load_stats stats;
    stats.tablet_stats[host1].tablet_sizes[base][trange] = 42;
    stats.tablet_stats[host1].tablet_sizes[colocated][trange] = 43;
    stats.tablet_stats[host2] = {};

    auto new_load_stats = stats.migrate_tablet_size(host1, host2, gid, trange, tables);
    BOOST_REQUIRE(new_load_stats);

    // The base table's size moves in any case.
    BOOST_REQUIRE(new_load_stats->get_tablet_size(host2, base_rb_tid) == 42);
    BOOST_REQUIRE(!new_load_stats->get_tablet_size(host1, base_rb_tid));

    auto colocated_on_host2 = new_load_stats->get_tablet_size(host2, colocated_rb_tid);
    auto colocated_on_host1 = new_load_stats->get_tablet_size(host1, colocated_rb_tid);
    BOOST_CHECK_MESSAGE(colocated_on_host2 == 43 && !colocated_on_host1,
            fmt::format("co-located table size found on pending host: {}, on leaving host: {}",
                        colocated_on_host2.has_value(), colocated_on_host1.has_value()));

    return make_ready_future<>();
}

// Regression test for SCYLLADB-5244.
//
// The co-located tables need a size estimate along with the base table's.
SEASTAR_TEST_CASE(test_load_stats_rebuild_tablet_size_colocated) {
    auto base = table_id(utils::UUID_gen::get_time_UUID());
    auto colocated = table_id(utils::UUID_gen::get_time_UUID());
    auto host1 = host_id(utils::UUID_gen::get_time_UUID());
    auto host2 = host_id(utils::UUID_gen::get_time_UUID());
    auto host3 = host_id(utils::UUID_gen::get_time_UUID());

    tablet_map tmap(8);
    tablet_id tid(1);
    const dht::token_range trange = tmap.get_token_range(tid);
    range_based_tablet_id base_rb_tid{base, trange};
    range_based_tablet_id colocated_rb_tid{colocated, trange};
    global_tablet_id gid{base, tid};
    const std::unordered_set<tablet_replica> read_from {tablet_replica{host1, 0}, tablet_replica{host2, 0}};
    const table_group_set tables {base, colocated};

    load_stats stats;
    stats.tablet_stats[host1].tablet_sizes[base][trange] = 40;
    stats.tablet_stats[host1].tablet_sizes[colocated][trange] = 10;
    stats.tablet_stats[host2].tablet_sizes[base][trange] = 60;
    stats.tablet_stats[host2].tablet_sizes[colocated][trange] = 30;
    stats.tablet_stats[host3] = {};

    auto new_load_stats = stats.rebuild_tablet_size(host3, read_from, gid, trange, tables);
    BOOST_REQUIRE(new_load_stats);

    // The base table's size gets an estimate in any case.
    BOOST_REQUIRE(new_load_stats->get_tablet_size(host3, base_rb_tid) == 50);

    auto colocated_on_host3 = new_load_stats->get_tablet_size(host3, colocated_rb_tid);
    BOOST_CHECK_MESSAGE(colocated_on_host3 == 20,
            fmt::format("co-located table size found on rebuilt host: {}", colocated_on_host3.has_value()));

    return make_ready_future<>();
}

// We want to generate the same uniform boundaries if tablet count is a power-of-two as
// we did before implementing support for arbitrary token boundaries.
// So that when advertising a "power of two" layout, e.g in the snapshot descriptor,
// it means the same thing for all scylla versions.
SEASTAR_THREAD_TEST_CASE(test_get_uniform_tokens_is_compatible_with_dht_last_token_of_compaction_group) {
    for (auto log2count : {0ul, 1ul, 2ul, 3ul, 10ul}) {
        auto tokens = dht::get_uniform_tokens(1ul << log2count);
        for (size_t i = 0; i < tokens.size(); i++) {
            testlog.debug("i {}, token {}", i, tokens[i]);
            BOOST_REQUIRE_EQUAL(tokens[i], dht::last_token_of_compaction_group(log2count, i));
            thread::maybe_yield();
        }
    }
}

SEASTAR_TEST_CASE(test_tablet_id_and_range_side) {
    static constexpr size_t tablet_count = 128;
    locator::tablet_map tmap(tablet_count);
    locator::tablet_map tmap_after_splitting(tablet_count * 2);

    for (size_t id = 0; id < tablet_count; id++) {
        auto left_id = tablet_id(id << 1);
        auto right_id = tablet_id(left_id.value() + 1);
        auto left_tr = tmap_after_splitting.get_token_range(left_id);
        auto right_tr = tmap_after_splitting.get_token_range(right_id);
        testlog.debug("id {}, left tr {}, right tr {}", id, left_tr, right_tr);

        auto test = [&tmap, id] (dht::token token, tablet_range_side expected_side) {
            auto [tid, side] = tmap.get_tablet_id_and_range_side(token);
            BOOST_REQUIRE_EQUAL(tid.value(), id);
            BOOST_REQUIRE_EQUAL(side, expected_side);
        };

        auto test_range = [&] (dht::token_range& tr, tablet_range_side expected_side) {
            auto lower_token = tr.start()->value() == dht::minimum_token() ? dht::first_token() : tr.start()->value();
            auto upper_token = tr.end()->value();
            test(next_token(lower_token), expected_side);
            test(upper_token, expected_side);
        };

        // Test the lower and upper bound of tablet's left and right ranges ("compaction groups").
        test_range(left_tr, tablet_range_side::left);
        test_range(right_tr, tablet_range_side::right);
    }

    return make_ready_future<>();
}

SEASTAR_THREAD_TEST_CASE(test_get_split_token_is_compatible_with_old_behavior) {
    for (auto tablet_count : {1ul, 2ul, 128ul, 1ul << log2ceil(100'000ul)}) {
        locator::tablet_map tmap(tablet_count);

        for (size_t id = 0; id < tablet_count; id++) {
            testlog.debug("tablet_count {}, id {}", tablet_count, id);
            auto split_tok = tmap.get_split_token(tablet_id(id));
            BOOST_REQUIRE_EQUAL(split_tok, dht::last_token_of_compaction_group(log2ceil(tablet_count * 2), id * 2));
        }

        thread::maybe_yield();
    }
}

// The sub-ranges storage_group::set_split_mode() hands to its split-ready compaction
// groups are derived from the group's own token range, without consulting the tablet
// map. Check that the derivation agrees with the map, which is what routes writes to
// those groups: the same split point, the same ranges the post-split tablets will
// have, and each side's range holding exactly the tokens the map sends to that side.
// A disagreement would give a group a range its own sstables fall outside of.
SEASTAR_THREAD_TEST_CASE(test_split_token_range_agrees_with_tablet_map) {
    for (auto tablet_count : {1ul, 2ul, 8ul, 128ul}) {
        locator::tablet_map tmap(tablet_count);
        locator::tablet_map tmap_after_splitting(tablet_count * 2);

        for (size_t id = 0; id < tablet_count; id++) {
            auto tid = tablet_id(id);
            auto range = tmap.get_token_range(tid);
            auto sub_ranges = replica::split_token_range(range);
            BOOST_REQUIRE(sub_ranges.has_value());
            const auto& [left, right] = *sub_ranges;
            testlog.debug("tablet_count {}, id {}, range {}, left {}, right {}", tablet_count, id, range, left, right);

            // Split at the same token the map splits at.
            BOOST_REQUIRE(left.end()->value() == tmap.get_split_token(tid));
            // The two halves are the ranges of the tablets the split will produce,
            // which handle_tablet_split_completion() installs once it completes.
            BOOST_REQUIRE(left == tmap_after_splitting.get_token_range(tablet_id(id * 2)));
            BOOST_REQUIRE(right == tmap_after_splitting.get_token_range(tablet_id(id * 2 + 1)));
            // Between them they cover the range being split, and no more.
            BOOST_REQUIRE(*left.start_copy() == *range.start_copy());
            BOOST_REQUIRE(*right.end_copy() == *range.end_copy());

            // A token the map routes to one side lies in that side's range, so a
            // split-ready group's range covers everything written to it.
            auto check = [&] (dht::token t, tablet_range_side expected_side, const dht::token_range& expected_range) {
                BOOST_REQUIRE_EQUAL(tmap.get_tablet_range_side(t), expected_side);
                BOOST_REQUIRE(expected_range.contains(t, dht::token_comparator()));
            };
            auto lower_token = range.start()->value() == dht::minimum_token() ? dht::first_token() : range.start()->value();
            check(next_token(lower_token), tablet_range_side::left, left);
            check(left.end()->value(), tablet_range_side::left, left);
            check(next_token(left.end()->value()), tablet_range_side::right, right);
            check(range.end()->value(), tablet_range_side::right, right);

            thread::maybe_yield();
        }
    }

    // A range which cannot be split reports so rather than returning a pair with an
    // empty side. Splitting a range holding a single token does not arise for a tablet
    // today, but it will for a tablet isolating a hot partition.
    auto t = dht::token::bias(uint64_t(1) << 63);   // an ordinary key token, mid-ring
    BOOST_REQUIRE(!replica::split_token_range(dht::token_range::make({t, false}, {next_token(t), true})));
    BOOST_REQUIRE(!replica::split_token_range(dht::token_range::make_singular(t)));
    BOOST_REQUIRE(!replica::split_token_range(dht::token_range::make_open_ended_both_sides()));
    BOOST_REQUIRE(!replica::split_token_range(dht::token_range::make_starting_with({t, false})));
    BOOST_REQUIRE(!replica::split_token_range(dht::token_range::make_ending_with({t, true})));
}

// Once a table is in split mode, each of a storage group's split-ready compaction
// groups should own the range of the tablet it will become, not the whole range of the
// tablet being split. Checked against the tablet map rather than against the way
// set_split_mode() derives the ranges, so that the two have to agree.
SEASTAR_THREAD_TEST_CASE(test_split_ready_groups_own_their_post_split_range) {
    auto cfg = tablet_cql_test_config();
    cfg.initial_tablets = std::bit_floor(this_smp_shard_count());
    do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql(
                "CREATE TABLE cf (pk int, ck int, v int, PRIMARY KEY (pk, ck))").get();

        for (unsigned i = 0; i < this_smp_shard_count() * 20; i++) {
            e.execute_cql(format("INSERT INTO cf (pk, ck, v) VALUES ({}, 0, 0)", i)).get();
        }

        e.db().invoke_on_all([] (replica::database& db) {
            auto& table = db.find_column_family("ks", "cf");
            return table.flush();
        }).get();

        e.db().invoke_on_all([] (replica::database& db) {
            auto& table = db.find_column_family("ks", "cf");
            return table.split_all_storage_groups(tasks::make_empty_task_info()).discard_result();
        }).get();

        e.db().invoke_on_all([] (replica::database& db) {
            auto& t = db.find_column_family("ks", "cf");
            auto& sgm = column_family_test::get_storage_group_manager(t);
            sgm->for_each_storage_group([&] (size_t id, replica::storage_group& sg) {
                const auto& groups = sg.split_ready_compaction_groups();
                THREADSAFE_BOOST_REQUIRE_EQUAL(groups.size(), 2);

                // A token on each side of the split point, taken from the bounds of
                // the range being split: its start is exclusive and belongs to the
                // preceding tablet, its end is inclusive and is the last token of
                // this one.
                auto range = sg.token_range();
                auto lower_token = range.start()->value() == dht::minimum_token()
                        ? dht::first_token() : next_token(range.start()->value());
                auto upper_token = range.end()->value();

                for (auto [side, token] : {std::pair(tablet_range_side::left, lower_token),
                                           std::pair(tablet_range_side::right, upper_token)}) {
                    const auto& cg = groups[size_t(side)];
                    auto expected = t.get_token_range_after_split(token);
                    testlog.debug("group {} side {} range {} expected {}", id, int(side), cg->token_range(), expected);
                    THREADSAFE_BOOST_REQUIRE(cg->token_range() == expected);
                    // The point of the narrower range: it is the range the group's
                    // own sstables can span, not twice it.
                    THREADSAFE_BOOST_REQUIRE(cg->token_range() != range);
                    THREADSAFE_BOOST_REQUIRE(cg->token_range().contains(token, dht::token_comparator()));
                }
            });
        }).get();
    }, std::move(cfg)).get();
}

SEASTAR_THREAD_TEST_CASE(basic_tablet_storage_splitting_test) {
    auto initial_tablets = std::bit_floor(this_smp_shard_count());
    auto cfg = tablet_cql_test_config();
    cfg.initial_tablets = initial_tablets;
    do_with_cql_env_thread([initial_tablets] (cql_test_env& e) {
        e.execute_cql(
                "CREATE TABLE cf (pk int, ck int, v int, PRIMARY KEY (pk, ck))").get();

        for (unsigned i = 0; i < this_smp_shard_count() * 20; i++) {
            e.execute_cql(format("INSERT INTO cf (pk, ck, v) VALUES ({}, 0, 0)", i)).get();
        }

        e.db().invoke_on_all([] (replica::database& db) {
            auto& table = db.find_column_family("ks", "cf");
            return table.flush();
        }).get();

        // The split decision wakes the replica's split monitor, which splits the storage groups.
        auto table = e.local_db().find_column_family("ks", "cf").schema()->id();
        e.execute_cql(format("ALTER TABLE ks.cf WITH tablets = {{'min_tablet_count': '{}'}}", 2 * initial_tablets)).get();
        auto& stm = e.shared_token_metadata().local();
        shared_load_stats load_stats;
        stm.get()->get_topology().for_each_node([&] (const locator::node& node) {
            load_stats.set_capacity(node.host_id(), service::default_target_tablet_size * node.get_shard_count());
        });
        load_stats.set_tablet_sizes(stm.get(), table, service::default_target_tablet_size);
        apply_resize_decisions(e, load_stats);
        BOOST_REQUIRE(stm.get()->tablets().get_tablet_map(table).needs_split());

        testlog.info("Waiting for sstables to be split...");
        auto deadline = lowres_clock::now() + std::chrono::minutes(1);
        while (!e.db().map_reduce0([] (replica::database& db) {
                    return make_ready_future<bool>(db.find_column_family("ks", "cf").all_storage_groups_split());
                }, true, std::logical_and<bool>()).get()) {
            BOOST_REQUIRE(lowres_clock::now() < deadline);
            seastar::sleep(std::chrono::milliseconds(100)).get();
        }
    }, std::move(cfg)).get();
}

// Compaction groups created after the table was started must contribute to the
// compaction backlog.
//
// replica::compaction_group's constructor builds a backlog tracker but never
// registers it with compaction_backlog_manager. The only registration path is
// table::set_compaction_strategy(), which runs at table start and on schema
// change, so it only ever covers the compaction groups that exist at that
// moment. The groups a tablet split creates keep a live, correctly charged
// tracker that nothing ever reads, and the shard reports no compaction backlog
// at all while sstables pile up in them.
//
// The split here is driven the same way a user would drive it: ALTER TABLE
// raising min_tablet_count, then the tablet scheduler.
SEASTAR_THREAD_TEST_CASE(test_compaction_backlog_of_compaction_groups_created_by_tablet_split) {
    auto cfg = tablet_cql_test_config();
    cfg.initial_tablets = std::bit_floor(this_smp_shard_count());
    cfg.db_config->tablets_per_shard_goal.set(10000); // Inhibit scaling-down of the count.
    do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE TABLE cf (pk int, ck int, v text, PRIMARY KEY (pk, ck))").get();
        auto table = e.local_db().find_column_family("ks", "cf").schema()->id();

        // Auto compaction would consume the very backlog this test observes.
        e.db().invoke_on_all([] (replica::database& db) {
            return db.find_column_family("ks", "cf").disable_auto_compaction();
        }).get();

        auto total_backlog = [&e] {
            return e.db().map_reduce0([] (replica::database& db) {
                return make_ready_future<double>(db.get_compaction_manager().backlog());
            }, double(0), std::plus<double>()).get();
        };
        auto total_sstables = [&e] {
            return e.db().map_reduce0([] (replica::database& db) {
                return make_ready_future<int64_t>(db.find_column_family("ks", "cf").sstables_count());
            }, int64_t(0), std::plus<int64_t>()).get();
        };

        // Each round produces one sstable per compaction group holding data. More than
        // min_compaction_threshold sstables of similar size, so the size-tiered backlog
        // tracker finds an interesting bucket.
        auto write_sstables = [&e] (int rounds, int key_base) {
            for (int round = 0; round < rounds; round++) {
                for (int i = 0; i < 256; i++) {
                    e.execute_cql(format("INSERT INTO cf (pk, ck, v) VALUES ({}, {}, 'payload to give the sstable some size')",
                                         key_base + round * 256 + i, round)).get();
                }
                e.db().invoke_on_all([] (replica::database& db) {
                    return db.find_column_family("ks", "cf").flush();
                }).get();
            }
        };

        write_sstables(8, 0);

        testlog.info("before split: sstables={} backlog={}", total_sstables(), total_backlog());
        // Sanity check: the compaction group that existed when the table was started is
        // registered, so the backlog does account for accumulated work.
        BOOST_REQUIRE_GT(total_backlog(), 0.0);

        testlog.info("Requesting a tablet split...");
        auto new_tablet_count = 2 * std::bit_floor(this_smp_shard_count());
        e.execute_cql(format("ALTER TABLE ks.cf WITH tablets = {{'min_tablet_count': '{}'}}", new_tablet_count)).get();

        auto& stm = e.shared_token_metadata().local();
        shared_load_stats load_stats;
        stm.get()->get_topology().for_each_node([&] (const locator::node& node) {
            load_stats.set_capacity(node.host_id(), service::default_target_tablet_size * node.get_shard_count());
        });
        load_stats.set_tablet_sizes(stm.get(), table, service::default_target_tablet_size);

        // Emit the split resize decision. The replica's own split monitor notices it
        // and splits the storage groups in the background.
        apply_resize_decisions(e, load_stats);

        // Wait for the replica to finish splitting, like the topology coordinator does.
        auto deadline = lowres_clock::now() + std::chrono::minutes(1);
        while (!e.db().map_reduce0([] (replica::database& db) {
                    return make_ready_future<bool>(db.find_column_family("ks", "cf").all_storage_groups_split());
                }, true, std::logical_and<bool>()).get()) {
            BOOST_REQUIRE(lowres_clock::now() < deadline);
            seastar::sleep(std::chrono::milliseconds(100)).get();
        }

        // Finalize the resize: the tablet count doubles and the groups created for the
        // split become the storage groups of the new tablets.
        load_stats.set_split_ready_seq_number(table, stm.get()->tablets().get_tablet_map(table).resize_decision().sequence_number);
        rebalance_tablets(e, &load_stats);
        BOOST_REQUIRE_EQUAL(stm.get()->tablets().get_tablet_map(table).tablet_count(), new_tablet_count);

        // Fill the compaction groups that the split created.
        write_sstables(8, 1000000);

        auto sstables_after = total_sstables();
        auto backlog_after = total_backlog();
        testlog.info("after split: sstables={} backlog={}", sstables_after, backlog_after);
        BOOST_REQUIRE_GT(sstables_after, 0);
        BOOST_REQUIRE_GT(backlog_after, 0.0);
    }, std::move(cfg)).get();
}

using rack_vector = std::vector<endpoint_dc_rack>;
using hosts_by_rack_map = std::unordered_map<sstring, std::vector<host_id>>;

// runs in seastar thread.
static void do_test_load_balancing_merge_colocation(cql_test_env& e, const int n_racks, const int rf, const int n_hosts,
                                                    const unsigned shard_count, const unsigned initial_tablets,
                                                    std::function<void(token_metadata&, tablet_map&, const rack_vector&, const hosts_by_rack_map&)> set_tablets) {
    topology_builder topo(e);

    rack_vector racks;
    for (int i = 0; i < n_racks; i++) {
        racks.push_back(topo.rack());
        topo.start_new_rack();
    }

    testlog.info("merge colocation test - hosts={}, racks={}, rf={}, shard_count={}, initial_tablets={}", n_hosts, racks.size(), rf, shard_count, initial_tablets);

    hosts_by_rack_map hosts_by_rack;

    for (int i = 0; i < n_hosts; ++i) {
        auto rack = racks[i % racks.size()];
        auto h = topo.add_node(node_state::normal, shard_count, rack);
        hosts_by_rack[rack.rack].push_back(h);
    }

    auto ks_name = add_keyspace(e, {{topo.dc(), rf}}, initial_tablets);
    auto table1 = add_table(e, ks_name).get();
    auto& stm = e.shared_token_metadata().local();

    {
        abort_source as;
        auto guard = e.get_raft_group0_client().start_operation(as).get();
        stm.mutate_token_metadata([&](token_metadata& tm) -> future<> {
            tablet_metadata& tmeta = tm.tablets();
            tablet_map tmap = tmeta.get_tablet_map(table1).clone();
            locator::resize_decision decision;
            // leaves growing mode, allowing for merge decision.
            decision.sequence_number = decision.next_sequence_number();
            tmap.set_resize_decision(std::move(decision));
            set_tablets(tm, tmap, racks, hosts_by_rack);
            tmeta.set_tablet_map(table1, std::move(tmap));
            tm.set_tablets(std::move(tmeta));
            return make_ready_future < > ();
        }).get();
        save_tablet_metadata(e.local_db(), stm.get()->tablets(), guard.write_timestamp()).get();
    }

    // Lower "initial" tablets option, allowing for merge decision.
    e.execute_cql(fmt::format("alter keyspace {} with tablets = {{'enabled': true, 'initial': 1}}", ks_name)).get();

    auto tablet_count = [&] {
        return stm.get()->tablets().get_tablet_map(table1).tablet_count();
    };
    shared_load_stats& load_stats = topo.get_shared_load_stats();
    load_stats.set_default_tablet_sizes(stm.get());
    auto do_rebalance_tablets = [&] () {
        rebalance_tablets(e, &load_stats);
    };

    const uint64_t target_tablet_size = service::default_target_tablet_size;
    auto merge_threshold = [&] () -> uint64_t {
        return (target_tablet_size * 0.5f) * tablet_count();
    };

    while (tablet_count() > 1) {
        load_stats.set_size(table1, merge_threshold() - 1);

        auto old_tablet_count = tablet_count();
        check_tablet_invariants(stm.get()->tablets());
        do_rebalance_tablets();
        check_tablet_invariants(stm.get()->tablets());
        BOOST_REQUIRE_LT(tablet_count(), old_tablet_count);
    }

    e.execute_cql(fmt::format("drop keyspace {}", ks_name)).get();
}

SEASTAR_THREAD_TEST_CASE(test_load_balancing_merge_colocation_with_random_load) {
    cql_test_config cfg;
    cfg.need_remote_proxy = true;
    do_with_cql_env_thread([] (auto& e) {
        auto seed = tests::random::get_int<int32_t>();
        std::mt19937 random_engine{seed};

        testlog.info("test_load_balancing_merge_colocation - seed {}", seed);

        for (auto i = 0; i < 10; i++) {
            const int rf = tests::random::get_int<int>(3, 3);
            const int n_racks = rf;
            const int n_hosts = tests::random::get_int<unsigned>(n_racks * rf, n_racks * rf * 2);
            const unsigned shard_count = tests::random::get_int<unsigned>(2, 12);
            const unsigned total_shard_count = n_hosts * shard_count;
            const unsigned initial_tablets = std::bit_ceil<unsigned>(tests::random::get_int<unsigned>(total_shard_count, total_shard_count * 10));

            auto set_tablets = [rf, shard_count] (token_metadata&, tablet_map& tmap, const rack_vector& racks, const hosts_by_rack_map& hosts_by_rack) {
                for (auto tid : tmap.tablet_ids()) {
                    testlog.debug("allocating replica in racks with rf {}", rf);
                    std::vector<host_id> replica_hosts = allocate_replicas_in_racks(racks, rf, hosts_by_rack);
                    tablet_replica_set replicas;
                    replicas.reserve(replica_hosts.size());
                    for (auto h : replica_hosts) {
                        replicas.push_back(tablet_replica {h, tests::random::get_int<shard_id>(0, shard_count - 1)});
                    }
                    testlog.debug("allocating replicas for tablet {}: {}", tid, replicas);
                    tmap.set_tablet(tid, tablet_info {std::move(replicas)});
                }
            };

            do_test_load_balancing_merge_colocation(e, n_racks, rf, n_hosts, shard_count, initial_tablets, set_tablets);
        }
    }, std::move(cfg)).get();
}

SEASTAR_THREAD_TEST_CASE(test_load_balancing_merge_colocation_with_single_rack) {
    cql_test_config cfg{};
    cfg.need_remote_proxy = true;
    // This test purposefully uses just one rack, which means that we cannot enable
    // the `rf_rack_valid_keyspaces` configuration option because we won't be able to create
    // a keyspace with RF > 1.
    cfg.db_config->rf_rack_valid_keyspaces.set(false);
    // SCYLLA_TABLET_LB_ALGORITHM=pressure turns on enforce_rack_list, which this test cannot run with.
    cfg.db_config->enforce_rack_list.set(false);

    do_with_cql_env_thread([] (auto& e) {
        const int rf = 2;
        const int n_racks = 1;
        const int n_hosts = 2;
        const unsigned shard_count = 2;
        const unsigned initial_tablets = 2;

        auto set_tablets = [] (token_metadata&, tablet_map& tmap, const rack_vector& racks, const hosts_by_rack_map& hosts_by_rack) {
            auto& hosts = hosts_by_rack.at(racks.front().rack);
            auto host1 = hosts[0];
            auto host2 = hosts[1];
            tmap.set_tablet(tablet_id(0), tablet_info {
                tablet_replica_set {
                    tablet_replica {host1, shard_id(0)},
                    tablet_replica {host2, shard_id(0)},
                }
            });
            tmap.set_tablet(tablet_id(1), tablet_info {
                tablet_replica_set {
                    tablet_replica {host2, shard_id(0)},
                    tablet_replica {host1, shard_id(0)},
                }
            });
        };

        do_test_load_balancing_merge_colocation(e, n_racks, rf, n_hosts, shard_count, initial_tablets, set_tablets);
    }, cfg).get();
}

// Verify merge can proceed with multiple racks and RF=#racks
//
// Given replica sets (not in rack order):
// rack1 { n1, n2 }
// rack2 { n3, n4 }
//
// t0: { n1, n3 }
// t1: { n4, n2 }
//
SEASTAR_THREAD_TEST_CASE(test_load_balancing_merge_colocation_with_multiple_racks_and_rf_equals_racks) {
    cql_test_config cfg;
    cfg.need_remote_proxy = true;
    do_with_cql_env_thread([] (auto& e) {
        const int rf = 2;
        const int n_racks = rf;
        const int n_hosts = 4; // 2 nodes in each rack.
        const unsigned shard_count = 1;
        const unsigned initial_tablets = 2;

        auto set_tablets = [] (token_metadata&, tablet_map& tmap, const rack_vector& racks, const hosts_by_rack_map& hosts_by_rack) {
            auto& first_rack_hosts = hosts_by_rack.at(racks[0].rack);
            auto& second_rack_hosts = hosts_by_rack.at(racks[1].rack);

            tmap.set_tablet(tablet_id(0), tablet_info {
                tablet_replica_set {
                    tablet_replica {first_rack_hosts[0], shard_id(0)},
                    tablet_replica {second_rack_hosts[0], shard_id(0)},
                }
            });
            tmap.set_tablet(tablet_id(1), tablet_info {
                tablet_replica_set {
                    tablet_replica {second_rack_hosts[1], shard_id(0)},
                    tablet_replica {first_rack_hosts[1], shard_id(0)},
                }
            });
        };

        do_test_load_balancing_merge_colocation(e, n_racks, rf, n_hosts, shard_count, initial_tablets, set_tablets);
    }, std::move(cfg)).get();
}

SEASTAR_THREAD_TEST_CASE(test_load_balancing_merge_colocation_with_decomission) {
    cql_test_config cfg{};
    cfg.need_remote_proxy = true;
    // The scenario this test addresses cannot happen with `rf_rack_valid_keyspaces` set to true.
    //
    // Among the tablet replicas for a given tablet, there CANNOT be two nodes from the same rack.
    // After the decommission of B, both tablets will reside on ALL other nodes, which implies that
    // they're on pairwise distinct racks. However, since B was taking part in replication of the
    // tablets, it must've been among the replicas of at least one of the tablets and, for the very
    // same reason, it must be on a separate rack. Hence, all nodes must reside on pairwise distinct racks.
    //
    // So, we if want to keep the current number of nodes and RF, we must have 4 racks. But we cannot
    // do that until we've implemented scylladb/scylladb#23737. Besides, the test seems to rely on
    // using just one rack, which makes it incompatible with `rf_rack_valid_keyspaces: true` anyway.
    cfg.db_config->rf_rack_valid_keyspaces.set(false);
    // SCYLLA_TABLET_LB_ALGORITHM=pressure turns on enforce_rack_list, which this test cannot run with.
    cfg.db_config->enforce_rack_list.set(false);

    do_with_cql_env_thread([] (auto& e) {
        const int rf = 3;
        const int n_racks = 1;
        const int n_hosts = 4;
        const unsigned shard_count = 2;
        const unsigned initial_tablets = 2;

        auto set_tablets = [&] (token_metadata& tm, tablet_map& tmap, const rack_vector& racks, const hosts_by_rack_map& hosts_by_rack) {
            auto& rack = racks.front();
            auto& hosts = hosts_by_rack.at(rack.rack);
            BOOST_REQUIRE(hosts.size() == 4);
            auto a = hosts[0];
            auto b = hosts[1];
            auto c = hosts[2];
            auto d = hosts[3];

            // nodes   = {A, B, C, D}
            // tablet1 = {A, B, C}
            // tablet2 = {A, B, D}
            // viable target for {tablet1, B} is D.
            // viable target for {tablet2, B} is C.
            //
            // Decomission should succeed by migrating away even co-located replicas of sibling tablets that don't share viable targets.
            // That should produce:
            // tablet1 = {A, D, C}
            // tablet2 = {A, C, D}

            auto decision = tmap.resize_decision();
            decision.way = locator::resize_decision::merge{};
            tmap.set_resize_decision(std::move(decision));
            tm.update_topology(b, rack, node::state::being_decommissioned, shard_count);

            tmap.set_tablet(tablet_id(0), tablet_info {
                tablet_replica_set {
                    tablet_replica {a, shard_id(0)},
                    tablet_replica {b, shard_id(0)},
                    tablet_replica {c, shard_id(0)},
                }
            });
            tmap.set_tablet(tablet_id(1), tablet_info {
                tablet_replica_set {
                    tablet_replica {a, shard_id(0)},
                    tablet_replica {b, shard_id(0)},
                    tablet_replica {d, shard_id(0)},
                }
            });
        };

        do_test_load_balancing_merge_colocation(e, n_racks, rf, n_hosts, shard_count, initial_tablets, set_tablets);
    }, cfg).get();
}

SEASTAR_THREAD_TEST_CASE(test_load_balancing_resize_requests) {
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);

        topo.add_node(node_state::normal, 2);
        topo.start_new_rack();
        topo.add_node(node_state::normal, 2);

        const size_t initial_tablets = 2;
        auto ks_name = add_keyspace(e, {{topo.dc(), 2}}, initial_tablets);
        auto table1 = add_table(e, ks_name).get();

        auto& stm = e.shared_token_metadata().local();

        auto tablet_count = [&] {
            return stm.get()->tablets().get_tablet_map(table1).tablet_count();
        };

        auto resize_decision = [&] {
            return stm.get()->tablets().get_tablet_map(table1).resize_decision();
        };

        shared_load_stats& load_stats = topo.get_shared_load_stats();
        load_stats.set_default_tablet_sizes(stm.get());
        auto do_rebalance_tablets = [&] () {
            rebalance_tablets(e, &load_stats, {}, nullptr, false); // no auto-split
        };

        const uint64_t max_tablet_size = service::default_target_tablet_size * 2;
        auto to_size_in_bytes = [&] (double max_tablet_size_pctg) -> uint64_t {
            return (max_tablet_size * max_tablet_size_pctg) * tablet_count();
        };


        const auto initial_ready_seq_number = std::numeric_limits<locator::resize_decision::seq_number_t>::min();

        load_stats.set_split_ready_seq_number(table1, initial_ready_seq_number);

        // avg size moved above target size, so merge is cancelled
        {
            load_stats.set_size(table1, to_size_in_bytes(0.75));

            do_rebalance_tablets();
            BOOST_REQUIRE_EQUAL(tablet_count(), initial_tablets);
            BOOST_REQUIRE(std::holds_alternative<locator::resize_decision::none>(resize_decision().way));
        }

        // Drop initial tablet count to 1 so merge can happen.
        e.execute_cql(fmt::format("alter keyspace {} with tablets = {{'enabled': true, 'initial': 1}}", ks_name)).get();

        // avg size hits split threshold, and balancer emits split request
        {
            load_stats.set_size(table1, to_size_in_bytes(1.1));

            do_rebalance_tablets();
            BOOST_REQUIRE_EQUAL(tablet_count(), initial_tablets);
            BOOST_REQUIRE(std::holds_alternative<locator::resize_decision::split>(resize_decision().way));
            BOOST_REQUIRE_GT(resize_decision().sequence_number, 0);
        }

        // replicas set their split status as ready, and load balancer finalizes split generating a new
        // tablet map, twice as large as the previous one.
        {
            load_stats.set_split_ready_seq_number(table1, resize_decision().sequence_number);

            do_rebalance_tablets();

            BOOST_REQUIRE_EQUAL(tablet_count(), initial_tablets * 2);
            BOOST_REQUIRE(std::holds_alternative<locator::resize_decision::none>(resize_decision().way));
        }

        // Check that balancer detects table size dropped to 0 and reduces tablet count down to 1 through merges.
        {
            load_stats.set_size(table1, to_size_in_bytes(0.0));
            load_stats.set_split_ready_seq_number(table1, initial_ready_seq_number);

            do_rebalance_tablets();
            BOOST_REQUIRE_EQUAL(tablet_count(), 1);
        }

    }).get();
}

SEASTAR_THREAD_TEST_CASE(test_load_balancer_resize_disabling) {
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);

        topo.add_node(node_state::normal, 2);
        topo.start_new_rack();
        topo.add_node(node_state::normal, 2);

        const size_t initial_tablets = 2;
        auto ks_name = add_keyspace(e, {{topo.dc(), 2}}, initial_tablets);
        auto table1 = add_table(e, ks_name).get();

        auto& stm = e.shared_token_metadata().local();

        auto tablet_count = [&] {
            return stm.get()->tablets().get_tablet_map(table1).tablet_count();
        };

        auto resize_decision = [&] {
            return stm.get()->tablets().get_tablet_map(table1).resize_decision();
        };

        auto set_resize_enabled = [&] (bool enabled) {
            // Reloading tablet metadata takes the setting from the topology state.
            e.get_topology_state_machine().local()._topology.tablet_resize_enabled = enabled;
            stm.mutate_token_metadata([&] (token_metadata& tm) {
                tm.tablets().set_resize_enabled(enabled);
                return make_ready_future<>();
            }).get();
        };

        shared_load_stats& load_stats = topo.get_shared_load_stats();
        load_stats.set_default_tablet_sizes(stm.get());
        auto do_rebalance_tablets = [&] () {
            rebalance_tablets(e, &load_stats, {}, nullptr, false); // no auto-split
        };

        const uint64_t max_tablet_size = service::default_target_tablet_size * 2;
        const uint64_t split_size = max_tablet_size * 1.1 * initial_tablets;

        load_stats.set_split_ready_seq_number(table1, std::numeric_limits<locator::resize_decision::seq_number_t>::min());
        load_stats.set_size(table1, split_size);

        // No decision is made while resize is disabled.
        {
            set_resize_enabled(false);

            do_rebalance_tablets();
            BOOST_REQUIRE_EQUAL(tablet_count(), initial_tablets);
            BOOST_REQUIRE(std::holds_alternative<locator::resize_decision::none>(resize_decision().way));
        }

        {
            set_resize_enabled(true);

            do_rebalance_tablets();
            BOOST_REQUIRE_EQUAL(tablet_count(), initial_tablets);
            BOOST_REQUIRE(std::holds_alternative<locator::resize_decision::split>(resize_decision().way));
        }

        // A pending split is not finalized while resize is disabled, even though the replicas are split ready.
        {
            load_stats.set_split_ready_seq_number(table1, resize_decision().sequence_number);
            set_resize_enabled(false);

            do_rebalance_tablets();
            BOOST_REQUIRE_EQUAL(tablet_count(), initial_tablets);
            BOOST_REQUIRE(std::holds_alternative<locator::resize_decision::split>(resize_decision().way));
        }

        // The split completes once resize is enabled.
        {
            set_resize_enabled(true);

            do_rebalance_tablets();
            BOOST_REQUIRE_EQUAL(tablet_count(), initial_tablets * 2);
            BOOST_REQUIRE(std::holds_alternative<locator::resize_decision::none>(resize_decision().way));
        }
    }).get();
}

SEASTAR_THREAD_TEST_CASE(test_drain_node_without_capacity) {
    do_with_cql_env_thread([] (auto& e) {
        scoped_logger_level lb_log("load_balancer", seastar::log_level::debug);

        topology_builder topo(e);

        auto host1 = topo.add_node(node_state::normal, 2);
        auto host2 = topo.add_node(node_state::normal, 2);

        const uint64_t node_capacity = 100UL * 1024UL * 1024UL * 1024UL;
        topo.get_shared_load_stats().set_capacity(host1, node_capacity);

        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 16);
        auto table = add_table(e, ks_name).get();

        topo.set_node_state(host2, node_state::removing);

        auto& stm = e.shared_token_metadata().local();
        topo.get_shared_load_stats().set_default_tablet_sizes(stm.get());

        rebalance_tablets(e, &topo.get_shared_load_stats());

        // check that all tablets have been migrated from host2 to host1
        auto& tmap = stm.get()->tablets().get_tablet_map(table);
        tmap.for_each_tablet([&](auto tid, auto& tinfo) {
            for (auto& replica : tinfo.replicas) {
                BOOST_REQUIRE_EQUAL(replica.host, host1);
            }
            return make_ready_future<>();
        }).get();
  }).get();
}

// Verifies that the intranode shard balancer respects the size-based balance threshold
// and does not issue migrations when the load difference between shards is within the threshold.
// Without the threshold check, the balancer would keep issuing migrations of small tablets
// from the slightly-heavier shard until load difference reaches exactly 0, or it can't find
// a tablet to migrate because all migrations would go against convergence.
SEASTAR_THREAD_TEST_CASE(test_intranode_balance_threshold) {
    auto cfg = tablet_cql_test_config();
    // Set the balance threshold explicitly. It belongs to the size-based planner.
    cfg.db_config->size_based_balance_threshold_percentage.set(1.0);
    cfg.db_config->tablet_load_balancer_algorithm.set(sstring("size-based"));
    do_with_cql_env_thread([] (auto& e) {
        scoped_logger_level lb_log("load_balancer", seastar::log_level::debug);

        topology_builder topo(e);

        // Single node with 2 shards, RF=1. This isolates intranode balancing.
        const unsigned shard_count = 2;
        auto host1 = topo.add_node(node_state::normal, shard_count);

        // Set up capacity for size-based balancing mode.
        // Each shard has 100GB capacity, so the node has 200GB total.
        const uint64_t shard_capacity = 100UL * 1024UL * 1024UL * 1024UL;
        const uint64_t node_capacity = shard_capacity * shard_count;
        topo.get_shared_load_stats().set_capacity(host1, node_capacity);

        // Create a table with 512 tablets.
        // Place 257 on shard 0 and 255 on shard 1, all with the same size.
        // This gives:
        //   Relative load diff = (257 - 255) / 257 = 0.78% < 1% threshold
        // But each individual tablet passes the per-tablet convergence check:
        //   257*S > 255*S + S  =>  257 > 256  =>  true
        // So without the threshold fix, the balancer issues a migration.
        // With the fix, it recognizes the node is balanced and stops.
        const size_t tablet_count = 512;
        size_t tablets_on_shard0 = 257;
        size_t tablets_on_shard1 = 255;
        const uint64_t tablet_size = 100UL * 1024UL * 1024UL; // 100MB each

        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, tablet_count);
        auto table1 = add_table(e, ks_name).get();

        auto& stm = e.shared_token_metadata().local();
        auto& load_stats = topo.get_shared_load_stats();

        auto mutate_tmap = [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(tablet_count);
            auto tid = tmap.first_tablet();
            for (size_t i = 0; i < tablets_on_shard0; ++i) {
                tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set { tablet_replica {host1, 0} }
                });
                if (i < tablets_on_shard0 - 1) {
                    tid = *tmap.next_tablet(tid);
                }
            }
            for (size_t i = 0; i < tablets_on_shard1; ++i) {
                tid = *tmap.next_tablet(tid);
                tmap.set_tablet(tid, tablet_info {
                    tablet_replica_set { tablet_replica {host1, 1} }
                });
            }
            tmeta.set_tablet_map(table1, std::move(tmap));
            co_return;
        };

        mutate_tablets(e, mutate_tmap);

        // Set uniform per-tablet sizes
        auto& tmap = stm.get()->tablets().get_tablet_map(table1);
        tmap.for_each_tablet([&] (tablet_id tid, const tablet_info& tinfo) {
            locator::range_based_tablet_id rb_tid {table1, tmap.get_token_range(tid)};
            load_stats.set_tablet_size(host1, rb_tid, tablet_size);
            return make_ready_future<>();
        }).get();
        load_stats.set_size(table1, tablet_count * tablet_size);

        // Call the balancer once and verify NO intranode migrations in the plan.
        auto& talloc = e.get_tablet_allocator().local();
        auto& topology = e.get_topology_state_machine().local()._topology;
        auto& sys_ks = e.get_system_keyspace().local();

        {
            auto plan = talloc.balance_tablets(stm.get(), &topology, &sys_ks, load_stats.get()).get();
            for (auto&& mig : plan.migrations()) {
                BOOST_REQUIRE_MESSAGE(mig.kind != tablet_transition_kind::intranode_migration,
                    "Unexpected intranode migration when load difference is within threshold");
            }
        }

        // Now create a clearly unbalanced scenario: 307 vs 205 tablets.
        // Relative diff = (307 - 205) / 307 = 33% >> 1% threshold
        tablets_on_shard0 = 307;
        tablets_on_shard1 = 205;

        mutate_tablets(e, mutate_tmap);

        // Update tablet sizes for new layout
        auto& tmap2 = stm.get()->tablets().get_tablet_map(table1);
        tmap2.for_each_tablet([&] (tablet_id tid, const tablet_info& tinfo) {
            locator::range_based_tablet_id rb_tid {table1, tmap2.get_token_range(tid)};
            load_stats.set_tablet_size(host1, rb_tid, tablet_size);
            return make_ready_future<>();
        }).get();

        // Call balancer once - this time intranode migrations SHOULD be emitted.
        {
            auto plan = talloc.balance_tablets(stm.get(), &topology, &sys_ks, load_stats.get()).get();
            bool saw_intranode_migration = false;
            for (auto&& mig : plan.migrations()) {
                if (mig.kind == tablet_transition_kind::intranode_migration) {
                    saw_intranode_migration = true;
                    break;
                }
            }
            BOOST_REQUIRE_MESSAGE(saw_intranode_migration,
                "Expected intranode migration when load difference exceeds threshold");
        }
    }, cfg).get();
}

// Reproduces SCYLLADB-6531: when an inter-node migration is not emitted
// because its source shard has no free streaming capacity, the intra-node
// plan must not act as if that migration took the tablet's load off the shard.
SEASTAR_THREAD_TEST_CASE(test_no_intranode_migration_for_skipped_internode_migration) {
    auto cfg = tablet_cql_test_config();
    // The regression is in the size-based planner's intra-node plan.
    cfg.db_config->tablet_load_balancer_algorithm.set(sstring("size-based"));
    cfg.db_config->tablet_streaming_read_concurrency_per_shard.set(1);
    cfg.db_config->tablet_streaming_write_concurrency_per_shard.set(1);
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);
        const unsigned shard_count = 2;
        auto host1 = topo.add_node(node_state::normal, shard_count);
        auto host2 = topo.add_node(node_state::normal, shard_count);

        const uint64_t gb = 1024UL * 1024UL * 1024UL;
        auto& load_stats = topo.get_shared_load_stats();
        load_stats.set_capacity(host1, 10000 * gb);
        load_stats.set_capacity(host2, 10000 * gb);

        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 1);
        auto table_x = add_table(e, ks_name).get();
        auto table_y = add_table(e, ks_name).get();

        struct placement {
            tablet_replica replica;
            uint64_t size; // in GB
        };
        // host1's shard 0 has 15 tablets of table x (1000GB), and is getting
        // one more (50GB) from shard 1, so shard 1 has no free streaming read
        // capacity. Most of table x is on host2 (1600GB), so moving more of
        // it there is bad for the table's balance.
        std::vector<placement> x_tablets;
        for (int i = 0; i < 15; ++i) {
            x_tablets.push_back({{host1, 0}, i == 0 ? 76 : 66});
        }
        const size_t migrating_x_tablet = x_tablets.size();
        x_tablets.push_back({{host1, 1}, 50});
        for (int i = 0; i < 16; ++i) {
            x_tablets.push_back({{host2, shard_id(i % 2)}, 100});
        }
        // host1's shard 1 has all of table y (8 tablets, 1000GB), so moving
        // a tablet of table y to host2 is good for the table's balance.
        std::vector<placement> y_tablets;
        for (int i = 0; i < 8; ++i) {
            y_tablets.push_back({{host1, 1}, 125});
        }

        auto make_tmap = [&] (const std::vector<placement>& tablets, std::optional<size_t> migrating) {
            tablet_map tmap(tablets.size());
            auto tid = tmap.first_tablet();
            for (size_t i = 0; i < tablets.size(); ++i) {
                tmap.set_tablet(tid, tablet_info{tablet_replica_set{tablets[i].replica}});
                if (migrating && i == *migrating) {
                    tmap.set_tablet_transition_info(tid, tablet_transition_info{
                        tablet_transition_stage::streaming,
                        tablet_transition_kind::intranode_migration,
                        tablet_replica_set{tablet_replica{host1, 0}},
                        tablet_replica{host1, 0}
                    });
                }
                if (i + 1 < tablets.size()) {
                    tid = *tmap.next_tablet(tid);
                }
            }
            return tmap;
        };
        mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
            tmeta.set_tablet_map(table_x, make_tmap(x_tablets, migrating_x_tablet));
            tmeta.set_tablet_map(table_y, make_tmap(y_tablets, std::nullopt));
            co_return;
        });

        auto& stm = e.shared_token_metadata().local();
        auto set_sizes = [&] (table_id table, const std::vector<placement>& tablets) {
            auto& tmap = stm.get()->tablets().get_tablet_map(table);
            uint64_t table_size = 0;
            auto tid = tmap.first_tablet();
            for (size_t i = 0; i < tablets.size(); ++i) {
                locator::range_based_tablet_id rb_tid{table, tmap.get_token_range(tid)};
                load_stats.set_tablet_size(tablets[i].replica.host, rb_tid, tablets[i].size * gb);
                table_size += tablets[i].size * gb;
                if (i + 1 < tablets.size()) {
                    tid = *tmap.next_tablet(tid);
                }
            }
            load_stats.set_size(table, table_size);
        };
        set_sizes(table_x, x_tablets);
        set_sizes(table_y, y_tablets);

        // host1 (2050GB) is more loaded than host2 (1600GB), so the balancer
        // wants to move a tablet of table y from host1's shard 1 to host2,
        // but shard 1 has no free streaming read capacity. With the true
        // shard loads (1050GB and 1000GB) no intra-node migration is
        // justified. But if the skipped migration's 125GB were taken off
        // shard 1, a tablet of table x would seem worth moving to it.
        auto& talloc = e.get_tablet_allocator().local();
        auto& topology = e.get_topology_state_machine().local()._topology;
        auto& sys_ks = e.get_system_keyspace().local();
        auto plan = talloc.balance_tablets(stm.get(), &topology, &sys_ks, load_stats.get()).get();
        for (auto&& mig : plan.migrations()) {
            testlog.info("planned migration: {}", mig);
            BOOST_REQUIRE_MESSAGE(mig.kind != tablet_transition_kind::intranode_migration,
                fmt::format("Unexpected intranode migration: {}", mig));
        }
    }, cfg).get();
}

// The number of replicas of a table on a host, or on one of its shards.
static size_t count_replicas_on(cql_test_env& e, table_id table, host_id host, std::optional<shard_id> shard = std::nullopt) {
    auto tm = e.shared_token_metadata().local().get();
    auto& tmap = tm->tablets().get_tablet_map(table);
    size_t n = 0;
    for (auto tid : tmap.tablet_ids()) {
        for (auto& r : tmap.get_tablet_info(tid).replicas) {
            n += r.host == host && (!shard || r.shard == *shard);
        }
    }
    return n;
}

// Puts all tablets of a table where `replicas_of` says, by tablet index.
static void place_tablets(cql_test_env& e, table_id table, size_t tablet_count,
        std::function<tablet_replica_set(size_t)> replicas_of) {
    mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
        tablet_map tmap(tablet_count);
        size_t i = 0;
        for (auto tid : tmap.tablet_ids()) {
            tmap.set_tablet(tid, tablet_info{replicas_of(i++)});
        }
        tmeta.set_tablet_map(table, std::move(tmap));
        co_return;
    });
}

// With a numeric replication factor and a DC balanced as a whole, a migration must not
// put two replicas of a tablet into one rack while another rack would be left without.
SEASTAR_THREAD_TEST_CASE(test_balancing_keeps_replicas_in_different_racks) {
    auto cfg = tablet_cql_test_config();
    cfg.db_config->rf_rack_valid_keyspaces.set(false);
    // SCYLLA_TABLET_LB_ALGORITHM=pressure turns on enforce_rack_list, which plans per rack, so
    // the planner would never see the DC as a whole.
    cfg.db_config->enforce_rack_list.set(false);
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);
        auto rack1 = topo.rack();
        auto rack2 = topo.start_new_rack();
        auto host1 = topo.add_node(node_state::normal, 1, rack1);
        auto host2 = topo.add_node(node_state::normal, 1, rack2);
        auto host3 = topo.add_node(node_state::normal, 1, rack2);
        auto& load_stats = topo.get_shared_load_stats();
        for (auto h : {host1, host2, host3}) {
            load_stats.set_capacity(h, 100 * default_target_tablet_size);
        }

        auto ks_name = add_keyspace(e, {{topo.dc(), 2}}, 4);
        auto table = add_table(e, ks_name).get();
        place_tablets(e, table, 4, [&] (size_t) {
            return tablet_replica_set{tablet_replica{host1, 0}, tablet_replica{host2, 0}};
        });
        load_stats.set_default_tablet_sizes(e.shared_token_metadata().local().get());

        rebalance_tablets(e, &load_stats);

        // host3 can only take replicas from host2, which is in its rack.
        BOOST_REQUIRE_EQUAL(count_replicas_on(e, table, host1), 4);
        BOOST_REQUIRE_EQUAL(count_replicas_on(e, table, host2), 2);
        BOOST_REQUIRE_EQUAL(count_replicas_on(e, table, host3), 2);
    }, cfg).get();
}

// A migration must not put a second replica of a tablet on a node, however imbalanced
// the nodes are.
SEASTAR_THREAD_TEST_CASE(test_balancing_does_not_put_two_replicas_on_a_node) {
    auto cfg = tablet_cql_test_config();
    cfg.db_config->rf_rack_valid_keyspaces.set(false);
    // SCYLLA_TABLET_LB_ALGORITHM=pressure turns on enforce_rack_list, which this test cannot run with.
    cfg.db_config->enforce_rack_list.set(false);
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);
        auto host1 = topo.add_node(node_state::normal, 1);
        auto host2 = topo.add_node(node_state::normal, 1);
        auto& load_stats = topo.get_shared_load_stats();
        // host2 is three times bigger, so host1 is three times fuller.
        load_stats.set_capacity(host1, 100 * default_target_tablet_size);
        load_stats.set_capacity(host2, 300 * default_target_tablet_size);

        auto ks_name = add_keyspace(e, {{topo.dc(), 2}}, 8);
        auto table = add_table(e, ks_name).get();
        place_tablets(e, table, 8, [&] (size_t) {
            return tablet_replica_set{tablet_replica{host1, 0}, tablet_replica{host2, 0}};
        });
        auto& stm = e.shared_token_metadata().local();
        load_stats.set_default_tablet_sizes(stm.get());

        auto& talloc = e.get_tablet_allocator().local();
        auto& topology = e.get_topology_state_machine().local()._topology;
        auto& sys_ks = e.get_system_keyspace().local();
        auto plan = talloc.balance_tablets(stm.get(), &topology, &sys_ks, load_stats.get()).get();
        BOOST_REQUIRE_EQUAL(plan.migrations().size(), 0);
    }, cfg).get();
}

// One round plans no more migrations out of a shard than tablet_streaming_read_concurrency_per_shard.
static void do_test_balancing_respects_streaming_read_limit(unsigned limit) {
    auto cfg = tablet_cql_test_config();
    cfg.db_config->tablet_streaming_read_concurrency_per_shard.set(unsigned{limit});
    do_with_cql_env_thread([limit] (auto& e) {
        topology_builder topo(e);
        // All tablets are on one shard, and the other node has room on 8 shards.
        auto host1 = topo.add_node(node_state::normal, 1);
        auto host2 = topo.add_node(node_state::normal, 8);
        auto& load_stats = topo.get_shared_load_stats();
        load_stats.set_capacity(host1, 100 * default_target_tablet_size);
        load_stats.set_capacity(host2, 800 * default_target_tablet_size);

        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 16);
        auto table = add_table(e, ks_name).get();
        place_tablets(e, table, 16, [&] (size_t) {
            return tablet_replica_set{tablet_replica{host1, 0}};
        });
        auto& stm = e.shared_token_metadata().local();
        load_stats.set_default_tablet_sizes(stm.get());

        auto& talloc = e.get_tablet_allocator().local();
        auto& topology = e.get_topology_state_machine().local()._topology;
        auto& sys_ks = e.get_system_keyspace().local();
        auto plan = talloc.balance_tablets(stm.get(), &topology, &sys_ks, load_stats.get()).get();
        BOOST_REQUIRE_EQUAL(plan.migrations().size(), limit);
        for (auto&& mig : plan.migrations()) {
            BOOST_REQUIRE(mig.src == (tablet_replica{host1, 0}));
            BOOST_REQUIRE_EQUAL(mig.dst->host, host2);
        }
    }, cfg).get();
}

SEASTAR_THREAD_TEST_CASE(test_balancing_respects_streaming_read_limit) {
    do_test_balancing_respects_streaming_read_limit(2);
}

SEASTAR_THREAD_TEST_CASE(test_balancing_respects_raised_streaming_read_limit) {
    do_test_balancing_respects_streaming_read_limit(4);
}

// Migrations which are already running use up the streaming limits of their shards. Two
// tablets of host1 are migrating to host2, as many as the default limits allow on one shard.
// With read_full, they leave host1's only shard, and host2 has a second shard with spare
// write capacity, so only the read limit of host1 blocks a new migration. Otherwise they
// leave host1's second shard and go to host2's only shard, so host1's first shard has
// spare read capacity, and only the write limit of host2 blocks one.
static void do_test_balancing_counts_running_migrations_in_streaming_limits(bool read_full) {
    do_with_cql_env_thread([read_full] (auto& e) {
        topology_builder topo(e);
        auto host1 = topo.add_node(node_state::normal, read_full ? 1 : 2);
        auto host2 = topo.add_node(node_state::normal, read_full ? 2 : 1);
        auto& load_stats = topo.get_shared_load_stats();
        for (auto h : {host1, host2}) {
            load_stats.set_capacity(h, 100 * default_target_tablet_size);
        }

        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 8);
        auto table = add_table(e, ks_name).get();
        mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(8);
            size_t i = 0;
            for (auto tid : tmap.tablet_ids()) {
                const bool migrating = i < 2;
                const shard_id src_shard = migrating && !read_full ? 1 : 0;
                tmap.set_tablet(tid, tablet_info{tablet_replica_set{tablet_replica{host1, src_shard}}});
                if (migrating) {
                    tmap.set_tablet_transition_info(tid, tablet_transition_info{
                        tablet_transition_stage::streaming,
                        tablet_transition_kind::migration,
                        tablet_replica_set{tablet_replica{host2, 0}},
                        tablet_replica{host2, 0}
                    });
                }
                ++i;
            }
            tmeta.set_tablet_map(table, std::move(tmap));
            co_return;
        });
        auto& stm = e.shared_token_metadata().local();
        load_stats.set_default_tablet_sizes(stm.get());

        auto& talloc = e.get_tablet_allocator().local();
        auto& topology = e.get_topology_state_machine().local()._topology;
        auto& sys_ks = e.get_system_keyspace().local();
        auto to_host2 = [&] (const migration_plan& plan) {
            return std::ranges::count_if(plan.migrations(), [&] (const auto& mig) {
                return mig.src->host == host1 && mig.dst->host == host2;
            });
        };
        // Counting the running migrations, host1 has 6 tablets and host2 has 2, but no
        // migration from host1 to host2 can start. Moves between the shards of a node may.
        auto plan = talloc.balance_tablets(stm.get(), &topology, &sys_ks, load_stats.get()).get();
        BOOST_REQUIRE_EQUAL(to_host2(plan), 0);

        // Once they finish, the next one starts.
        execute_transitions(stm);
        load_stats.set_default_tablet_sizes(stm.get());
        plan = talloc.balance_tablets(stm.get(), &topology, &sys_ks, load_stats.get()).get();
        BOOST_REQUIRE_GE(to_host2(plan), 1);
    }, tablet_cql_test_config()).get();
}

SEASTAR_THREAD_TEST_CASE(test_balancing_counts_running_migrations_in_streaming_limits) {
    do_test_balancing_counts_running_migrations_in_streaming_limits(true);
    do_test_balancing_counts_running_migrations_in_streaming_limits(false);
}

// When two tables are on the more loaded node, the tablets of the table which is
// imbalanced are the ones moved; the table which is already balanced is left alone,
// although most of the node's tablets are its tablets. Whichever table comes first.
static void do_test_balancing_moves_tablets_of_the_imbalanced_table(bool imbalanced_table_first) {
    do_with_cql_env_thread([imbalanced_table_first] (auto& e) {
        topology_builder topo(e);
        auto host1 = topo.add_node(node_state::normal, 1);
        auto host2 = topo.add_node(node_state::normal, 1);
        auto& load_stats = topo.get_shared_load_stats();
        for (auto h : {host1, host2}) {
            load_stats.set_capacity(h, 100 * default_target_tablet_size);
        }

        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 4);
        auto table1 = add_table(e, ks_name).get();
        auto table2 = add_table(e, ks_name).get();
        if (!imbalanced_table_first) {
            std::swap(table1, table2);
        }
        place_tablets(e, table1, 4, [&] (size_t) {
            return tablet_replica_set{tablet_replica{host1, 0}};
        });
        place_tablets(e, table2, 32, [&] (size_t i) {
            return tablet_replica_set{tablet_replica{i < 16 ? host1 : host2, 0}};
        });
        auto& stm = e.shared_token_metadata().local();
        load_stats.set_default_tablet_sizes(stm.get());

        rebalance_tablets(e, &load_stats, {}, [&] (const migration_plan& plan) {
            for (auto&& mig : plan.migrations()) {
                BOOST_REQUIRE_EQUAL(mig.tablet.table, table1);
            }
            return false;
        });

        for (auto h : {host1, host2}) {
            BOOST_REQUIRE_EQUAL(count_replicas_on(e, table1, h), 2);
            BOOST_REQUIRE_EQUAL(count_replicas_on(e, table2, h), 16);
        }
    }, tablet_cql_test_config()).get();
}

SEASTAR_THREAD_TEST_CASE(test_balancing_moves_tablets_of_the_imbalanced_table) {
    do_test_balancing_moves_tablets_of_the_imbalanced_table(true);
    do_test_balancing_moves_tablets_of_the_imbalanced_table(false);
}

// A node whose tablet sizes are not all known is left out: it is neither a source nor
// a destination, and the other nodes are still balanced.
SEASTAR_THREAD_TEST_CASE(test_balancing_goes_on_around_a_node_with_incomplete_tablet_sizes) {
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);
        auto host1 = topo.add_node(node_state::normal, 1);
        auto host2 = topo.add_node(node_state::normal, 1);
        auto host3 = topo.add_node(node_state::normal, 1);
        auto& load_stats = topo.get_shared_load_stats();
        for (auto h : {host1, host2, host3}) {
            load_stats.set_capacity(h, 100 * default_target_tablet_size);
        }

        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 16);
        auto table = add_table(e, ks_name).get();
        place_tablets(e, table, 16, [&] (size_t i) {
            return tablet_replica_set{tablet_replica{i < 12 ? host1 : host2, 0}};
        });
        auto& stm = e.shared_token_metadata().local();
        load_stats.set_default_tablet_sizes(stm.get());
        auto& host2_sizes = load_stats.stats.tablet_stats.at(host2).tablet_sizes.at(table);
        host2_sizes.erase(host2_sizes.begin());

        size_t migrations = 0;
        rebalance_tablets(e, &load_stats, {}, [&] (const migration_plan& plan) {
            for (auto&& mig : plan.migrations()) {
                BOOST_REQUIRE_EQUAL(mig.src->host, host1);
                BOOST_REQUIRE_EQUAL(mig.dst->host, host3);
                ++migrations;
            }
            return false;
        });

        BOOST_REQUIRE_EQUAL(migrations, 6);
        BOOST_REQUIRE_EQUAL(count_replicas_on(e, table, host1), 6);
        BOOST_REQUIRE_EQUAL(count_replicas_on(e, table, host2), 4);
        BOOST_REQUIRE_EQUAL(count_replicas_on(e, table, host3), 6);
    }, tablet_cql_test_config()).get();
}

// Tablets without data still count as load, so they are spread over the nodes.
SEASTAR_THREAD_TEST_CASE(test_balancing_spreads_empty_tablets) {
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);
        auto host1 = topo.add_node(node_state::normal, 1);
        auto host2 = topo.add_node(node_state::normal, 1);
        auto& load_stats = topo.get_shared_load_stats();
        for (auto h : {host1, host2}) {
            load_stats.set_capacity(h, 100 * default_target_tablet_size);
        }

        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 16);
        auto table = add_table(e, ks_name).get();
        place_tablets(e, table, 16, [&] (size_t) {
            return tablet_replica_set{tablet_replica{host1, 0}};
        });
        load_stats.set_tablet_sizes(e.shared_token_metadata().local().get(), table, 0);

        rebalance_tablets(e, &load_stats);

        BOOST_REQUIRE_EQUAL(count_replicas_on(e, table, host1), 8);
        BOOST_REQUIRE_EQUAL(count_replicas_on(e, table, host2), 8);
    }, tablet_cql_test_config()).get();
}

// Nodes whose load differs by less than size_based_balance_threshold_percentage are
// left alone.
SEASTAR_THREAD_TEST_CASE(test_balancing_leaves_nodes_within_the_balance_threshold) {
    auto cfg = tablet_cql_test_config();
    // The threshold belongs to the size-based planner.
    cfg.db_config->tablet_load_balancer_algorithm.set(sstring("size-based"));
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);
        auto host1 = topo.add_node(node_state::normal, 1);
        auto host2 = topo.add_node(node_state::normal, 1);
        auto& load_stats = topo.get_shared_load_stats();
        for (auto h : {host1, host2}) {
            load_stats.set_capacity(h, 1000 * default_target_tablet_size);
        }

        // 257 tablets against 255: the difference is 0.78% of the bigger load.
        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 512);
        auto table = add_table(e, ks_name).get();
        place_tablets(e, table, 512, [&] (size_t i) {
            return tablet_replica_set{tablet_replica{i < 257 ? host1 : host2, 0}};
        });
        auto& stm = e.shared_token_metadata().local();
        load_stats.set_default_tablet_sizes(stm.get());

        auto& talloc = e.get_tablet_allocator().local();
        auto& topology = e.get_topology_state_machine().local()._topology;
        auto& sys_ks = e.get_system_keyspace().local();
        auto plan = talloc.balance_tablets(stm.get(), &topology, &sys_ks, load_stats.get()).get();
        BOOST_REQUIRE_EQUAL(plan.migrations().size(), 0);
    }, std::move(cfg)).get();
}

// While a node is drained, tablets only leave that node: the other nodes are not
// balanced against each other.
SEASTAR_THREAD_TEST_CASE(test_drain_moves_only_tablets_of_the_drained_node) {
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);
        auto host1 = topo.add_node(node_state::decommissioning, 1);
        auto host2 = topo.add_node(node_state::normal, 1);
        auto host3 = topo.add_node(node_state::normal, 1);
        auto& load_stats = topo.get_shared_load_stats();
        for (auto h : {host1, host2, host3}) {
            load_stats.set_capacity(h, 100 * default_target_tablet_size);
        }

        // host2 is as loaded as the drained host1, and host3 is empty.
        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 16);
        auto table = add_table(e, ks_name).get();
        place_tablets(e, table, 16, [&] (size_t i) {
            return tablet_replica_set{tablet_replica{i < 8 ? host1 : host2, 0}};
        });
        load_stats.set_default_tablet_sizes(e.shared_token_metadata().local().get());

        rebalance_tablets(e, &load_stats, {}, [&] (const migration_plan& plan) {
            for (auto&& mig : plan.migrations()) {
                BOOST_REQUIRE_EQUAL(mig.src->host, host1);
            }
            return false;
        });

        BOOST_REQUIRE_EQUAL(count_replicas_on(e, table, host1), 0);
        BOOST_REQUIRE_EQUAL(count_replicas_on(e, table, host2) + count_replicas_on(e, table, host3), 16);
    }, tablet_cql_test_config()).get();
}

// Without the feature, system.tablets has no column for a tablet's raft group.
static cql_test_config strongly_consistent_tablet_cql_test_config() {
    cql_test_config cfg = tablet_cql_test_config();
    cfg.db_config->experimental_features(
        {db::experimental_features_t::feature::STRONGLY_CONSISTENT_TABLES},
        db::config::config_source::CommandLine
    );
    return cfg;
}

struct sc_and_ec_balancing_result {
    table_id sc_table;
    table_id ec_table;
    migration_plan plan;
};

// Runs one round of the load balancer on a node with 2 shards, which isolates intranode
// balancing, and two tables with RF=1 and `tablet_count` tablets each: a strongly
// consistent one and an eventually consistent one. All tablets are on shard 0, and far
// above the target tablet size, so both tables need their tablets moved and split.
static sc_and_ec_balancing_result balance_sc_and_ec_tables(cql_test_env& e, size_t tablet_count) {
    topology_builder topo(e);

    const unsigned shard_count = 2;
    auto host = topo.add_node(node_state::normal, shard_count);
    const uint64_t shard_capacity = 100UL * 1024UL * 1024UL * 1024UL;
    topo.get_shared_load_stats().set_capacity(host, shard_capacity * shard_count);

    auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, tablet_count);
    auto sc_table = add_table(e, ks_name).get();
    auto ec_table = add_table(e, ks_name).get();
    mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
        for (auto [table, with_raft_info] : {std::pair{sc_table, true}, std::pair{ec_table, false}}) {
            tablet_map tmap(tablet_count, with_raft_info);
            for (auto tid : tmap.tablet_ids()) {
                tmap.set_tablet(tid, tablet_info{tablet_replica_set{tablet_replica{host, 0}}});
                if (with_raft_info) {
                    tmap.set_tablet_raft_info(tid, tablet_raft_info{raft::group_id(utils::UUID_gen::get_time_UUID())});
                }
            }
            tmeta.set_tablet_map(table, std::move(tmap));
        }
        co_return;
    });

    auto& stm = e.shared_token_metadata().local();
    auto& load_stats = topo.get_shared_load_stats();
    const uint64_t tablet_size = service::default_target_tablet_size * 10;
    load_stats.set_tablet_sizes(stm.get(), sc_table, tablet_size);
    load_stats.set_tablet_sizes(stm.get(), ec_table, tablet_size);

    auto& talloc = e.get_tablet_allocator().local();
    auto& topology = e.get_topology_state_machine().local()._topology;
    auto& sys_ks = e.get_system_keyspace().local();
    return {
        .sc_table = sc_table,
        .ec_table = ec_table,
        .plan = talloc.balance_tablets(stm.get(), &topology, &sys_ks, load_stats.get()).get(),
    };
}

// Verifies that the load balancer doesn't move a strongly consistent tablet between the
// shards of a node, which strongly consistent tablets don't support yet, while it still
// does for an eventually consistent table next to it.
SEASTAR_THREAD_TEST_CASE(test_strongly_consistent_tablets_stay_on_their_shard) {
    do_with_cql_env_thread([] (cql_test_env& e) {
        const auto [sc_table, ec_table, plan] = balance_sc_and_ec_tables(e, 16);

        bool saw_ec_intranode_migration = false;
        for (auto&& mig : plan.migrations()) {
            BOOST_REQUIRE_MESSAGE(mig.tablet.table != sc_table,
                fmt::format("Unexpected {} of strongly consistent tablet {}", mig.kind, mig.tablet));
            saw_ec_intranode_migration |= mig.tablet.table == ec_table && mig.kind == tablet_transition_kind::intranode_migration;
        }
        BOOST_REQUIRE_MESSAGE(saw_ec_intranode_migration, "Expected intranode migrations of the eventually consistent table");
    }, strongly_consistent_tablet_cql_test_config()).get();
}

// Verifies that the load balancer doesn't split or merge a strongly consistent table, which
// strongly consistent tablets don't support yet, while it still splits an eventually
// consistent table next to it.
//
// One tablet per table, so that both tables fit into the shards one round of resize
// decisions may cover: a table whose tablets span more shards than are left gets no
// decision in that round, whether it is strongly consistent or not.
SEASTAR_THREAD_TEST_CASE(test_strongly_consistent_tables_are_not_resized) {
    do_with_cql_env_thread([] (cql_test_env& e) {
        const auto [sc_table, ec_table, plan] = balance_sc_and_ec_tables(e, 1);

        BOOST_REQUIRE_MESSAGE(!plan.resize_plan().resize.contains(sc_table),
            "Unexpected resize decision for the strongly consistent table");
        BOOST_REQUIRE_MESSAGE(plan.resize_plan().resize.contains(ec_table),
            "Expected a split decision for the eventually consistent table");
    }, strongly_consistent_tablet_cql_test_config()).get();
}

// Verifies that the load balancer moves strongly consistent tablets between nodes, which
// strongly consistent tablets support, when their load is uneven.
SEASTAR_THREAD_TEST_CASE(test_strongly_consistent_tablets_move_between_nodes) {
    do_with_cql_env_thread([] (cql_test_env& e) {
        topology_builder topo(e);

        // Two nodes of one shard each in one rack, so that balancing can only move a tablet
        // to the other node, and the rack doesn't rule it out.
        const uint64_t node_capacity = 100UL * 1024UL * 1024UL * 1024UL;
        auto host1 = topo.add_node(node_state::normal, 1, topo.rack());
        auto host2 = topo.add_node(node_state::normal, 1, topo.rack());
        topo.get_shared_load_stats().set_capacity(host1, node_capacity);
        topo.get_shared_load_stats().set_capacity(host2, node_capacity);

        // All tablets of a strongly consistent table are on host1.
        const size_t tablet_count = 16;
        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, tablet_count);
        auto sc_table = add_table(e, ks_name).get();
        mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(tablet_count, true);
            for (auto tid : tmap.tablet_ids()) {
                tmap.set_tablet(tid, tablet_info{tablet_replica_set{tablet_replica{host1, 0}}});
                tmap.set_tablet_raft_info(tid, tablet_raft_info{raft::group_id(utils::UUID_gen::get_time_UUID())});
            }
            tmeta.set_tablet_map(sc_table, std::move(tmap));
            co_return;
        });

        auto& stm = e.shared_token_metadata().local();
        auto& load_stats = topo.get_shared_load_stats();
        load_stats.set_tablet_sizes(stm.get(), sc_table, service::default_target_tablet_size);

        auto& talloc = e.get_tablet_allocator().local();
        auto& topology = e.get_topology_state_machine().local()._topology;
        auto& sys_ks = e.get_system_keyspace().local();
        auto plan = talloc.balance_tablets(stm.get(), &topology, &sys_ks, load_stats.get()).get();

        bool saw_migration_to_host2 = false;
        for (auto&& mig : plan.migrations()) {
            BOOST_REQUIRE_MESSAGE(mig.kind != tablet_transition_kind::intranode_migration,
                fmt::format("Unexpected intranode migration of strongly consistent tablet {}", mig.tablet));
            saw_migration_to_host2 |= mig.tablet.table == sc_table && mig.kind == tablet_transition_kind::migration
                    && mig.dst && mig.dst->host == host2;
        }
        BOOST_REQUIRE_MESSAGE(saw_migration_to_host2, "Expected migrations of strongly consistent tablets to the other node");
    }, strongly_consistent_tablet_cql_test_config()).get();
}

// Reads that ran through the reader semaphore of `group` (successful or failed), summed over all shards.
static uint64_t reader_semaphore_reads(cql_test_env& env, scheduling_group group) {
    return env.db().map_reduce0([group] (replica::database& db) {
        // get_reader_concurrency_semaphore() picks the semaphore of the current scheduling group.
        return with_scheduling_group(group, [&db] {
            const auto& stats = db.get_reader_concurrency_semaphore().get_stats();
            return stats.total_successful_reads + stats.total_failed_reads;
        });
    }, uint64_t(0), std::plus<uint64_t>()).get();
}

// Tasks that ran in `group`, summed over all shards.
static uint64_t tasks_processed_in(cql_test_env& env, scheduling_group group) {
    return env.db().map_reduce0([group] (replica::database&) {
        const sstring group_name = seastar::metrics::impl::escaped_string(group.name()).value();
        for (const auto& [instance, metric] : seastar::metrics::impl::get_value_map().at("scheduler_tasks_processed")) {
            if (instance.labels().at("group").value() == group_name) {
                return (*metric)().ui();
            }
        }
        BOOST_FAIL(fmt::format("no scheduler_tasks_processed series for scheduling group {}", group.name()));
        return uint64_t(0);
    }, uint64_t(0), std::plus<uint64_t>()).get();
}

// Reproduces SCYLLADB-7012: the raft servers of strongly consistent tablets ran in `gossip`, inherited from the
// group0 apply path that starts them. They must run in sl:default and still read system.raft_groups through the
// system reader semaphore: the sl:default semaphore sheds reads under overload, and a failed read stops the node.
SEASTAR_THREAD_TEST_CASE(test_strongly_consistent_raft_servers_run_in_sl_default) {
    // By default cql_test_env runs the body in sl:default. thread_attributes{default_scheduling_group()}
    // below moves the body to `main`, so only the raft servers can run tasks or reads in sl:default.
    do_with_cql_env_thread([] (cql_test_env& env) {
        const auto sl_default_group = env.service_level_controller_service().local().get_default_scheduling_group();
        const auto reads_before = reader_semaphore_reads(env, sl_default_group);
        env.execute_cql("CREATE KEYSPACE sc_ks WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}"
                " AND tablets = {'initial': 4} AND consistency = 'global'").get();
        env.execute_cql("CREATE TABLE sc_ks.tbl (pk int PRIMARY KEY, v int)").get();
        const auto tasks_before = tasks_processed_in(env, sl_default_group);
        // Each write waits for the leader of its tablet. So after the writes, every raft server
        // has loaded its state, and its leader_info_updater has read the truncate record.
        const int writes = 100;
        for (int pk = 0; pk < writes; ++pk) {
            env.execute_cql(fmt::format("INSERT INTO sc_ks.tbl (pk, v) VALUES ({}, {})", pk, pk),
                    std::make_unique<cql3::query_options>(db::consistency_level::QUORUM, std::vector<cql3::raw_value>())).get();
        }
        // Each write runs about 6 tasks in sl:default. Before the fix, with the raft servers in `gossip`,
        // the writes ran none. Require at least one task per write.
        BOOST_REQUIRE_GE(tasks_processed_in(env, sl_default_group) - tasks_before, uint64_t(writes));
        BOOST_REQUIRE_EQUAL(reader_semaphore_reads(env, sl_default_group), reads_before);
    }, strongly_consistent_tablet_cql_test_config(), thread_attributes{default_scheduling_group()}).get();
}

// SCYLLADB-7012: a raft verb sent from a service level's scheduling group, by a raft server or as a forwarded
// group0 request, uses the connection of a statement verb sent from that group. So the peer handles the verb
// in the same group. A raft verb sent from `gossip`, where the group0 server runs, keeps index 0.
SEASTAR_THREAD_TEST_CASE(test_raft_verbs_from_service_level_use_its_statement_connection) {
    do_with_cql_env_thread([] (cql_test_env& env) {
        auto& messaging = env.get_messaging_service().local();
        const auto sl_default_group = env.service_level_controller_service().local().get_default_scheduling_group();
        const auto gossip_group = env.local_db().get_gossip_scheduling_group();
        auto client_idx_in = [&messaging] (scheduling_group group, netw::messaging_verb verb) {
            return with_scheduling_group(group, [&messaging, verb] { return messaging.get_rpc_client_idx(verb); }).get();
        };
        const auto statement_idx = client_idx_in(sl_default_group, netw::messaging_verb::MUTATION);
        BOOST_REQUIRE_NE(statement_idx, 0u);
        for (auto verb : {netw::messaging_verb::RAFT_APPEND_ENTRIES, netw::messaging_verb::RAFT_ADD_ENTRY}) {
            BOOST_REQUIRE_EQUAL(client_idx_in(sl_default_group, verb), statement_idx);
            BOOST_REQUIRE_EQUAL(client_idx_in(gossip_group, verb), 0u);
        }
        // Only group0 code sends RAFT_READ_BARRIER.
        BOOST_REQUIRE_EQUAL(client_idx_in(sl_default_group, netw::messaging_verb::RAFT_READ_BARRIER), 0u);
    }).get();
}

SEASTAR_THREAD_TEST_CASE(test_tablet_range_splitter_for_reads) {
    simple_schema ss;

    const auto dks = ss.make_pkeys(4);

    auto h1 = host_id(utils::UUID_gen::get_time_UUID());
    auto h2 = host_id(utils::UUID_gen::get_time_UUID());
    auto h3 = host_id(utils::UUID_gen::get_time_UUID());

    tablet_map tmap(4);
    auto tb = tmap.first_tablet();
    tmap.set_tablet(tb, tablet_info {
        tablet_replica_set {
            tablet_replica {h2, 0},
            tablet_replica {h3, 0},
        }
    });
    tb = *tmap.next_tablet(tb);
    tmap.set_tablet(tb, tablet_info {
        tablet_replica_set {
            tablet_replica {h1, 3},
        }
    });
    tb = *tmap.next_tablet(tb);
    tmap.set_tablet(tb, tablet_info {
        tablet_replica_set {
            tablet_replica {h2, 2},
        }
    });
    tb = *tmap.next_tablet(tb);
    tmap.set_tablet(tb, tablet_info {
        tablet_replica_set {
            tablet_replica {h1, 1},
            tablet_replica {h2, 1},
        }
    });

    using result = tablet_range_splitter_for_reads::range_split_result;
    using bound = dht::partition_range::bound;

    std::vector<result> included_ranges;
    std::vector<dht::partition_range> excluded_ranges;
    for (auto tid = std::optional(tmap.first_tablet()); tid; tid = tmap.next_tablet(*tid)) {
        const auto& tablet_info = tmap.get_tablet_info(*tid);
        auto replica_it = std::ranges::find_if(tablet_info.replicas, [&] (auto&& r) { return r.host == h1; });
        auto token_range = tmap.get_token_range(*tid);
        auto range = dht::to_partition_range(token_range);
        if (replica_it == tablet_info.replicas.end()) {
            testlog.info("tablet#{}: {} (no replica on h1)", *tid, token_range);
            excluded_ranges.emplace_back(std::move(range));
        } else {
            testlog.info("tablet#{}: {} (shard {})", *tid, token_range, replica_it->shard);
            included_ranges.emplace_back(result{replica_it->shard, std::move(range)});
        }
    }

    dht::ring_position_comparator cmp(*ss.schema());

    auto check = [&] (const dht::partition_range_vector& ranges, std::vector<result> expected_result,
            std::source_location sl = std::source_location::current()) {
        testlog.info("check() @ {}:{} ranges={}", sl.file_name(), sl.line(), ranges);
        locator::tablet_range_splitter_for_reads range_splitter{ss.schema(), tmap, h1, ranges};
        auto it = expected_result.begin();
        while (auto range_opt = range_splitter()) {
            testlog.debug("result: shard={} range={}", range_opt->shard, range_opt->range);
            BOOST_REQUIRE(it != expected_result.end());
            testlog.debug("expected: shard={} range={}", it->shard, it->range);
            BOOST_REQUIRE_EQUAL(it->shard, range_opt->shard);
            BOOST_REQUIRE(it->range.equal(range_opt->range, cmp));
            ++it;
        }
        if (it != expected_result.end()) {
            while (it != expected_result.end()) {
                testlog.error("missing expected result: shard={} range={}", it->shard, it->range);
                ++it;
            }
            BOOST_FAIL("splitter didn't provide all expected ranges");
        }
    };
    auto check_single = [&] (const dht::partition_range& range, std::vector<result> expected_result,
            std::source_location sl = std::source_location::current()) {
        dht::partition_range_vector ranges;
        ranges.reserve(1);
        ranges.push_back(std::move(range));
        check(ranges, std::move(expected_result), sl);
    };
    auto intersect = [&] (const dht::partition_range& range) {
        std::vector<result> intersecting_ranges;
        for (const auto& included_range : included_ranges) {
            if (auto intersection = included_range.range.intersection(range, cmp)) {
                intersecting_ranges.push_back({included_range.shard, std::move(*intersection)});
            }
        }
        return intersecting_ranges;
    };
    auto check_intersection_single = [&] (const dht::partition_range& range,
            std::source_location sl = std::source_location::current()) {
        check_single(range, intersect(range), sl);
    };
    auto check_intersection = [&] (const dht::partition_range_vector& ranges,
            std::source_location sl = std::source_location::current()) {
        std::vector<result> expected_ranges;
        for (const auto& range : ranges) {
            auto res = intersect(range);
            std::move(res.begin(), res.end(), std::back_inserter(expected_ranges));
        }
        std::sort(expected_ranges.begin(), expected_ranges.end(), [&] (const auto& a, const auto& b) {
            return !a.range.start() || b.range.before(a.range.start()->value(), cmp);
        });
        check(ranges, expected_ranges, sl);
    };

    check_single(dht::partition_range::make_open_ended_both_sides(), included_ranges);
    check(included_ranges | std::views::transform([&] (auto& r) { return r.range; }) | std::ranges::to<dht::partition_range_vector>(), included_ranges);
    check(excluded_ranges, {});

    check_intersection_single({bound{dks[0], true}, bound{dks[1], false}});
    check_intersection_single({bound{dks[0], false}, bound{dks[2], true}});
    check_intersection_single({bound{dks[2], true}, bound{dks[3], false}});
    check_intersection_single({bound{dks[0], false}, bound{dks[3], false}});
    check_intersection_single(dht::partition_range::make_starting_with(bound(dks[2], true)));
    check_intersection_single(dht::partition_range::make_ending_with(bound(dks[1], false)));
    check_intersection_single(dht::partition_range::make_singular(dks[3]));

    check_intersection({
            dht::partition_range::make_ending_with(bound(dks[0], false)),
            {bound{dks[1], true}, bound{dks[2], false}},
            dht::partition_range::make_starting_with(bound(dks[3], true))});

    check_intersection({
            {bound{dks[0], true}, bound{dks[1], false}},
            {bound{dks[1], true}, bound{dks[2], false}},
            {bound{dks[2], true}, bound{dks[3], false}}});

}

static locator::endpoint_dc_rack make_endpoint_dc_rack(gms::inet_address endpoint) {
    // This resembles rack_inferring_snitch dc/rack generation which is
    // still in use by this test via token_metadata internals
    auto dc = std::to_string(uint8_t(endpoint.bytes()[1]));
    auto rack = std::to_string(uint8_t(endpoint.bytes()[2]));
    return locator::endpoint_dc_rack{dc, rack};
}

struct calculate_tablet_replicas_for_new_rf_config
{
    struct ring_point {
        double point;
        inet_address host;
        host_id id = host_id::create_random_id();
    };
    std::vector<ring_point> ring_points;
    replication_strategy_config_options options;
    replication_strategy_config_options new_dc_rep_factor;
    std::map<sstring, size_t> expected_rep_factor;
};

static void execute_tablet_for_new_rf_test(calculate_tablet_replicas_for_new_rf_config const& test_config)
{
    auto my_address = gms::inet_address("localhost");
    // Create the RackInferringSnitch
    snitch_config cfg;
    cfg.listen_address = my_address;
    cfg.broadcast_address = my_address;
    cfg.name = "RackInferringSnitch";
    sharded<snitch_ptr> snitch;
    snitch.start(cfg).get();
    auto stop_snitch = defer([&snitch] noexcept { snitch.stop().get(); });
    snitch.invoke_on_all(&snitch_ptr::start).get();

    static constexpr size_t tablet_count = 8;

    std::vector<unsigned> nodes_shard_count(test_config.ring_points.size(), 3);

    locator::token_metadata::config tm_cfg;
    tm_cfg.topo_cfg.this_endpoint = test_config.ring_points[0].host;
    tm_cfg.topo_cfg.local_dc_rack = { snitch.local()->get_datacenter(), snitch.local()->get_rack() };
    tm_cfg.topo_cfg.this_host_id = test_config.ring_points[0].id;
    locator::shared_token_metadata stm([] () noexcept { return db::schema_tables::hold_merge_lock(); }, tm_cfg);
    auto stop_stm = deferred_stop(stm);

    // Initialize the token_metadata
    stm.mutate_token_metadata([&] (token_metadata& tm) -> future<> {
        for (const auto& [ring_point, endpoint, id] : test_config.ring_points) {
            std::unordered_set<token> tokens;
            tokens.insert(dht::token{tests::d2t(ring_point / test_config.ring_points.size())});
            tm.update_topology(id, make_endpoint_dc_rack(endpoint), locator::node::state::normal, 1);
            co_await tm.update_normal_tokens(std::move(tokens), id);
        }
    }).get();

    locator::replication_strategy_params params(test_config.options, tablet_count, std::nullopt);

    auto ars_ptr = abstract_replication_strategy::create_replication_strategy(
        "NetworkTopologyStrategy", params, stm.get()->get_topology());

    auto tablet_aware_ptr = ars_ptr->maybe_as_tablet_aware();
    BOOST_REQUIRE(tablet_aware_ptr);

    auto s = schema_builder(this_smp_shard_count(), "ks", "tb")
        .with_column("pk", utf8_type, column_kind::partition_key)
        .with_column("v", utf8_type)
        .build();

    stm.mutate_token_metadata([&] (token_metadata& tm) {
        for (size_t i = 0; i < test_config.ring_points.size(); ++i) {
            auto& [ring_point, endpoint, id] = test_config.ring_points[i];
            tm.update_topology(id, make_endpoint_dc_rack(endpoint), node::state::normal, nodes_shard_count[i]);
        }
        return make_ready_future<>();
    }).get();

    auto allocated_map = tablet_aware_ptr->allocate_tablets_for_new_table(s, stm.get(), tablet_count).get();

    BOOST_REQUIRE_EQUAL(allocated_map.tablet_count(), tablet_count);

    auto host_id_to_dc = [&stm](const locator::host_id& ep) -> std::optional<sstring> {
        auto node = stm.get()->get_topology().find_node(ep);
        if (node == nullptr) {
            return std::nullopt;
        }
        return node->dc_rack().dc;
    };

    stm.mutate_token_metadata([&] (token_metadata& tm) {
        tablet_metadata tab_meta;
        auto table = s->id();
        tab_meta.set_tablet_map(table, std::move(allocated_map));
        tm.set_tablets(std::move(tab_meta));
        return make_ready_future<>();
    }).get();

    std::map<sstring, size_t> initial_rep_factor;
    for (auto const& [dc, shard_count] : test_config.options) {
        initial_rep_factor[dc] = locator::get_replication_factor(shard_count);
    }

    auto tablets = stm.get()->tablets().get_tablet_map(s->id()).clone_gently().get();
    BOOST_REQUIRE_EQUAL(tablets.tablet_count(), tablet_count);
    for (auto tb : tablets.tablet_ids()) {
        const locator::tablet_info& ti = tablets.get_tablet_info(tb);

        std::map<sstring, size_t> dc_replicas_count;
        for (const auto& r : ti.replicas) {
            auto dc = host_id_to_dc(r.host);
            if (dc) {
                dc_replicas_count[*dc]++;
            }
        }

        BOOST_REQUIRE_EQUAL(dc_replicas_count, initial_rep_factor);
    }

    try {
        tablet_map old_tablets = stm.get()->tablets().get_tablet_map(s->id()).clone_gently().get();
        locator::replication_strategy_params params{test_config.new_dc_rep_factor, old_tablets.tablet_count(), std::nullopt};
        auto new_strategy = abstract_replication_strategy::create_replication_strategy("NetworkTopologyStrategy", params, stm.get()->get_topology());
        auto tmap = new_strategy->maybe_as_tablet_aware()->reallocate_tablets(s, stm.get(), std::move(old_tablets)).get();

        auto const& ts = tmap.tablets();
        BOOST_REQUIRE_EQUAL(ts.size(), tablet_count);

        for (auto tb : tmap.tablet_ids()) {
            const locator::tablet_info& ti = tmap.get_tablet_info(tb);

            std::map<sstring, size_t> dc_replicas_count;
            for (const auto& r : ti.replicas) {
                auto dc = host_id_to_dc(r.host);
                if (dc) {
                    dc_replicas_count[*dc]++;
                }
            }

            BOOST_REQUIRE_EQUAL(dc_replicas_count, test_config.expected_rep_factor);
        }

    } catch (exceptions::configuration_exception const& e) {
        thread_local boost::regex re(
                "Datacenter [0-9]+ doesn't have enough token-owning nodes for replication_factor=[0-9]+");
        boost::cmatch what;
        if (!boost::regex_search(e.what(), what, re)) {
            BOOST_FAIL("Unexpected exception: " + std::string(e.what()));
        }
    } catch (std::exception const& e) {
        BOOST_FAIL("Unexpected exception: " + std::string(e.what()));
    } catch (...) {
        BOOST_FAIL("Unexpected exception");
    }
}

SEASTAR_THREAD_TEST_CASE(test_ensure_node_for_load_sketch) {
    // This tests reproduces the balancer crash when a node is drained and there are more then one
    // empty destination nodes. If one of these destination nodes has a lower capacity then the other,
    // and the initial target node selected is the one with lower capacity, pick_candidate() will then
    // change the target node to the one with higher capacity. The problem is that
    // load_sketch::get_least_loaded_shard() and consequently load_sketch::ensure_node() have not yet
    // been called for the new, larger target (only for the initial, smaller one), and load_sketch will
    // not have the larger node in its _nodes member hash map. This will cause an std::out_of_bounds
    // exception when load_sketch::pick() is called with the host_id of the larger node.
    do_with_cql_env_thread([] (auto& e) {
        scoped_logger_level lb_log("load_balancer", seastar::log_level::debug);

        topology_builder topo(e);

        auto host1 = topo.add_node(node_state::normal, 2);
        const uint64_t node1_capacity = 50UL * 1024UL * 1024UL * 1024UL;
        topo.get_shared_load_stats().set_capacity(host1, node1_capacity);

        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 4);
        add_table(e, ks_name).get();

        auto host2 = topo.add_node(node_state::normal, 2);
        const uint64_t node2_capacity = 70UL * 1024UL * 1024UL * 1024UL;
        topo.get_shared_load_stats().set_capacity(host2, node2_capacity);

        auto host3 = topo.add_node(node_state::normal, 2);
        const uint64_t node3_capacity = 60UL * 1024UL * 1024UL * 1024UL;
        topo.get_shared_load_stats().set_capacity(host3, node3_capacity);

        topo.set_node_state(host1, node_state::removing);

        auto& talloc = e.get_tablet_allocator().local();
        talloc.balance_tablets(e.local_token_metadata_ptr(), nullptr, nullptr, topo.get_shared_load_stats().get()).get();
    }).get();
}

SEASTAR_THREAD_TEST_CASE(test_calculate_tablet_replicas_for_new_rf_upsize_one_dc) {
    calculate_tablet_replicas_for_new_rf_config config;
    config.ring_points = {
            { 1.0,  inet_address("192.100.10.1") },
            { 4.0,  inet_address("192.100.20.1") },
            { 7.0,  inet_address("192.100.30.1") },
    };
    config.options = {{"100", "2"}};
    config.new_dc_rep_factor = {{"100", "3"}};
    config.expected_rep_factor = {{"100", 3}};
    execute_tablet_for_new_rf_test(config);
}

SEASTAR_THREAD_TEST_CASE(test_calculate_tablet_replicas_for_new_rf_downsize_one_dc) {
    calculate_tablet_replicas_for_new_rf_config config;
    config.ring_points = {
            { 1.0,  inet_address("192.100.10.1") },
            { 4.0,  inet_address("192.100.20.1") },
            { 7.0,  inet_address("192.100.30.1") },
    };
    config.options = {{"100", "3"}};
    config.new_dc_rep_factor = {{"100", "2"}};
    config.expected_rep_factor = {{"100", 2}};
    execute_tablet_for_new_rf_test(config);
}

SEASTAR_THREAD_TEST_CASE(test_calculate_tablet_replicas_for_new_rf_no_change_one_dc) {
    calculate_tablet_replicas_for_new_rf_config config;
    config.ring_points = {
            { 1.0,  inet_address("192.100.10.1") },
            { 4.0,  inet_address("192.100.20.1") },
            { 7.0,  inet_address("192.100.30.1") },
    };
    config.options = {{"100", "3"}};
    config.new_dc_rep_factor = {{"100", "3"}};
    config.expected_rep_factor = {{"100", 3}};
    execute_tablet_for_new_rf_test(config);
}

SEASTAR_THREAD_TEST_CASE(test_calculate_tablet_replicas_for_new_rf) {
    calculate_tablet_replicas_for_new_rf_config config;
    config.ring_points = {
            { 1.0,  inet_address("192.100.10.1") },
            { 2.0,  inet_address("192.101.10.1") },
            { 3.0,  inet_address("192.102.10.1") },
            { 4.0,  inet_address("192.100.20.1") },
            { 5.0,  inet_address("192.101.20.1") },
            { 6.0,  inet_address("192.102.20.1") },
            { 7.0,  inet_address("192.100.30.1") },
            { 8.0,  inet_address("192.101.30.1") },
            { 9.0,  inet_address("192.102.30.1") },
            { 10.0, inet_address("192.101.40.1") },
            { 11.0, inet_address("192.102.40.1") },
            { 12.0, inet_address("192.102.40.2") }
    };
    config.options = {
        {"100", "3"},
        {"101", "2"},
        {"102", "3"}
    };
    config.new_dc_rep_factor = {
        {"100", "3"},
        {"101", "4"},
        {"102", "2"}
    };
    config.expected_rep_factor = {
        {"100", 3},
        {"101", 4},
        {"102", 2}
    };

    execute_tablet_for_new_rf_test(config);
}

SEASTAR_THREAD_TEST_CASE(test_calculate_tablet_replicas_for_new_rf_not_enough_nodes) {

    calculate_tablet_replicas_for_new_rf_config config;
    config.ring_points = {
            { 1.0,  inet_address("192.100.10.1") },
            { 4.0,  inet_address("192.100.20.1") },
            { 7.0,  inet_address("192.100.30.1") },
    };
    config.options = {{"100", "3"}};
    config.new_dc_rep_factor = {{"100", "5"}};
    config.expected_rep_factor = {{"100", 3}};
    execute_tablet_for_new_rf_test(config);
}

SEASTAR_THREAD_TEST_CASE(test_calculate_tablet_replicas_for_new_rf_one_dc) {
    calculate_tablet_replicas_for_new_rf_config config;
    config.ring_points = {
            { 1.0,  inet_address("192.100.10.1") },
            { 4.0,  inet_address("192.100.20.1") },
            { 7.0,  inet_address("192.100.30.1") },
    };
    config.options = {{"100", "2"}};
    config.new_dc_rep_factor = {{"100", "3"}};
    config.expected_rep_factor = {{"100", 3}};
    execute_tablet_for_new_rf_test(config);
}

SEASTAR_THREAD_TEST_CASE(test_calculate_tablet_replicas_for_new_rf_one_dc_1_to_2) {
    calculate_tablet_replicas_for_new_rf_config config;
    config.ring_points = {
            { 1.0,  inet_address("192.100.10.1") },
            { 4.0,  inet_address("192.100.20.1") },
    };
    config.options = {{"100", "1"}};
    config.new_dc_rep_factor = {{"100", "2"}};
    config.expected_rep_factor = {{"100", 2}};
    execute_tablet_for_new_rf_test(config);
}

SEASTAR_THREAD_TEST_CASE(test_calculate_tablet_replicas_for_new_rf_one_dc_not_enough_nodes) {

    calculate_tablet_replicas_for_new_rf_config config;
    config.ring_points = {
            { 1.0,  inet_address("192.100.10.1") },
            { 4.0,  inet_address("192.100.10.2") },
            { 7.0,  inet_address("192.100.10.3") },
    };
    config.options = {{"100", "3"}};
    config.new_dc_rep_factor = {{"100", "5"}};
    config.expected_rep_factor = {{"100", 3}};
    execute_tablet_for_new_rf_test(config);
}

SEASTAR_THREAD_TEST_CASE(test_calculate_tablet_replicas_for_new_rf_default_rf) {
    calculate_tablet_replicas_for_new_rf_config config;
    config.ring_points = {
            { 1.0,  inet_address("192.100.10.1") },
            { 2.0,  inet_address("192.101.10.1") },
            { 3.0,  inet_address("192.102.10.1") },
            { 4.0,  inet_address("192.100.20.1") },
            { 5.0,  inet_address("192.101.20.1") },
            { 6.0,  inet_address("192.102.20.1") },
            { 7.0,  inet_address("192.100.30.1") },
            { 8.0,  inet_address("192.101.30.1") },
            { 9.0,  inet_address("192.102.30.1") },
            { 10.0, inet_address("192.100.40.1") },
            { 11.0, inet_address("192.101.40.1") },
            { 12.0, inet_address("192.102.40.1") },
            { 13.0, inet_address("192.102.40.2") }
    };
    config.options = {
        {"100", "3"},
        {"101", "2"},
        {"102", "2"}
    };
    config.new_dc_rep_factor = {
        {"100", "4"},
        {"101", "3"},
        {"102", "3"},
    };
    config.expected_rep_factor = {
        {"100", 4},
        {"101", 3},
        {"102", 3},
    };

    execute_tablet_for_new_rf_test(config);
}

SEASTAR_THREAD_TEST_CASE(test_calculate_tablet_replicas_for_new_rf_default_rf_upsize_by_two) {
    calculate_tablet_replicas_for_new_rf_config config;
    config.ring_points = {
            { 1.0,  inet_address("192.100.10.1") },
            { 2.0,  inet_address("192.101.10.1") },
            { 3.0,  inet_address("192.102.10.1") },
            { 4.0,  inet_address("192.100.20.1") },
            { 5.0,  inet_address("192.101.20.1") },
            { 6.0,  inet_address("192.102.20.1") },
            { 7.0,  inet_address("192.100.30.1") },
            { 8.0,  inet_address("192.101.30.1") },
            { 9.0,  inet_address("192.102.30.1") },
            { 10.0, inet_address("192.100.40.1") },
            { 11.0, inet_address("192.101.40.1") },
            { 12.0, inet_address("192.102.40.1") },
            { 13.0, inet_address("192.102.40.2") }
    };
    config.options = {
        {"100", "3"},
        {"101", "2"},
        {"102", "1"}
    };
    config.new_dc_rep_factor = {
        {"100", "4"},
        {"101", "3"},
        {"102", "3"},
    };
    config.expected_rep_factor = {
        {"100", 4},
        {"101", 3},
        {"102", 3},
    };

    execute_tablet_for_new_rf_test(config);
}

SEASTAR_TEST_CASE(test_tablet_count_metric) {
    auto cfg = tablet_cql_test_config();
    for (unsigned n = 1; n <= this_smp_shard_count(); n *= 2) {
        cfg.initial_tablets = n;
    }
    return do_with_cql_env_thread([cfg] (cql_test_env& e) {
        auto tid = add_table(e).get();
        auto total = e.db().map_reduce0([&] (replica::database& db) {
            auto count = db.find_column_family(tid).get_stats().tablet_count;
            testlog.debug("shard table_count={}", count);
            return count;
        }, int64_t(0), std::plus<int64_t>()).get();
        BOOST_REQUIRE_EQUAL(total, cfg.initial_tablets);
    }, cfg);
}

SEASTAR_TEST_CASE(test_cleanup_of_deallocated_tablet) {
    auto cfg = tablet_cql_test_config();
    cfg.initial_tablets = 1;

    return do_with_cql_env_thread([](cql_test_env& e) {
        // Create a table.
        e.execute_cql("create table ks.cf (pk int, ck int, primary key (pk, ck))").get();

        size_t all_tablets = 0;
        // Double cleanup the tablet.
        e.db().invoke_on_all([&] (replica::database& db) -> future<> {
            auto& cf = db.find_column_family("ks", "cf");
            auto& sys_ks = e.get_system_keyspace().local();
            auto tablet_count = cf.get_stats().tablet_count;
            all_tablets += tablet_count;
            if (tablet_count > 0) {
                co_await cf.cleanup_tablet(db, sys_ks, locator::tablet_id(0));
                co_await cf.cleanup_tablet(db, sys_ks, locator::tablet_id(0));
            }
        }).get();
        SCYLLA_ASSERT(all_tablets);
    }, cfg);
}

// Regression test for cleanup failures before the atomic deletion commit point:
// compacted-but-not-deleted SSTables must stay tracked so cleanup can retry.
SEASTAR_TEST_CASE(test_tablet_cleanup_retries_compacted_sstable_deletion) {
    auto cfg = tablet_cql_test_config();
    cfg.initial_tablets = 1;

    return do_with_cql_env_thread([](cql_test_env& e) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
        fmt::print("Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).\n");
        return;
#endif
        e.execute_cql("create table ks.cf (pk int, ck int, v text, primary key (pk, ck))").get();

        for (int i = 0; i < 100; i++) {
            e.execute_cql(format("INSERT INTO ks.cf (pk, ck, v) VALUES ({}, {}, '{}')",
                                 i, i, "payload_to_ensure_sstable_creation")).get();
        }
        replica::database::flush_table_on_all_shards(e.db(), "ks", "cf").get();

        auto saw_failed_cleanup = e.db().map_reduce0([&] (replica::database& db) -> future<bool> {
            auto& cf = db.find_column_family("ks", "cf");
            auto& sys_ks = e.get_system_keyspace().local();
            if (cf.get_stats().tablet_count == 0 || cf.get_sstables()->empty()) {
                co_return false;
            }

            utils::get_local_injector().enable("delete_atomically_before_prepare", true);
            auto disable_injection = seastar::defer([] noexcept {
                utils::get_local_injector().disable("delete_atomically_before_prepare");
            });
            try {
                co_await cf.cleanup_tablet(db, sys_ks, locator::tablet_id(0));
                BOOST_FAIL("cleanup_tablet should fail before atomic deletion is committed");
            } catch (const std::runtime_error& e) {
                BOOST_REQUIRE_EQUAL(std::string(e.what()), "delete_atomically_before_prepare");
            }

            BOOST_REQUIRE(cf.tablet_has_compacted_undeleted_sstables(locator::tablet_id(0)));
            co_return true;
        }, false, std::logical_or<bool>()).get();
        BOOST_REQUIRE(saw_failed_cleanup);

        e.db().invoke_on_all([&] (replica::database& db) -> future<> {
            auto& cf = db.find_column_family("ks", "cf");
            if (cf.get_stats().tablet_count > 0) {
                auto& sys_ks = e.get_system_keyspace().local();
                co_await cf.cleanup_tablet(db, sys_ks, locator::tablet_id(0));
                BOOST_REQUIRE(!cf.tablet_has_compacted_undeleted_sstables(locator::tablet_id(0)));
            }
            co_return;
        }).get();
    }, cfg);
}

// Regression test for https://scylladb.atlassian.net/browse/SCYLLADB-6329:
// a table that stops while its tablet is being cleaned up must not be left with the
// sstables of the tablet in _sstables_compacted_but_not_deleted, referenced and never
// deleted.
SEASTAR_TEST_CASE(test_tablet_cleanup_racing_with_table_stop_leaves_no_undeleted_sstables) {
    auto cfg = tablet_cql_test_config();
    cfg.initial_tablets = 1;

    return do_with_cql_env_thread([](cql_test_env& e) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
        fmt::print("Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).\n");
        return;
#endif
        e.execute_cql("create table ks.cf (pk int, ck int, v text, primary key (pk, ck))").get();
        for (int i = 0; i < 100; i++) {
            e.execute_cql(format("INSERT INTO ks.cf (pk, ck, v) VALUES ({}, {}, 'payload')", i, i)).get();
        }
        replica::database::flush_table_on_all_shards(e.db(), "ks", "cf").get();

        const auto tid = locator::tablet_id(0);
        auto s = e.local_db().find_schema("ks", "cf");
        auto shard = e.local_db().get_token_metadata().tablets().get_tablet_map(s->id()).get_tablet_info(tid).replicas.front().shard;
        e.db().invoke_on(shard, [&] (replica::database& db) -> future<> {
            auto& cf = db.find_column_family("ks", "cf");
            BOOST_REQUIRE(!cf.get_sstables()->empty());

            // Delays the cleanup after it stops the compaction groups of the tablet,
            // and before it cleans them up, so the table stops in between.
            utils::get_local_injector().enable("delay_tablet_compaction_groups_cleanup", true);
            auto cleanup = cf.cleanup_tablet(db, e.get_system_keyspace().local(), tid);
            auto stop = cf.stop();
            co_await std::move(cleanup).then_wrapped([] (future<> f) {
                // The cleanup fails because the table is stopping.
                BOOST_REQUIRE(f.failed());
                f.ignore_ready_future();
            });
            co_await std::move(stop);

            BOOST_REQUIRE(!cf.tablet_has_compacted_undeleted_sstables(tid));
        }).get();
    }, cfg);
}

// Reproduces https://github.com/scylladb/scylladb/issues/24134
// tablet cleanup used subtract_compaction_group_from_stats() which is a
// non-self-healing decrement. It double-counts sstables_total_disk_space_used because
// prepare() pushes sstables into _sstables_compacted_but_not_deleted before
// execute() subtracts the total sstable disk space, which includes both
// the live and the compacted-but-not-deleted terms.
SEASTAR_TEST_CASE(test_tablet_cleanup_stats_non_negative) {
    auto cfg = tablet_cql_test_config();
    cfg.initial_tablets = 1;

    return do_with_cql_env_thread([](cql_test_env& e) {
        e.execute_cql("create table ks.cf (pk int, ck int, v text, primary key (pk, ck))").get();

        // Insert data and flush to create sstables with non-trivial disk usage.
        for (int i = 0; i < 100; i++) {
            e.execute_cql(format("INSERT INTO ks.cf (pk, ck, v) VALUES ({}, {}, '{}')",
                                 i, i, "payload_to_ensure_nonzero_disk_usage")).get();
        }

        replica::database::flush_table_on_all_shards(e.db(), "ks", "cf").get();

        // Verify stats are positive before cleanup on at least one shard.
        auto has_data = e.db().map_reduce0([] (replica::database& db) {
            auto& cf = db.find_column_family("ks", "cf");
            auto& stats = cf.get_stats();
            if (stats.live_sstable_count > 0) {
                testlog.info("Before cleanup: sstables_live_disk_space_used={} sstables_total_disk_space_used={} live_sstable_count={}",
                             stats.sstables_live_disk_space_used.on_disk, stats.sstables_total_disk_space_used.on_disk, stats.live_sstable_count);
                BOOST_REQUIRE_GT(stats.sstables_live_disk_space_used.on_disk, 0);
                BOOST_REQUIRE_GT(stats.sstables_total_disk_space_used.on_disk, 0);
                return true;
            }
            return false;
        }, false, std::logical_or<bool>()).get();
        BOOST_REQUIRE(has_data);

        // Cleanup the tablet. On HEAD this causes sstables_total_disk_space_used to go
        // negative due to double-counting in subtract_compaction_group_from_stats.
        e.db().invoke_on_all([&] (replica::database& db) -> future<> {
            auto& cf = db.find_column_family("ks", "cf");
            auto& sys_ks = e.get_system_keyspace().local();
            if (cf.get_stats().tablet_count > 0) {
                co_await cf.cleanup_tablet(db, sys_ks, locator::tablet_id(0));
            }
        }).get();

        // After cleanup, all stats must be non-negative.
        e.db().invoke_on_all([] (replica::database& db) {
            auto& cf = db.find_column_family("ks", "cf");
            auto& stats = cf.get_stats();
            testlog.info("After cleanup: sstables_live_disk_space_used={} sstables_total_disk_space_used={} live_sstable_count={}",
                         stats.sstables_live_disk_space_used.on_disk, stats.sstables_total_disk_space_used.on_disk, stats.live_sstable_count);
            BOOST_REQUIRE_GE(stats.sstables_live_disk_space_used.on_disk, 0);
            BOOST_REQUIRE_GE(stats.sstables_total_disk_space_used.on_disk, 0);
            BOOST_REQUIRE_GE(stats.live_sstable_count, 0);
        }).get();

        // Double cleanup must also leave stats non-negative.
        e.db().invoke_on_all([&] (replica::database& db) -> future<> {
            auto& cf = db.find_column_family("ks", "cf");
            auto& sys_ks = e.get_system_keyspace().local();
            if (cf.get_stats().tablet_count > 0) {
                co_await cf.cleanup_tablet(db, sys_ks, locator::tablet_id(0));
            }
        }).get();

        e.db().invoke_on_all([] (replica::database& db) {
            auto& cf = db.find_column_family("ks", "cf");
            auto& stats = cf.get_stats();
            BOOST_REQUIRE_GE(stats.sstables_live_disk_space_used.on_disk, 0);
            BOOST_REQUIRE_GE(stats.sstables_total_disk_space_used.on_disk, 0);
            BOOST_REQUIRE_GE(stats.live_sstable_count, 0);
        }).get();
    }, cfg);
}

// The shard holding one tablet of ks.cf.
static shard_id shard_of(cql_test_env& e, locator::tablet_id tid) {
    auto s = e.local_db().find_schema("ks", "cf");
    return e.local_db().get_token_metadata().tablets().get_tablet_map(s->id()).get_tablet_info(tid).replicas.front().shard;
}

// Truncates one tablet of ks.cf on the shard holding it.
static future<> truncate_tablet_locally(cql_test_env& e, locator::tablet_id tid) {
    return e.db().invoke_on(shard_of(e, tid), [tid] (replica::database& db) {
        return db.find_column_family("ks", "cf").truncate_tablet_locally(db, tid);
    });
}

// The tablet of ks.cf holding partition pk.
static locator::tablet_id tablet_of(cql_test_env& e, int pk) {
    auto s = e.local_db().find_schema("ks", "cf");
    auto key = partition_key::from_single_value(*s, int32_type->decompose(pk));
    return e.local_db().get_token_metadata().tablets().get_tablet_map(s->id()).get_tablet_id(dht::get_token(*s, key));
}

// Writes v into every step-th row below rows of partition pk of ks.cf.
static void write_partition(cql_test_env& e, int pk, int rows, int v, int step = 1) {
    for (int ck = 0; ck < rows; ck += step) {
        e.execute_cql(format("insert into ks.cf (pk, ck, v) values ({}, {}, {})", pk, ck, v)).get();
    }
}

// Reads one partition of ks.cf page by page the way a driver does: the paging state of
// one page is handed to the next, so between pages the querier sits parked in the
// querier cache as an inactive read.
class paged_partition_read {
    cql_test_env& _e;
    sstring _query;
    int32_t _page_size;
    lw_shared_ptr<const service::pager::paging_state> _state;
    bool _more = true;
public:
    using rows_type = std::vector<std::pair<int32_t, int32_t>>; // (ck, v)

    paged_partition_read(cql_test_env& e, int pk, int32_t page_size)
        : _e(e), _query(format("select ck, v from ks.cf where pk = {}", pk)), _page_size(page_size) {}

    bool more() const { return _more; }

    rows_type next_page() {
        auto qo = std::make_unique<cql3::query_options>(db::consistency_level::LOCAL_ONE, std::vector<cql3::raw_value>{},
                cql3::query_options::specific_options{_page_size, _state, {}, api::new_timestamp()});
        auto rows = dynamic_pointer_cast<cql_transport::messages::result_message::rows>(_e.execute_cql(_query, std::move(qo)).get());
        BOOST_REQUIRE(rows);
        rows_type page;
        for (auto& row : rows->rs().result_set().rows()) {
            page.emplace_back(value_cast<int32_t>(int32_type->deserialize(*row[0])),
                              value_cast<int32_t>(int32_type->deserialize(*row[1])));
        }
        _state = rows->rs().get_metadata().paging_state();
        _more = rows->rs().get_metadata().flags().contains(cql3::metadata::flag::HAS_MORE_PAGES);
        return page;
    }

    rows_type rest() {
        rows_type all;
        while (_more) {
            auto page = next_page();
            all.insert(all.end(), page.begin(), page.end());
        }
        return all;
    }
};

// truncate_tablet_locally() has to drop the memtables, the sstables and the cached rows
// of one tablet, leave the other tablets alone and keep the truncated tablet writable.
SEASTAR_TEST_CASE(test_truncate_tablet_locally) {
    auto cfg = tablet_cql_test_config();
    cfg.initial_tablets = 2;

    return do_with_cql_env_thread([](cql_test_env& e) {
        e.execute_cql("create table ks.cf (pk int, ck int, v text, primary key (pk, ck))").get();
        auto s = e.local_db().find_schema("ks", "cf");
        const auto tid = locator::tablet_id(0);
        const auto& tmap = e.local_db().get_token_metadata().tablets().get_tablet_map(s->id());
        const auto owner = tmap.get_tablet_info(tid).replicas.front().shard;
        const auto range = tmap.get_token_range(tid);

        auto in_tablet = [&] (int pk) {
            auto key = partition_key::from_single_value(*s, int32_type->decompose(pk));
            return range.contains(dht::get_token(*s, key), dht::token_comparator());
        };
        auto row_count = [&] {
            auto res = e.execute_cql("select * from ks.cf").get();
            auto rows = dynamic_pointer_cast<cql_transport::messages::result_message::rows>(res);
            BOOST_REQUIRE(rows);
            return rows->rs().result_set().size();
        };
        auto insert_all = [&] (const char* v) {
            for (int i = 0; i < 100; i++) {
                // Half of the rows land in sstables, the other half stays in the memtables.
                if (i == 50) {
                    replica::database::flush_table_on_all_shards(e.db(), "ks", "cf").get();
                }
                e.execute_cql(format("insert into ks.cf (pk, ck, v) values ({}, {}, '{}')", i, i, v)).get();
            }
        };
        auto tablet_count = [&] {
            return e.db().invoke_on(owner, [] (replica::database& db) {
                return db.find_column_family("ks", "cf").get_stats().tablet_count;
            }).get();
        };
        auto truncate = [&] {
            truncate_tablet_locally(e, tid).get();
        };
        auto check_no_sstables_in_tablet = [&] {
            e.db().invoke_on(owner, [&] (replica::database& db) {
                auto& cf = db.find_column_family("ks", "cf");
                BOOST_REQUIRE(!cf.tablet_has_compacted_undeleted_sstables(tid));
                auto ssts = cf.get_sstables();
                for (auto& sst : *ssts) {
                    BOOST_REQUIRE(!range.contains(sst->get_first_decorated_key().token(), dht::token_comparator()));
                }
            }).get();
        };

        const auto tablets_on_owner = tablet_count();
        insert_all("before");
        size_t other_rows = 0;
        for (int i = 0; i < 100; i++) {
            other_rows += !in_tablet(i);
        }
        BOOST_REQUIRE(other_rows > 0 && other_rows < 100);
        // Populates the row cache, so a stale entry would show up as a resurrected row below.
        BOOST_REQUIRE_EQUAL(row_count(), 100);

        truncate();
        BOOST_REQUIRE_EQUAL(row_count(), other_rows);
        BOOST_REQUIRE_EQUAL(tablet_count(), tablets_on_owner);
        check_no_sstables_in_tablet();

        // The storage group is still there and writable, and its fresh memtables flush fine.
        insert_all("after");
        BOOST_REQUIRE_EQUAL(row_count(), 100);
        replica::database::flush_table_on_all_shards(e.db(), "ks", "cf").get();
        BOOST_REQUIRE_EQUAL(row_count(), 100);

        // Once with sstables only, then once more with nothing left to drop.
        truncate();
        truncate();
        BOOST_REQUIRE_EQUAL(row_count(), other_rows);
        BOOST_REQUIRE_EQUAL(tablet_count(), tablets_on_owner);
        check_no_sstables_in_tablet();
    }, cfg);
}

// A paged read parked between two pages must not go on reading the truncated data:
// clear_inactive_reads_for_tablet() evicts it, so the next page starts a fresh reader
// and finds the tablet empty.
SEASTAR_TEST_CASE(test_truncate_tablet_locally_evicts_parked_paged_read) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        e.execute_cql("create table ks.cf (pk int, ck int, v int, primary key (pk, ck))").get();
        write_partition(e, 0, 100, 1);

        paged_partition_read read(e, 0, 10);
        BOOST_REQUIRE_EQUAL(read.next_page().size(), 10);
        BOOST_REQUIRE(read.more());
        truncate_tablet_locally(e, tablet_of(e, 0)).get();
        BOOST_REQUIRE(read.rest().empty());
    }, tablet_cql_test_config());
}

// The truncate is paused at an injection point while a paged read fetches its first page
// and parks its querier. Every row is in the sstable as v=1 and every even row again in the
// memtables as v=2, so a read returning anything has to return the whole partition: an even
// row with v=1 is the memtables' version lost from under the read, a missing odd row is a
// partition torn between the swapped sstables and the live memtables.
SEASTAR_TEST_CASE(test_truncate_tablet_locally_under_parked_paged_read) {
    return do_with_cql_env_thread([](cql_test_env& e) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
        fmt::print("Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).\n");
        return;
#endif
        e.execute_cql("create table ks.cf (pk int, ck int, v int, primary key (pk, ck))").get();
        const auto tid = tablet_of(e, 0);
        const auto owner = shard_of(e, tid);
        constexpr int rows = 100;
        constexpr int page_size = 7;

        auto check = [&] (const paged_partition_read::rows_type& got, size_t expected_rows) {
            BOOST_REQUIRE_EQUAL(got.size(), expected_rows);
            for (int i = 0; i < int(got.size()); i++) {
                BOOST_REQUIRE_EQUAL(got[i].first, i);
                BOOST_REQUIRE_EQUAL(got[i].second, i % 2 ? 1 : 2);
            }
        };

        struct {
            const char* pause;
            size_t expected_rows;
        } cases[] = {
            // The first page completes on the pre-truncate sources and parks its querier. The
            // truncate evicts it once the memtables are retired, so the next page starts a new
            // querier and reads the emptied tablet.
            {"truncate_tablet_locally_before_swap", page_size},
            // The sstables are gone and the memtables still hold the even rows. A reader created
            // now would return a torn partition, so wait_for_tablet_truncate() parks the read
            // until the memtables are retired too, and it finds the tablet empty.
            {"truncate_tablet_locally_before_retiring_memtables", 0},
        };
        for (const auto& [pause, expected_rows] : cases) {
            testlog.info("pausing the truncate at {}", pause);
            write_partition(e, 0, rows, 1);
            replica::database::flush_table_on_all_shards(e.db(), "ks", "cf").get();
            write_partition(e, 0, rows, 2, 2);
            // Puts the sstable version of the partition into the cache.
            check(paged_partition_read(e, 0, rows).rest(), rows);

            smp::submit_to(owner, [pause] { utils::get_local_injector().enable(pause); }).get();
            auto truncate = truncate_tablet_locally(e, tid);
            BOOST_REQUIRE(eventually_true([&] {
                return smp::submit_to(owner, [pause] { return utils::get_local_injector().waiters(pause) > 0; }).get();
            }));

            paged_partition_read read(e, 0, page_size);
            auto first_page = seastar::async([&] { return read.next_page(); });
            if (expected_rows == page_size) {
                // Not gated before the swap: the page completes while the truncate is paused.
                BOOST_REQUIRE(eventually_true([&] { return first_page.available(); }));
            } else {
                // Gated: the read has to be parked before the truncate goes on, or it would
                // start after the retiring and find the tablet empty without ever waiting.
                BOOST_REQUIRE(eventually_true([&] {
                    return e.db().invoke_on(owner, [] (replica::database& db) {
                        return column_family_test::has_reads_parked_for_tablet_truncate(db.find_column_family("ks", "cf"));
                    }).get();
                }));
            }

            smp::submit_to(owner, [pause] { utils::get_local_injector().receive_message(pause); }).get();
            truncate.get();
            smp::submit_to(owner, [pause] { utils::get_local_injector().disable(pause); }).get();

            auto got = first_page.get();
            auto rest = read.rest();
            got.insert(got.end(), rest.begin(), rest.end());
            check(got, expected_rows);
            BOOST_REQUIRE(paged_partition_read(e, 0, page_size).rest().empty());
        }
    }, tablet_cql_test_config());
}

namespace {

future<> test_create_keyspace(sstring ks_name, std::optional<bool> tablets_opt, const cql_test_config& cfg, uint64_t initial_tablets = 0, sstring replication_strategy = "NetworkTopologyStrategy") {
    co_await do_with_cql_env_thread([&] (cql_test_env& e) {
        sstring extra;
        if (tablets_opt) {
            if (*tablets_opt) {
                if (initial_tablets) {
                    extra = format(" and tablets = {{ 'initial' : {} }}", initial_tablets);
                } else {
                    extra = " and tablets = { 'enabled' : true }";
                }
            } else {
                extra = " and tablets = { 'enabled' : false }";
            }
        }
        auto q = format("create keyspace {} with replication = {{ 'class' : '{}', 'replication_factor' : 1 }}{};", ks_name, replication_strategy, extra);
        testlog.debug("{}", q);
        e.execute_cql(q).get();
        BOOST_REQUIRE(e.local_db().has_keyspace(ks_name));

        auto tid = add_table(e, ks_name).get();
        auto total = e.db().map_reduce0([&] (replica::database& db) {
            auto count = db.find_column_family(tid).get_stats().tablet_count;
            testlog.debug("shard table_count={}", count);
            return count;
        }, int64_t(0), std::plus<int64_t>()).get();
        if (tablets_opt.value_or(cfg.db_config->enable_tablets_by_default())) {
            if (initial_tablets) {
                BOOST_REQUIRE_EQUAL(total, initial_tablets);
            } else {
                BOOST_REQUIRE_GT(total, 0);
            }
        } else {
            BOOST_REQUIRE_EQUAL(total, 0);
        }
    }, cfg);
}

}

// Test that tablets can be explicitly enabled
// when creating a keyspace when the `tablets_mode_for_new_keyspaces`
// configuration option is set to `disabled`.
SEASTAR_TEST_CASE(test_explicit_tablets_enable) {
    auto cfg = tablet_cql_test_config(db::tablets_mode_t::mode::disabled);

    // By default tablets are disabled
    co_await test_create_keyspace("test_default_settings", std::nullopt, cfg);

    // Tablets can be explicitly enabled for a new keyspace
    co_await test_create_keyspace("test_explictly_enabled_0", true, cfg, 0);
    co_await test_create_keyspace("test_explictly_enabled_128", true, cfg, 128);

    // Tablets can also be explicitly disabled for a new keyspace
    co_await test_create_keyspace("test_explictly_disabled", false, cfg);

    // Replication strategies that do not support tablets cannot be used when tablets are explicitly enabled
    for (const auto& [rs_desc, rs_type] : db::replication_strategy_restriction_t::map()) {
        if (rs_type != locator::replication_strategy_type::network_topology) {
            auto f = co_await coroutine::as_future(test_create_keyspace("test_unsupported_replication_strategy", true, cfg, 0, rs_desc));
            BOOST_REQUIRE_THROW(f.get(), exceptions::configuration_exception);
        }
    }
}

// Test that tablets can be explicitly disabled
// when creating a keyspace when the `tablets_mode_for_new_keyspaces`
// configuration option is set to `enabled`.
SEASTAR_TEST_CASE(test_explicit_tablets_disable) {
    auto cfg = tablet_cql_test_config(db::tablets_mode_t::mode::enabled);

    // By default tablets are enabled
    co_await test_create_keyspace("test_default_settings", std::nullopt, cfg);

    // Tablets can be explicitly disabled for a new keyspace
    co_await test_create_keyspace("test_explictly_disabled", false, cfg);

    // Tablets can also be explicitly enabled for a new keyspace
    co_await test_create_keyspace("test_explictly_enabled_0", true, cfg, 0);
    co_await test_create_keyspace("test_explictly_enabled_128", true, cfg, 128);
}

// Test that when tablets they cannot be explicitly disabled
// when creating a keyspace when the `enable_tablets`
// configuration option is set to `force`.
SEASTAR_TEST_CASE(test_enforce_tablets) {
    auto cfg = tablet_cql_test_config(db::tablets_mode_t::mode::enforced);

    // By default tablets are enabled
    co_await test_create_keyspace("test_default_settings", std::nullopt, cfg);

    // Tablets cannot be explicitly disabled for a new keyspace
    auto f = co_await coroutine::as_future(test_create_keyspace("test_not_explictly_disabled", false, cfg));
    BOOST_REQUIRE_THROW(f.get(), exceptions::configuration_exception);

    // Replication strategies that do not support tablets cannot be used when tablets are explicitly enabled
    for (const auto& [rs_desc, rs_type] : db::replication_strategy_restriction_t::map()) {
        if (rs_type != locator::replication_strategy_type::network_topology) {
            auto f = co_await coroutine::as_future(test_create_keyspace("test_unsupported_replication_strategy", true, cfg, 0, rs_desc));
            BOOST_REQUIRE_THROW(f.get(), exceptions::configuration_exception);
        }
    }
}

SEASTAR_TEST_CASE(test_recognition_of_deprecated_name_for_resize_transition) {
    using transition_state = service::topology::transition_state;
    BOOST_REQUIRE_EQUAL(service::transition_state_from_string("tablet split finalization"), transition_state::tablet_split_finalization);
    BOOST_REQUIRE_EQUAL(service::transition_state_from_string("tablet resize finalization"), transition_state::tablet_resize_finalization);
    return make_ready_future<>();
}

SEASTAR_THREAD_TEST_CASE(test_tablets_describe_ring) {
    auto cfg = tablet_cql_test_config(db::tablets_mode_t::mode::enforced);
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);

        auto& ss = e.get_storage_service().local();
        auto& gossiper = ss.gossiper();
        auto& am = gossiper.get_mutable_address_map();

        size_t num_racks = 3;
        size_t nodes_per_rack = 10;
        size_t shards_per_node = 8;
        std::vector<endpoint_dc_rack> racks;
        auto min_tablet_count = 10240;

        auto& cfg = e.db_config();
        cfg.tablets_per_shard_goal(2 * min_tablet_count / (nodes_per_rack * shards_per_node));

        racks.push_back(topo.rack());
        for (size_t i = 1; i < num_racks; ++i) {
            racks.push_back(topo.start_new_rack());
        }

        for (size_t i = 0; i < num_racks; ++i) {
            for (size_t j = 0; j < nodes_per_rack; ++j) {
                auto id = topo.add_node(node_state::normal, shards_per_node, racks[i]);
                auto addr = topo.host_addresses().at(id);
                am.add_or_update_entry(id, addr);
            }
        }

        auto ks = add_keyspace(e, {{topo.dc(), num_racks}}, num_racks * nodes_per_rack);
        auto table = add_table(e, ks, std::map<sstring, sstring>({{"min_tablet_count", std::to_string(min_tablet_count)}})).get();
        auto ring = ss.describe_ring_for_table(table).get();
        BOOST_REQUIRE_GE(ring.size(), min_tablet_count);
    }, cfg).get();
}

SEASTAR_THREAD_TEST_CASE(test_tablet_auto_repair_rf1) {
    cql_test_config cfg_in;
    cfg_in.db_config->auto_repair_enabled_default(true);
    cfg_in.db_config->auto_repair_threshold_default_in_seconds(1);
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);

        unsigned shard_count = 1;
        auto dc1 = topo.dc();
        auto rack1 = topo.rack();
        [[maybe_unused]] auto host1 = topo.add_node(node_state::normal, shard_count);
        auto rack2 = topo.start_new_rack();
        [[maybe_unused]] auto host2 = topo.add_node(node_state::normal, shard_count);

        auto ks_name = add_keyspace(e, {{dc1, 1}}, 1);
        auto table1 = add_table(e, ks_name).get();

        tablet_id tablet{0};
        mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(1);
            auto tid = tmap.first_tablet();
            tablet = tid;
            tmap.set_tablet(tid, tablet_info {
                tablet_replica_set {
                    tablet_replica{host1, 0},
                }
            });
            tmeta.set_tablet_map(table1, std::move(tmap));
            co_return;
        });

        auto& stm = e.shared_token_metadata().local();
        bool once = false;
        rebalance_tablets(e, nullptr, {}, [&once] (const migration_plan& plan) { return std::exchange(once, true); });
        BOOST_REQUIRE(stm.get()->tablets().get_tablet_map(table1).get_tablet_transition_info(tablet) == nullptr);
    }, std::move(cfg_in)).get();
}

// Runs the repair scheduler against one tablet replicated on two nodes and reports whether
// the plan scheduled an auto repair for it. The tablet map is rebuilt before each run with
// the given last repair time, so runs are independent of each other.
class auto_repair_scheduling_checker {
    cql_test_env& _e;
    topology_builder _topo;
    host_id _host1;
    host_id _host2;
    sstring _ks_name;
    table_id _table;
    tablet_id _tablet{0};
public:
    explicit auto_repair_scheduling_checker(cql_test_env& e)
        : _e(e)
        , _topo(e)
    {
        unsigned shard_count = 1;
        auto dc1 = _topo.dc();
        _host1 = _topo.add_node(node_state::normal, shard_count);
        _topo.start_new_rack();
        _host2 = _topo.add_node(node_state::normal, shard_count);
        _ks_name = add_keyspace(_e, {{dc1, 2}}, 1);
        _table = add_table(_e, _ks_name).get();
    }

    // The table name as a quoted CQL identifier, for ALTER TABLE.
    sstring table_ref() const {
        return format("{}.\"{}\"", _ks_name, _e.local_db().find_column_family(_table).schema()->cf_name());
    }

    const sstring& ks_name() const {
        return _ks_name;
    }

    // Makes the cluster config manager pick up every ALTER issued so far.
    void refresh_config() {
        _e.cluster_config_manager().local().refresh().get();
    }

    bool scheduled(db_clock::time_point last_repair_time = db_clock::time_point()) {
        mutate_tablets(_e, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(1);
            auto tid = tmap.first_tablet();
            _tablet = tid;
            tablet_info ti{
                tablet_replica_set {
                    tablet_replica{_host1, 0},
                    tablet_replica{_host2, 0},
                }
            };
            ti.repair_time = last_repair_time;
            tmap.set_tablet(tid, std::move(ti));
            tmeta.set_tablet_map(_table, std::move(tmap));
            co_return;
        });
        bool once = false;
        rebalance_tablets(_e, nullptr, {}, [&once] (const migration_plan& plan) { return std::exchange(once, true); });
        auto& tmap = _e.shared_token_metadata().local().get()->tablets().get_tablet_map(_table);
        auto* trinfo = tmap.get_tablet_transition_info(_tablet);
        return trinfo && trinfo->transition == tablet_transition_kind::repair;
    }
};

// auto_repair_enabled set at cluster, keyspace or table scope decides whether a tablet is
// scheduled for auto repair, with the narrower scope winning, and removing every override
// falls back to auto_repair_enabled_default from the yaml config.
SEASTAR_THREAD_TEST_CASE(test_tablet_auto_repair_enabled_cluster_config) {
    cql_test_config cfg_in;
    cfg_in.db_config->auto_repair_enabled_default(false);
    cfg_in.db_config->auto_repair_threshold_default_in_seconds(1);
    do_with_cql_env_thread([] (auto& e) {
        auto_repair_scheduling_checker checker(e);

        BOOST_REQUIRE(!checker.scheduled());

        e.execute_cql("ALTER CLUSTER WITH auto_repair_enabled = true").get();
        checker.refresh_config();
        BOOST_REQUIRE(checker.scheduled());

        e.execute_cql(format("ALTER KEYSPACE {} WITH auto_repair_enabled = false", checker.ks_name())).get();
        checker.refresh_config();
        BOOST_REQUIRE(!checker.scheduled());

        e.execute_cql(format("ALTER TABLE {} WITH auto_repair_enabled = true", checker.table_ref())).get();
        checker.refresh_config();
        BOOST_REQUIRE(checker.scheduled());

        e.execute_cql(format("ALTER TABLE {} WITH auto_repair_enabled = null", checker.table_ref())).get();
        checker.refresh_config();
        BOOST_REQUIRE(!checker.scheduled());

        e.execute_cql(format("ALTER KEYSPACE {} WITH auto_repair_enabled = null", checker.ks_name())).get();
        e.execute_cql("ALTER CLUSTER WITH auto_repair_enabled = null").get();
        checker.refresh_config();
        BOOST_REQUIRE(!checker.scheduled());
    }, std::move(cfg_in)).get();
}

// A stored auto_repair_enabled override takes precedence over a yaml default that enables
// auto repair.
SEASTAR_THREAD_TEST_CASE(test_tablet_auto_repair_cluster_config_overrides_yaml_default) {
    cql_test_config cfg_in;
    cfg_in.db_config->auto_repair_enabled_default(true);
    cfg_in.db_config->auto_repair_threshold_default_in_seconds(1);
    do_with_cql_env_thread([] (auto& e) {
        auto_repair_scheduling_checker checker(e);

        BOOST_REQUIRE(checker.scheduled());

        e.execute_cql(format("ALTER KEYSPACE {} WITH auto_repair_enabled = false", checker.ks_name())).get();
        checker.refresh_config();
        BOOST_REQUIRE(!checker.scheduled());

        e.execute_cql(format("ALTER KEYSPACE {} WITH auto_repair_enabled = null", checker.ks_name())).get();
        checker.refresh_config();
        BOOST_REQUIRE(checker.scheduled());
    }, std::move(cfg_in)).get();
}

// auto_repair_threshold_in_seconds from cluster config replaces auto_repair_threshold_default_in_seconds
// when deciding whether a tablet repaired recently is due again, and 0 disables the time-based
// trigger even for a tablet that was never repaired. The yaml threshold is set above the
// registered default so that falling back to it is distinguishable from substituting the
// default.
SEASTAR_THREAD_TEST_CASE(test_tablet_auto_repair_threshold_cluster_config) {
    cql_test_config cfg_in;
    cfg_in.db_config->auto_repair_enabled_default(true);
    cfg_in.db_config->auto_repair_threshold_default_in_seconds(100000);
    do_with_cql_env_thread([] (auto& e) {
        auto_repair_scheduling_checker checker(e);
        auto repaired_10s_ago = db_clock::now() - std::chrono::seconds(10);
        auto never_repaired = db_clock::time_point();

        BOOST_REQUIRE(!checker.scheduled(repaired_10s_ago));

        e.execute_cql("ALTER CLUSTER WITH auto_repair_threshold_in_seconds = 1").get();
        checker.refresh_config();
        BOOST_REQUIRE(checker.scheduled(repaired_10s_ago));

        e.execute_cql(format("ALTER TABLE {} WITH auto_repair_threshold_in_seconds = 100000", checker.table_ref())).get();
        checker.refresh_config();
        BOOST_REQUIRE(!checker.scheduled(repaired_10s_ago));

        e.execute_cql(format("ALTER TABLE {} WITH auto_repair_threshold_in_seconds = 0", checker.table_ref())).get();
        checker.refresh_config();
        BOOST_REQUIRE(!checker.scheduled(never_repaired));

        e.execute_cql(format("ALTER TABLE {} WITH auto_repair_threshold_in_seconds = null", checker.table_ref())).get();
        checker.refresh_config();
        BOOST_REQUIRE(checker.scheduled(repaired_10s_ago));

        // Due under the registered default of 86400 seconds, not under the yaml value.
        auto repaired_90000s_ago = db_clock::now() - std::chrono::seconds(90000);
        e.execute_cql("ALTER CLUSTER WITH auto_repair_threshold_in_seconds = null").get();
        checker.refresh_config();
        BOOST_REQUIRE(!checker.scheduled(repaired_90000s_ago));
    }, std::move(cfg_in)).get();
}

// Three nodes in three racks with shard_count shards each and twelve RF=3 tablets, tablet i on
// shard i % shard_count of every node, so every tablet repair involves every node and, without
// a per-node limit, the per-shard streaming limit allows one repair per shard. plan() runs the
// repair scheduler once and applies the repairs it schedules.
class repair_concurrency_checker {
    cql_test_env& _e;
    topology_builder _topo;
    std::vector<host_id> _hosts;
    table_id _table;
    unsigned _shard_count;
    static constexpr size_t tablet_count = 12;
public:
    explicit repair_concurrency_checker(cql_test_env& e, unsigned shard_count = 4)
        : _e(e)
        , _topo(e)
        , _shard_count(shard_count)
    {
        auto dc1 = _topo.dc();
        for (int i = 0; i < 3; ++i) {
            if (i) {
                _topo.start_new_rack();
            }
            _hosts.push_back(_topo.add_node(node_state::normal, _shard_count));
        }
        auto ks_name = add_keyspace(_e, {{dc1, 3}}, tablet_count);
        _table = add_table(_e, ks_name).get();
    }

    host_id host(size_t i) const {
        return _hosts.at(i);
    }

    void refresh_config() {
        _e.cluster_config_manager().local().refresh().get();
    }

    // Rebuilds the tablet map with no repair in progress.
    void reset() {
        mutate_tablets(_e, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(tablet_count);
            for (auto tid : tmap.tablet_ids()) {
                tablet_replica_set replicas;
                for (auto h : _hosts) {
                    replicas.push_back(tablet_replica{h, shard_id(tid.value() % _shard_count)});
                }
                tmap.set_tablet(tid, tablet_info{std::move(replicas)});
            }
            tmeta.set_tablet_map(_table, std::move(tmap));
            co_return;
        });
    }

    // Returns the number of repairs the plan scheduled per host.
    std::unordered_map<host_id, size_t> plan() {
        auto& stm = _e.shared_token_metadata().local();
        auto& topology = _e.get_topology_state_machine().local()._topology;
        auto plan = _e.get_tablet_allocator().local().balance_tablets(stm.get(), &topology,
                &_e.get_system_keyspace().local(), _topo.get_load_stats()).get();
        BOOST_REQUIRE(plan.migrations().empty());
        std::unordered_map<host_id, size_t> repairs;
        auto& tmap = stm.get()->tablets().get_tablet_map(_table);
        for (const auto& [gid, _] : plan.repair_plan().repairs()) {
            for (const auto& r : tmap.get_tablet_info(gid.tablet).replicas) {
                ++repairs[r.host];
            }
        }
        stm.mutate_token_metadata([&] (token_metadata& tm) {
            return apply_repair_transitions(tm, plan);
        }).get();
        return repairs;
    }

    // True if the plan scheduled n repairs on every host.
    bool plan_has(size_t n) {
        auto repairs = plan();
        return std::ranges::all_of(_hosts, [&] (host_id h) { return repairs[h] == n; });
    }
};

// tablet_repair_max_shards_percent bounds the tablet repairs a node takes part in to a percentage
// of its four shards, counting both the repairs a plan schedules and those already in progress.
// A node-scope value applies to every repair involving that node, and a percentage below one
// shard still allows one repair.
SEASTAR_THREAD_TEST_CASE(test_tablet_repair_max_shards_percent) {
    cql_test_config cfg_in;
    cfg_in.db_config->auto_repair_enabled_default(true);
    cfg_in.db_config->auto_repair_threshold_default_in_seconds(1);
    do_with_cql_env_thread([] (auto& e) {
        repair_concurrency_checker checker(e);

        checker.reset();
        BOOST_REQUIRE(checker.plan_has(4));

        e.execute_cql("ALTER CLUSTER WITH tablet_repair_max_shards_percent = 50").get();
        checker.refresh_config();
        checker.reset();
        BOOST_REQUIRE(checker.plan_has(2));
        // Shards 2 and 3 are free, but every node is already in two repairs.
        BOOST_REQUIRE(checker.plan_has(0));

        e.execute_cql(format("ALTER NODE {} WITH tablet_repair_max_shards_percent = 25", checker.host(0))).get();
        checker.refresh_config();
        checker.reset();
        BOOST_REQUIRE(checker.plan_has(1));

        e.execute_cql(format("ALTER NODE {} WITH tablet_repair_max_shards_percent = null", checker.host(0))).get();
        e.execute_cql("ALTER CLUSTER WITH tablet_repair_max_shards_percent = 10").get();
        checker.refresh_config();
        checker.reset();
        BOOST_REQUIRE(checker.plan_has(1));

        e.execute_cql("ALTER CLUSTER WITH tablet_repair_max_shards_percent = null").get();
        checker.refresh_config();
        checker.reset();
        BOOST_REQUIRE(checker.plan_has(4));
    }, std::move(cfg_in)).get();
}

// The limit follows the shard count: 50 percent allows four repairs on nodes with eight shards,
// where it allows two on nodes with four.
SEASTAR_THREAD_TEST_CASE(test_tablet_repair_max_shards_percent_scales_with_shard_count) {
    cql_test_config cfg_in;
    cfg_in.db_config->auto_repair_enabled_default(true);
    cfg_in.db_config->auto_repair_threshold_default_in_seconds(1);
    do_with_cql_env_thread([] (auto& e) {
        repair_concurrency_checker checker(e, 8);

        checker.reset();
        BOOST_REQUIRE(checker.plan_has(8));

        e.execute_cql("ALTER CLUSTER WITH tablet_repair_max_shards_percent = 50").get();
        checker.refresh_config();
        checker.reset();
        BOOST_REQUIRE(checker.plan_has(4));

        // 30 percent of eight shards is 2.4, rounded down.
        e.execute_cql("ALTER CLUSTER WITH tablet_repair_max_shards_percent = 30").get();
        checker.refresh_config();
        checker.reset();
        BOOST_REQUIRE(checker.plan_has(2));
    }, std::move(cfg_in)).get();
}

// Six nodes, two per rack, with RF=3 tablets ordered by age, oldest first. placement gives the
// index of the replica host in each rack, per tablet; tablet i is on shard i of its hosts, so
// the per-shard streaming limit rejects nothing. plan() runs the repair scheduler once and
// applies the repairs it schedules.
class repair_reservation_checker {
    cql_test_env& _e;
    topology_builder _topo;
    // _hosts[rack][i]
    std::vector<std::vector<host_id>> _hosts;
    std::vector<std::array<size_t, 3>> _placement;
    std::vector<db_clock::time_point> _repair_times;
    table_id _table;
    static constexpr unsigned shard_count = 8;
public:
    repair_reservation_checker(cql_test_env& e, std::vector<std::array<size_t, 3>> placement)
        : _e(e)
        , _topo(e)
        , _placement(std::move(placement))
    {
        BOOST_REQUIRE(_placement.size() <= shard_count);
        auto dc1 = _topo.dc();
        for (int rack = 0; rack < 3; ++rack) {
            if (rack) {
                _topo.start_new_rack();
            }
            _hosts.push_back({_topo.add_node(node_state::normal, shard_count), _topo.add_node(node_state::normal, shard_count)});
        }
        auto ks_name = add_keyspace(_e, {{dc1, 3}}, _placement.size());
        _table = add_table(_e, ks_name).get();
        auto now = db_clock::now();
        for (size_t i = 0; i < _placement.size(); ++i) {
            _repair_times.push_back(now - std::chrono::seconds(1000 * (_placement.size() - i)));
        }
    }

    // The nodes have eight shards: 13 percent allows one repair per node, 25 percent two.
    void set_max_shards_percent(size_t percent) {
        _e.execute_cql(format("ALTER CLUSTER WITH tablet_repair_max_shards_percent = {}", percent)).get();
        _e.cluster_config_manager().local().refresh().get();
    }

    void set_repaired_now(size_t tablet) {
        _repair_times.at(tablet) = db_clock::now();
    }

    // Rebuilds the tablet map with no repair in progress.
    void reset() {
        mutate_tablets(_e, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(_placement.size());
            for (auto tid : tmap.tablet_ids()) {
                tablet_replica_set replicas;
                for (size_t rack = 0; rack < 3; ++rack) {
                    replicas.push_back(tablet_replica{_hosts[rack][_placement[tid.value()][rack]], shard_id(tid.value())});
                }
                tablet_info ti{std::move(replicas)};
                ti.repair_time = _repair_times[tid.value()];
                tmap.set_tablet(tid, std::move(ti));
            }
            tmeta.set_tablet_map(_table, std::move(tmap));
            co_return;
        });
    }

    // Returns the tablets the plan scheduled for repair.
    std::set<size_t> plan() {
        auto& stm = _e.shared_token_metadata().local();
        auto& topology = _e.get_topology_state_machine().local()._topology;
        auto plan = _e.get_tablet_allocator().local().balance_tablets(stm.get(), &topology,
                &_e.get_system_keyspace().local(), _topo.get_load_stats()).get();
        BOOST_REQUIRE(plan.migrations().empty());
        std::set<size_t> repairs;
        for (const auto& [gid, _] : plan.repair_plan().repairs()) {
            repairs.insert(gid.tablet.value());
        }
        stm.mutate_token_metadata([&] (token_metadata& tm) {
            return apply_repair_transitions(tm, plan);
        }).get();
        return repairs;
    }
};

// A candidate rejected by tablet_repair_max_shards_percent reserves a repair slot on its replica
// hosts, so a candidate repaired more recently cannot take the last free one.
//
//   t0 {a0, b1, c1}, t1 {a0, b0, c0}, t2 {a1, b0, c0}, t3 {a1, b1, c1}
// With a limit of one repair per node the first plan repairs t0. t1 waits for a0 and reserves b0 and c0, so t2 is
// not scheduled although all its hosts are free. Once t0 is repaired, t1 is scheduled.
SEASTAR_THREAD_TEST_CASE(test_tablet_repair_max_shards_percent_reserves_hosts) {
    cql_test_config cfg_in;
    cfg_in.db_config->auto_repair_enabled_default(true);
    cfg_in.db_config->auto_repair_threshold_default_in_seconds(1);
    do_with_cql_env_thread([] (auto& e) {
        repair_reservation_checker checker(e, {{0, 1, 1}, {0, 0, 0}, {1, 0, 0}, {1, 1, 1}});
        checker.set_max_shards_percent(13);

        checker.reset();
        BOOST_REQUIRE(checker.plan() == std::set<size_t>{0});
        // t1 still waits for a0 and keeps its reservation.
        BOOST_REQUIRE(checker.plan().empty());

        checker.set_repaired_now(0);
        checker.reset();
        BOOST_REQUIRE(checker.plan() == std::set<size_t>{1});
    }, std::move(cfg_in)).get();
}

// The reservation takes one slot per host, not the whole host.
//
//   t0 {a0, b1, c1}, t1 {a0, b1, c1}, t2 {a0, b0, c0}, t3 {a1, b0, c0}, t4 {a1, b0, c0}
// With a limit of two repairs per node the plan repairs t0 and t1. t2 waits for a0 and reserves one slot on b0 and
// c0. t3 takes the other slot of b0 and c0, and t4 is not scheduled.
SEASTAR_THREAD_TEST_CASE(test_tablet_repair_max_shards_percent_reserves_one_slot) {
    cql_test_config cfg_in;
    cfg_in.db_config->auto_repair_enabled_default(true);
    cfg_in.db_config->auto_repair_threshold_default_in_seconds(1);
    do_with_cql_env_thread([] (auto& e) {
        repair_reservation_checker checker(e, {{0, 1, 1}, {0, 1, 1}, {0, 0, 0}, {1, 0, 0}, {1, 0, 0}});
        checker.set_max_shards_percent(25);

        checker.reset();
        BOOST_REQUIRE(checker.plan() == (std::set<size_t>{0, 1, 3}));
        BOOST_REQUIRE(checker.plan().empty());

        // With t0 and t1 repaired, t2 is scheduled before t4.
        checker.set_repaired_now(0);
        checker.set_repaired_now(1);
        checker.reset();
        BOOST_REQUIRE(checker.plan() == (std::set<size_t>{2, 3}));
    }, std::move(cfg_in)).get();
}

void run_tablet_manual_repair_rf1(cql_test_env& e) {
    topology_builder topo(e);

    unsigned shard_count = 1;
    auto dc1 = topo.dc();
    auto rack1 = topo.rack();
    [[maybe_unused]] auto host1 = topo.add_node(node_state::normal, shard_count);
    auto rack2 = topo.start_new_rack();
    [[maybe_unused]] auto host2 = topo.add_node(node_state::normal, shard_count);

    auto ks_name = add_keyspace(e, {{dc1, 1}}, 1);
    auto table1 = add_table(e, ks_name).get();

    tablet_id tablet{0};
    mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
        tablet_map tmap(1);
        auto tid = tmap.first_tablet();
        tablet = tid;
        tablet_info ti{
            tablet_replica_set {
                tablet_replica{host1, 0},
            }
        };
        ti.repair_task_info = std::make_unique<locator::tablet_task_info>(locator::tablet_task_info::make_user_repair_request());
        tmap.set_tablet(tid, std::move(ti));
        tmeta.set_tablet_map(table1, std::move(tmap));
        co_return;
    });

    auto& stm = e.shared_token_metadata().local();
    bool once = false;
    rebalance_tablets(e, nullptr, {}, [&once] (const migration_plan& plan) { return std::exchange(once, true); });
    BOOST_REQUIRE(stm.get()->tablets().get_tablet_map(table1).get_tablet_transition_info(tablet)->transition == tablet_transition_kind::repair);
}

SEASTAR_THREAD_TEST_CASE(test_tablet_manual_repair_rf1_auto_repair_off) {
    cql_test_config cfg_in;
    cfg_in.db_config->auto_repair_enabled_default(false);
    do_with_cql_env_thread(run_tablet_manual_repair_rf1, std::move(cfg_in)).get();
}

SEASTAR_THREAD_TEST_CASE(test_tablet_manual_repair_rf1_auto_repair_on) {
    cql_test_config cfg_in;
    cfg_in.db_config->auto_repair_enabled_default(true);
    do_with_cql_env_thread(run_tablet_manual_repair_rf1, std::move(cfg_in)).get();
}

// A pending user repair request follows the merge rule of repair_task_info:
// sibling tablets merge when at most one of them has a request or both have
// the same one, and the merged tablet keeps it.
SEASTAR_THREAD_TEST_CASE(test_merge_tablet_info_pending_repair_request) {
    auto h1 = host_id(utils::UUID_gen::get_time_UUID());
    auto replicas = tablet_replica_set{tablet_replica{h1, 0}};
    auto request = locator::tablet_task_info::make_user_repair_request();
    auto other_request = locator::tablet_task_info::make_user_repair_request();

    auto with_pending = [&] (std::optional<locator::tablet_task_info> req) {
        tablet_info ti{replicas};
        if (req) {
            ti.pending_repair_request = std::make_unique<locator::tablet_task_info>(*req);
        }
        return ti;
    };
    auto pending_id_of = [] (const std::optional<tablet_info>& merged) -> std::optional<locator::tablet_task_id> {
        BOOST_REQUIRE(merged);
        if (!merged->pending_repair_request) {
            return std::nullopt;
        }
        return merged->pending_repair_request->tablet_task_id;
    };

    BOOST_REQUIRE(!pending_id_of(merge_tablet_info(with_pending(std::nullopt), with_pending(std::nullopt))));
    BOOST_REQUIRE(pending_id_of(merge_tablet_info(with_pending(request), with_pending(std::nullopt))) == request.tablet_task_id);
    BOOST_REQUIRE(pending_id_of(merge_tablet_info(with_pending(std::nullopt), with_pending(request))) == request.tablet_task_id);
    BOOST_REQUIRE(pending_id_of(merge_tablet_info(with_pending(request), with_pending(request))) == request.tablet_task_id);
    BOOST_REQUIRE(!merge_tablet_info(with_pending(request), with_pending(other_request)));

    // Across the slots: a user request already attempted on one sibling and a
    // different one pending on the other do not merge; the same request, or
    // an auto repair attempt, does.
    auto with_task_info = [&] (locator::tablet_task_info req) {
        tablet_info ti{replicas};
        ti.repair_task_info = std::make_unique<locator::tablet_task_info>(std::move(req));
        return ti;
    };
    BOOST_REQUIRE(!merge_tablet_info(with_task_info(request), with_pending(other_request)));
    BOOST_REQUIRE(pending_id_of(merge_tablet_info(with_task_info(request), with_pending(request))) == request.tablet_task_id);
    BOOST_REQUIRE(pending_id_of(merge_tablet_info(with_task_info(locator::tablet_task_info::make_auto_repair_request()), with_pending(other_request))) == other_request.tablet_task_id);

    // The slot takes part in copies and comparisons.
    auto a = with_pending(request);
    tablet_info b = a;
    BOOST_REQUIRE(b == a);
    b.pending_repair_request = std::make_unique<locator::tablet_task_info>(other_request);
    BOOST_REQUIRE(!(b == a));
}

// Test for tablet_map::get_secondary_replica() and specifically how it
// relates to get_primary_replica().
// We never officially documented given a list of replicas, which replica
// is to be considered the "primary" - it's not simply the first replica in
// the list but the first in some reshuffling of the list, reshuffling whose
// details changed in commits like 817fdad and d88036d. So this patch doesn't
// enshrine what get_primary_replica() or get_secondary_replica() should
// return. It just verifies that get_secondary_replica() returns a *different*
// replica than get_primary_replica() if there are 2 or more replicas, or
// throws an error when there's just one replica.
// Reproduces SCYLLADB-777.
SEASTAR_THREAD_TEST_CASE(test_get_secondary_replica) {
    auto h1 = host_id(utils::UUID_gen::get_time_UUID());
    auto h2 = host_id(utils::UUID_gen::get_time_UUID());
    auto h3 = host_id(utils::UUID_gen::get_time_UUID());

    locator::topology::config cfg = {
        .this_endpoint = inet_address("127.0.0.1"),
        .this_host_id = h1,
        .local_dc_rack = endpoint_dc_rack::default_location,
    };
    auto topo = locator::topology(cfg);
    topo.add_or_update_endpoint(h1, endpoint_dc_rack::default_location, node::state::normal);
    topo.add_or_update_endpoint(h2, endpoint_dc_rack::default_location, node::state::normal);
    topo.add_or_update_endpoint(h3, endpoint_dc_rack::default_location, node::state::normal);

    // With 1 replica, get_secondary_replica should throw.
    {
        tablet_map tmap(1);
        auto tid = tmap.first_tablet();
        tmap.set_tablet(tid, tablet_info {
            tablet_replica_set {
                tablet_replica {h1, 0},
            }
        });
        BOOST_REQUIRE_THROW(tmap.get_secondary_replica(tid, topo), std::runtime_error);
    }

    // With 2 replicas, get_secondary_replica should return a different replica
    // than get_primary_replica for every tablet.
    {
        tablet_map tmap(4);
        for (auto tid : tmap.tablet_ids()) {
            tmap.set_tablet(tid, tablet_info {
                tablet_replica_set {
                    tablet_replica {h1, 0},
                    tablet_replica {h2, 0},
                }
            });
        }
        for (auto tid : tmap.tablet_ids()) {
            auto primary = tmap.get_primary_replica(tid, topo);
            auto secondary = tmap.get_secondary_replica(tid, topo);
            BOOST_REQUIRE(primary != secondary);
        }
    }

    // With 3 replicas, same check.
    {
        tablet_map tmap(4);
        for (auto tid : tmap.tablet_ids()) {
            tmap.set_tablet(tid, tablet_info {
                tablet_replica_set {
                    tablet_replica {h1, 0},
                    tablet_replica {h2, 0},
                    tablet_replica {h3, 0},
                }
            });
        }
        for (auto tid : tmap.tablet_ids()) {
            auto primary = tmap.get_primary_replica(tid, topo);
            auto secondary = tmap.get_secondary_replica(tid, topo);
            BOOST_REQUIRE(primary != secondary);
        }
    }

    topo.clear_gently().get();
}

// The purpose of this test is to emulate a tablet aware restore process
// When a snapshot is taken, load balancing is disabled, so we record the tablet count in a manifest for backup.
// During restore, we set both min_tablet_count and max_tablet_count hints to the same value
// The test makes sure that during restore the tablet count <= max_tablet_count hint which 
// allows us to leverage file-based streaming of SSTables, ensuring each SSTable is fully contained within a single tablet.
SEASTAR_THREAD_TEST_CASE(test_tablet_count_fixed_by_table_properties) {
    auto cfg = tablet_cql_test_config();
    cfg.db_config->tablets_per_shard_goal(16);
    cfg.need_remote_proxy = true; // DROP TABLE on tablets cleans view building state via proxy remote
    
    do_with_cql_env_thread([&cfg] (auto& e) {
        topology_builder topo(e);
        auto dc = topo.dc();

        topo.add_node(node_state::normal, 1);

        // keyspace 'initial' wants 8 tablets. We want to make sure that initial tablet count is greater than max_tablet_count hint
        // to ensure that the hint is respected.
        auto ks_name1 = add_keyspace(e, {{dc, 1}}, 8);
        
        // Step 1: Create a table 
        e.execute_cql(fmt::format("CREATE TABLE {}.table1 (p1 text, r1 int, PRIMARY KEY (p1))", ks_name1)).get();
        auto table1 = e.local_db().find_schema(ks_name1, "table1")->id();

        auto& stm = e.shared_token_metadata().local();
        auto get_tablet_count = [&] {
            auto tm = stm.get();
            return tm->tablets().get_tablet_map(table1).tablet_count();
        };

        shared_load_stats& load_stats = topo.get_shared_load_stats();
        load_stats.set_size(table1, 0); 

        rebalance_tablets(e, &load_stats);
        BOOST_REQUIRE_EQUAL(get_tablet_count(), 8);

        // Step 2: Drop the table
        e.execute_cql(fmt::format("DROP TABLE {}.table1", ks_name1)).get();

        // Step 3: Create the same table with min_tablet_count=4 and max_tablet_count=4
        auto force_tablet_count = 4;
        e.execute_cql(fmt::format("CREATE TABLE {}.table1 (p1 text, r1 int, PRIMARY KEY (p1)) "
                                  "WITH tablets = {{'min_tablet_count': {}, 'max_tablet_count': {}}}",
                              ks_name1, force_tablet_count, force_tablet_count)).get();
        
        // We need fetch the table again as the previous table was dropped and recreated                      
        table1 = e.local_db().find_schema(ks_name1, "table1")->id();
        //Initially table will be empty
        load_stats.set_size(table1, 0);

        // Step 4: Make sure the tablet count is equal to force_tablet_count
        BOOST_REQUIRE_EQUAL(get_tablet_count(), force_tablet_count);

        // Step 5: Increase the load and make sure tablet count remains equal to force_tablet_count
        load_stats.set_size(table1, default_target_tablet_size * force_tablet_count * 128);
        rebalance_tablets(e, &load_stats);
        BOOST_REQUIRE_EQUAL(get_tablet_count(), force_tablet_count);

        // this should force tablets to be merged, the max_tablet_count hint will no longer be respected.
        cfg.db_config->tablets_per_shard_goal(force_tablet_count / 2);
        rebalance_tablets(e, &load_stats);
        BOOST_REQUIRE_LE(get_tablet_count(), force_tablet_count);
    }, cfg).get();
}

SEASTAR_THREAD_TEST_CASE(test_tablet_options_min_and_max_tablet_count) {
    auto cfg = tablet_cql_test_config();
    cfg.db_config->tablets_per_shard_goal(16);

    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);
        auto dc = topo.dc();

        topo.add_node(node_state::normal, 1);

        auto ks_name1 = add_keyspace(e, {{dc, 1}}, 8);

        // Test valid combinations
        {
            // min=64, max=128 - both powers of 2, should work
            BOOST_CHECK_NO_THROW(e.execute_cql(fmt::format(
                "CREATE TABLE {}.table1 (p1 text, r1 int, PRIMARY KEY (p1)) "
                "WITH tablets = {{'min_tablet_count': 64, 'max_tablet_count': 128}}",
                ks_name1)).get());
        }

        {
            // min=100, max=200 - rounds to min=128, max=128, should work
            BOOST_CHECK_NO_THROW(e.execute_cql(fmt::format(
                "CREATE TABLE {}.table2 (p1 text, r1 int, PRIMARY KEY (p1)) "
                "WITH tablets = {{'min_tablet_count': 100, 'max_tablet_count': 200}}",
                ks_name1)).get());
        }

        // Test invalid combinations that should throw exceptions
        {
            // min=100, max=100 - rounds to min=128, max=64, invalid
            BOOST_CHECK_EXCEPTION(e.execute_cql(fmt::format(
                "CREATE TABLE {}.table3 (p1 text, r1 int, PRIMARY KEY (p1)) "
                "WITH tablets = {{'min_tablet_count': 100, 'max_tablet_count': 100}}",
                ks_name1)).get(),
                exceptions::configuration_exception,
                [&](const exceptions::configuration_exception& e) {
                    const auto msg = sstring(e.what());
                    return msg.contains("Invalid tablet count range");
                });
        }

        {
            // min=65, max=127 - rounds to min=128, max=64, invalid
            BOOST_CHECK_EXCEPTION(e.execute_cql(fmt::format(
                "CREATE TABLE {}.table4 (p1 text, r1 int, PRIMARY KEY (p1)) "
                "WITH tablets = {{'min_tablet_count': 65, 'max_tablet_count': 127}}",
                ks_name1)).get(),
                exceptions::configuration_exception,
                [&](const exceptions::configuration_exception& e) {
                    const auto msg = sstring(e.what());
                    return msg.contains("Invalid tablet count range");
                });
        }

       {
            // min=129, max=128 - even without rounding, min > max is invalid
            BOOST_CHECK_EXCEPTION(e.execute_cql(fmt::format(
                "CREATE TABLE {}.table6 (p1 text, r1 int, PRIMARY KEY (p1)) "
                "WITH tablets = {{'min_tablet_count': 129, 'max_tablet_count': 128}}",
                ks_name1)).get(),
                exceptions::configuration_exception,
                [&](const exceptions::configuration_exception& e) {
                    const auto msg = sstring(e.what());
                    return msg.contains("Invalid tablet count range");
                });
        }

    }, cfg).get();
}

SEASTAR_THREAD_TEST_CASE(test_load_balancing_with_dropped_table) {
    // Verifies that balance_tablets() gracefully handles a table that exists
    // in the token metadata snapshot but has been dropped from the live schema.
    // This simulates the race where a DROP TABLE is applied between yield
    // points during load balancer planning.
    cql_test_config cfg;
    cfg.need_remote_proxy = true; // DROP TABLE on tablets cleans view building state via proxy remote
    do_with_cql_env_thread([] (auto& e) {
        topology_builder topo(e);

        unsigned shard_count = 2;
        auto host1 = topo.add_node(node_state::normal, shard_count);
        auto host2 = topo.add_node(node_state::normal, shard_count);
        topo.add_node(node_state::normal, shard_count);

        auto ks_name = add_keyspace(e, {{topo.dc(), 1}}, 4);
        auto table1 = add_table(e, ks_name).get();

        mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(4);
            auto tid = tmap.first_tablet();
            tmap.set_tablet(tid, tablet_info{tablet_replica_set{tablet_replica{host1, 0}}});
            tid = *tmap.next_tablet(tid);
            tmap.set_tablet(tid, tablet_info{tablet_replica_set{tablet_replica{host1, 1}}});
            tid = *tmap.next_tablet(tid);
            tmap.set_tablet(tid, tablet_info{tablet_replica_set{tablet_replica{host2, 0}}});
            tid = *tmap.next_tablet(tid);
            tmap.set_tablet(tid, tablet_info{tablet_replica_set{tablet_replica{host2, 1}}});
            tmeta.set_tablet_map(table1, std::move(tmap));
            co_return;
        });

        auto& stm = e.shared_token_metadata().local();

        shared_load_stats& load_stats = topo.get_shared_load_stats();
        load_stats.set_default_tablet_sizes(stm.get());

        // Capture the token metadata snapshot while the table still exists.
        auto stale_tm = stm.get();

        // Drop the table from the live schema. The stale snapshot still has
        // the table's tablet map, simulating the race condition.
        e.execute_cql(fmt::format("DROP TABLE \"{}\".\"{}\"", ks_name, table1.to_sstring())).get();

        // balance_tablets should handle the stale table gracefully without
        // throwing or aborting.
        auto& talloc = e.get_tablet_allocator().local();
        auto& topology = e.get_topology_state_machine().local()._topology;
        auto& sys_ks = e.get_system_keyspace().local();
        auto plan = talloc.balance_tablets(stale_tm, &topology, &sys_ks,
                                           load_stats.get(), {}).get();

        // No migrations should reference the dropped table.
        for (auto& mig : plan.migrations()) {
            BOOST_REQUIRE_NE(mig.tablet.table, table1);
        }
    }, cfg).get();
}

// Tests convergence of a tablet map with arbitrary boundaries to a uniform
// pow2 layout. This applies to tables produced by vnodes-to-tablets migration,
// where tablet boundaries inherit the random vnode token distribution.
//
// The test constructs a tablet map with 8 pow2 token ranges and then injects
// a deterministic number of extra tokens into those ranges to cover various
// merge conditions:
// - Token range with 0 extra tokens: no merges needed
// - Token range with 1 extra token:  1 merge round (1 merged tablet pair)
// - Token range with 2 extra tokens: 2 merge rounds (1 merged tablet pair in first round, 1 merged tablet pair in second round)
// - Token range with 3 extra tokens: 2 merge rounds (2 merged tablet pairs in first round, 1 merged tablet pair in second round)
// - Token range with 4 extra tokens: 3 merge rounds (2 merged tablet pairs in first round, 1 merged tablet pair in second round, 1 merged tablet pair in third round)
//
// Tablets within each pow2 token range are assigned different replica sets to
// exercise the merge colocation path.
SEASTAR_THREAD_TEST_CASE(test_load_balancing_pow2_convergence) {
    cql_test_config cfg;
    cfg.need_remote_proxy = true;
    do_with_cql_env_thread([] (auto& e) {
        const int rf = 3;
        const int n_racks = 3;
        const int nodes_per_rack = 2;
        const unsigned shard_count = 2;

        // Build the topology.

        topology_builder topo(e);

        std::vector<host_id> hosts;
        for (int r = 0; r < n_racks; ++r) {
            if (r > 0) {
                topo.start_new_rack();
            }
            for (int n = 0; n < nodes_per_rack; ++n) {
                hosts.push_back(topo.add_node(node_state::normal, shard_count));
            }
        }

        // Compute tablet boundaries by starting with pow2 boundaries and
        // injecting extra tokens within each pow2 token range.

        const size_t target_pow2 = 8;
        const int n_extra_tokens_per_range[target_pow2] = {0, 1, 2, 3, 4, 0, 0, 0};
        const size_t initial_tablet_count = target_pow2 + std::accumulate(std::begin(n_extra_tokens_per_range), std::end(n_extra_tokens_per_range), 0);

        utils::chunked_vector<dht::raw_token> pow2_boundaries = dht::get_uniform_tokens(target_pow2);
        utils::chunked_vector<dht::raw_token> all_boundaries;

        for (size_t seg = 0; seg < target_pow2; ++seg) {
            uint64_t seg_start = (seg == 0) ? dht::first_token().unbias() : dht::token(pow2_boundaries[seg - 1]).unbias() + 1;
            uint64_t seg_end = dht::token(pow2_boundaries[seg]).unbias();
            int n_extra = n_extra_tokens_per_range[seg];
            for (int j = 0; j < n_extra; ++j) {
                // Place extra tokens within the segment.
                size_t even_spacing = (seg_end - seg_start) / (n_extra + 1);
                uint64_t even_pos = seg_start + even_spacing * (j + 1);
                uint64_t skew = even_spacing / 10;
                uint64_t pos = (j % 2 == 0) ? even_pos - skew : even_pos + skew; // skew tokens slightly to break evenness
                all_boundaries.push_back(dht::raw_token(dht::token::bias(pos)));
            }
            // Add the pow2 boundary itself.
            all_boundaries.push_back(pow2_boundaries[seg]);
        }

        // Create the table.
        auto ks_name = add_keyspace(e, {{topo.dc(), rf}});
        auto table1 = add_table(e, ks_name).get();
        auto& stm = e.shared_token_metadata().local();

        // Introduce a tablet map with arbitrary boundaries.
        mutate_tablets(e, [&](tablet_metadata& tmeta) -> future<> {
            tablet_map tmap(std::move(all_boundaries));

            // Assign replicas: cycle through different (host, shard) combinations
            // so that adjacent tablets within a segment have different replica sets.
            size_t host_offset = 0;
            for (auto tid : tmap.tablet_ids()) {
                tablet_replica_set replicas;
                replicas.reserve(rf);
                for (int r = 0; r < rf; ++r) {
                    auto h = hosts[(host_offset + r * nodes_per_rack) % hosts.size()];
                    auto s = shard_id((host_offset + r) % shard_count);
                    replicas.push_back(tablet_replica{h, s});
                }
                tmap.set_tablet(tid, tablet_info{std::move(replicas)});
                ++host_offset;
            }

            // Set the pow2 target.
            tmap.set_target_pow2_tablet_count(target_pow2);

            tmeta.set_tablet_map(table1, std::move(tmap));
            co_return;
        });

        // Verify initial state.
        {
            auto& tmap = stm.get()->tablets().get_tablet_map(table1);
            BOOST_REQUIRE_EQUAL(tmap.tablet_count(), initial_tablet_count);
            BOOST_REQUIRE(tmap.is_converging_to_pow2());
            BOOST_REQUIRE(tmap.get_layout() == tablet_layout::arbitrary);
            check_tablet_invariants(stm.get()->tablets());
        }

        // Lower "initial" tablets option so it doesn't force splits after
        // convergence reduces the tablet count below the initial value.
        e.execute_cql(fmt::format("alter keyspace {} with tablets = {{'enabled': true, 'initial': 1}}", ks_name)).get();

        // Set tablet sizes so the load balancer has stats for the table.
        // Use the default target size so normal resize logic doesn't
        // interfere (it would only merge if tablets are small).
        shared_load_stats& load_stats = topo.get_shared_load_stats();
        load_stats.set_default_tablet_sizes(stm.get());
        load_stats.set_size(table1, service::default_target_tablet_size * target_pow2);

        // Run the load balancer until convergence.
        rebalance_tablets(e, &load_stats);

        // Verify final state.
        {
            auto& tmap = stm.get()->tablets().get_tablet_map(table1);
            BOOST_REQUIRE_EQUAL(tmap.tablet_count(), target_pow2);
            BOOST_REQUIRE(!tmap.is_converging_to_pow2());
            BOOST_REQUIRE(tmap.get_layout() == tablet_layout::pow_of_2);
            check_tablet_invariants(stm.get()->tablets());
        }

        e.execute_cql(fmt::format("drop keyspace {}", ks_name)).get();
    }, std::move(cfg)).get();
}

// Verify that compute_migration_target_pow2s() returns a pow2 target that
// matches the tablet count of a fresh empty tablet-based table under the same
// topology and replication strategy.
SEASTAR_THREAD_TEST_CASE(test_migration_target_pow2_from_scale) {
    cql_test_config cfg;
    cfg.need_remote_proxy = true;
    do_with_cql_env_thread([] (auto& e) {
        const int rf = 1;
        const unsigned shard_count = 1;
        const int n_nodes = 3;

        // Build topology.
        topology_builder topo(e);
        for (int i = 0; i < n_nodes; ++i) {
            topo.add_node(node_state::normal, shard_count);
        }

        auto& stm = e.shared_token_metadata().local();

        // Create a tablets-based table (reference).
        // Read its tablet count, then drop it to avoid noise when computing
        // the migration target.
        auto ks_ref = add_keyspace(e, {{topo.dc(), rf}});
        auto t_ref = add_table(e, ks_ref).get();
        auto fresh_tablet_count = stm.get()->tablets().get_tablet_map(t_ref).tablet_count();
        e.execute_cql(fmt::format("drop keyspace {}", ks_ref)).get();

        // Create a vnode-based table with the same RS.
        // This is the table we will compute the migration target for.
        auto ks_vnode = "vnode_ks";
        e.execute_cql(fmt::format("create keyspace {} with replication = {{'class': 'NetworkTopologyStrategy', '{}': {}}}"
                                  " and tablets = {{'enabled': false}}",
                                  ks_vnode, topo.dc(), rf)).get();
        e.execute_cql(fmt::format("create table {}.t (pk int primary key)", ks_vnode)).get();
        auto t_cmp = e.local_db().find_schema(ks_vnode, "t")->id();

        auto& ks = e.local_db().find_keyspace(ks_vnode);
        auto* trs = dynamic_cast<const tablet_aware_replication_strategy*>(&ks.get_replication_strategy());
        BOOST_REQUIRE(trs);

        // Compute migration target for the vnode-based table with size = 0 (empty).
        service::size_per_table_map sizes = {{t_cmp, 0}};
        auto target_pow2s = e.get_tablet_allocator().local().compute_migration_target_pow2s(trs, sizes).get();

        auto it = target_pow2s.find(t_cmp);
        BOOST_REQUIRE(it != target_pow2s.end());
        auto target_pow2 = it->second;

        BOOST_REQUIRE_MESSAGE(std::has_single_bit(target_pow2),
            fmt::format("Target pow2 {} is not a power of two", target_pow2));
        BOOST_REQUIRE_MESSAGE(target_pow2 == fresh_tablet_count,
            fmt::format("Migration target pow2 ({}) does not match fresh-table tablet count ({})",
                        target_pow2, fresh_tablet_count));

        e.execute_cql(fmt::format("drop keyspace {}", ks_vnode)).get();
    }, std::move(cfg)).get();
}

// Verify that compute_migration_target_pow2s() returns a pow2 target that
// matches the tablet count of a fresh empty table even under per-shard-goal
// pressure. The pow2 target is expected to be scaled down based on the
// per-shard-goal budget.
SEASTAR_THREAD_TEST_CASE(test_migration_target_pow2_near_goal) {
    cql_test_config cfg;
    cfg.need_remote_proxy = true;
    cfg.db_config->tablets_per_shard_goal.set(10);
    do_with_cql_env_thread([] (auto& e) {
        const int rf = 1;
        const unsigned shard_count = 1;
        const int n_nodes = 3;

        // Build topology.
        topology_builder topo(e);
        for (int i = 0; i < n_nodes; ++i) {
            topo.add_node(node_state::normal, shard_count);
        }

        auto& stm = e.shared_token_metadata().local();

        // Create a pressure table that occupies most of the goal budget.
        // With goal=10, RF=1, 1 shard/node: budget is 10 tablets/shard.
        // Create the table with 8 tablets to leave very little room.
        auto ks_pressure = add_keyspace(e, {{topo.dc(), rf}}, 8);
        add_table(e, ks_pressure).get();

        // Create a reference table in a separate keyspace under the same
        // pressure conditions. Read its tablet count, then drop it to avoid
        // noise when computing the migration target.
        auto ks_ref = add_keyspace(e, {{topo.dc(), rf}});
        auto t_ref = add_table(e, ks_ref).get();
        auto fresh_tablet_count = stm.get()->tablets().get_tablet_map(t_ref).tablet_count();
        e.execute_cql(fmt::format("drop keyspace {}", ks_ref)).get();

        // Create a vnode-based table with the same RS.
        auto ks_vnode = "vnode_ks";
        e.execute_cql(fmt::format("create keyspace {} with replication = {{'class': 'NetworkTopologyStrategy', '{}': {}}}"
                                  " and tablets = {{'enabled': false}}",
                                  ks_vnode, topo.dc(), rf)).get();
        e.execute_cql(fmt::format("create table {}.t (pk int primary key)", ks_vnode)).get();
        auto t_cmp = e.local_db().find_schema(ks_vnode, "t")->id();

        auto& ks = e.local_db().find_keyspace(ks_vnode);
        auto* trs = dynamic_cast<const tablet_aware_replication_strategy*>(&ks.get_replication_strategy());
        BOOST_REQUIRE(trs);

        // Compute migration target with size = 0 (empty).
        service::size_per_table_map sizes = {{t_cmp, 0}};
        auto target_pow2s = e.get_tablet_allocator().local().compute_migration_target_pow2s(trs, sizes).get();

        auto it = target_pow2s.find(t_cmp);
        BOOST_REQUIRE(it != target_pow2s.end());
        auto target_pow2 = it->second;

        BOOST_REQUIRE_MESSAGE(std::has_single_bit(target_pow2),
            fmt::format("Target pow2 {} is not a power of two", target_pow2));
        BOOST_REQUIRE_MESSAGE(target_pow2 == fresh_tablet_count,
            fmt::format("Migration target pow2 ({}) does not match fresh-table tablet count ({}) under near-goal pressure",
                        target_pow2, fresh_tablet_count));

        e.execute_cql(fmt::format("drop keyspace {}", ks_pressure)).get();
        e.execute_cql(fmt::format("drop keyspace {}", ks_vnode)).get();
    }, std::move(cfg)).get();
}

// Verify that compute_migration_target_pow2s() with a non-zero size produces
// a pow2 target that falls within the load balancer's split/merge thresholds.
// This exercises the size_per_table argument.
SEASTAR_THREAD_TEST_CASE(test_migration_target_pow2_from_size) {
    cql_test_config cfg;
    cfg.need_remote_proxy = true;
    cfg.db_config->tablets_initial_scale_factor(1); // lower initial tablets so it doesn't interfere with size-driven scaling
    do_with_cql_env_thread([] (auto& e) {
        const int rf = 1;
        const unsigned shard_count = 1;
        const int n_nodes = 1;

        // Build topology.
        topology_builder topo(e);
        for (int i = 0; i < n_nodes; ++i) {
            topo.add_node(node_state::normal, shard_count);
        }

        const std::vector<uint64_t> test_sizes = {
            10ULL * 1024 * 1024 * 1024,   // 10 GiB
            32ULL * 1024 * 1024 * 1024,   // 32 GiB
        };


        for (auto S : test_sizes) {
            testlog.info("Testing size_per_table parity with size = {} bytes", S);

            auto ks_vnode = "vnode_ks";
            e.execute_cql(fmt::format("create keyspace {} with replication = {{'class': 'NetworkTopologyStrategy', '{}': {}}}"
                                      " and tablets = {{'enabled': false}}",
                                      ks_vnode, topo.dc(), rf)).get();
            e.execute_cql(fmt::format("create table {}.t (pk int primary key)", ks_vnode)).get();
            auto t_cmp = e.local_db().find_schema(ks_vnode, "t")->id();

            auto& ks = e.local_db().find_keyspace(ks_vnode);
            auto* trs = dynamic_cast<const tablet_aware_replication_strategy*>(&ks.get_replication_strategy());
            BOOST_REQUIRE(trs);

            // Compute migration target for a given size.
            service::size_per_table_map sizes = {{t_cmp, S}};
            auto target_pow2s = e.get_tablet_allocator().local().compute_migration_target_pow2s(trs, sizes).get();

            auto it = target_pow2s.find(t_cmp);
            BOOST_REQUIRE(it != target_pow2s.end());
            auto target_pow2 = it->second;

            BOOST_REQUIRE_MESSAGE(std::has_single_bit(target_pow2),
                fmt::format("Target pow2 {} is not a power of two (size={})", target_pow2, S));

            auto avg_tablet_size = S / target_pow2;
            BOOST_REQUIRE_MESSAGE(avg_tablet_size <= service::default_target_tablet_size * 2,
                fmt::format("Average tablet size {} exceeds split threshold ({}), expected a larger pow2 target (size={})",
                            avg_tablet_size, service::default_target_tablet_size, S));
            BOOST_REQUIRE_MESSAGE(avg_tablet_size >= service::default_target_tablet_size / 2,
                fmt::format("Average tablet size {} is below the merge threshold ({}), expected a smaller pow2 target (size={})",
                            avg_tablet_size, service::default_target_tablet_size, S));

            e.execute_cql(fmt::format("drop keyspace {}", ks_vnode)).get();
        }
    }, std::move(cfg)).get();
}

// Verify that a converging table does not cause unrelated tables to be
// scaled down via the per-shard-goal mechanism.
//
// During pow2 convergence a table temporarily carries an inflated tablet
// count (vnode boundaries + pow2 boundaries). If the per-shard-goal
// accounting naively uses this inflated count, it will incorrectly conclude
// the cluster is overloaded and scale down other tables.
//
// The fix accounts converging tables at their steady-state pow2 target
// (via target_tablet_count_for_scaling). This test verifies that a
// non-converging table in a separate keyspace is not resized during the
// entire convergence of a second table.
SEASTAR_THREAD_TEST_CASE(test_pow2_convergence_does_not_trigger_scale_down) {
    cql_test_config cfg;
    cfg.need_remote_proxy = true;
    cfg.db_config->tablets_per_shard_goal.set(10);
    do_with_cql_env_thread([] (auto& e) {
        const int rf = 1;
        const unsigned shard_count = 1;

        // Build the topology: 1 node, 1 shard.
        topology_builder topo(e);
        auto host = topo.add_node(node_state::normal, shard_count);

        // Create two keyspaces with one table each.
        // Table A: non-converging, stable at 4 tablets.
        // Table B: converging, starts at 32 tablets with target_pow2 = 4.
        auto ks_a = add_keyspace(e, {{topo.dc(), rf}});
        auto table_a = add_table(e, ks_a).get();

        auto ks_b = add_keyspace(e, {{topo.dc(), rf}});
        auto table_b = add_table(e, ks_b).get();

        auto& stm = e.shared_token_metadata().local();
        const size_t table_a_tablet_count = 4;
        const size_t table_b_tablet_count = 32;
        const size_t target_pow2_b = 4;

        // Set up Table A with a stable 4-tablet pow2 map.
        mutate_tablets(e, [&](tablet_metadata& tmeta) -> future<> {
            auto boundaries = dht::get_uniform_tokens(table_a_tablet_count);
            tablet_map tmap(std::move(boundaries));
            for (auto tid : tmap.tablet_ids()) {
                tmap.set_tablet(tid, tablet_info{tablet_replica_set{{tablet_replica{host, shard_id(tid.value() % shard_count)}}}});
            }
            tmeta.set_tablet_map(table_a, std::move(tmap));
            co_return;
        });

        mutate_tablets(e, [&](tablet_metadata& tmeta) -> future<> {
            auto boundaries = dht::get_uniform_tokens(table_b_tablet_count);
            tablet_map tmap(std::move(boundaries));
            for (auto tid : tmap.tablet_ids()) {
                tmap.set_tablet(tid, tablet_info{tablet_replica_set{{tablet_replica{host, shard_id(0)}}}});
            }
            tmap.set_target_pow2_tablet_count(target_pow2_b);
            tmeta.set_tablet_map(table_b, std::move(tmap));
            co_return;
        });

        // Verify initial state.
        {
            auto& tmap_a = stm.get()->tablets().get_tablet_map(table_a);
            BOOST_REQUIRE_EQUAL(tmap_a.tablet_count(), table_a_tablet_count);
            auto& tmap_b = stm.get()->tablets().get_tablet_map(table_b);
            BOOST_REQUIRE_EQUAL(tmap_b.tablet_count(), table_b_tablet_count);
            BOOST_REQUIRE(tmap_b.is_converging_to_pow2());
        }

        // Lower "initial" tablets so it doesn't force splits after convergence.
        e.execute_cql(fmt::format("alter keyspace {} with tablets = {{'enabled': true, 'initial': 1}}", ks_a)).get();
        e.execute_cql(fmt::format("alter keyspace {} with tablets = {{'enabled': true, 'initial': 1}}", ks_b)).get();

        // Set load stats so both tables are at ideal avg tablet size (no
        // size-based resize pressure). Use target_pow2 as the effective
        // number of tablets for sizing Table B's total size.
        shared_load_stats& load_stats = topo.get_shared_load_stats();
        load_stats.set_default_tablet_sizes(stm.get());
        load_stats.set_size(table_a, service::default_target_tablet_size * table_a_tablet_count);
        load_stats.set_size(table_b, service::default_target_tablet_size * target_pow2_b);

        // Per-shard-goal math (tablets_per_shard_goal = 10, shards = 1):
        //
        // Buggy (naive current count):
        //   (4 + 32) * RF / shards = 36 / 1 = 36 > 10 -> scale-down triggered
        //
        // Fixed (converging table counted at steady-state target):
        //   (4 + ~4) * RF / shards = 8 / 1 = 8 < 10 -> no scale-down

        // Run the load balancer to convergence, checking at every iteration
        // that Table A is never resized.
        rebalance_tablets(e, &load_stats, {}, [&] (const migration_plan& plan) {
            auto& tmap_b = stm.get()->tablets().get_tablet_map(table_b);
            if (!tmap_b.is_converging_to_pow2()) {
                return true;
            }
            auto it = plan.resize_plan().resize.find(table_a);
            if (it != plan.resize_plan().resize.end()) {
                BOOST_FAIL(fmt::format(
                        "Table A got a {} decision during Table B convergence: current tablet count = {}",
                        it->second.way, stm.get()->tablets().get_tablet_map(table_a).tablet_count()));
            }
            return false;
        });

        // Verify final state.
        {
            auto& tmap_a = stm.get()->tablets().get_tablet_map(table_a);
            BOOST_REQUIRE_EQUAL(tmap_a.tablet_count(), table_a_tablet_count);

            auto& tmap_b = stm.get()->tablets().get_tablet_map(table_b);
            BOOST_REQUIRE_EQUAL(tmap_b.tablet_count(), target_pow2_b);
            BOOST_REQUIRE(!tmap_b.is_converging_to_pow2());
            BOOST_REQUIRE(tmap_b.get_layout() == tablet_layout::pow_of_2);
        }

        // Verify stability: no further action after convergence.
        {
            auto& talloc = e.get_tablet_allocator().local();
            auto& sys_ks = e.get_system_keyspace().local();
            auto& topology = e.get_topology_state_machine().local()._topology;
            auto plan = talloc.balance_tablets(stm.get(), &topology, &sys_ks, load_stats.get()).get();
            BOOST_REQUIRE(plan.empty());
        }

        e.execute_cql(fmt::format("drop keyspace {}", ks_a)).get();
        e.execute_cql(fmt::format("drop keyspace {}", ks_b)).get();
    }, std::move(cfg)).get();
}

static
locator::tablet_version_block extract_tablet_version_block(locator::tablet_version hash, uint8_t block_idx) {
    uint64_t hash_value = hash.value();
    hash_value >>= (block_idx * 4);
    uint8_t block_index = block_idx << 4;
    uint8_t block_value = static_cast<uint8_t>(hash_value & 0x0F);
    return locator::tablet_version_block{block_index | block_value};
}

SEASTAR_THREAD_TEST_CASE(test_tablet_version_block_matches) {
    tablet_version version{0xABCD1234DEADBEEFULL};

    // All 16 blocks should match when extracted from the same version.
    for (unsigned i = 0; i < 16; ++i) {
        auto block = extract_tablet_version_block(version, i);
        BOOST_REQUIRE(compare_tablet_version_block(version, block));
    }

    // A block from a different version should not match.
    tablet_version other{0x1111111111111111ULL};
    bool found_mismatch = false;
    for (unsigned i = 0; i < 16; ++i) {
        auto block = extract_tablet_version_block(other, i);
        if (!compare_tablet_version_block(version, block)) {
            found_mismatch = true;
            break;
        }
    }
    BOOST_REQUIRE_MESSAGE(found_mismatch, "All 16 blocks matched between two different versions -- unexpected");

    size_t counter = 0;
    for (unsigned value = 0; value < 1 << 8; ++value) {
        const auto block = tablet_version_block{value};
        if (compare_tablet_version_block(version, block)) {
            ++counter;
        }
    }
    // There are 16 blocks we can match.
    BOOST_REQUIRE_MESSAGE(counter == 16, "We should get exactly 16 matches");

    // A manually crafted wrong block should not match.
    auto correct_block_0 = extract_tablet_version_block(version, 0);
    // Flip the value nibble.
    auto wrong_block_0 = tablet_version_block{correct_block_0.value() ^ 0x0F};
    BOOST_REQUIRE(!compare_tablet_version_block(version, wrong_block_0));
}

// Verifies that resize metadata (the replacement Raft group ids in tablet_raft_resize_info)
// round-trips through system.tablets serialization for strongly consistent
// tables, and that the in-memory tablet_map API for resizing tablets works.
SEASTAR_THREAD_TEST_CASE(test_sc_tablet_resize_metadata_persistence) {
    cql_test_config cfg = tablet_cql_test_config();
    cfg.db_config->experimental_features(
        {db::experimental_features_t::feature::STRONGLY_CONSISTENT_TABLES},
        db::config::config_source::CommandLine
    );

    do_with_cql_env_thread([] (cql_test_env& e) {
        auto h1 = host_id(utils::UUID_gen::get_time_UUID());
        auto h2 = host_id(utils::UUID_gen::get_time_UUID());
        auto h3 = host_id(utils::UUID_gen::get_time_UUID());

        auto table1 = add_table(e).get();
        auto ts = current_timestamp(e);

        tablet_metadata tm = read_tablet_metadata(e.local_qp()).get();

        {
            tablet_map tmap(2, /* with_raft_info = */ true);
            auto tb0 = tmap.first_tablet();
            tmap.set_tablet(tb0, tablet_info {
                tablet_replica_set { {h1, 0}, {h2, 0}, {h3, 0} },
            });
            tmap.set_tablet_raft_info(tb0, locator::tablet_raft_info {
                .group_id = raft::group_id(utils::UUID_gen::get_time_UUID())
            });
            auto tb1 = *tmap.next_tablet(tb0);
            tmap.set_tablet(tb1, tablet_info {
                tablet_replica_set { {h1, 0}, {h2, 0}, {h3, 0} },
            });
            tmap.set_tablet_raft_info(tb1, locator::tablet_raft_info {
                .group_id = raft::group_id(utils::UUID_gen::get_time_UUID())
            });
            tm.set_tablet_map(table1, std::move(tmap));
        }

        // Round-trip without any resize fields set.
        {
            auto& tmap = tm.get_tablet_map(table1);
            BOOST_REQUIRE(tmap.has_raft_info());
            BOOST_REQUIRE(!tmap.has_raft_resize_info(tmap.first_tablet()));
        }
        verify_tablet_metadata_persistence(e, tm, ts);

        // Now mark the first tablet as splitting and round-trip again. The kind of the resize is
        // carried by the resize decision, which is recorded together with the child group ids.
        auto left_gid = raft::group_id(utils::UUID_gen::get_time_UUID());
        auto right_gid = raft::group_id(utils::UUID_gen::get_time_UUID());
        tm.mutate_tablet_map_async(table1, [&] (tablet_map& tmap) {
            tmap.set_resize_decision(locator::resize_decision(locator::resize_decision::split(), 1));
            tmap.set_raft_resize_info(tmap.first_tablet(), locator::tablet_raft_resize_info {
                .new_gids = {left_gid, right_gid},
            });
            return make_ready_future();
        }).get();

        const auto check_split_info = [&] (const tablet_map& tmap) {
            BOOST_REQUIRE(tmap.resize_decision().is_split());
            BOOST_REQUIRE(tmap.has_raft_resize_info(tmap.first_tablet()));
            const auto& ri = tmap.get_raft_resize_info(tmap.first_tablet());
            BOOST_REQUIRE_EQUAL(ri.new_gids.size(), 2u);
            const auto [left, right] = tmap.get_raft_split_child_group_ids(tmap.first_tablet());
            BOOST_REQUIRE_EQUAL(left, left_gid);
            BOOST_REQUIRE_EQUAL(right, right_gid);
            BOOST_REQUIRE(!tmap.has_raft_resize_info(*tmap.next_tablet(tmap.first_tablet())));
        };

        check_split_info(tm.get_tablet_map(table1));
        check_split_info(verify_tablet_metadata_persistence(e, tm, ts).get_tablet_map(table1));

        // Clear the resize info and round-trip: the resizing flag must be gone, both in memory
        // and after reloading from system.tablets.
        tm.mutate_tablet_map_async(table1, [&] (tablet_map& tmap) {
            for (auto t : tmap.tablet_ids()) {
                tmap.clear_raft_resize_info(t);
            }
            return make_ready_future();
        }).get();

        {
            auto tm_reloaded = verify_tablet_metadata_persistence(e, tm, ts);
            auto& tmap = tm_reloaded.get_tablet_map(table1);
            BOOST_REQUIRE(tmap.has_raft_info());
            for (auto t : tmap.tablet_ids()) {
                BOOST_REQUIRE(!tmap.has_raft_resize_info(t));
            }
        }

        // Everything above goes through save_tablet_metadata(), which rewrites the whole
        // partition. Publishing the ids does not: the finalization writes the cells of the
        // tablets it resizes and the replicas pick them up row by row, so take that path too.
        {
            auto& tmap = tm.get_tablet_map(table1);
            const auto tid = tmap.first_tablet();
            const auto last_token = tmap.get_last_token(tid);
            auto published_left = raft::group_id(utils::UUID_gen::get_time_UUID());
            auto published_right = raft::group_id(utils::UUID_gen::get_time_UUID());

            replica::tablet_mutation_builder builder(ts++, table1);
            builder.set_resize_decision(locator::resize_decision(locator::resize_decision::split(), 4),
                                        e.get_feature_service().local());
            builder.set_raft_resize_info(last_token, locator::tablet_raft_resize_info {
                .new_gids = {published_left, published_right},
            });
            utils::chunked_vector<mutation> muts;
            muts.emplace_back(builder.build());
            verify_tablet_metadata_update(e, tm, std::move(muts));

            auto& updated = tm.get_tablet_map(table1);
            BOOST_REQUIRE(updated.has_raft_resize_info(tid));
            const auto [got_left, got_right] = updated.get_raft_split_child_group_ids(tid);
            BOOST_REQUIRE_EQUAL(got_left, published_left);
            BOOST_REQUIRE_EQUAL(got_right, published_right);
            // Only the tablet whose cells were written is resizing.
            for (auto t : updated.tablet_ids()) {
                if (t != tid) {
                    BOOST_REQUIRE(!updated.has_raft_resize_info(t));
                }
            }
        }
    }, std::move(cfg)).get();
}

SEASTAR_THREAD_TEST_CASE(test_tablet_version_changes_after_tablet_migration) {
    cql_test_config cfg = tablet_cql_test_config();
    cfg.db_config->experimental_features(
        {db::experimental_features_t::feature::STRONGLY_CONSISTENT_TABLES},
        db::config::config_source::CommandLine
    );

    do_with_cql_env_thread([] (cql_test_env& e) {
        topology_builder topo(e);

        const unsigned shard_count = 1;
        const auto dc = topo.dc();
        const auto rack = topo.rack();
        // Let's be extra careful with adding the nodes to the SAME rack.
        // That's necessary because we're going to be migrating the tablet
        // from one to the other.
        const auto host1 = topo.add_node(node_state::normal, shard_count, rack);
        const auto host2 = topo.add_node(node_state::normal, shard_count, rack);

        testlog.info("DC: {}, hosts: host1={}, host2={}", dc, host1, host2);

        const auto ks = add_keyspace(e, {{dc, 1}}, 1);
        const auto table = add_table(e, ks).get();

        const auto move_tablet = [&] (const locator::host_id host_id) {
            mutate_tablets(e, [&](tablet_metadata& tmeta) -> future<> {
                auto boundaries = dht::get_uniform_tokens(1);
                tablet_map tmap(std::move(boundaries));
                for (auto tid : tmap.tablet_ids()) {
                    tmap.set_tablet(tid, tablet_info{tablet_replica_set{{{host_id, 0}}}});
                }
                tmeta.set_tablet_map(table, std::move(tmap));
                co_return;
            });
            auto aoe = abort_on_expiry(lowres_clock::now() + std::chrono::seconds(60));
            auto guard = e.get_raft_group0_client().start_operation(aoe.abort_source()).get();
            save_token_metadata(e, std::move(guard)).get();
        };

        const auto get_tablet_version = [&] {
            const auto schema = e.local_db().as_data_dictionary().find_schema(table);
            const auto erm = schema->table().get_effective_replication_map();
            // The table has just one tablet, so we can use an arbitrary token.
            const auto token = dht::token{0};

            const tablet_version_block blocks[2] = {tablet_version_block{0x00}, tablet_version_block{0x01}};
            for (const auto block : blocks) {
                auto result = erm->check_tablet_version(token, block);
                if (result) {
                    return result->hash;
                }
            }

            throw std::runtime_error(fmt::format("Couldn't obtain tablet version for {}.{}", schema->ks_name(), schema->cf_name()));
        };

        move_tablet(host1);
        const auto tv1 = get_tablet_version();
        move_tablet(host2);
        const auto tv2 = get_tablet_version();

        testlog.info("Comparing versions: tv1={:016x} vs. tv2={:016x}", tv1.value(), tv2.value());
        // Technically, it's possible that these two versions will be the same even after tablet migration.
        // However, that's a highly unlikely scenario.
        BOOST_REQUIRE_MESSAGE(tv1 != tv2, "Tablet version was supposed to change after tablet migration");
    }, std::move(cfg)).get();
}

// A tablet leaving a shard has its raft group deleted. If it returns before
// the deletion finishes, the group's entry survives, pointing at the server
// the deletion is about to destroy until the restart publishes a new one.
// Whoever reaches the server through the entry in that window must notice
// that it has no usable server, instead of touching the destroyed one.
// stepdown_leaders() is the caller that walks every entry without waiting
// for its server to be ready, so it is what probes the window here.
//
// Reproduces SCYLLADB-4378.
SEASTAR_THREAD_TEST_CASE(test_stepdown_leaders_during_raft_group_restart) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    testlog.info("Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev,sanitize).");
#else
    cql_test_config cfg = tablet_cql_test_config();
    cfg.db_config->experimental_features(
        {db::experimental_features_t::feature::STRONGLY_CONSISTENT_TABLES},
        db::config::config_source::CommandLine
    );

    do_with_cql_env_thread([] (cql_test_env& e) {
        topology_builder topo(e);
        // Single-node cluster, so the tablet lands on this host. CREATE TABLE
        // waits for its raft group to start.
        e.execute_cql("create keyspace sc_ks with replication = {'class': 'NetworkTopologyStrategy',"
                      " 'replication_factor': 1} and tablets = {'initial': 1} and consistency = 'global'").get();
        e.execute_cql("create table sc_ks.tbl (pk int primary key, v int)").get();
        // Same rack as this node, so the tablet can move away and back at RF=1.
        topo.start_new_dc(e.local_db().get_token_metadata().get_topology().get_location());
        const auto other_host = topo.add_node();

        const auto table = e.local_db().find_schema("sc_ks", "tbl")->id();
        const auto tm = e.shared_token_metadata().local().get(); // keeps tmap alive
        const auto& tmap = tm->tablets().get_tablet_map(table);
        const auto tablet = tmap.first_tablet();
        const auto home = tmap.get_tablet_info(tablet).replicas[0];

        const auto move_tablet_to = [&] (tablet_replica replica) {
            mutate_tablets(e, [&] (tablet_metadata& tmeta) -> future<> {
                auto tmap = tmeta.get_tablet_map(table).clone();
                tmap.set_tablet(tablet, tablet_info{tablet_replica_set{{replica}}});
                tmeta.set_tablet_map(table, std::move(tmap));
                co_return;
            });
            auto aoe = abort_on_expiry(lowres_clock::now() + std::chrono::seconds(60));
            auto guard = e.get_raft_group0_client().start_operation(aoe.abort_source()).get();
            save_token_metadata(e, std::move(guard)).get();
        };

        // A write is served by the group's server, and waits for its leader.
        const auto write_on_home = [&] {
            smp::submit_to(home.shard, [&e] {
                return seastar::async([&e] {
                    // Strongly consistent writes accept only QUORUM/LOCAL_QUORUM; the
                    // text-only execute_cql() would send ONE.
                    e.execute_cql("insert into sc_ks.tbl (pk, v) values (1, 1)",
                            std::make_unique<cql3::query_options>(db::consistency_level::QUORUM,
                                    std::vector<cql3::raw_value>{})).get();
                });
            }).get();
        };
        const auto stepdown_leaders_on_home = [&] {
            smp::submit_to(home.shard, [&e] {
                return seastar::async([&e] {
                    const auto& [coordinator, holder] = e.local_qp().acquire_strongly_consistent_coordinator();
                    coordinator.get().get_groups_manager().stepdown_leaders().get();
                });
            }).get();
        };
        const auto entered = [] (const char* injection) {
            return eventually_true([&] { return utils::get_local_injector().enter_count_on_all(injection).get() > 0; });
        };
        // Disabling an injection releases whoever is paused on it, so a failed
        // assertion releases both pauses when these go out of scope.
        std::optional<scoped_error_injection> deletion_pause, start_pause;

        write_on_home();

        // Pause the deletion, then bring the tablet back: the restart queues
        // behind the deletion, so the group keeps its entry.
        deletion_pause.emplace("sc_raft_group_deletion_pause");
        move_tablet_to(tablet_replica{other_host, 0});
        BOOST_REQUIRE(entered("sc_raft_group_deletion_pause"));
        start_pause.emplace("sc_start_raft_group_pause");
        move_tablet_to(home);

        // Let the deletion destroy the server and reach the paused restart.
        deletion_pause.reset();
        BOOST_REQUIRE(entered("sc_start_raft_group_pause"));

        // Must skip the group rather than touch its destroyed server.
        stepdown_leaders_on_home();

        // The deletion erased the group's row, so the restart bootstraps the group afresh.
        start_pause.reset();

        write_on_home();
    }, std::move(cfg)).get();
#endif
}

// Verifies that load_stats::operator+= correctly invalidates
// split_ready_seq_number when a source has no tables.
// Regression test for the scenario where node_A reports empty tables
// (e.g. was down when a table was created) and node_B reports table1
// with a non-trivial seq number.  The aggregated result must invalidate
// table1's split_ready_seq_number because node_A did not report it.
SEASTAR_TEST_CASE(test_load_stats_split_ready_invalidation) {
    static constexpr auto min_seq = std::numeric_limits<resize_decision::seq_number_t>::min();
    static constexpr auto max_seq = std::numeric_limits<resize_decision::seq_number_t>::max();

    auto table1 = table_id(utils::UUID_gen::get_time_UUID());
    auto table2 = table_id(utils::UUID_gen::get_time_UUID());

    // Case 1: node_A has no tables, node_B has table1 with seq=2.
    // Result must invalidate table1 because node_A didn't report it.
    {
        load_stats node_a;
        // node_a.tables is empty — node was down when table was created

        load_stats node_b;
        node_b.tables[table1] = table_load_stats{.size_in_bytes = 100, .split_ready_seq_number = 2};

        load_stats agg;
        agg += node_a;
        agg += node_b;

        BOOST_REQUIRE(agg.tables.contains(table1));
        BOOST_REQUIRE_EQUAL(agg.tables[table1].split_ready_seq_number, min_seq);
        BOOST_REQUIRE_EQUAL(agg.tables[table1].size_in_bytes, 100);
    }

    // Case 2: reverse order — node_B first (has table1), then node_A (empty).
    // Result must also invalidate table1.
    {
        load_stats node_a;

        load_stats node_b;
        node_b.tables[table1] = table_load_stats{.size_in_bytes = 100, .split_ready_seq_number = 2};

        load_stats agg;
        agg += node_b;
        agg += node_a;

        BOOST_REQUIRE(agg.tables.contains(table1));
        BOOST_REQUIRE_EQUAL(agg.tables[table1].split_ready_seq_number, min_seq);
        BOOST_REQUIRE_EQUAL(agg.tables[table1].size_in_bytes, 100);
    }

    // Case 3: both nodes report the same table — no invalidation, take min.
    {
        load_stats node_a;
        node_a.tables[table1] = table_load_stats{.size_in_bytes = 50, .split_ready_seq_number = 3};

        load_stats node_b;
        node_b.tables[table1] = table_load_stats{.size_in_bytes = 70, .split_ready_seq_number = 5};

        load_stats agg;
        agg += node_a;
        agg += node_b;

        BOOST_REQUIRE_EQUAL(agg.tables[table1].split_ready_seq_number, 3);
        BOOST_REQUIRE_EQUAL(agg.tables[table1].size_in_bytes, 120);
    }

    // Case 4: each node reports a different table — both invalidated.
    {
        load_stats node_a;
        node_a.tables[table1] = table_load_stats{.size_in_bytes = 50, .split_ready_seq_number = 3};

        load_stats node_b;
        node_b.tables[table2] = table_load_stats{.size_in_bytes = 70, .split_ready_seq_number = 5};

        load_stats agg;
        agg += node_a;
        agg += node_b;

        BOOST_REQUIRE_EQUAL(agg.tables[table1].split_ready_seq_number, min_seq);
        BOOST_REQUIRE_EQUAL(agg.tables[table2].split_ready_seq_number, min_seq);
    }

    // Case 5: identity element — single source, no invalidation.
    {
        load_stats node_a;
        node_a.tables[table1] = table_load_stats{.size_in_bytes = 100, .split_ready_seq_number = 7};

        load_stats agg;
        agg += node_a;

        BOOST_REQUIRE_EQUAL(agg.tables[table1].split_ready_seq_number, 7);
        BOOST_REQUIRE_EQUAL(agg.tables[table1].size_in_bytes, 100);
    }

    // Case 6: default-constructed table_load_stats has max seq (no contribution).
    // After adding a source with seq=4 to one with max, result is min(max, 4) = 4.
    {
        load_stats node_a;
        node_a.tables[table1] = table_load_stats{.size_in_bytes = 50, .split_ready_seq_number = max_seq};

        load_stats node_b;
        node_b.tables[table1] = table_load_stats{.size_in_bytes = 50, .split_ready_seq_number = 4};

        load_stats agg;
        agg += node_a;
        agg += node_b;

        BOOST_REQUIRE_EQUAL(agg.tables[table1].split_ready_seq_number, 4);
    }

    return make_ready_future<>();
}

// A merged tablet's repair_time is loaded by every replica into its
// tombstone-GC repair history, over the whole merged range. If it is the later
// of the two siblings' times, the sibling that was repaired less recently, or
// never, gets the other sibling's GC horizon, and its tombstones that no repair
// has synchronized yet become purgeable.
// Reproduces SCYLLADB-6091.
SEASTAR_THREAD_TEST_CASE(test_merge_tablet_info_does_not_advance_tombstone_gc) {
    const auto replicas = tablet_replica_set{tablet_replica{host_id(utils::UUID_gen::get_time_UUID()), 0}};
    const auto never = db_clock::time_point{};
    const auto t_old = db_clock::now() - std::chrono::hours(2);
    const auto t_new = db_clock::now() - std::chrono::hours(1);

    auto merged_repair_time = [&] (db_clock::time_point left, db_clock::time_point right) {
        auto merged = merge_tablet_info(tablet_info(replicas, left, nullptr, nullptr, 0),
                                        tablet_info(replicas, right, nullptr, nullptr, 0));
        BOOST_REQUIRE(merged);
        return merged->repair_time;
    };

    BOOST_CHECK(merged_repair_time(t_new, t_old) == t_old);
    BOOST_CHECK(merged_repair_time(t_old, t_new) == t_old);
    BOOST_CHECK(merged_repair_time(t_new, never) == never);
    BOOST_CHECK(merged_repair_time(never, t_new) == never);
    BOOST_CHECK(merged_repair_time(t_new, t_new) == t_new);

    // Replay what the tombstone-GC state of a replica goes through: it holds
    // the repair time of each sibling, then loads the merged tablet's.
    auto s = schema_builder(this_smp_shard_count(), "ks", "tbl")
            .with_column("pk", int32_type, column_kind::partition_key)
            .with_tombstone_gc_options(tombstone_gc_options(tombstone_gc_mode::repair, std::chrono::seconds(0)))
            .build();
    const tablet_map before(2);
    const tablet_map after(1);
    const auto left = tablet_id(0);
    const auto right = tablet_id(1);
    const auto boundary = dht::token::to_int64(before.get_last_token(left));
    auto key_in = [&] (tablet_id tid) {
        auto t = dht::token::from_int64(tid == left ? boundary - 1000 : boundary + 1000);
        BOOST_REQUIRE_EQUAL(before.get_tablet_id(t), tid);
        return dht::decorated_key(t, partition_key::from_singular(*s, int32_t(0)));
    };
    auto expected_gc_before = [&] (db_clock::time_point t) {
        return t == never ? gc_clock::time_point::min() : to_gc_clock(t);
    };

    for (auto [left_time, right_time] : {std::pair{t_new, t_old}, std::pair{t_new, never}}) {
        shared_tombstone_gc_state gc_state;
        // process_one_row() loads only a repair_time that system.tablets has,
        // and tablet_map_to_mutations() does not write the zero time point.
        auto load = [&] (const tablet_map& tmap, tablet_id tid, db_clock::time_point t) {
            if (t != never) {
                gc_state.update_repair_time(s->id(), tmap.get_token_range(tid), to_gc_clock(t));
            }
        };
        load(before, left, left_time);
        load(before, right, right_time);
        load(after, after.first_tablet(), merged_repair_time(left_time, right_time));

        for (auto [tid, t] : {std::pair{left, left_time}, std::pair{right, right_time}}) {
            auto gc_before = tombstone_gc_state(gc_state, false).get_gc_before_for_key(s, key_in(tid), gc_clock::now());
            BOOST_CHECK_MESSAGE(gc_before == expected_gc_before(t),
                    fmt::format("tablet {}: gc_before={} expected={}", tid, gc_before, expected_gc_before(t)));
        }
    }
}

// The repair plan is ordered by auto_repair_urgency(): how far past its own threshold a tablet
// is, on whichever trigger says it is further. Covers what the cluster test cannot set up
// precisely: a size-selected tablet ahead of a slightly overdue one, a long overdue tablet
// ahead of a size-selected one, the crossover at 1/size_fraction where even a wholly
// unrepaired tablet is overtaken, the cap that keeps that crossover in place for a smaller
// fraction, and a disabled trigger contributing nothing.
SEASTAR_THREAD_TEST_CASE(test_auto_repair_urgency) {
    using namespace std::chrono_literals;
    constexpr auto day = 24h;

    // Just past its threshold scores 1 on either trigger.
    BOOST_REQUIRE_CLOSE(auto_repair_urgency(day, day, std::nullopt, 0.1), 1.0, 1e-9);
    BOOST_REQUIRE_CLOSE(auto_repair_urgency(0s, day, 0.1, 0.1), 1.0, 1e-9);

    // Size-selected at twice its fraction is ahead of a tablet an hour overdue...
    BOOST_REQUIRE_GT(auto_repair_urgency(0s, day, 0.2, 0.1), auto_repair_urgency(25h, day, std::nullopt, 0.1));
    // ...and behind one a whole interval overdue.
    BOOST_REQUIRE_LT(auto_repair_urgency(0s, day, 0.2, 0.1), auto_repair_urgency(49h, day, std::nullopt, 0.1));

    // A wholly unrepaired tablet scores 1/size_fraction, the most the size trigger can say, so
    // a time-selected tablet overtakes it once more intervals than that have passed since its
    // last repair.
    BOOST_REQUIRE_CLOSE(auto_repair_urgency(0s, day, 1.0, 0.1), 10.0, 1e-9);
    BOOST_REQUIRE_LT(auto_repair_urgency(0s, day, 1.0, 0.1), auto_repair_urgency(11 * day, day, std::nullopt, 0.1));

    // A smaller fraction selects a tablet sooner but does not move that crossover: the size
    // term is capped, or a fraction of 0.01 would keep a wholly unrepaired tablet ahead for a
    // hundred intervals.
    BOOST_REQUIRE_CLOSE(auto_repair_urgency(0s, day, 0.05, 0.01), 5.0, 1e-9);
    BOOST_REQUIRE_CLOSE(auto_repair_urgency(0s, day, 1.0, 0.01), max_auto_repair_size_urgency, 1e-9);
    BOOST_REQUIRE_LT(auto_repair_urgency(0s, day, 1.0, 0.01), auto_repair_urgency(11 * day, day, std::nullopt, 0.01));

    // A tablet both triggers selected is as urgent as the more urgent of the two says.
    BOOST_REQUIRE_CLOSE(auto_repair_urgency(3 * day, day, 0.2, 0.1), 3.0, 1e-9);

    // A disabled trigger contributes nothing.
    BOOST_REQUIRE_EQUAL(auto_repair_urgency(3 * day, 0s, std::nullopt, 0.1), 0.0);
    BOOST_REQUIRE_EQUAL(auto_repair_urgency(0s, day, 1.0, 0.0), 0.0);
}

BOOST_AUTO_TEST_SUITE_END()
