/*
 * Copyright (C) 2022-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#undef SEASTAR_TESTING_MAIN
#include <seastar/testing/test_case.hh>
#include "test/lib/cql_assertions.hh"
#include <seastar/core/coroutine.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/sleep.hh>
#include <seastar/util/defer.hh>

#include "clocks-impl.hh"
#include "test/lib/cql_test_env.hh"
#include "test/lib/log.hh"
#include "test/lib/error_injection.hh"

#include "db/config.hh"
#include "db/system_keyspace.hh"
#include "schema/schema_builder.hh"
#include "tasks/task_manager.hh"
#include "utils/UUID_gen.hh"
#include "utils/error_injection.hh"
#include "transport/messages/result_message.hh"
#include "service/migration_manager.hh"
#include "service/raft/raft_group0_client.hh"
#include "service/raft/raft_group_registry.hh"
#include "service/storage_service.hh"
#include <fmt/ranges.h>
#include <seastar/core/metrics_api.hh>
#include <seastar/coroutine/as_future.hh>
#include "replica/database.hh"

static future<utils::chunked_vector<std::vector<managed_bytes_opt>>> fetch_rows(cql_test_env& e, std::string_view cql) {
    auto msg = co_await e.execute_cql(cql);
    auto rows = dynamic_pointer_cast<cql_transport::messages::result_message::rows>(msg);
    BOOST_REQUIRE(rows);
    co_return rows->rs().result_set().rows();
}

static future<size_t> get_history_size(cql_test_env& e) {
    co_return (co_await fetch_rows(e, "select * from system.group0_history")).size();
}

BOOST_AUTO_TEST_SUITE(group0_test)

SEASTAR_TEST_CASE(test_abort_server_on_background_error) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    std::cerr << "Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).\n";
    return make_ready_future<>();
#else
    return do_with_cql_env([] (cql_test_env& e) -> future<> {
        utils::get_local_injector().enable("store_log_entries/test-failure", true);

        auto get_metric_ui64 = [&](sstring name) {
            const auto& value_map = seastar::metrics::impl::get_value_map();
            const auto& metric_family = value_map.at("raft_group0_" + name);
            const auto& registered_metric = metric_family.at(make_lw_shared<const metrics::impl::labels_type>({{"shard", metrics::impl::escaped_string("0")}}));
            return (*registered_metric)().ui();
        };

        auto get_status = [&] {
            return get_metric_ui64("status");
        };

        auto perform_schema_change = [&, has_ks = false] () mutable -> future<> {
            if (has_ks) {
                co_await e.execute_cql("drop keyspace new_ks");
            } else {
                co_await e.execute_cql("create keyspace new_ks with replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}");
            }
            has_ks = !has_ks;
        };

        auto check_error = [](const raft::stopped_error& e) {
            return e.what() == sstring("Raft instance is stopped, reason: \"background error, std::runtime_error: store_log_entries/test-failure\"");
        };
        BOOST_REQUIRE_EQUAL(get_status(), 1);
        BOOST_CHECK_EXCEPTION(co_await perform_schema_change(), raft::stopped_error, check_error);
        BOOST_REQUIRE_EQUAL(get_status(), 2);
        BOOST_CHECK_EXCEPTION(co_await perform_schema_change(), raft::stopped_error, check_error);
        BOOST_REQUIRE_EQUAL(get_status(), 2);
        BOOST_CHECK_EXCEPTION(co_await perform_schema_change(), raft::stopped_error, check_error);
        BOOST_REQUIRE_EQUAL(get_status(), 2);
    });
#endif
}

SEASTAR_TEST_CASE(test_group0_history_clearing_old_entries) {
    return do_with_cql_env([] (cql_test_env& e) -> future<> {
        using namespace std::chrono;

        auto get_history_size = std::bind_front(::get_history_size, std::ref(e));

        auto perform_schema_change = [&, has_ks = false] () mutable -> future<> {
            if (has_ks) {
                co_await e.execute_cql("drop keyspace new_ks");
            } else {
                co_await e.execute_cql("create keyspace new_ks with replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}");
            }
            has_ks = !has_ks;
        };

        auto size = co_await get_history_size();
        co_await perform_schema_change();
        BOOST_REQUIRE_EQUAL(co_await get_history_size(), size + 1);

        auto& rclient = e.get_raft_group0_client();
        rclient.set_history_gc_duration(gc_clock::duration{0});

        // When group0_history_gc_duration is 0, any change should clear all previous history entries.
        co_await perform_schema_change();
        BOOST_REQUIRE_EQUAL(co_await get_history_size(), 1);
        co_await perform_schema_change();
        BOOST_REQUIRE_EQUAL(co_await get_history_size(), 1);

        rclient.set_history_gc_duration(duration_cast<gc_clock::duration>(hours{1}));
        co_await perform_schema_change();
        BOOST_REQUIRE_EQUAL(co_await get_history_size(), 2);

        for (int i = 0; i < 10; ++i) {
            co_await perform_schema_change();
        }

        // Would use a shorter sleep, but gc_clock's resolution is one second.
        auto sleep_dur = seconds{1};
        co_await sleep(sleep_dur);

        for (int i = 0; i < 10; ++i) {
            co_await perform_schema_change();
        }

        auto get_history_timestamps = [&] () -> future<std::vector<microseconds>> {
            auto rows = co_await fetch_rows(e, "select state_id from system.group0_history");
            std::vector<microseconds> result;
            for (auto& row: rows) {
                auto state_id = value_cast<utils::UUID>(timeuuid_type->deserialize(*row[0]));
                result.push_back(utils::UUID_gen::unix_timestamp_micros(state_id));
            }
            co_return result;
        };

        auto timestamps1 = co_await get_history_timestamps();
        rclient.set_history_gc_duration(duration_cast<gc_clock::duration>(sleep_dur));
        co_await perform_schema_change();
        auto timestamps2 = co_await get_history_timestamps();
        // State IDs are sorted in descending order in the history table.
        // The first entry corresponds to the last schema change.
        auto last_ts = timestamps2.front();

        testlog.info("timestamps1: {}", timestamps1);
        testlog.info("timestamps2: {}", timestamps2);

        // All entries in `timestamps2` except `last_ts` should be present in `timestamps1`.
        BOOST_REQUIRE(std::includes(timestamps1.begin(), timestamps1.end(), timestamps2.begin()+1, timestamps2.end(), std::greater{}));

        // Count the number of timestamps in `timestamps1` that are older than the last entry by `sleep_dur` or more.
        // There should be about 12 because we slept for `sleep_dur` between the two loops above
        // and performing these schema changes should be much faster than `sleep_dur`.
        auto older_by_sleep_dur = std::count_if(timestamps1.begin(), timestamps1.end(), [last_ts, sleep_dur] (microseconds ts) {
            return last_ts - ts > sleep_dur;
        });

        testlog.info("older by sleep_dur: {}", older_by_sleep_dur);

        // That last change should have cleared exactly those older than `sleep_dur` entries.
        // Therefore `timestamps2` should contain all in `timestamps1` minus those changes plus one (`last_ts`).
        BOOST_REQUIRE_EQUAL(timestamps2.size(), timestamps1.size() - older_by_sleep_dur + 1);

    });
}

SEASTAR_TEST_CASE(test_concurrent_group0_modifications) {
    return do_with_cql_env([] (cql_test_env& e) -> future<> {
        auto& rclient = e.get_raft_group0_client();
        auto& mm = e.migration_manager().local();

        // raft_group0_client::_group0_operation_mutex prevents concurrent group 0 changes to be executed on a single node,
        // so in production `group0_concurrent_modification` never occurs if all changes go through a single node.
        // For this test, give it more units so it doesn't block these concurrent executions
        // in order to simulate a scenario where multiple nodes concurrently send schema changes.
        rclient.operation_mutex().signal(1337);

        // Make DDL statement execution fail on the first attempt if it gets a concurrent modification exception.
        mm.set_concurrent_ddl_retries(0);

        auto get_history_size = std::bind_front(::get_history_size, std::ref(e));

        auto perform_schema_changes = [] (cql_test_env& e, size_t n, size_t task_id) -> future<size_t> {
            size_t successes = 0;
            bool has_ks = false;
            auto drop_ks_cql = format("drop keyspace new_ks{}", task_id);
            auto create_ks_cql = format("create keyspace new_ks{} with replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}}", task_id);

            auto perform = [&] () -> future<> {
                try {
                    if (has_ks) {
                        co_await e.execute_cql(drop_ks_cql);
                    } else {
                        co_await e.execute_cql(create_ks_cql);
                    }
                    has_ks = !has_ks;
                    ++successes;
                } catch (const service::group0_concurrent_modification&) {}
            };

            while (n--) {
                co_await perform();
            }

            co_return successes;
        };

        auto size = co_await get_history_size();

        size_t N = 4;
        size_t M = 4;

        // Run N concurrent tasks, each performing M schema changes in sequence.
        auto successes = co_await map_reduce(std::views::iota(size_t{0}, N), std::bind_front(perform_schema_changes, std::ref(e), M), 0, std::plus{});

        // The number of new entries that appeared in group 0 history table should be exactly equal
        // to the number of successful schema changes.
        BOOST_REQUIRE_EQUAL(successes, (co_await get_history_size()) - size);

        // Make it so that execution of a DDL statement will perform up to (N-1) * M + 1 attempts (first try + up to (N-1) * M retries).
        mm.set_concurrent_ddl_retries((N-1)*M);

        // Run N concurrent tasks, each performing M schema changes in sequence.
        // (use different range of task_ids so the new tasks' statements don't conflict with existing keyspaces from previous tasks)
        successes = co_await map_reduce(std::views::iota(N, 2*N), std::bind_front(perform_schema_changes, std::ref(e), M), 0, std::plus{});

        // Each task performs M schema changes. There are N tasks.
        // Thus, for each task, all other tasks combined perform (N-1) * M schema changes.
        // Each `group0_concurrent_modification` exception means that some statement executed successfully in another task.
        // Thus, each statement can get at most (N-1) * M `group0_concurrent_modification` exceptions.
        // Since we configured the system to perform (N-1) * M + 1 attempts, the last attempt should always succeed even if all previous
        // ones failed - because that means every other task has finished its work.
        // Thus, `group0_concurrent_modification` should never propagate outside `execute_cql`.
        // Therefore the number of successes should be the number of calls to `execute_cql`, which is N*M in total.
        BOOST_REQUIRE_EQUAL(successes, N*M);

        // Let's verify that the mutex indeed does its job.
        rclient.operation_mutex().consume(1337);
        mm.set_concurrent_ddl_retries(0);

        successes = co_await map_reduce(std::views::iota(2*N, 3*N), std::bind_front(perform_schema_changes, std::ref(e), M), 0, std::plus{});

        // Each execution should have succeeded on first attempt because the mutex serialized them all.
        BOOST_REQUIRE_EQUAL(successes, N*M);

    });
}

// A group0 operation's timeout has to cover the group0 mutexes that start_operation() takes,
// not only the read barrier between them: an operation queued behind a slow holder must fail
// on its own timeout instead of waiting until the holder lets go.
SEASTAR_TEST_CASE(test_group0_operation_timeout_covers_the_group0_mutexes) {
    return do_with_cql_env([] (cql_test_env& e) -> future<> {
        auto& rclient = e.get_raft_group0_client();
        abort_source as;
        // Well above what a single-node read barrier takes, even in debug.
        constexpr auto timeout = std::chrono::seconds(1);
        // A holder lets go after this at the latest, so an operation that ignores its timeout
        // makes the check fail instead of hanging the test.
        constexpr auto hold_time = std::chrono::seconds(15);

        auto with_timeout = [&] {
            return service::raft_timeout{.value = lowres_clock::now() + timeout};
        };

        // Runs `op` while `holder` keeps one of the group0 mutexes, and requires it to fail with
        // the group0 timeout naming that mutex.
        auto require_timeout = [&] <typename Holder> (Holder holder, std::string_view mutex_name, std::function<future<>()> op) -> future<> {
            std::optional<Holder> held(std::move(holder));
            abort_source stop_holding;
            auto release = sleep_abortable(hold_time, stop_holding).handle_exception([] (std::exception_ptr) {}).then([&held] {
                held.reset();
            });
            std::exception_ptr ex;
            try {
                co_await op();
            } catch (...) {
                ex = std::current_exception();
            }
            stop_holding.request_abort();
            co_await std::move(release);

            BOOST_REQUIRE_MESSAGE(ex, fmt::format("the operation completed instead of timing out on the {}", mutex_name));
            const auto expected = fmt::format("raft operation [{}] timed out", mutex_name);
            try {
                std::rethrow_exception(ex);
            } catch (const std::exception& err) {
                BOOST_REQUIRE_MESSAGE(std::string_view(err.what()).find(expected) != std::string_view::npos,
                        fmt::format("expected \"{}\", got: {}", expected, err.what()));
            }
        };

        testlog.info("A guard holds the operation mutex");
        co_await require_timeout(co_await rclient.start_operation(as), "group0 operation mutex", [&] {
            return rclient.start_operation(as, with_timeout()).discard_result();
        });

        testlog.info("Only the read-apply mutex is held");
        co_await require_timeout(co_await get_units(rclient.read_apply_mutex(), 1), "group0 read apply mutex", [&] {
            return rclient.start_operation(as, with_timeout()).discard_result();
        });

        // A DDL statement takes its guard with the default timeout, group0_raft_op_timeout_in_ms.
        testlog.info("A DDL statement waits for a guard held elsewhere");
        auto& op_timeout = e.db_config().group0_raft_op_timeout_in_ms;
        const auto saved_op_timeout = op_timeout();
        op_timeout.set(std::chrono::duration_cast<std::chrono::milliseconds>(timeout).count());
        auto restore_op_timeout = defer([&] () noexcept { op_timeout.set(uint32_t(saved_op_timeout)); });
        co_await require_timeout(co_await rclient.start_operation(as), "group0 operation mutex", [&] {
            return e.execute_cql("CREATE TABLE blocked (pk int PRIMARY KEY)").discard_result();
        });
    });
}

SEASTAR_TEST_CASE(test_group0_batch) {
    return do_with_cql_env([] (cql_test_env& e) -> future<> {
        auto& rclient = e.get_raft_group0_client();
        abort_source as;

        // mark the table as group0 to pass the mutation apply check
        // (group0 mutations are not allowed on non-group0 tables)
        schema_builder::register_schema_initializer([](schema_builder& builder) {
            if (builder.cf_name() == "test_group0_batch") {
                builder.set_is_group0_table();
            }
        });

        co_await e.execute_cql("CREATE TABLE test_group0_batch (key int, part int, PRIMARY KEY (key, part))");

        auto insert_mut = [&] (int key, int part) -> future<mutation> {
            auto muts = co_await e.get_modification_mutations(format("INSERT INTO test_group0_batch (key, part) VALUES ({}, {})", key, part));
            co_return muts[0];
        };

        auto do_transaction = [&] (std::function<future<>(service::group0_batch&)> f) -> future<> {
            auto guard = co_await rclient.start_operation(as);
            service::group0_batch mc(std::move(guard));
            co_await f(mc);
            co_await std::move(mc).commit(rclient, as, ::service::raft_timeout{});
        };

        // test simple add_mutation
        co_await do_transaction([&] (service::group0_batch& mc) -> future<> {
            mc.add_mutation(co_await insert_mut(1, 1));
            mc.add_mutation(co_await insert_mut(2, 1));
        });
        BOOST_TEST_PASSPOINT();
        assert_that(co_await e.execute_cql("SELECT * FROM test_group0_batch WHERE part = 1 ALLOW FILTERING"))
            .is_rows()
            .with_size(2)
            .with_rows_ignore_order({
                {int32_type->decompose(1), int32_type->decompose(1)},
                {int32_type->decompose(2), int32_type->decompose(1)}});

        // test extract
        {
            auto guard = co_await rclient.start_operation(as);
            service::group0_batch mc(std::move(guard));
            mc.add_mutation(co_await insert_mut(1, 2));
            mc.add_generator([&] (api::timestamp_type t) -> ::service::mutations_generator {
                co_yield co_await insert_mut(2, 2);
                co_yield co_await insert_mut(3, 2);
            });
            auto v = co_await std::move(mc).extract();
            BOOST_REQUIRE_EQUAL(v.first.size(), 3);
            BOOST_REQUIRE(v.second); // we got the guard too
        }
        BOOST_TEST_PASSPOINT();
        assert_that(co_await e.execute_cql("SELECT * FROM test_group0_batch WHERE part = 2 ALLOW FILTERING")).is_rows().is_empty();

        // test all add methods combined
        co_await do_transaction([&] (service::group0_batch& mc) -> future<> {
            mc.add_mutations({
                co_await insert_mut(1, 3),
                co_await insert_mut(2, 3)
            });
            mc.add_mutation(co_await insert_mut(3, 3));
            mc.add_generator([&] (api::timestamp_type t) -> ::service::mutations_generator {
                co_yield co_await insert_mut(4, 3);
                co_yield co_await insert_mut(5, 3);
                co_yield co_await insert_mut(6, 3);
            });
        });
        BOOST_TEST_PASSPOINT();
        assert_that(co_await e.execute_cql("SELECT * FROM test_group0_batch WHERE part = 3 ALLOW FILTERING"))
            .is_rows()
            .with_size(6)
            .with_rows_ignore_order({
                {int32_type->decompose(1), int32_type->decompose(3)},
                {int32_type->decompose(2), int32_type->decompose(3)},
                {int32_type->decompose(3), int32_type->decompose(3)},
                {int32_type->decompose(4), int32_type->decompose(3)},
                {int32_type->decompose(5), int32_type->decompose(3)},
                {int32_type->decompose(6), int32_type->decompose(3)}});

        // test generator only
        co_await do_transaction([&] (service::group0_batch& mc) -> future<> {
            mc.add_generator([&] (api::timestamp_type t) -> ::service::mutations_generator {
                co_yield co_await insert_mut(1, 4);
            });
            co_return;
        });
        BOOST_TEST_PASSPOINT();
        assert_that(co_await e.execute_cql("SELECT * FROM test_group0_batch WHERE part = 4 ALLOW FILTERING"))
            .is_rows()
            .with_size(1)
            .with_rows_ignore_order({
                {int32_type->decompose(1), int32_type->decompose(4)}});


        // nop without mutations nor generator
        auto mc1 = service::group0_batch::unused();
        co_await std::move(mc1).commit(rclient, as, ::service::raft_timeout{});
    });
}

SEASTAR_TEST_CASE(test_group0_tables_use_schema_commitlog) {
    return do_with_cql_env([] (cql_test_env& e) {
        schema_builder::register_schema_initializer([](schema_builder& builder) {
            if (builder.cf_name() == "test_group0_tables_use_schema_commitlog1") {
                builder.set_is_group0_table();
            }
        });

        auto test_group0_tables_use_schema_commitlog1 = schema_builder(this_smp_shard_count(), "test", "test_group0_tables_use_schema_commitlog1")
            .with_column("pk", utf8_type, column_kind::partition_key)
            .build();

        auto test_group0_tables_use_schema_commitlog2 = schema_builder(this_smp_shard_count(), "test", "test_group0_tables_use_schema_commitlog2")
            .with_column("pk", utf8_type, column_kind::partition_key)
            .build();

        BOOST_REQUIRE(test_group0_tables_use_schema_commitlog1->static_props().is_group0_table);
        BOOST_REQUIRE(test_group0_tables_use_schema_commitlog1->static_props().use_schema_commitlog);
        BOOST_REQUIRE(!test_group0_tables_use_schema_commitlog2->static_props().is_group0_table);
        BOOST_REQUIRE(!test_group0_tables_use_schema_commitlog2->static_props().use_schema_commitlog);

        return make_ready_future();
    });
}

// Row present => success, regardless of elapsed time or gc_duration.
// See: https://github.com/scylladb/scylladb/issues/28082
SEASTAR_TEST_CASE(test_group0_hard_timeout_history_present_is_always_success) {
    return do_with_cql_env([] (cql_test_env& e) -> future<> {
        auto& rclient = e.get_raft_group0_client();
        abort_source as;

        schema_builder::register_schema_initializer([](schema_builder& builder) {
            if (builder.cf_name() == "test_group0_hard_timeout") {
                builder.set_is_group0_table();
            }
        });

        co_await e.execute_cql("CREATE TABLE test_group0_hard_timeout (key int PRIMARY KEY)");

        auto insert_mut = [&] (int key) -> future<mutation> {
            auto muts = co_await e.get_modification_mutations(format("INSERT INTO test_group0_hard_timeout (key) VALUES ({})", key));
            co_return muts[0];
        };

        auto commit_mutation = [&] (int key) -> future<> {
            auto guard = co_await rclient.start_operation(as);
            service::group0_batch mc(std::move(guard));
            mc.add_mutation(co_await insert_mut(key));
            co_await std::move(mc).commit(rclient, as, ::service::raft_timeout{});
        };

        co_await commit_mutation(1);

        {
            auto guard = co_await rclient.start_operation(as);
            service::group0_batch mc(std::move(guard));
            mc.add_mutation(co_await insert_mut(2));
            // Jump past the GC window so the row for key=2 would be GC-eligible
            // by time — but it is present in the history table, so commit must
            // succeed regardless.
            auto gc_dur = rclient.get_history_gc_duration();
            forward_jump_clocks(gc_dur + std::chrono::seconds{1});
            auto restore_clocks = defer([gc_dur] noexcept { forward_jump_clocks(-(gc_dur + std::chrono::seconds{1})); });
            // Row present => success, must not throw.
            co_await std::move(mc).commit(rclient, as, ::service::raft_timeout{});
        }

        auto row = co_await e.execute_cql("SELECT key FROM test_group0_hard_timeout WHERE key = 2");
        auto rows = dynamic_pointer_cast<cql_transport::messages::result_message::rows>(row);
        BOOST_REQUIRE(rows);
        BOOST_REQUIRE_EQUAL(rows->rs().result_set().rows().size(), 1);
    });
}

// Row absent, inside GC window => never applied (prev_state_id mismatch) =>
// group0_concurrent_modification (retryable), not group0_hard_timeout.
SEASTAR_TEST_CASE(test_group0_hard_timeout_history_absent_not_gc_eligible_is_concurrent_modification) {
    return do_with_cql_env([] (cql_test_env& e) -> future<> {
        auto& rclient = e.get_raft_group0_client();
        abort_source as;

        schema_builder::register_schema_initializer([](schema_builder& builder) {
            if (builder.cf_name() == "test_group0_hard_timeout") {
                builder.set_is_group0_table();
            }
        });

        co_await e.execute_cql("CREATE TABLE test_group0_hard_timeout (key int PRIMARY KEY)");
        rclient.set_history_gc_duration(std::chrono::hours{1});

        // Extra unit so two start_operation()s can be held concurrently (mirrors
        // test_concurrent_group0_modifications).
        rclient.operation_mutex().signal(1);
        rclient.read_apply_mutex().signal(1);

        auto insert_mut = [&] (int key) -> future<mutation> {
            auto muts = co_await e.get_modification_mutations(format("INSERT INTO test_group0_hard_timeout (key) VALUES ({})", key));
            co_return muts[0];
        };

        // A observes state before B's change lands; committing B first makes A's
        // prev_state_id stale => apply() skips it => row genuinely never written.
        auto guard_a = co_await rclient.start_operation(as);
        auto guard_b = co_await rclient.start_operation(as);

        service::group0_batch mc_b(std::move(guard_b));
        mc_b.add_mutation(co_await insert_mut(1));
        co_await std::move(mc_b).commit(rclient, as, ::service::raft_timeout{});

        service::group0_batch mc_a(std::move(guard_a));
        mc_a.add_mutation(co_await insert_mut(2));
        // gc_duration=1h, no time passed => not GC-eligible => absence means
        // "never written".
        BOOST_CHECK_EXCEPTION(co_await std::move(mc_a).commit(rclient, as, ::service::raft_timeout{}),
                service::group0_concurrent_modification, [] (const service::group0_concurrent_modification&) { return true; });
    });
}

// Row absent, past GC window => ambiguous (applied-then-GC'd vs never-applied)
// => group0_hard_timeout, never a silent success or an unsafe retry.
SEASTAR_TEST_CASE(test_group0_hard_timeout_history_absent_gc_eligible_is_hard_timeout) {
    return do_with_cql_env([] (cql_test_env& e) -> future<> {
        auto& rclient = e.get_raft_group0_client();
        abort_source as;

        schema_builder::register_schema_initializer([](schema_builder& builder) {
            if (builder.cf_name() == "test_group0_hard_timeout") {
                builder.set_is_group0_table();
            }
        });

        co_await e.execute_cql("CREATE TABLE test_group0_hard_timeout (key int PRIMARY KEY)");

        // Extra unit so two start_operation()s can be held concurrently (mirrors
        // test_concurrent_group0_modifications). Both mutexes are acquired by
        // start_operation(), so both need the extra unit.
        rclient.operation_mutex().signal(1);
        rclient.read_apply_mutex().signal(1);

        auto insert_mut = [&] (int key) -> future<mutation> {
            auto muts = co_await e.get_modification_mutations(format("INSERT INTO test_group0_hard_timeout (key) VALUES ({})", key));
            co_return muts[0];
        };

        auto guard_a = co_await rclient.start_operation(as);
        auto guard_b = co_await rclient.start_operation(as);

        service::group0_batch mc_b(std::move(guard_b));
        mc_b.add_mutation(co_await insert_mut(1));
        co_await std::move(mc_b).commit(rclient, as, ::service::raft_timeout{});

        service::group0_batch mc_a(std::move(guard_a));
        mc_a.add_mutation(co_await insert_mut(2));
        // Jump past the GC window: A's prev_state_id entry is absent (never
        // applied due to prev_state_id mismatch) and now GC-eligible by time =>
        // ambiguous => must throw group0_hard_timeout.
        auto gc_dur = rclient.get_history_gc_duration();
        forward_jump_clocks(gc_dur + std::chrono::seconds{1});
        auto restore_clocks = defer([gc_dur] noexcept { forward_jump_clocks(-(gc_dur + std::chrono::seconds{1})); });
        BOOST_CHECK_EXCEPTION(co_await std::move(mc_a).commit(rclient, as, ::service::raft_timeout{}),
                service::group0_hard_timeout, [] (const service::group0_hard_timeout&) { return true; });
    });
}

// Row absent after real physical GC (flush + compaction purges tombstones) =>
// still group0_hard_timeout, not silent success.
SEASTAR_TEST_CASE(test_group0_hard_timeout_history_absent_after_real_gc_is_hard_timeout) {
    return do_with_cql_env([] (cql_test_env& e) -> future<> {
        auto& rclient = e.get_raft_group0_client();
        abort_source as;

        schema_builder::register_schema_initializer([](schema_builder& builder) {
            if (builder.cf_name() == "test_group0_hard_timeout") {
                builder.set_is_group0_table();
            }
        });

        co_await e.execute_cql("CREATE TABLE test_group0_hard_timeout (key int PRIMARY KEY)");

        // Extra unit so two start_operation()s can be held concurrently.
        rclient.operation_mutex().signal(1);
        rclient.read_apply_mutex().signal(1);

        auto insert_mut = [&] (int key) -> future<mutation> {
            auto muts = co_await e.get_modification_mutations(format("INSERT INTO test_group0_hard_timeout (key) VALUES ({})", key));
            co_return muts[0];
        };

        // gc_duration=0: each commit emits a range tombstone covering all prior
        // state IDs, so B's commit immediately makes A's state_id GC-eligible.
        rclient.set_history_gc_duration(gc_clock::duration{0});

        auto guard_a = co_await rclient.start_operation(as);
        auto guard_b = co_await rclient.start_operation(as);

        service::group0_batch mc_b(std::move(guard_b));
        mc_b.add_mutation(co_await insert_mut(1));
        co_await std::move(mc_b).commit(rclient, as, ::service::raft_timeout{});

        // Flush and compact group0_history so tombstones are physically purged.
        // gc_clock::now() includes clocks_offset, so gc_grace_seconds=0 makes
        // tombstones immediately eligible once gc_clock advances.
        forward_jump_clocks(std::chrono::seconds{1});
        auto restore_clocks = defer([] noexcept { forward_jump_clocks(-std::chrono::seconds{1}); });
        auto& history_cf = e.local_db().find_column_family("system", db::system_keyspace::GROUP0_HISTORY);
        co_await history_cf.flush();
        co_await history_cf.compact_all_sstables(tasks::make_empty_task_info());

        // After real GC, A's prev_state_id row is physically absent (not just
        // covered by a tombstone). Still ambiguous => must throw group0_hard_timeout.
        service::group0_batch mc_a(std::move(guard_a));
        mc_a.add_mutation(co_await insert_mut(2));
        BOOST_CHECK_EXCEPTION(co_await std::move(mc_a).commit(rclient, as, ::service::raft_timeout{}),
                service::group0_hard_timeout, [] (const service::group0_hard_timeout&) { return true; });
    });
}

#ifdef SCYLLA_ENABLE_ERROR_INJECTION

// A topology request must not report completion while the group0 command
// carrying its result is still being applied on the local node.
//
// Applying a command writes its mutations to the tables before it rebuilds the
// in-memory state from them, so the request's done flag becomes true while
// the node still holds the old state. The waiter reads that flag before it ever
// sleeps on a topology event, so its very first read can land in that window.
//
// This test reproduces the bug via a no-op topology request and injections that
// synchronize the caller's wait and the group0 command's apply. The request is
// emitted by disabling tablet balancing.
//
// Reproduces https://scylladb.atlassian.net/browse/SCYLLADB-4011.
SEASTAR_TEST_CASE(test_request_completes_after_local_apply) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        static constexpr std::string_view apply_pause = "group0_pause_before_topology_transition";
        static constexpr std::string_view request_pause = "topology_request_pause_before_wait";
        auto& injector = utils::get_local_injector();

        // Hold every group0 command in the window between writing its
        // mutations and reloading the in-memory state. The test identifies the
        // commands only by the order in which they arrive, so it assumes no
        // unrelated group0 command is applied while the topology request is in
        // flight, which is true for an idle node today.
        injector.enable(apply_pause, false);
        // Hold the caller between submitting the topology request and waiting
        // for its completion.
        injector.enable(request_pause, true);
        auto release = defer([&] () noexcept {
            injector.disable(apply_pause);
            injector.disable(request_pause);
        });

        testlog.info("Submitting a no-op topology request");
        shared_future<> request(env.get_storage_service().local().set_tablet_balancing_enabled(false));

        // The request's own group0 command lands first and carries done=false.
        // Let it through, so the caller reaches the wait and parks before reading.
        wait_for_injection_enter(apply_pause, 1).get();
        injector.receive_message(apply_pause);
        wait_for_injection_enter(request_pause).get();

        // The topology coordinator handles the topology request and emits a
        // second group0 command, which sets done=true. Its apply parks in the
        // same window, turning the flag true while the in-memory topology
        // state is still the old one.
        wait_for_injection_enter(apply_pause, 2).get();

        testlog.info("Releasing the caller so that its first read lands in the window");
        injector.receive_message(request_pause);

        // The wait should never complete as long as apply is blocked, despite
        // done being true.
        BOOST_CHECK_THROW(request.get_future(lowres_clock::now() + std::chrono::seconds(1)).get(), timed_out_error);

        testlog.info("Releasing the apply; the request must complete now");
        injector.receive_message(apply_pause);
        request.get_future().get();
    });
}

// Starts a group0 batch commit on a fresh group0 table while the io_fiber is paused.
static future<future<>> start_stalled_commit(cql_test_env& e, std::string table, lowres_clock::duration timeout, abort_source& as,
        utils::UUID* state_id = nullptr, lowres_clock::time_point* deadline_out = nullptr, std::string_view park_after_append = {}) {
    auto& rclient = e.get_raft_group0_client();

    schema_builder::register_schema_initializer([table] (schema_builder& builder) {
        if (builder.cf_name() == table) {
            builder.set_is_group0_table();
        }
    });
    co_await e.execute_cql(fmt::format("CREATE TABLE {} (key int PRIMARY KEY)", table));

    auto guard = co_await rclient.start_operation(as);
    if (state_id) {
        *state_id = guard.new_group0_state_id();
    }
    auto muts = co_await e.get_modification_mutations(fmt::format("INSERT INTO {} (key) VALUES (1)", table));
    service::group0_batch mc(std::move(guard));
    mc.add_mutation(muts[0]);

    utils::get_local_injector().enable("poll_fsm_output/pause");
    if (!park_after_append.empty()) {
        // Parks the commit once its entry is in the log; enabled after the CREATE TABLE, which also passes it.
        utils::get_local_injector().enable(park_after_append, true);
    }
    // The deadline starts here, after the slow setup above.
    ::service::raft_timeout deadline{.value = lowres_clock::now() + timeout};
    if (deadline_out) {
        *deadline_out = *deadline.value;
    }
    co_return do_with(std::move(mc), [&rclient, &as, deadline] (service::group0_batch& mc) {
        return std::move(mc).commit(rclient, as, deadline);
    });
}

// An entry applied after its deadline expired is a success, not an error.
SEASTAR_TEST_CASE(test_group0_add_entry_timeout_then_applied_succeeds) {
    return do_with_cql_env([] (cql_test_env& e) -> future<> {
        abort_source as;
        auto resume_polling = defer([] noexcept { utils::get_local_injector().disable("poll_fsm_output/pause"); });
        const auto inj = "group0_add_entry_before_history_check";
        auto disable_inj = defer([inj] noexcept { utils::get_local_injector().disable(inj); });

        const auto park = "block_raft_add_entry_before_wait_for_entry";
        auto disable_park = defer([park] noexcept { utils::get_local_injector().disable(park); });
        utils::UUID state_id;
        lowres_clock::time_point deadline;
        auto commit = co_await start_stalled_commit(e, "test_group0_timeout_applied",
                std::chrono::seconds{1}, as, &state_id, &deadline, park);
        std::exception_ptr ex;
        try {
            // The entry is in the log; let the deadline pass before the wait starts, so it times out.
            co_await wait_for_injection_enter(park);
            while (lowres_clock::now() <= deadline) {
                co_await seastar::sleep<lowres_clock>(std::chrono::milliseconds{50});
            }
            // Only now: the CREATE TABLE above also passes the injection point. Before the release,
            // so the timed-out commit parks here.
            utils::get_local_injector().enable(inj);
            utils::get_local_injector().receive_message(park);
            co_await wait_for_injection_enter(inj);
            // Another add_entry may have entered the injection; the commit must have timed out by now.
            BOOST_REQUIRE(lowres_clock::now() >= deadline);

            utils::get_local_injector().disable("poll_fsm_output/pause");
            // The history row is written after the data, so it is what the history check needs.
            // Gives up well before the injection's own one-minute timeout.
            for (int i = 0; !co_await e.get_system_keyspace().local().group0_history_contains(state_id); ++i) {
                BOOST_REQUIRE_MESSAGE(i < 300, "stalled entry never applied after polling resumed");
                co_await seastar::sleep(std::chrono::milliseconds{100});
            }
        } catch (...) {
            ex = std::current_exception();
        }
        if (ex) {
            // The commit refers to this frame, so let it finish before unwinding.
            utils::get_local_injector().disable("poll_fsm_output/pause");
            utils::get_local_injector().receive_message(park);
            utils::get_local_injector().disable(inj);
            (co_await coroutine::as_future(std::move(commit))).ignore_ready_future();
            std::rethrow_exception(std::move(ex));
        }
        utils::get_local_injector().receive_message(inj);
        co_await std::move(commit);
        BOOST_REQUIRE(!(co_await fetch_rows(e, "SELECT key FROM test_group0_timeout_applied")).empty());
    });
}

// An unapplied entry keeps the original timeout: it may still land, so it isn't safe to retry.
SEASTAR_TEST_CASE(test_group0_add_entry_timeout_unapplied_rethrows_timeout) {
    return do_with_cql_env([] (cql_test_env& e) -> future<> {
        abort_source as;
        auto resume_polling = defer([] noexcept { utils::get_local_injector().disable("poll_fsm_output/pause"); });
        auto commit = co_await start_stalled_commit(e, "test_group0_timeout_unapplied",
                std::chrono::seconds{1}, as);
        BOOST_CHECK_THROW(co_await std::move(commit), service::raft_operation_timeout_error);
    });
}

#endif // SCYLLA_ENABLE_ERROR_INJECTION

BOOST_AUTO_TEST_SUITE_END()
