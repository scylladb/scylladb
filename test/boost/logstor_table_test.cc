/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

// combined_tests has the main function.
#undef SEASTAR_TESTING_MAIN

#include <boost/test/unit_test.hpp>
#include <seastar/core/coroutine.hh>
#include <seastar/core/thread.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/util/defer.hh>

#include "db/config.hh"
#include "db/system_keyspace.hh"
#include "dht/i_partitioner.hh"
#include "keys/keys.hh"
#include "locator/tablets.hh"
#include "replica/compaction_group.hh"
#include "replica/database.hh"
#include "replica/logstor/compaction.hh"
#include "replica/logstor/record_stream.hh"
#include "replica/logstor/segment_manager.hh"
#include "test/lib/cql_assertions.hh"
#include "test/lib/cql_test_env.hh"
#include "test/lib/eventually.hh"
#include "test/lib/logstor_test_utils.hh"
#include "utils/error_injection.hh"

#include <algorithm>
#include <functional>
#include <new>
#include <ranges>
#include <string_view>
#include <utility>
#include <vector>

// The tests of a logstor table through replica::table and its storage groups and compaction groups.
BOOST_AUTO_TEST_SUITE(logstor_table_test)

#ifdef SCYLLA_ENABLE_ERROR_INJECTION

namespace {

cql_test_config logstor_test_config() {
    auto cfg = make_shared<db::config>();
    cfg->experimental_features({db::experimental_features_t::feature::LOGSTOR});
    cfg->logstor_disk_size_in_mb(20);
    cfg->logstor_file_size_in_mb(1);
    auto test_cfg = cql_test_config(std::move(cfg));
    // The drop of a table makes queries that need the remote part of storage_proxy.
    test_cfg.need_remote_proxy = true;
    return test_cfg;
}

// Creates the logstor table test_ks.tbl with one tablet, and returns the shard of the tablet.
future<unsigned> create_one_tablet_table(cql_test_env& env) {
    co_await env.execute_cql(
            "CREATE KEYSPACE test_ks "
            "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
            "AND tablets = {'initial': 1}");
    co_await env.execute_cql("CREATE TABLE test_ks.tbl (pk int PRIMARY KEY, v int) WITH storage_engine = 'logstor'");

    const auto table = env.local_db().find_schema("test_ks", "tbl")->id();
    const auto& replicas = env.local_token_metadata_ptr()->tablets().get_tablet_map(table)
            .get_tablet_info(locator::tablet_id(0)).replicas;
    BOOST_REQUIRE_EQUAL(replicas.size(), 1u);
    co_return replicas.front().shard;
}

// Checks that `flush` takes a write whose record is not in a separator buffer yet. A write
// completes when its record is in a mixed segment, and the separator fiber moves the record to the
// separator buffer of its group after that. The injection holds the fiber before that move.
future<> check_flush_takes_a_record_that_is_not_in_a_separator_buffer(std::function<future<>(replica::table&)> flush) {
    return do_with_cql_env([flush = std::move(flush)] (cql_test_env& env) -> future<> {
        constexpr std::string_view allocated = "logstor_separator_buffer_allocated";
        const auto shard = co_await create_one_tablet_table(env);

        co_await env.db().invoke_on(shard, [allocated] (replica::database&) {
            utils::get_local_injector().enable(allocated);
        });
        co_await env.execute_cql("INSERT INTO test_ks.tbl (pk, v) VALUES (1, 1)");

        co_await env.db().invoke_on(shard, [allocated, &flush] (replica::database& db) -> future<> {
            auto& injector = utils::get_local_injector();
            auto disable = seastar::defer([&injector, allocated] noexcept { injector.disable(allocated); });
            auto& table = db.find_column_family("test_ks", "tbl");
            auto& segments = table.get_any_compaction_group()->logstor_segments();
            BOOST_REQUIRE_EQUAL(segments.segment_count(), 0u);

            auto flushed = flush(table);
            BOOST_REQUIRE(!flushed.available());
            injector.receive_message(allocated);
            co_await std::move(flushed);

            BOOST_REQUIRE_EQUAL(segments.segment_count(), 1u);
        });
    }, logstor_test_config());
}

}

SEASTAR_TEST_CASE(test_compaction_group_flush_takes_a_record_that_is_not_in_a_separator_buffer) {
    return check_flush_takes_a_record_that_is_not_in_a_separator_buffer([] (replica::table& table) {
        return table.get_any_compaction_group()->flush();
    });
}

// make_logstor_record_sources() flushes each storage group of the range.
SEASTAR_TEST_CASE(test_make_record_sources_takes_a_record_that_is_not_in_a_separator_buffer) {
    return check_flush_takes_a_record_that_is_not_in_a_separator_buffer([] (replica::table& table) {
        return table.make_logstor_record_sources(dht::token_range::make_open_ended_both_sides()).discard_result();
    });
}

SEASTAR_TEST_CASE(test_table_flush_takes_a_record_that_is_not_in_a_separator_buffer) {
    return check_flush_takes_a_record_that_is_not_in_a_separator_buffer([] (replica::table& table) {
        return table.flush();
    });
}

namespace {

// Returns a partition key of the table `s` whose tablet has its replica on `shard`.
int32_t key_on_shard(cql_test_env& env, const schema& s, unsigned shard) {
    const auto& tablets = env.local_token_metadata_ptr()->tablets().get_tablet_map(s.id());
    const auto keys = std::views::iota(int32_t(0), int32_t(10000));
    const auto key = std::ranges::find_if(keys, [&] (int32_t pk) {
        const auto dk = dht::decorate_key(s, partition_key::from_singular(s, pk));
        return tablets.get_tablet_info(tablets.get_tablet_id(dk.token())).replicas.front().shard == shard;
    });
    BOOST_REQUIRE(key != keys.end());
    return *key;
}

}

// Checks that the stop of a compaction group does not wait for a write of another table whose
// record is not in a separator buffer yet. The injection holds the separator fiber before it moves
// the record of the other table, and a tablet cleanup stops the compaction groups of the tablet.
SEASTAR_TEST_CASE(test_compaction_group_stop_does_not_wait_for_the_writes_of_another_table) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        constexpr std::string_view allocated = "logstor_separator_buffer_allocated";
        const auto shard = create_one_tablet_table(env).get();
        env.execute_cql(
                "CREATE KEYSPACE other_ks "
                "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                "AND tablets = {'initial': 16}").get();
        env.execute_cql("CREATE TABLE other_ks.tbl (pk int PRIMARY KEY, v int) WITH storage_engine = 'logstor'").get();
        const auto key = key_on_shard(env, *env.local_db().find_schema("other_ks", "tbl"), shard);

        env.db().invoke_on(shard, [allocated] (replica::database&) {
            utils::get_local_injector().enable(allocated);
        }).get();
        env.execute_cql(fmt::format("INSERT INTO other_ks.tbl (pk, v) VALUES ({}, 1)", key)).get();

        env.db().invoke_on(shard, [&env, allocated] (replica::database& db) {
            return seastar::async([&env, &db, allocated] {
                auto& injector = utils::get_local_injector();
                auto disable = seastar::defer([&injector, allocated] noexcept {
                    injector.receive_message(allocated);
                    injector.disable(allocated);
                });
                BOOST_REQUIRE(eventually_true([&injector, allocated] {
                    return injector.waiters(allocated) == 1;
                }));

                auto& table = db.find_column_family("test_ks", "tbl");
                table.cleanup_tablet(db, env.get_system_keyspace().local(), locator::tablet_id(0)).get();
                BOOST_REQUIRE_EQUAL(injector.waiters(allocated), 1u);
            });
        }).get();
    }, logstor_test_config());
}

namespace {

// The injection that fails each attempt of a separator flush while it is enabled.
constexpr std::string_view flush_failure = "fail_flush_separator_buffer";

// Runs `fn` in a thread on `shard`, with the database of the shard.
void run_on_shard(cql_test_env& env, unsigned shard, std::function<void(replica::database&)> fn) {
    env.db().invoke_on(shard, [&fn] (replica::database& db) {
        return seastar::async([&fn, &db] { fn(db); });
    }).get();
}

// Runs `test` with the logstor table test_ks.tbl, which has one tablet and one row whose record is
// in the separator buffer of its group. Each attempt of a separator flush on the shard of the
// tablet fails until the test disables `flush_failure`.
future<> with_failing_separator_flush(std::function<void(cql_test_env&, unsigned shard)> test) {
    return do_with_cql_env_thread([test = std::move(test)] (cql_test_env& env) {
        const auto shard = create_one_tablet_table(env).get();
        env.execute_cql("INSERT INTO test_ks.tbl (pk, v) VALUES (1, 1)").get();
        run_on_shard(env, shard, [] (replica::database& db) {
            // The flush of the record fails later, so that the write and this wait do not fail.
            db.find_column_family("test_ks", "tbl").get_logstor_segment_manager().await_pending_writes().get();
            utils::get_local_injector().enable(flush_failure);
        });
        auto disable = seastar::defer([&env, shard] noexcept {
            run_on_shard(env, shard, [] (replica::database&) {
                utils::get_local_injector().disable(flush_failure);
            });
        });
        test(env, shard);
    }, logstor_test_config());
}

// Waits until two attempts of a separator flush failed on this shard.
void wait_for_failed_flush_attempts() {
    BOOST_REQUIRE(eventually_true([] {
        return utils::get_local_injector().enter_count(flush_failure) >= 2;
    }));
}

}

// Checks that make_logstor_record_sources(), which a tablet migration calls, waits for a separator
// flush that keeps failing, and that the group of the record then has a source.
SEASTAR_TEST_CASE(test_make_record_sources_waits_for_a_separator_flush_that_fails) {
    return with_failing_separator_flush([] (cql_test_env& env, unsigned shard) {
        run_on_shard(env, shard, [] (replica::database& db) {
            auto& table = db.find_column_family("test_ks", "tbl");
            auto sources = table.make_logstor_record_sources(dht::token_range::make_open_ended_both_sides());
            wait_for_failed_flush_attempts();
            BOOST_REQUIRE(!sources.available());

            utils::get_local_injector().disable(flush_failure);
            BOOST_REQUIRE_EQUAL(sources.get().size(), 1u);
            BOOST_REQUIRE_EQUAL(tests::logstor::read_segment_manager_metric("kept_segments"), 0);
        });
    });
}

// Checks that a tablet cleanup waits for a separator flush that keeps failing. The cleanup stops the
// compaction groups of the tablet, and the stop of a group does not end the retry of its flush.
SEASTAR_TEST_CASE(test_tablet_cleanup_waits_for_a_separator_flush_that_fails) {
    return with_failing_separator_flush([] (cql_test_env& env, unsigned shard) {
        run_on_shard(env, shard, [&env] (replica::database& db) {
            auto& table = db.find_column_family("test_ks", "tbl");
            auto cleanup = table.cleanup_tablet(db, env.get_system_keyspace().local(), locator::tablet_id(0));
            wait_for_failed_flush_attempts();
            BOOST_REQUIRE(!cleanup.available());

            utils::get_local_injector().disable(flush_failure);
            cleanup.get();
            BOOST_REQUIRE_EQUAL(tests::logstor::read_segment_manager_metric("kept_segments"), 0);
        });
    });
}

namespace {

// Fails the start of the flush of a separator buffer.
constexpr std::string_view flush_start_failure = "logstor_fail_separator_flush_start";
// Fails the wait for the writes that are not in a separator buffer yet.
constexpr std::string_view writes_wait_failure = "logstor_fail_flush_to_separator";

// Checks that `flush` tries a step again that fails before the flush of a separator buffer starts,
// so that the record of the table reaches a segment and no segment is kept. The injection `failure`
// fails the step one time on the shard of the tablet, so the second attempt succeeds.
future<> check_flush_tries_a_failed_step_again(std::string_view failure,
        std::function<void(cql_test_env&, replica::database&, replica::table&)> flush) {
    return do_with_cql_env_thread([failure, flush = std::move(flush)] (cql_test_env& env) {
        const auto shard = create_one_tablet_table(env).get();
        env.execute_cql("INSERT INTO test_ks.tbl (pk, v) VALUES (1, 1)").get();
        run_on_shard(env, shard, [failure, &env, &flush] (replica::database& db) {
            auto& injector = utils::get_local_injector();
            auto& table = db.find_column_family("test_ks", "tbl");
            // The record is in the separator buffer of its group after this wait.
            table.get_logstor_segment_manager().await_pending_writes().get();
            injector.enable(failure, true);
            auto disable = seastar::defer([&injector, failure] noexcept { injector.disable(failure); });

            flush(env, db, table);

            BOOST_REQUIRE(!injector.is_enabled(failure));
            BOOST_REQUIRE_EQUAL(tests::logstor::read_segment_manager_metric("separator_buffer_flushed"), 1);
            BOOST_REQUIRE_EQUAL(tests::logstor::read_segment_manager_metric("kept_segments"), 0);
        });
    }, logstor_test_config());
}

}

// The stop of a compaction group discards the separator buffers of the group after the flush, so a
// stop that goes on after a flush that did not start leaves the record in a kept segment that no
// group owns. A tablet cleanup stops the compaction groups of the tablet.
SEASTAR_TEST_CASE(test_tablet_cleanup_tries_a_separator_flush_again_that_does_not_start) {
    return check_flush_tries_a_failed_step_again(flush_start_failure, [] (cql_test_env& env, replica::database& db, replica::table& table) {
        table.cleanup_tablet(db, env.get_system_keyspace().local(), locator::tablet_id(0)).get();
    });
}

namespace {

// make_logstor_record_sources(), which a tablet migration calls, flushes each storage group of the
// range.
future<> check_make_record_sources_tries_a_failed_step_again(std::string_view failure) {
    return check_flush_tries_a_failed_step_again(failure, [] (cql_test_env&, replica::database&, replica::table& table) {
        BOOST_REQUIRE_EQUAL(table.make_logstor_record_sources(dht::token_range::make_open_ended_both_sides()).get().size(), 1u);
    });
}

// The flush of a table serves the API flush.
future<> check_table_flush_tries_a_failed_step_again(std::string_view failure) {
    return check_flush_tries_a_failed_step_again(failure, [] (cql_test_env&, replica::database&, replica::table& table) {
        table.flush().get();
    });
}

}

SEASTAR_TEST_CASE(test_make_record_sources_tries_a_separator_flush_again_that_does_not_start) {
    return check_make_record_sources_tries_a_failed_step_again(flush_start_failure);
}

SEASTAR_TEST_CASE(test_table_flush_tries_a_separator_flush_again_that_does_not_start) {
    return check_table_flush_tries_a_failed_step_again(flush_start_failure);
}

SEASTAR_TEST_CASE(test_make_record_sources_tries_a_failed_wait_for_the_writes_again) {
    return check_make_record_sources_tries_a_failed_step_again(writes_wait_failure);
}

SEASTAR_TEST_CASE(test_table_flush_tries_a_failed_wait_for_the_writes_again) {
    return check_table_flush_tries_a_failed_step_again(writes_wait_failure);
}

// Checks that a truncate whose wait for the writes fails erases nothing, and that a second truncate
// then erases the table.
SEASTAR_TEST_CASE(test_table_truncate_with_a_failed_wait_for_the_writes_erases_nothing) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        const auto shard = create_one_tablet_table(env).get();
        env.execute_cql("INSERT INTO test_ks.tbl (pk, v) VALUES (1, 1)").get();
        run_on_shard(env, shard, [] (replica::database& db) {
            auto& injector = utils::get_local_injector();
            auto disable = seastar::defer([&injector] noexcept { injector.disable(writes_wait_failure); });
            injector.enable(writes_wait_failure, true);

            BOOST_REQUIRE_THROW(db.find_column_family("test_ks", "tbl").truncate_logstor().get(), std::bad_alloc);
        });
        assert_that(env.execute_cql("SELECT * FROM test_ks.tbl").get()).is_rows().with_size(1);

        run_on_shard(env, shard, [] (replica::database& db) {
            db.find_column_family("test_ks", "tbl").truncate_logstor().get();
            BOOST_REQUIRE_EQUAL(tests::logstor::read_segment_manager_metric("kept_segments"), 0);
        });
        assert_that(env.execute_cql("SELECT * FROM test_ks.tbl").get()).is_rows().is_empty();
    }, logstor_test_config());
}

// Checks that a tablet migration after a failed truncate sends the records of the table. The index
// still points at the records, so the migration must not leave them out, also when they were only in
// a separator buffer at the time of the truncate.
SEASTAR_TEST_CASE(test_make_record_sources_after_a_failed_truncate_finds_the_records) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        const auto shard = create_one_tablet_table(env).get();
        env.execute_cql("INSERT INTO test_ks.tbl (pk, v) VALUES (1, 1)").get();
        run_on_shard(env, shard, [] (replica::database& db) {
            auto& table = db.find_column_family("test_ks", "tbl");
            // The record is in the separator buffer of its group after this wait.
            table.get_logstor_segment_manager().await_pending_writes().get();

            auto& injector = utils::get_local_injector();
            constexpr std::string_view save_failure = "logstor_erased_ranges_save_fail";
            auto disable = seastar::defer([&injector, save_failure] noexcept { injector.disable(save_failure); });
            injector.enable(save_failure, true);
            BOOST_REQUIRE_THROW(table.truncate_logstor().get(), std::runtime_error);

            BOOST_REQUIRE_EQUAL(table.make_logstor_record_sources(dht::token_range::make_open_ended_both_sides()).get().size(), 1u);
            BOOST_REQUIRE_EQUAL(tests::logstor::read_segment_manager_metric("kept_segments"), 0);
        });
        assert_that(env.execute_cql("SELECT * FROM test_ks.tbl").get()).is_rows().with_size(1);
    }, logstor_test_config());
}

// Checks that the drop of a table completes while each separator flush fails, and that no segment is
// kept. The drop truncates the table before it stops the table, and the erase of the truncate discards
// the separator buffers. One record is in the buffer of a flush that keeps failing, which the discard
// ends, and the other record is in the active buffer.
SEASTAR_TEST_CASE(test_table_drop_completes_while_a_separator_flush_fails) {
    return with_failing_separator_flush([] (cql_test_env& env, unsigned shard) {
        // The test flushes the group and not the table, because the drop waits for the flushes of the
        // table before it truncates the table.
        // The future belongs to the shard of the table, so it must also be destroyed there.
        foreign_ptr<lw_shared_ptr<future<>>> flush;
        run_on_shard(env, shard, [&flush] (replica::database& db) {
            flush = make_foreign(make_lw_shared<future<>>(
                    db.find_column_family("test_ks", "tbl").get_any_compaction_group()->as_logstor_group().flush_separator()));
            wait_for_failed_flush_attempts();
            BOOST_REQUIRE(!flush->available());
        });
        env.execute_cql("INSERT INTO test_ks.tbl (pk, v) VALUES (2, 2)").get();
        run_on_shard(env, shard, [] (replica::database& db) {
            db.find_column_family("test_ks", "tbl").get_logstor_segment_manager().await_pending_writes().get();
        });

        env.execute_cql("DROP TABLE test_ks.tbl").get();

        run_on_shard(env, shard, [&flush] (replica::database&) {
            BOOST_REQUIRE(utils::get_local_injector().is_enabled(flush_failure));
            flush->get();
            BOOST_REQUIRE_EQUAL(tests::logstor::read_segment_manager_metric("kept_segments"), 0);
        });
    });
}

// Checks that the stop of a table ends the retry of a separator flush. The stop of the table
// completes while the flush still fails, and the segment of the record is kept.
SEASTAR_TEST_CASE(test_table_stop_ends_the_retry_of_a_separator_flush) {
    return with_failing_separator_flush([] (cql_test_env& env, unsigned shard) {
        run_on_shard(env, shard, [] (replica::database& db) {
            auto& table = db.find_column_family("test_ks", "tbl");
            table.stop().get();
            BOOST_REQUIRE_GE(utils::get_local_injector().enter_count(flush_failure), 1u);
            BOOST_REQUIRE_EQUAL(tests::logstor::read_segment_manager_metric("kept_segments"), 1);
        });
    });
}

#endif // SCYLLA_ENABLE_ERROR_INJECTION

BOOST_AUTO_TEST_SUITE_END()
