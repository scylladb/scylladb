/*
 * Copyright (C) 2016-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */


#include <boost/test/tools/old/interface.hpp>
#include <boost/algorithm/string/erase.hpp>
#include <seastar/core/seastar.hh>
#include <seastar/core/shard_id.hh>
#include <seastar/core/smp.hh>
#include <seastar/core/thread.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/core/bitops.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/util/file.hh>

#undef SEASTAR_TESTING_MAIN
#include <seastar/testing/test_case.hh>
#include <seastar/testing/thread_test_case.hh>
#include <utility>
#include <fmt/ranges.h>
#include <fmt/std.h>

#include "test/lib/cql_test_env.hh"
#include "test/lib/result_set_assertions.hh"
#include "test/lib/log.hh"
#include "test/lib/random_utils.hh"
#include "test/lib/simple_schema.hh"
#include "test/lib/test_utils.hh"
#include "test/lib/key_utils.hh"
#include "test/lib/eventually.hh"
#include "test/lib/error_injection.hh"
#include "test/lib/cql_assertions.hh"

#include "replica/database.hh"
#include "replica/logstor/segment_manager.hh"
#include "utils/assert.hh"
#include "utils/signed_size.hh"
#include "utils/lister.hh"
#include "utils/rjson.hh"
#include "partition_slice_builder.hh"
#include "mutation/frozen_mutation.hh"
#include "test/lib/mutation_source_test.hh"
#include "schema/schema_builder.hh"
#include "service/migration_manager.hh"
#include "sstables/sstables.hh"
#include "sstables/consumer.hh"
#include "sstables/sstables_manager.hh"
#include "sstables/generation_type.hh"
#include "sstables/sstable_version.hh"
#include "db/config.hh"
#include "db/commitlog/commitlog_replayer.hh"
#include "db/commitlog/commitlog.hh"
#include "db/commitlog/commitlog_entry.hh"
#include "test/lib/tmpdir.hh"
#include "db/data_listeners.hh"
#include "replica/multishard_query.hh"
#include "mutation_query.hh"
#include "transport/messages/result_message.hh"
#include "compaction/compaction_manager.hh"
#include "db/snapshot-ctl.hh"
#include "db/system_keyspace.hh"
#include "db/view/view_builder.hh"
#include "replica/mutation_dump.hh"
#include "test/boost/database_test.hh"
#include "test/lib/random_schema.hh"
#include "test/lib/sstable_utils.hh"
#include "dht/i_partitioner.hh"
#include <seastar/core/reactor.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/core/with_timeout.hh>
#include "service/qos/service_level_controller.hh"
#include "service/storage_service.hh"
#include "locator/tablets.hh"

using namespace std::chrono_literals;
using namespace sstables;
using namespace tests;

class database_test_wrapper {
    replica::database& _db;
public:
    explicit database_test_wrapper(replica::database& db) : _db(db) { }

    reader_concurrency_semaphore& get_user_read_concurrency_semaphore() {
        return _db.read_concurrency_sem();
    }
    reader_concurrency_semaphore& get_streaming_read_concurrency_semaphore() {
        return _db._streaming_concurrency_sem;
    }
    reader_concurrency_semaphore& get_system_read_concurrency_semaphore() {
        return _db._system_read_concurrency_sem;
    }

    size_t get_total_user_reader_concurrency_semaphore_memory() {
        return _db._reader_concurrency_semaphores_group._total_memory;
    }

    size_t get_total_user_reader_concurrency_semaphore_weight() {
        return _db._reader_concurrency_semaphores_group._total_weight;
    }

    replica::dirty_memory_manager& get_dirty_memory_manager() {
        return _db._dirty_memory_manager;
    }

    replica::dirty_memory_manager& get_system_dirty_memory_manager() {
        return _db._system_dirty_memory_manager;
    }

    flush_controller& get_memtable_controller() {
        return _db._memtable_controller;
    }

    size_t available_memory() const {
        return _db._dbcfg.available_memory;
    }
};

static future<> apply_mutation(sharded<replica::database>& sharded_db, table_id uuid, const mutation& m, bool do_flush = false,
        db::commitlog::force_sync fs = db::commitlog::force_sync::no, db::timeout_clock::time_point timeout = db::no_timeout) {
    auto& t = sharded_db.local().find_column_family(uuid);
    auto shard = t.shard_for_reads(m.token());
    return sharded_db.invoke_on(shard, [uuid, fm = freeze(m), do_flush, fs, timeout] (replica::database& db) {
        auto& t = db.find_column_family(uuid);
        return db.apply(t.schema(), fm, tracing::trace_state_ptr(), fs, timeout).discard_result().then([do_flush, &t] {
            return do_flush ? t.flush() : make_ready_future<>();
        });
    });
}

BOOST_AUTO_TEST_SUITE(database_test)

SEASTAR_TEST_CASE(test_safety_after_truncate) {
    auto cfg = make_shared<db::config>();
    cfg->auto_snapshot.set(false);
    return do_with_cql_env_thread([](cql_test_env& e) {
        e.execute_cql("create table ks.cf (k text, v int, primary key (k));").get();
        auto& db = e.local_db();
        sstring ks_name = "ks";
        sstring cf_name = "cf";
        auto s = db.find_schema(ks_name, cf_name);
        auto&& table = db.find_column_family(s);
        auto uuid = s->id();

        std::vector<size_t> keys_per_shard;
        std::vector<dht::partition_range_vector> pranges_per_shard;
        keys_per_shard.resize(this_smp_shard_count());
        pranges_per_shard.resize(this_smp_shard_count());
        for (uint32_t i = 1; i <= 1000; ++i) {
            auto pkey = partition_key::from_single_value(*s, to_bytes(fmt::format("key{}", i)));
            mutation m(s, pkey);
            m.set_clustered_cell(clustering_key_prefix::make_empty(), "v", int32_t(42), {});
            auto shard = table.shard_for_reads(m.token());
            keys_per_shard[shard]++;
            pranges_per_shard[shard].emplace_back(dht::partition_range::make_singular(dht::decorate_key(*s, std::move(pkey))));
            apply_mutation(e.db(), uuid, m).get();
        }

        auto assert_query_result = [&] (const std::vector<size_t>& expected_sizes) {
            auto max_size = std::numeric_limits<size_t>::max();
            auto cmd = query::read_command(s->id(), s->version(), partition_slice_builder(*s).build(), query::max_result_size(max_size),
                    query::tombstone_limit::max, query::row_limit(1000));
            e.db().invoke_on_all([&] (replica::database& db) -> future<> {
                auto shard = this_shard_id();
                auto s = db.find_schema(uuid);
                auto&& [result, cache_tempature] = co_await db.query(s, cmd, query::result_options::only_result(), pranges_per_shard[shard], nullptr, db::no_timeout);
                assert_that(query::result_set::from_raw_result(s, cmd.slice, *result)).has_size(expected_sizes[shard]);
            }).get();
        };
        assert_query_result(keys_per_shard);

        replica::database::truncate_table_on_all_shards(e.db(), e.get_system_keyspace(), "ks", "cf").get();

        for (auto it = keys_per_shard.begin(); it < keys_per_shard.end(); ++it) {
            *it = 0;
        }
        assert_query_result(keys_per_shard);

        e.db().invoke_on_all([&] (replica::database& db) -> future<> {
            auto cl = db.commitlog();
            auto rp = co_await db::commitlog_replayer::create_replayer(e.db(), e.get_system_keyspace());
            auto paths = co_await cl->list_existing_segments();
            co_await rp.recover(paths, db::commitlog::descriptor::FILENAME_PREFIX);
        }).get();

        assert_query_result(keys_per_shard);
        return make_ready_future<>();
    }, cfg);
}

// Reproducer for:
//   https://github.com/scylladb/scylla/issues/10421
//   https://github.com/scylladb/scylla/issues/10423
SEASTAR_TEST_CASE(test_truncate_without_snapshot_during_writes) {
    auto cfg = make_shared<db::config>();
    cfg->auto_snapshot.set(false);
    return do_with_cql_env_thread([] (cql_test_env& e) {
        sstring ks_name = "ks";
        sstring cf_name = "cf";
        e.execute_cql(fmt::format("create table {}.{} (k text, v int, primary key (k));", ks_name, cf_name)).get();
        auto& db = e.local_db();
        auto uuid = db.find_uuid(ks_name, cf_name);
        auto s = db.find_column_family(uuid).schema();
        int count = 0;

        auto insert_data = [&] (uint32_t begin, uint32_t end) {
            return parallel_for_each(std::views::iota(begin, end), [&] (auto i) {
                auto pkey = partition_key::from_single_value(*s, to_bytes(fmt::format("key-{}", tests::random::get_int<uint64_t>())));
                mutation m(s, pkey);
                m.set_clustered_cell(clustering_key_prefix::make_empty(), "v", int32_t(42), {});
                return apply_mutation(e.db(), uuid, m, true /* do_flush */).finally([&] {
                    ++count;
                });
            });
        };

        uint32_t num_keys = 1000;

        auto f0 = insert_data(0, num_keys);
        auto f1 = do_until([&] { return std::cmp_greater_equal(count, num_keys); }, [&, ts = db_clock::now()] {
            return replica::database::truncate_table_on_all_shards(e.db(), e.get_system_keyspace(), "ks", "cf", ts, false /* with_snapshot */).then([] {
                return yield();
            });
        });
        f0.get();
        f1.get();
    }, cfg);
}

// Reproducer for:
//   https://github.com/scylladb/scylla/issues/21719
SEASTAR_TEST_CASE(test_truncate_saves_replay_position) {
    auto cfg = make_shared<db::config>();
    cfg->auto_snapshot.set(false);
    return do_with_cql_env_thread([] (cql_test_env& e) {
        BOOST_REQUIRE_GT(this_smp_shard_count(), 1);
        const sstring ks_name = "ks";
        const sstring cf_name = "cf";
        e.execute_cql(fmt::format("CREATE TABLE {}.{} (k TEXT PRIMARY KEY, v INT);", ks_name, cf_name)).get();
        const table_id uuid = e.local_db().find_uuid(ks_name, cf_name);

        replica::database::truncate_table_on_all_shards(e.db(), e.get_system_keyspace(), ks_name, cf_name, db_clock::now(), false /* with_snapshot */).get();

        auto res = e.execute_cql(fmt::format("SELECT * FROM system.truncated WHERE table_uuid = {}", uuid)).get();
        auto rows = dynamic_pointer_cast<cql_transport::messages::result_message::rows>(res);
        BOOST_REQUIRE(rows);
        auto row_count = rows->rs().result_set().size();
        BOOST_REQUIRE_EQUAL(row_count, this_smp_shard_count());
    }, cfg);
}

// The system memtables share a small dirty memory pool, and a newly started node
// already has enough of them to be over its soft limit. The dirty memory manager
// then keeps flushing system memtables in the background, and any of them can be
// picked, including system.truncated (SCYLLADB-5561). Raise the threshold on all
// shards so that a test that counts the flushes of a system table only sees the
// flushes that the test itself causes.
static void stop_system_memtable_pressure_flushes(cql_test_env& e) {
    e.db().invoke_on_all([] (replica::database& db) {
        database_test_wrapper t(db);
        t.get_system_dirty_memory_manager().update_threshold(t.available_memory());
    }).get();
}

// DROP TABLE must not flush system.truncated: the truncation record
// written by the truncate part of the drop has no reader once the
// table is gone from the schema, and flushing it costs two blocking
// flushes per dropped table, which makes DROP KEYSPACE slow.
//
// Reproducer for SCYLLADB-5240
SEASTAR_TEST_CASE(test_drop_table_does_not_flush_truncation_records) {
    auto cfg = make_shared<db::config>();
    cfg->auto_snapshot.set(false);
    return do_with_cql_env_thread([] (cql_test_env& e) {
        stop_system_memtable_pressure_flushes(e);
        // Flushes that switch out a non-empty memtable of system.truncated, summed over all shards.
        auto truncated_flush_count = [&e] {
            return e.db().map_reduce0([] (replica::database& db) {
                return db.find_column_family(db::system_keyspace::NAME, db::system_keyspace::TRUNCATED).get_stats().memtable_switch_count;
            }, int64_t(0), std::plus<int64_t>()).get();
        };

        e.execute_cql("CREATE TABLE ks.cf (k TEXT PRIMARY KEY, v INT);").get();
        const table_id uuid = e.local_db().find_uuid("ks", "cf");

        const auto flushes_before = truncated_flush_count();
        e.execute_cql("DROP TABLE ks.cf;").get();
        const auto flushes_after = truncated_flush_count();

        BOOST_REQUIRE_EQUAL(flushes_after - flushes_before, 0);

        auto res = e.execute_cql(fmt::format("SELECT * FROM system.truncated WHERE table_uuid = {}", uuid)).get();
        auto rows = dynamic_pointer_cast<cql_transport::messages::result_message::rows>(res);
        BOOST_REQUIRE(rows);
        BOOST_REQUIRE(rows->rs().result_set().empty());
    }, cfg);
}

// TRUNCATE must keep saving truncation records, for the table and for its views,
// while DROP MATERIALIZED VIEW and DROP TABLE must only delete the records of the
// dropped table, without saving new ones, and without flushing system.truncated.
//
// Based on a test by Andrei Chekun in https://github.com/scylladb/scylladb/pull/32114
SEASTAR_TEST_CASE(test_drop_does_not_save_truncation_records) {
    auto cfg = make_shared<db::config>();
    cfg->auto_snapshot.set(false);
    return do_with_cql_env_thread([] (cql_test_env& e) {
        stop_system_memtable_pressure_flushes(e);
        auto truncated_stats = [&e] (auto get) {
            return e.db().map_reduce0([get] (replica::database& db) {
                return get(db.find_column_family(db::system_keyspace::NAME, db::system_keyspace::TRUNCATED).get_stats());
            }, int64_t(0), std::plus<int64_t>()).get();
        };
        // Writes to system.truncated, summed over all shards.
        auto truncated_writes = [&] {
            return truncated_stats([] (const replica::table_stats& stats) { return int64_t(stats.writes.histogram().count()); });
        };
        // Flushes that switch out a non-empty memtable of system.truncated, summed over all shards.
        auto truncated_flushes = [&] {
            return truncated_stats([] (const replica::table_stats& stats) { return int64_t(stats.memtable_switch_count); });
        };
        auto truncation_records = [&e] (table_id uuid) {
            auto res = e.execute_cql(fmt::format("SELECT * FROM system.truncated WHERE table_uuid = {}", uuid)).get();
            auto rows = dynamic_pointer_cast<cql_transport::messages::result_message::rows>(res);
            BOOST_REQUIRE(rows);
            return rows->rs().result_set().size();
        };

        e.execute_cql("CREATE KEYSPACE ks_drop WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': false}").get();
        e.execute_cql("CREATE TABLE ks_drop.test (pk int PRIMARY KEY, c int)").get();
        e.execute_cql("CREATE MATERIALIZED VIEW ks_drop.mv AS SELECT * FROM ks_drop.test WHERE c IS NOT NULL AND pk IS NOT NULL PRIMARY KEY (c, pk)").get();
        const table_id table_uuid = e.local_db().find_uuid("ks_drop", "test");
        const table_id view_uuid = e.local_db().find_uuid("ks_drop", "mv");

        // TRUNCATE saves one record per shard for the table and for its view.
        // The records are keyed by the shard of their replay position, and, unlike
        // for the base table, the empty replay position of a view without data is
        // saved as is, with shard 0, on all shards. So only check that the view has records.
        auto writes_before = truncated_writes();
        replica::database::truncate_table_on_all_shards(e.db(), e.get_system_keyspace(), "ks_drop", "test", db_clock::now(), false /* with_snapshot */).get();
        BOOST_REQUIRE_EQUAL(truncated_writes() - writes_before, 2 * this_smp_shard_count());
        BOOST_REQUIRE_EQUAL(truncation_records(table_uuid), this_smp_shard_count());
        BOOST_REQUIRE_GT(truncation_records(view_uuid), 0);

        // DROP only deletes the records saved by the TRUNCATE above, which is a single write.
        writes_before = truncated_writes();
        auto flushes_before = truncated_flushes();
        e.execute_cql("DROP MATERIALIZED VIEW ks_drop.mv").get();
        BOOST_REQUIRE_EQUAL(truncated_writes() - writes_before, 1);
        BOOST_REQUIRE_EQUAL(truncated_flushes() - flushes_before, 0);
        BOOST_REQUIRE_EQUAL(truncation_records(view_uuid), 0);

        writes_before = truncated_writes();
        flushes_before = truncated_flushes();
        e.execute_cql("DROP TABLE ks_drop.test").get();
        BOOST_REQUIRE_EQUAL(truncated_writes() - writes_before, 1);
        BOOST_REQUIRE_EQUAL(truncated_flushes() - flushes_before, 0);
        BOOST_REQUIRE_EQUAL(truncation_records(table_uuid), 0);
    }, cfg);
}

// A write that entered a table before DROP TABLE holds only the compaction group's
// gate, so it can land after the truncate of the drop has cleared the memtables. When
// the table is stopped, its memtable then holds references to the write's commitlog
// segment. A flush of that memtable is not retried once the table is being stopped,
// so a flush that fails leaves the references in place. The stop must release them,
// or the segment is never deleted.
SEASTAR_TEST_CASE(test_drop_table_releases_commitlog_segment_of_late_write) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    testlog.debug("Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).\n");
    return make_ready_future();
#else
    auto cfg = make_shared<db::config>();
    // The truncate of the drop clears the memtables instead of flushing them.
    cfg->auto_snapshot.set(false);
    return do_with_cql_env_thread([] (cql_test_env& e) {
        // The flush failure injected below hits every flush on the node.
        stop_system_memtable_pressure_flushes(e);
        e.execute_cql("CREATE KEYSPACE ks_drop WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': false}").get();
        e.execute_cql("CREATE TABLE ks_drop.test (pk int PRIMARY KEY, c int)").get();
        auto& db = e.local_db();
        auto& log = *db.commitlog();
        auto table = db.find_column_family("ks_drop", "test").shared_from_this();
        const auto s = table->schema();

        // Holds the drop between the truncate and the stop of the table.
        scoped_error_injection truncate_wait("database_truncate_wait");
        auto drop = e.execute_cql("DROP TABLE ks_drop.test");
        wait_for_injection_enter("database_truncate_wait").get();

        // The late write, as database::apply_with_commitlog() does it.
        mutation m(s, partition_key::from_singular(*s, 1));
        m.set_cell(clustering_key::make_empty(), "c", data_value(1), api::new_timestamp());
        const auto fm = freeze(m);
        commitlog_mutation_entry_writer cew(s, fm, db::commitlog::force_sync::no);
        auto handle = log.add_entry(s->id(), cew, db::no_timeout).get();
        const auto segment = handle.rp().id;
        table->apply(m, std::move(handle));

        {
            scoped_error_injection flush_fails("table_seal_active_memtable_try_flush");
            utils::get_local_injector().receive_message("database_truncate_wait");
            drop.get();
        }

        // Other tables may hold references to the segment too, until they flush.
        log.force_new_active_segment().get();
        const auto segment_is_active = [&] {
            return std::ranges::any_of(log.get_active_segment_names(), [segment] (const sstring& name) {
                return db::commitlog::descriptor(name).id == segment;
            });
        };
        const auto deadline = lowres_clock::now() + std::chrono::seconds(60);
        while (segment_is_active()) {
            BOOST_REQUIRE_MESSAGE(lowres_clock::now() < deadline,
                    "segment " << segment << " of a write to the dropped table was not released");
            db.flush_all_tables().get();
            sleep(std::chrono::milliseconds(100)).get();
        }
    }, cfg);
#endif
}

SEASTAR_TEST_CASE(test_querying_with_limits) {
    return do_with_cql_env_thread([](cql_test_env& e) {
            // FIXME: restore indent.
            e.execute_cql("create table ks.cf (k text, v int, primary key (k));").get();
            auto& db = e.local_db();
            auto s = db.find_schema("ks", "cf");
            auto&& table = db.find_column_family(s);
            auto uuid = s->id();
            std::vector<size_t> keys_per_shard;
            std::vector<dht::partition_range_vector> pranges_per_shard;
            keys_per_shard.resize(this_smp_shard_count());
            pranges_per_shard.resize(this_smp_shard_count());
            for (uint32_t i = 1; i <= 3 * this_smp_shard_count(); ++i) {
                auto pkey = partition_key::from_single_value(*s, to_bytes(format("key{:d}", i)));
                mutation m(s, pkey);
                m.partition().apply(tombstone(api::timestamp_type(1), gc_clock::now()));
                apply_mutation(e.db(), uuid, m).get();
                auto shard = table.shard_for_reads(m.token());
                pranges_per_shard[shard].emplace_back(dht::partition_range::make_singular(dht::decorate_key(*s, std::move(pkey))));
            }
            for (uint32_t i = 3 * this_smp_shard_count(); i <= 8 * this_smp_shard_count(); ++i) {
                auto pkey = partition_key::from_single_value(*s, to_bytes(format("key{:d}", i)));
                mutation m(s, pkey);
                m.set_clustered_cell(clustering_key_prefix::make_empty(), "v", int32_t(42), 1);
                apply_mutation(e.db(), uuid, m).get();
                auto shard = table.shard_for_reads(m.token());
                keys_per_shard[shard]++;
                pranges_per_shard[shard].emplace_back(dht::partition_range::make_singular(dht::decorate_key(*s, std::move(pkey))));
            }

            auto max_size = std::numeric_limits<size_t>::max();
            {
                auto cmd = query::read_command(s->id(), s->version(), partition_slice_builder(*s).build(), query::max_result_size(max_size),
                        query::tombstone_limit::max, query::row_limit(3));
                e.db().invoke_on_all([&] (replica::database& db) -> future<> {
                    auto shard = this_shard_id();
                    auto s = db.find_schema(uuid);
                    auto result = std::get<0>(co_await db.query(s, cmd, query::result_options::only_result(), pranges_per_shard[shard], nullptr, db::no_timeout));
                    auto expected_size = std::min<size_t>(keys_per_shard[shard], 3);
                    assert_that(query::result_set::from_raw_result(s, cmd.slice, *result)).has_size(expected_size);
                }).get();
            }

            {
                auto cmd = query::read_command(s->id(), s->version(), partition_slice_builder(*s).build(), query::max_result_size(max_size),
                        query::tombstone_limit::max, query::row_limit(query::max_rows), query::partition_limit(5));
                e.db().invoke_on_all([&] (replica::database& db) -> future<> {
                    auto shard = this_shard_id();
                    auto s = db.find_schema(uuid);
                    auto result = std::get<0>(co_await db.query(s, cmd, query::result_options::only_result(), pranges_per_shard[shard], nullptr, db::no_timeout));
                    auto expected_size = std::min<size_t>(keys_per_shard[shard], 5);
                    assert_that(query::result_set::from_raw_result(s, cmd.slice, *result)).has_size(expected_size);
                }).get();
            }

            {
                auto cmd = query::read_command(s->id(), s->version(), partition_slice_builder(*s).build(), query::max_result_size(max_size),
                        query::tombstone_limit::max, query::row_limit(query::max_rows), query::partition_limit(3));
                e.db().invoke_on_all([&] (replica::database& db) -> future<> {
                    auto shard = this_shard_id();
                    auto s = db.find_schema(uuid);
                    auto result = std::get<0>(co_await db.query(s, cmd, query::result_options::only_result(), pranges_per_shard[shard], nullptr, db::no_timeout));
                    auto expected_size = std::min<size_t>(keys_per_shard[shard], 3);
                    assert_that(query::result_set::from_raw_result(s, cmd.slice, *result)).has_size(expected_size);
                }).get();
            }
    });
}

static void test_database(void (*run_tests)(populate_fn_ex, bool)) {
    do_with_cql_env_thread([run_tests] (cql_test_env& e) {
        run_tests([&] (schema_ptr s, const utils::chunked_vector<mutation>& partitions, gc_clock::time_point) -> mutation_source {
            auto& mm = e.migration_manager().local();
            try {
                auto group0_guard = mm.start_group0_operation().get();
                auto ts = group0_guard.write_timestamp();
                e.local_db().find_column_family(s->ks_name(), s->cf_name());
                mm.announce(service::prepare_column_family_drop_announcement(mm.get_storage_proxy(), s->ks_name(), s->cf_name(), ts).get(), std::move(group0_guard), "").get();
            } catch (const replica::no_such_column_family&) {
                // expected
            }
            auto group0_guard = mm.start_group0_operation().get();
            auto ts = group0_guard.write_timestamp();
            mm.announce(service::prepare_new_column_family_announcement(mm.get_storage_proxy(), s, ts).get(), std::move(group0_guard), "").get();
            replica::column_family& cf = e.local_db().find_column_family(s);
            auto uuid = cf.schema()->id();
            for (auto&& m : partitions) {
                apply_mutation(e.db(), uuid, m).get();
            }
            cf.flush().get();
            cf.get_row_cache().invalidate(row_cache::external_updater([] {})).get();
            return mutation_source([&] (schema_ptr s,
                    reader_permit permit,
                    const dht::partition_range& range,
                    const query::partition_slice& slice,
                    tracing::trace_state_ptr trace_state,
                    streamed_mutation::forwarding fwd,
                    mutation_reader::forwarding fwd_mr) {
                return cf.make_mutation_reader(s, std::move(permit), range, slice, std::move(trace_state), fwd, fwd_mr);
            });
        }, true);
    }).get();
}

SEASTAR_THREAD_TEST_CASE(test_database_with_data_in_sstables_is_a_mutation_source_plain_basic) {
    test_database(run_mutation_source_tests_plain_basic);
}

SEASTAR_THREAD_TEST_CASE(test_database_with_data_in_sstables_is_a_mutation_source_plain_reader_conversion) {
    test_database(run_mutation_source_tests_plain_reader_conversion);
}

SEASTAR_THREAD_TEST_CASE(test_database_with_data_in_sstables_is_a_mutation_source_plain_fragments_monotonic) {
    test_database(run_mutation_source_tests_plain_fragments_monotonic);
}

SEASTAR_THREAD_TEST_CASE(test_database_with_data_in_sstables_is_a_mutation_source_plain_read_back) {
    test_database(run_mutation_source_tests_plain_read_back);
}

SEASTAR_THREAD_TEST_CASE(test_database_with_data_in_sstables_is_a_mutation_source_reverse_basic) {
    test_database(run_mutation_source_tests_reverse_basic);
}

SEASTAR_THREAD_TEST_CASE(test_database_with_data_in_sstables_is_a_mutation_source_reverse_reader_conversion) {
    test_database(run_mutation_source_tests_reverse_reader_conversion);
}

SEASTAR_THREAD_TEST_CASE(test_database_with_data_in_sstables_is_a_mutation_source_reverse_fragments_monotonic) {
    test_database(run_mutation_source_tests_reverse_fragments_monotonic);
}

SEASTAR_THREAD_TEST_CASE(test_database_with_data_in_sstables_is_a_mutation_source_reverse_read_back) {
    test_database(run_mutation_source_tests_reverse_read_back);
}

static void require_exist(const sstring& filename, bool should) {
    auto exists = file_exists(filename).get();
    BOOST_REQUIRE_EQUAL(exists, should);
}

static void touch_dir(const sstring& dirname) {
    recursive_touch_directory(dirname).get();
    require_exist(dirname, true);
}

static void touch_file(const sstring& filename) {
    tests::touch_file(filename).get();
    require_exist(filename, true);
}

SEASTAR_THREAD_TEST_CASE(test_distributed_loader_with_incomplete_sstables) {
    using sst = sstables::sstable;

    tmpdir data_dir;
    auto db_cfg_ptr = make_shared<db::config>();
    auto& db_cfg = *db_cfg_ptr;

    db_cfg.data_file_directories({data_dir.path().string()}, db::config::config_source::CommandLine);

    // Create incomplete sstables in test data directory
    sstring ks = "system";
    sstring cf = "peers-37f71aca7dc2383ba70672528af04d4f";
    sstring sst_dir = (data_dir.path() / std::string_view(ks) / std::string_view(cf)).string();

    auto temp_sst_dir_2 = fmt::format("{}/{}{}", sst_dir, generation_from_value(2), tempdir_extension);
    touch_dir(temp_sst_dir_2);

    auto temp_sst_dir_3 = fmt::format("{}/{}{}", sst_dir, generation_from_value(3), tempdir_extension);
    touch_dir(temp_sst_dir_3);

    auto temp_file_name = sst::filename(temp_sst_dir_3, ks, cf, sstables::get_highest_sstable_version(), generation_from_value(3), component_type::TemporaryTOC);
    touch_file(temp_file_name);

    temp_file_name = sst::filename(sst_dir, ks, cf, sstables::get_highest_sstable_version(), generation_from_value(4), component_type::TemporaryTOC);
    touch_file(temp_file_name);
    // Reproducer for #scylladb/scylladb#26393
    temp_file_name = sst::filename(sst_dir, ks, cf, sstables::get_highest_sstable_version(), generation_from_value(4), component_type::TemporaryHashes);
    touch_file(temp_file_name);
    temp_file_name = sst::filename(sst_dir, ks, cf, sstables::get_highest_sstable_version(), generation_from_value(4), component_type::Data);
    touch_file(temp_file_name);

    auto test_config = cql_test_config(db_cfg_ptr);
    test_config.clean_data_dir_before_test = false;
    do_with_cql_env_thread([&sst_dir, &ks, &cf, &temp_sst_dir_2, &temp_sst_dir_3] (cql_test_env& e) {
        require_exist(temp_sst_dir_2, false);
        require_exist(temp_sst_dir_3, false);

        require_exist(sst::filename(sst_dir, ks, cf, sstables::get_highest_sstable_version(), generation_from_value(4), component_type::TemporaryTOC), false);
        require_exist(sst::filename(sst_dir, ks, cf, sstables::get_highest_sstable_version(), generation_from_value(4), component_type::TemporaryHashes), false);
        require_exist(sst::filename(sst_dir, ks, cf, sstables::get_highest_sstable_version(), generation_from_value(4), component_type::Data), false);
    }, test_config).get();
}

SEASTAR_THREAD_TEST_CASE(test_distributed_loader_with_pending_delete) {
    using sst = sstables::sstable;

    tmpdir data_dir;
    auto db_cfg_ptr = make_shared<db::config>();
    auto& db_cfg = *db_cfg_ptr;

    db_cfg.data_file_directories({data_dir.path().string()}, db::config::config_source::CommandLine);

    // Create incomplete sstables in test data directory
    sstring ks = "system";
    sstring cf = "peers-37f71aca7dc2383ba70672528af04d4f";
    sstring sst_dir = (data_dir.path() / std::string_view(ks) / std::string_view(cf)).string();
    sstring pending_delete_dir = sst_dir + "/" + sstables::pending_delete_dir;

    auto write_file = [] (const sstring& file_name, const sstring& text) {
        auto f = open_file_dma(file_name, open_flags::wo | open_flags::create | open_flags::truncate).get();
        auto os = make_file_output_stream(f, file_output_stream_options{}).get();
        os.write(text).get();
        os.flush().get();
        os.close().get();
        require_exist(file_name, true);
    };

    auto component_basename = [&ks, &cf] (sstables::generation_type gen, component_type ctype) {
        return sst::component_basename(ks, cf, sstables::get_highest_sstable_version(), gen, ctype);
    };

    auto gen_filename = [&sst_dir, &ks, &cf] (sstables::generation_type gen, component_type ctype) {
        return sst::filename(sst_dir, ks, cf, sstables::get_highest_sstable_version(), gen, ctype);
    };

    touch_dir(pending_delete_dir);

    // Empty log file
    touch_file(pending_delete_dir + "/sstables-0-0.log");

    // Empty temporary log file
    touch_file(pending_delete_dir + "/sstables-1-1.log.tmp");

    const sstring toc_text = "TOC.txt\nData.db\n";

    sstables::sstable_generation_generator gen_generator;
    std::vector<sstables::generation_type> gen;
    constexpr size_t num_gens = 9;
    std::generate_n(std::back_inserter(gen), num_gens, [&] {
        return gen_generator();
    });

    // Regular log file with single entry
    write_file(gen_filename(gen[2], component_type::TOC), toc_text);
    touch_file(gen_filename(gen[2], component_type::Data));
    write_file(pending_delete_dir + "/sstables-2-2.log",
               component_basename(gen[2], component_type::TOC) + "\n");

    // Temporary log file with single entry
    write_file(pending_delete_dir + "/sstables-3-3.log.tmp",
               component_basename(gen[3], component_type::TOC) + "\n");

    // Regular log file with multiple entries
    write_file(gen_filename(gen[4], component_type::TOC), toc_text);
    touch_file(gen_filename(gen[4], component_type::Data));
    write_file(gen_filename(gen[5], component_type::TOC), toc_text);
    touch_file(gen_filename(gen[5], component_type::Data));
    write_file(pending_delete_dir + "/sstables-4-5.log",
               component_basename(gen[4], component_type::TOC) + "\n" +
               component_basename(gen[5], component_type::TOC) + "\n");

    // Regular log file with multiple entries and some deleted sstables
    write_file(gen_filename(gen[6], component_type::TemporaryTOC), toc_text);
    touch_file(gen_filename(gen[6], component_type::Data));
    write_file(gen_filename(gen[7], component_type::TemporaryTOC), toc_text);
    write_file(pending_delete_dir + "/sstables-6-8.log",
               component_basename(gen[6], component_type::TOC) + "\n" +
               component_basename(gen[7], component_type::TOC) + "\n" +
               component_basename(gen[8], component_type::TOC) + "\n");

    auto test_config = cql_test_config(db_cfg_ptr);
    test_config.clean_data_dir_before_test = false;
    do_with_cql_env_thread([&] (cql_test_env& e) {
        // Empty log filesst_dir
        // Empty temporary log file
        require_exist(pending_delete_dir + "/sstables-1-1.log.tmp", false);

        // Regular log file with single entry
        require_exist(gen_filename(gen[2], component_type::TOC), false);
        require_exist(gen_filename(gen[2], component_type::Data), false);
        require_exist(pending_delete_dir + "/sstables-2-2.log", false);

        // Temporary log file with single entry
        require_exist(pending_delete_dir + "/sstables-3-3.log.tmp", false);

        // Regular log file with multiple entries
        require_exist(gen_filename(gen[4], component_type::TOC), false);
        require_exist(gen_filename(gen[4], component_type::Data), false);
        require_exist(gen_filename(gen[5], component_type::TOC), false);
        require_exist(gen_filename(gen[5], component_type::Data), false);
        require_exist(pending_delete_dir + "/sstables-4-5.log", false);

        // Regular log file with multiple entries and some deleted sstables
        require_exist(gen_filename(gen[6], component_type::TemporaryTOC), false);
        require_exist(gen_filename(gen[6], component_type::Data), false);
        require_exist(gen_filename(gen[7], component_type::TemporaryTOC), false);
        require_exist(pending_delete_dir + "/sstables-6-8.log", false);
    }, test_config).get();
}

future<> do_with_some_data(std::vector<sstring> cf_names, std::function<future<> (cql_test_env&)> func, bool create_mvs = false, shared_ptr<db::config> db_cfg_ptr = {}) {
    co_await do_with_some_data_in_thread(cf_names, [&] (cql_test_env& e) {
        func(e).get();
    }, create_mvs, db_cfg_ptr);
}

future<std::set<sstring>> collect_files(fs::path path) {
    std::set<sstring> ret;
    directory_lister lister(path, lister::dir_entry_types::of<directory_entry_type::regular>());
    while (auto de = co_await lister.get()) {
        ret.insert(de->name);
    }
    co_return ret;
}

static bool is_component(const sstring& fname, const sstring& suffix) {
    return fname.ends_with(suffix);
}

static std::set<sstring> collect_sstables(const std::set<sstring>& all_files, const sstring& suffix) {
    // Verify manifest against the files in the snapshots dir
    auto pred = [&suffix] (const sstring& fname) {
        return is_component(fname, suffix);
    };
    return std::ranges::filter_view(all_files, pred) | std::ranges::to<std::set<sstring>>();
}

// Validate that the manifest.json lists exactly the SSTables present in the snapshot directory
static future<> validate_manifest(const locator::topology& topology, const fs::path& snapshot_dir, const std::set<sstring>& in_snapshot_dir, gc_clock::time_point min_time, bool tablets_enabled, std::optional<int> ttl = std::nullopt) {
    sstring suffix = "-TOC.txt";
    auto sstables_in_snapshot = collect_sstables(in_snapshot_dir, suffix);
    std::set<sstring> sstables_in_manifest;
    std::set<sstring> non_sstables_in_manifest;

    auto manifest_str = co_await util::read_entire_file_contiguous(snapshot_dir / "manifest.json");
    testlog.debug("manifest.json: {}", manifest_str);
    auto manifest_json = rjson::parse(manifest_str);
    BOOST_REQUIRE(manifest_json.IsObject());

    BOOST_REQUIRE(manifest_json.HasMember("manifest"));
    auto& manifest_info = manifest_json["manifest"];
    BOOST_REQUIRE(manifest_info.IsObject());
    BOOST_REQUIRE(manifest_info.HasMember("version"));
    auto& manifest_version = manifest_info["version"];
    BOOST_REQUIRE(manifest_version.IsString());
    BOOST_REQUIRE_EQUAL(manifest_version.GetString(), "1.0");
    BOOST_REQUIRE(manifest_info.HasMember("scope"));
    auto& manifest_scope = manifest_info["scope"];
    BOOST_REQUIRE(manifest_scope.IsString());
    BOOST_REQUIRE_EQUAL(manifest_scope.GetString(), "node");

    BOOST_REQUIRE(manifest_json.HasMember("node"));
    auto& node_info = manifest_json["node"];
    BOOST_REQUIRE(node_info.IsObject());
    BOOST_REQUIRE(node_info.HasMember("host_id"));
    auto& host_id_json = node_info["host_id"];
    BOOST_REQUIRE(host_id_json.IsString());
    auto id = utils::UUID(host_id_json.GetString());
    BOOST_REQUIRE_EQUAL(id, topology.my_host_id().uuid());
    BOOST_REQUIRE(node_info.HasMember("datacenter"));
    auto& datacenter = node_info["datacenter"];
    BOOST_REQUIRE(datacenter.IsString());
    BOOST_REQUIRE_EQUAL(datacenter.GetString(), topology.get_location().dc);
    BOOST_REQUIRE(node_info.HasMember("rack"));
    auto& rack = node_info["rack"];
    BOOST_REQUIRE(rack.IsString());
    BOOST_REQUIRE_EQUAL(rack.GetString(), topology.get_location().rack);

    BOOST_REQUIRE(manifest_json.HasMember("snapshot"));
    auto& manifest_snapshot = manifest_json["snapshot"];
    BOOST_REQUIRE(manifest_snapshot.IsObject());
    BOOST_REQUIRE(manifest_snapshot.HasMember("name"));
    auto& snapshot_name = manifest_snapshot["name"];
    BOOST_REQUIRE(snapshot_name.IsString());
    BOOST_REQUIRE_EQUAL(snapshot_dir.filename(), snapshot_name.GetString());
    BOOST_REQUIRE(manifest_snapshot.HasMember("created_at"));
    auto& created_at = manifest_snapshot["created_at"];
    BOOST_REQUIRE(created_at.IsNumber());
    time_t created_at_seconds = created_at.GetInt64();
    BOOST_REQUIRE_GE(created_at_seconds, min_time.time_since_epoch().count());
    BOOST_REQUIRE_LT(created_at_seconds, min_time.time_since_epoch().count() + 60);
    if (manifest_snapshot.HasMember("expires_at")) {
        BOOST_REQUIRE(created_at_seconds > 0);
        auto& expires_at = manifest_snapshot["expires_at"];
        BOOST_REQUIRE(expires_at.IsNumber());
        auto expires_at_seconds = expires_at.GetInt64();
        if (ttl) {
            BOOST_REQUIRE_GE(expires_at_seconds, created_at_seconds + *ttl);
            BOOST_REQUIRE_LE(expires_at_seconds, created_at_seconds + *ttl + 1);
        } else {
            BOOST_REQUIRE_GE(expires_at.GetInt64(), created_at_seconds);
        }
    } else if (ttl) {
        BOOST_FAIL("manifest should have expires_at when ttl is set");
    }

    BOOST_REQUIRE(manifest_json.HasMember("table"));
    auto& manifest_table = manifest_json["table"];
    BOOST_REQUIRE(manifest_table.IsObject());
    BOOST_REQUIRE(manifest_table.HasMember("keyspace_name"));
    auto& manifest_table_ks_name = manifest_table["keyspace_name"];
    BOOST_REQUIRE(manifest_table_ks_name.IsString());
    BOOST_REQUIRE_EQUAL(snapshot_dir.parent_path().parent_path().parent_path().filename().native(), manifest_table_ks_name.GetString());
    auto& manifest_table_table_name = manifest_table["table_name"];
    BOOST_REQUIRE(manifest_table_table_name.IsString());
    BOOST_REQUIRE(snapshot_dir.parent_path().parent_path().filename().native().starts_with(manifest_table_table_name.GetString()));
    std::optional<sstring> tablets_type;
    if (manifest_table.HasMember("tablets_type")) {
        auto& tablets_type_json = manifest_table["tablets_type"];
        BOOST_REQUIRE(tablets_type_json.IsString());
        tablets_type = tablets_type_json.GetString();
    }
    if (tablets_enabled) {
        BOOST_REQUIRE(tablets_type.has_value());
        BOOST_REQUIRE(manifest_table.HasMember("tablet_count"));
        auto& tablet_count_json = manifest_table["tablet_count"];
        BOOST_REQUIRE(tablet_count_json.IsNumber());
        uint64_t tablet_count = tablet_count_json.GetInt64();
        if (*tablets_type == "powof2") {
            BOOST_REQUIRE_EQUAL(tablet_count, 1 << log2ceil(tablet_count));
        } else if (*tablets_type == "arbitrary") {
            BOOST_REQUIRE_GE(tablet_count, 1);
        } else {
            BOOST_FAIL(format("Unknown tablets_type in manifest: {}", *tablets_type));
        }
    } else {
        if (tablets_type) {
            BOOST_REQUIRE_EQUAL(*tablets_type, "none");
        }
        if (manifest_table.HasMember("tablet_count")) {
            auto& tablet_count = manifest_table["tablet_count"];
            if (!tablet_count.IsNull()) {
                BOOST_REQUIRE(tablet_count.IsNumber());
                BOOST_REQUIRE_EQUAL(tablet_count.GetInt64(), 0);
            }
        }
    }

    if (manifest_json.HasMember("sstables")) {
        auto& sstables = manifest_json["sstables"];
        BOOST_REQUIRE(sstables.IsArray());
        for (auto& sst_json : sstables.GetArray()) {
            BOOST_REQUIRE(sst_json.IsObject());

            auto& id = sst_json["id"];
            BOOST_REQUIRE(id.IsString());
            auto uuid = utils::UUID(id.GetString());
            BOOST_REQUIRE(!uuid.is_null());

            auto& toc_name = sst_json["toc_name"];
            BOOST_REQUIRE(toc_name.IsString());
            BOOST_REQUIRE(is_component(toc_name.GetString(), suffix));
            sstables_in_manifest.insert(toc_name.GetString());

            auto& data_size = sst_json["data_size"];
            BOOST_REQUIRE(data_size.IsNumber());
            auto& index_size = sst_json["index_size"];
            BOOST_REQUIRE(index_size.IsNumber());

            if (sst_json.HasMember("first_token")) {
                auto& first_token = sst_json["first_token"];
                BOOST_REQUIRE(first_token.IsNumber());

                BOOST_REQUIRE(sst_json.HasMember("last_token"));
                auto& last_token = sst_json["last_token"];
                BOOST_REQUIRE(last_token.IsNumber());
                BOOST_REQUIRE_LE(first_token.GetInt64(), last_token.GetInt64());
            } else {
                BOOST_REQUIRE(!sst_json.HasMember("last_token"));
            }
        }
    }

    if (manifest_json.HasMember("files")) {
        auto& manifest_files = manifest_json["files"];
        BOOST_REQUIRE(manifest_files.IsArray());
        for (auto& f : manifest_files.GetArray()) {
            non_sstables_in_manifest.insert(f.GetString());
        }
    }

    BOOST_REQUIRE_EQUAL(sstables_in_manifest, sstables_in_snapshot);
    BOOST_REQUIRE_EQUAL(non_sstables_in_manifest, std::set<sstring>{});
}

static future<> snapshot_works(const std::string& table_name, bool create_mvs, bool tablets_enabled = false) {
    auto db_cfg_ptr = make_shared<db::config>();
    db_cfg_ptr->tablets_mode_for_new_keyspaces(tablets_enabled ? db::tablets_mode_t::mode::enabled : db::tablets_mode_t::mode::disabled);
    return do_with_some_data_in_thread({"cf"}, [table_name] (cql_test_env& e) {
        auto min_time = gc_clock::now();
        take_snapshot(e, "ks", table_name).get();

        auto& cf = e.local_db().find_column_family("ks", table_name);
        auto table_directory = table_dir(cf);
        auto snapshot_dir = table_directory / sstables::snapshots_dir / "test";

        auto in_table_dir = collect_files(table_directory).get();
        // snapshot triggered a flush and wrote the data down.
        BOOST_REQUIRE_GE(in_table_dir.size(), 9);

        auto in_snapshot_dir = collect_files(snapshot_dir).get();

        in_table_dir.insert("manifest.json");
        in_table_dir.insert("schema.cql");
        // all files were copied and manifest was generated
        BOOST_REQUIRE_EQUAL(in_table_dir, in_snapshot_dir);

        const auto& topology = e.local_db().get_token_metadata().get_topology();
        validate_manifest(topology, snapshot_dir, in_snapshot_dir, min_time, cf.uses_tablets()).get();
    }, create_mvs, db_cfg_ptr, 100);
}

SEASTAR_TEST_CASE(table_snapshot_works) {
    return snapshot_works("cf", true, false);
}

SEASTAR_TEST_CASE(table_snapshot_works_with_tablets) {
    // FIXME: do_with_some_data does not work with views and tablets yet
    return snapshot_works("cf", false, true);
}

SEASTAR_TEST_CASE(view_snapshot_works) {
    return snapshot_works("view_cf", true, false);
}

SEASTAR_TEST_CASE(index_snapshot_works) {
    return snapshot_works(::secondary_index::index_table_name("index_cf"), true, false);
}

SEASTAR_TEST_CASE(snapshot_skip_flush_works) {
    return do_with_some_data_in_thread({"cf"}, [] (cql_test_env& e) {
        db::snapshot_options opts = {.skip_flush = true};
        take_snapshot(e, "ks", "cf", "test", opts).get();

        auto& cf = e.local_db().find_column_family("ks", "cf");

        auto in_table_dir = collect_files(table_dir(cf)).get();
        // Snapshot did not trigger a flush.
        BOOST_REQUIRE(in_table_dir.empty());
        auto in_snapshot_dir = collect_files(table_dir(cf) / sstables::snapshots_dir / "test").get();
        BOOST_REQUIRE_EQUAL(in_snapshot_dir, std::set<sstring>({"manifest.json", "schema.cql"}));
    });
}

SEASTAR_THREAD_TEST_CASE(test_auto_snapshot_ttl) {
    bool tablets_enabled = true;
    bool create_mvs = false;
    int ttl = 1;
#ifdef SCYLLA_BUILD_MODE_DEBUG
    ttl = 3;
#endif

    auto db_cfg_ptr = make_shared<db::config>();
    db_cfg_ptr->tablets_mode_for_new_keyspaces(tablets_enabled ? db::tablets_mode_t::mode::enabled : db::tablets_mode_t::mode::disabled);
    db_cfg_ptr->auto_snapshot(true);
    db_cfg_ptr->auto_snapshot_ttl(ttl);
    std::string ks_name = "ks";
    std::string table_name = "test";
    size_t num_keys = 100;
    do_with_some_data_in_thread({table_name}, [&] (cql_test_env& e) {
        sharded<db::snapshot_ctl> sc;
        sc.start(std::ref(e.db()), std::ref(e.get_storage_proxy())
            , std::ref(e.qp())
            , std::ref(e.get_messaging_service())
            , std::ref(e.get_task_manager())
            , std::ref(e.get_sstorage_manager())
            , db::snapshot_ctl::config{}
        ).get();
        auto stop_sc = deferred_stop(sc);
        e.local_db().plug_snapshot_ctl(sc.local());
        auto unplug_sc = deferred_action([&] () noexcept {
            e.local_db().unplug_snapshot_ctl();
        });

        auto min_time = gc_clock::now();
        take_snapshot(e, ks_name, table_name).get();

        auto& cf = e.local_db().find_column_family(ks_name, table_name);
        auto table_directory = table_dir(cf);

        auto in_table_dir = collect_files(table_directory).get();
        // snapshot triggered a flush and wrote the data down.
        BOOST_REQUIRE_GE(in_table_dir.size(), 9);

        testlog.debug("Dropping table {}.{}", ks_name, table_name);
        replica::database::legacy_drop_table_on_all_shards(e.db(), e.get_system_keyspace(), ks_name, table_name, true).get();

        fs::path snapshot_dir;
        auto snapshot_base_dir = table_directory / sstables::snapshots_dir;
        directory_lister lister(snapshot_base_dir, lister::dir_entry_types::of<directory_entry_type::directory>());
        while (auto de = lister.get().get()) {
            if (de->name.starts_with("pre-drop")) {
                BOOST_REQUIRE(snapshot_dir.empty()); // only one pre-drop snapshot should be present
                testlog.debug("Found auto-snapshot directory: {}", snapshot_base_dir / de->name);
                snapshot_dir = snapshot_base_dir / de->name;
            }
        }

        auto in_snapshot_dir = collect_files(snapshot_dir).get();

        in_table_dir.insert("manifest.json");
        in_table_dir.insert("schema.cql");
        // all files were copied and manifest was generated
        BOOST_REQUIRE_EQUAL(in_table_dir, in_snapshot_dir);

        const auto& topology = e.local_db().get_token_metadata().get_topology();
        validate_manifest(topology, snapshot_dir, in_snapshot_dir, min_time, tablets_enabled, ttl).get();

        // Wait for snapshot garbage collection after expiry, polling for directory removal
        auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds((ttl + 10) * 1s);
        sleep(ttl * 1s).get();
        while (file_exists(snapshot_dir.native()).get()) {
            if (std::chrono::steady_clock::now() > deadline) {
                BOOST_FAIL(fmt::format("Snapshot directory {} still exists after waiting for TTL expiry", snapshot_dir));
            }
            sleep(100ms).get();
        }
    }, create_mvs, db_cfg_ptr, num_keys).get();
}

SEASTAR_TEST_CASE(snapshot_list_okay) {
    return do_with_some_data_in_thread({"cf"}, [] (cql_test_env& e) {
        auto& cf = e.local_db().find_column_family("ks", "cf");
        take_snapshot(e).get();

        auto details = cf.get_snapshot_details().get();
        BOOST_REQUIRE_EQUAL(details.size(), 1);

        auto sd = details["test"];
        BOOST_REQUIRE_EQUAL(sd.live, 0);
        BOOST_REQUIRE_GT(sd.total, 0);

        auto table_directory = table_dir(cf);
        for (auto& f : collect_files(table_directory).get()) {
            fs::remove(table_directory / f);
        }

        auto sd_post_deletion = cf.get_snapshot_details().get().at("test");

        BOOST_REQUIRE_EQUAL(sd_post_deletion.total, sd_post_deletion.live);
        BOOST_REQUIRE_EQUAL(sd.total, sd_post_deletion.live);
    });
}

SEASTAR_TEST_CASE(snapshot_list_contains_dropped_tables) {
    return do_with_some_data_in_thread({"cf1", "cf2", "cf3", "cf4"}, [] (cql_test_env& e) {
        // The files of the sstables of a dropped table are removed in the
        // background. Until then, the files of its snapshot are not counted
        // as live, because the table directory still has them.
        auto drop_table = [&] (std::string_view cf_name) {
            auto id = e.local_db().find_schema("ks", sstring(cf_name))->id();
            e.execute_cql(format("DROP TABLE ks.{};", cf_name)).get();
            e.local_db().await_table_directories_unused("ks", id).get();
        };

        drop_table("cf1");

        auto details = e.local_db().get_snapshot_details().get();
        BOOST_REQUIRE_EQUAL(details.size(), 1);
        BOOST_REQUIRE_EQUAL(details.begin()->second.size(), 1);

        const auto& sd = details.begin()->second.front().details;
        BOOST_REQUIRE_GT(sd.live, 0);
        BOOST_REQUIRE_EQUAL(sd.total, sd.live);

        take_snapshot(e, "ks", "cf2", "test2").get();
        take_snapshot(e, "ks", "cf3", "test3").get();

        details = e.local_db().get_snapshot_details().get();
        BOOST_REQUIRE_EQUAL(details.size(), 3);

        drop_table("cf4");

        details = e.local_db().get_snapshot_details().get();
        BOOST_REQUIRE_EQUAL(details.size(), 4);

        for (const auto& [name, r] : details) {
            BOOST_REQUIRE_EQUAL(r.size(), 1);
            const auto& result = r.front();
            const auto& sd = result.details;

            if (name == "test2" || name == "test3") {
                BOOST_REQUIRE_EQUAL(sd.live, 0);
                BOOST_REQUIRE_GT(sd.total, 0);
            } else {
                BOOST_REQUIRE_GT(sd.live, 0);
                BOOST_REQUIRE_EQUAL(sd.total, sd.live);
            }
        }
    });
}

SEASTAR_TEST_CASE(snapshot_list_inexistent) {
    return do_with_some_data_in_thread({"cf"}, [] (cql_test_env& e) {
        auto& cf = e.local_db().find_column_family("ks", "cf");
        auto details = cf.get_snapshot_details().get();
        BOOST_REQUIRE_EQUAL(details.size(), 0);
    });
}


// A virtual table has no sstables, so it has no directory. A snapshot of its
// keyspace must skip it, and must not create a directory for it.
SEASTAR_TEST_CASE(snapshot_skips_virtual_tables) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        auto& db = e.local_db();
        auto& virtual_tables = *e.get_system_keyspace().local().get_virtual_tables_registry();
        BOOST_REQUIRE(!virtual_tables.empty());

        replica::database::snapshot_keyspace_on_all_shards(e.db(), db::system_keyspace::NAME, "test", {}).get();

        for (const auto& [id, vt] : virtual_tables) {
            auto& cf = db.find_column_family(id);
            const auto& dir = std::get<data_dictionary::storage_options::local>(cf.get_storage_options().value).dir;
            BOOST_REQUIRE_MESSAGE(dir.empty(), fmt::format("Virtual table {}.{} has directory {}", cf.schema()->ks_name(), cf.schema()->cf_name(), dir));
            auto uuid = id.to_sstring();
            boost::erase_all(uuid, "-");
            for (const auto& data_dir : db.get_config().data_file_directories()) {
                auto table_dir = fs::path(data_dir) / cf.schema()->ks_name() / fmt::format("{}-{}", cf.schema()->cf_name(), uuid);
                BOOST_REQUIRE_MESSAGE(!file_exists(table_dir.native()).get(), fmt::format("The snapshot created {}", table_dir));
            }
        }
        BOOST_REQUIRE(!db.find_column_family(virtual_tables.begin()->first).get_snapshot_details().get().contains("test"));
    });
}

SEASTAR_TEST_CASE(clear_multiple_snapshots) {
    sstring ks_name = "ks";
    sstring table_name = "cf";
    auto num_snapshots = 2;

    auto snapshot_name = [] (int idx) {
        return format("test-snapshot-{}", idx);
    };

    co_await do_with_some_data_in_thread({table_name}, [&] (cql_test_env& e) {
        auto& t = e.local_db().find_column_family(ks_name, table_name);
        auto tdir = table_dir(t);
        auto id = t.schema()->id();
        auto snapshots_dir = tdir / sstables::snapshots_dir;

        for (auto i = 0; i < num_snapshots; i++) {
            testlog.debug("Taking snapshot {} on {}.{}", snapshot_name(i), ks_name, table_name);
            take_snapshot(e, ks_name, table_name, snapshot_name(i)).get();
        }

        for (auto i = 0; i < num_snapshots; i++) {
            testlog.debug("Verifying {}", snapshots_dir / snapshot_name(i));
            unsigned count = collect_files(snapshots_dir / snapshot_name(i)).get().size();
            BOOST_REQUIRE_GT(count, 1); // expect more than the manifest alone
        }

        // non-existent tag
        testlog.debug("Clearing bogus tag");
        e.local_db().clear_snapshot("bogus", {ks_name}, table_name).get();
        for (auto i = 0; i < num_snapshots; i++) {
            BOOST_REQUIRE_EQUAL(fs::exists(snapshots_dir / snapshot_name(i)), true);
        }

        // clear single tag
        testlog.debug("Clearing snapshot={} of {}.{}", snapshot_name(0), ks_name, table_name);
        e.local_db().clear_snapshot(snapshot_name(0), {ks_name}, table_name).get();
        BOOST_REQUIRE_EQUAL(fs::exists(snapshots_dir / snapshot_name(0)), false);
        for (auto i = 1; i < num_snapshots; i++) {
            BOOST_REQUIRE_EQUAL(fs::exists(snapshots_dir / snapshot_name(i)), true);
        }

        // clear all tags (all tables)
        testlog.debug("Clearing all snapshots in {}", ks_name);
        e.local_db().clear_snapshot("", {ks_name}, "").get();
        for (auto i = 0; i < num_snapshots; i++) {
            BOOST_REQUIRE_EQUAL(fs::exists(snapshots_dir / snapshot_name(i)), false);
        }

        testlog.debug("Taking an extra {} of {}.{}", snapshot_name(num_snapshots), ks_name, table_name);
        take_snapshot(e, ks_name, table_name, snapshot_name(num_snapshots)).get();

        // existing snapshots expected to remain after dropping the table
        testlog.debug("Dropping table {}.{}", ks_name, table_name);
        replica::database::legacy_drop_table_on_all_shards(e.db(), e.get_system_keyspace(), ks_name, table_name).get();
        BOOST_REQUIRE_EQUAL(fs::exists(snapshots_dir / snapshot_name(num_snapshots)), true);

        // clear all tags
        testlog.debug("Clearing all snapshots in {}.{} after it had been dropped", ks_name, table_name);
        e.local_db().clear_snapshot("", {ks_name}, table_name).get();
        // clear_snapshot() leaves the table directory behind while sstables of
        // the dropped table are not destroyed yet. The removal of the storage
        // of the table removes it then.
        e.local_db().await_table_directories_unused(ks_name, id).get();

        SCYLLA_ASSERT(!fs::exists(tdir));

        // after all snapshots had been cleared,
        // the dropped table directory is expected to be removed.
        BOOST_REQUIRE_EQUAL(fs::exists(tdir), false);
    });
}

SEASTAR_TEST_CASE(clear_nonexistent_snapshot) {
    // no crashes, no exceptions
    return do_with_some_data_in_thread({"cf"}, [] (cql_test_env& e) {
        e.local_db().clear_snapshot("test", {"ks"}, "").get();
    });
}

SEASTAR_TEST_CASE(test_snapshot_ctl_details) {
    return do_with_some_data_in_thread({"cf"}, [] (cql_test_env& e) {
        sharded<db::snapshot_ctl> sc;
        sc.start(std::ref(e.db()), std::ref(e.get_storage_proxy())
            , std::ref(e.qp())
            , std::ref(e.get_messaging_service())
            , std::ref(e.get_task_manager())
            , std::ref(e.get_sstorage_manager())
            , db::snapshot_ctl::config{}
        ).get();
        auto stop_sc = deferred_stop(sc);

        auto& cf = e.local_db().find_column_family("ks", "cf");
        take_snapshot(e).get();

        auto details = cf.get_snapshot_details().get();
        BOOST_REQUIRE_EQUAL(details.size(), 1);

        auto sd = details["test"];
        BOOST_REQUIRE_EQUAL(sd.live, 0);
        BOOST_REQUIRE_GT(sd.total, 0);

        auto sc_details = sc.local().get_snapshot_details().get();
        BOOST_REQUIRE_EQUAL(sc_details.size(), 1);

        auto sc_sd_vec = sc_details["test"];
        BOOST_REQUIRE_EQUAL(sc_sd_vec.size(), 1);
        const auto &sc_sd = sc_sd_vec[0];
        BOOST_REQUIRE_EQUAL(sc_sd.ks, "ks");
        BOOST_REQUIRE_EQUAL(sc_sd.cf, "cf");
        BOOST_REQUIRE_EQUAL(sc_sd.details.live, sd.live);
        BOOST_REQUIRE_EQUAL(sc_sd.details.total, sd.total);

        auto table_directory = table_dir(cf);
        for (auto& f : collect_files(table_directory).get()) {
            fs::remove(table_directory / f);
        }

        auto sd_post_deletion = cf.get_snapshot_details().get().at("test");

        BOOST_REQUIRE_EQUAL(sd_post_deletion.total, sd_post_deletion.live);
        BOOST_REQUIRE_EQUAL(sd.total, sd_post_deletion.live);

        sc_details = sc.local().get_snapshot_details().get();
        auto sc_sd_post_deletion_vec = sc_details["test"];
        BOOST_REQUIRE_EQUAL(sc_sd_post_deletion_vec.size(), 1);
        const auto &sc_sd_post_deletion = sc_sd_post_deletion_vec[0];
        BOOST_REQUIRE_EQUAL(sc_sd_post_deletion.ks, "ks");
        BOOST_REQUIRE_EQUAL(sc_sd_post_deletion.cf, "cf");
        BOOST_REQUIRE_EQUAL(sc_sd_post_deletion.details.live, sd_post_deletion.live);
        BOOST_REQUIRE_EQUAL(sc_sd_post_deletion.details.total, sd_post_deletion.total);
    });
}

SEASTAR_TEST_CASE(test_snapshot_ctl_true_snapshots_size) {
    return do_with_some_data_in_thread({"cf"}, [] (cql_test_env& e) {
        sharded<db::snapshot_ctl> sc;
        sc.start(std::ref(e.db()), std::ref(e.get_storage_proxy())
            , std::ref(e.qp())
            , std::ref(e.get_messaging_service())
            , std::ref(e.get_task_manager())
            , std::ref(e.get_sstorage_manager())
            , db::snapshot_ctl::config{}
        ).get();
        auto stop_sc = deferred_stop(sc);

        auto& cf = e.local_db().find_column_family("ks", "cf");
        take_snapshot(e).get();

        auto details = cf.get_snapshot_details().get();
        BOOST_REQUIRE_EQUAL(details.size(), 1);

        auto sd = details["test"];
        BOOST_REQUIRE_EQUAL(sd.live, 0);
        BOOST_REQUIRE_GT(sd.total, 0);

        auto sc_live_size = sc.local().true_snapshots_size().get();
        BOOST_REQUIRE_EQUAL(sc_live_size, sd.live);

        auto table_directory = table_dir(cf);
        for (auto& f : collect_files(table_directory).get()) {
            fs::remove(table_directory / f);
        }

        auto sd_post_deletion = cf.get_snapshot_details().get().at("test");

        BOOST_REQUIRE_EQUAL(sd_post_deletion.total, sd_post_deletion.live);
        BOOST_REQUIRE_EQUAL(sd.total, sd_post_deletion.live);

        sc_live_size = sc.local().true_snapshots_size().get();
        BOOST_REQUIRE_EQUAL(sc_live_size, sd_post_deletion.live);
    });
}

SEASTAR_TEST_CASE(test_snapshot_ctl_details_exception_handling) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    testlog.debug("Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).\n");
    return make_ready_future();
#endif
    return do_with_some_data_in_thread({"cf"}, [] (cql_test_env& e) {
        sharded<db::snapshot_ctl> sc;
        sc.start(std::ref(e.db()), std::ref(e.get_storage_proxy())
            , std::ref(e.qp())
            , std::ref(e.get_messaging_service())
            , std::ref(e.get_task_manager())
            , std::ref(e.get_sstorage_manager())
            , db::snapshot_ctl::config{}
        ).get();
        auto stop_sc = deferred_stop(sc);

        auto& cf = e.local_db().find_column_family("ks", "cf");
        take_snapshot(e).get();

        utils::get_local_injector().enable("get_snapshot_details", true);
        BOOST_REQUIRE_THROW(cf.get_snapshot_details().get(), std::runtime_error);

        utils::get_local_injector().enable("per-snapshot-get_snapshot_details", true);
        BOOST_REQUIRE_THROW(cf.get_snapshot_details().get(), std::runtime_error);

        auto details = cf.get_snapshot_details().get();
        BOOST_REQUIRE_EQUAL(details.size(), 1);
    });
}

// toppartitions_query caused a lw_shared_ptr to cross shards when moving results, #5104
SEASTAR_TEST_CASE(toppartitions_cross_shard_schema_ptr) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE TABLE ks.tab (id int PRIMARY KEY)").get();
        db::toppartitions_query tq(e.db(), {{"ks", "tab"}}, {}, 1s, 100, 100);
        tq.scatter().get();
        auto q = e.prepare("INSERT INTO ks.tab(id) VALUES(?)").get();
        // Generate many values to ensure crossing shards
        for (auto i = 0; i != 100; ++i) {
            e.execute_prepared(q, {cql3::raw_value::make_value(int32_type->decompose(i))}).get();
        }
        // This should trigger the bug in debug mode
        tq.gather().get();
    });
}

SEASTAR_THREAD_TEST_CASE(read_max_size) {
    do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE TABLE test (pk text, ck int, v text, PRIMARY KEY (pk, ck));").get();
        auto id = e.prepare("INSERT INTO test (pk, ck, v) VALUES (?, ?, ?);").get();

        auto& db = e.local_db();
        auto& tab = db.find_column_family("ks", "test");
        auto s = tab.schema();

        auto pk = tests::generate_partition_key(s);
        const auto cql3_pk = cql3::raw_value::make_value(pk.key().explode().front());

        const auto value = sstring(1024, 'a');
        const auto raw_value = utf8_type->decompose(data_value(value));
        const auto cql3_value = cql3::raw_value::make_value(raw_value);

        const int num_rows = 1024;

        for (int i = 0; i != num_rows; ++i) {
            const auto cql3_ck = cql3::raw_value::make_value(int32_type->decompose(data_value(i)));
            e.execute_prepared(id, {cql3_pk, cql3_ck, cql3_value}).get();
        }

        const auto partition_ranges = std::vector<dht::partition_range>{query::full_partition_range};

        const std::vector<std::pair<sstring, std::function<future<size_t>(schema_ptr, const query::read_command&)>>> query_methods{
                {"query_mutations()", [&db, &partition_ranges] (schema_ptr s, const query::read_command& cmd) -> future<size_t> {
                    return db.query_mutations(s, cmd, partition_ranges.front(), {}, db::no_timeout).then(
                            [] (const std::tuple<reconcilable_result, cache_temperature>& res) {
                        return std::get<0>(res).memory_usage();
                    });
                }},
                {"query()", [&db, &partition_ranges] (schema_ptr s, const query::read_command& cmd) -> future<size_t> {
                    return db.query(s, cmd, query::result_options::only_result(), partition_ranges, {}, db::no_timeout).then(
                            [] (const std::tuple<lw_shared_ptr<query::result>, cache_temperature>& res) {
                        return size_t(std::get<0>(res)->buf().size());
                    });
                }},
                {"query_mutations_on_all_shards()", [&e, &partition_ranges] (schema_ptr s, const query::read_command& cmd) -> future<size_t> {
                    return query_mutations_on_all_shards(e.db(), s, cmd, partition_ranges, {}, db::no_timeout).then(
                            [] (const std::tuple<foreign_ptr<lw_shared_ptr<reconcilable_result>>, cache_temperature>& res) {
                        return std::get<0>(res)->memory_usage();
                    });
                }}
        };

        for (auto [query_method_name, query_method] : query_methods) {
            for (auto allow_short_read : {true, false}) {
                for (auto max_size : {1024u, 1024u * 1024u, 1024u * 1024u * 1024u}) {
                    const auto should_throw = max_size < (num_rows * value.size() * 2) && !allow_short_read;
                    testlog.info("checking: query_method={}, allow_short_read={}, max_size={}, should_throw={}", query_method_name, allow_short_read, max_size, should_throw);
                    auto slice = s->full_slice();
                    if (allow_short_read) {
                        slice.options.set<query::partition_slice::option::allow_short_read>();
                    } else {
                        slice.options.remove<query::partition_slice::option::allow_short_read>();
                    }
                    query::read_command cmd(s->id(), s->version(), slice, query::max_result_size(max_size), query::tombstone_limit::max);
                    try {
                        auto size = query_method(s, cmd).get();
                        // Just to ensure we are not interpreting empty results as success.
                        BOOST_REQUIRE(size != 0);
                        if (should_throw) {
                            BOOST_FAIL("Expected exception, but none was thrown.");
                        } else {
                            testlog.trace("No exception thrown, as expected.");
                        }
                    } catch (std::runtime_error& e) {
                        if (should_throw) {
                            testlog.trace("Exception thrown, as expected: {}", e.what());
                        } else {
                            BOOST_FAIL(fmt::format("Expected no exception, but caught: {}", e.what()));
                        }
                    }
                }
            }
        }
    }).get();
}

// Check that mutation queries, those that are stopped when the memory
// consumed by their results reach the local/global limit, are aborted
// instead of silently terminated when this happens.
SEASTAR_THREAD_TEST_CASE(unpaged_mutation_read_global_limit) {
    auto cfg = cql_test_config{};
    cfg.dbcfg.emplace();
    // The memory available to the result memory limiter (global limit) is
    // configured based on the available memory, so give a small amount to
    // the "node", so we don't have to work with large amount of data.
    cfg.dbcfg->available_memory = 2 * 1024 * 1024;
    do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE TABLE test (pk text, ck int, v text, PRIMARY KEY (pk, ck));").get();
        auto id = e.prepare("INSERT INTO test (pk, ck, v) VALUES (?, ?, ?);").get();

        auto& db = e.local_db();
        auto& tab = db.find_column_family("ks", "test");
        auto s = tab.schema();

        auto pk = tests::generate_partition_key(s);
        const auto cql3_pk = cql3::raw_value::make_value(pk.key().explode().front());

        const auto value = sstring(1024, 'a');
        const auto raw_value = utf8_type->decompose(data_value(value));
        const auto cql3_value = cql3::raw_value::make_value(raw_value);

        const int num_rows = 1024;
        const auto max_size = 1024u * 1024u * 1024u;

        for (int i = 0; i != num_rows; ++i) {
            const auto cql3_ck = cql3::raw_value::make_value(int32_type->decompose(data_value(i)));
            e.execute_prepared(id, {cql3_pk, cql3_ck, cql3_value}).get();
        }

        const auto partition_ranges = std::vector<dht::partition_range>{query::full_partition_range};

        const std::vector<std::pair<sstring, std::function<future<size_t>(schema_ptr, const query::read_command&)>>> query_methods{
                {"query_mutations()", [&db, &partition_ranges] (schema_ptr s, const query::read_command& cmd) -> future<size_t> {
                    return db.query_mutations(s, cmd, partition_ranges.front(), {}, db::no_timeout).then(
                            [] (const std::tuple<reconcilable_result, cache_temperature>& res) {
                        return std::get<0>(res).memory_usage();
                    });
                }},
                {"query_mutations_on_all_shards()", [&e, &partition_ranges] (schema_ptr s, const query::read_command& cmd) -> future<size_t> {
                    return query_mutations_on_all_shards(e.db(), s, cmd, partition_ranges, {}, db::no_timeout).then(
                            [] (const std::tuple<foreign_ptr<lw_shared_ptr<reconcilable_result>>, cache_temperature>& res) {
                        return std::get<0>(res)->memory_usage();
                    });
                }}
        };

        for (auto [query_method_name, query_method] : query_methods) {
            testlog.info("checking: query_method={}", query_method_name);
            auto slice = s->full_slice();
            slice.options.remove<query::partition_slice::option::allow_short_read>();
            query::read_command cmd(s->id(), s->version(), slice, query::max_result_size(max_size), query::tombstone_limit::max);
            try {
                auto size = query_method(s, cmd).get();
                // Just to ensure we are not interpreting empty results as success.
                BOOST_REQUIRE(size != 0);
                BOOST_FAIL("Expected exception, but none was thrown.");
            } catch (std::runtime_error& e) {
                testlog.trace("Exception thrown, as expected: {}", e.what());
            }
        }
    }, std::move(cfg)).get();
}

SEASTAR_THREAD_TEST_CASE(reader_concurrency_semaphore_selection_test) {
    cql_test_config cfg;

    scheduling_group unknown_scheduling_group = create_scheduling_group("unknown", 800).get();
    auto cleanup_unknown_scheduling_group = defer([&unknown_scheduling_group] noexcept {
        destroy_scheduling_group(unknown_scheduling_group).get();
    });

    const auto user_semaphore = std::mem_fn(&database_test_wrapper::get_user_read_concurrency_semaphore);
    const auto system_semaphore = std::mem_fn(&database_test_wrapper::get_system_read_concurrency_semaphore);
    const auto streaming_semaphore = std::mem_fn(&database_test_wrapper::get_streaming_read_concurrency_semaphore);

    std::vector<std::pair<scheduling_group, std::function<reader_concurrency_semaphore&(database_test_wrapper&)>>> scheduling_group_and_expected_semaphore{
        {default_scheduling_group(), system_semaphore}
    };

    auto sched_groups = get_scheduling_groups().get();

    scheduling_group_and_expected_semaphore.emplace_back(sched_groups.compaction_scheduling_group, system_semaphore);
    scheduling_group_and_expected_semaphore.emplace_back(sched_groups.maintenance_compaction_scheduling_group, streaming_semaphore);
    scheduling_group_and_expected_semaphore.emplace_back(sched_groups.memory_compaction_scheduling_group, system_semaphore);
    scheduling_group_and_expected_semaphore.emplace_back(sched_groups.streaming_scheduling_group, streaming_semaphore);
    scheduling_group_and_expected_semaphore.emplace_back(sched_groups.statement_scheduling_group, user_semaphore);
    scheduling_group_and_expected_semaphore.emplace_back(sched_groups.memtable_scheduling_group, system_semaphore);
    scheduling_group_and_expected_semaphore.emplace_back(sched_groups.memtable_to_cache_scheduling_group, system_semaphore);
    scheduling_group_and_expected_semaphore.emplace_back(sched_groups.gossip_scheduling_group, system_semaphore);
    scheduling_group_and_expected_semaphore.emplace_back(unknown_scheduling_group, user_semaphore);

    do_with_cql_env_thread([&scheduling_group_and_expected_semaphore] (cql_test_env& e) {
        auto& db = e.local_db();
        database_test_wrapper tdb(db);
        for (const auto& [sched_group, expected_sem_getter] : scheduling_group_and_expected_semaphore) {
            with_scheduling_group(sched_group, [&db, sched_group = sched_group, &tdb, &expected_sem_getter = expected_sem_getter] {
                auto expected_sem_ptr = &expected_sem_getter(tdb);
                auto& sem = db.get_reader_concurrency_semaphore();
                if (&sem != expected_sem_ptr) {
                    BOOST_FAIL(fmt::format("Unexpected semaphore for scheduling group {}, expected {}, got {}", sched_group.name(), expected_sem_ptr->name(), sem.name()));
                }
            }).get();
        }
    }, std::move(cfg)).get();
}

SEASTAR_THREAD_TEST_CASE(max_result_size_for_query_selection_test) {
    cql_test_config cfg;

    cfg.db_config->max_memory_for_unlimited_query_soft_limit(1 * 1024 * 1024, utils::config_file::config_source::CommandLine);
    cfg.db_config->max_memory_for_unlimited_query_hard_limit(2 * 1024 * 1024, utils::config_file::config_source::CommandLine);

    scheduling_group unknown_scheduling_group = create_scheduling_group("unknown", 800).get();
    auto cleanup_unknown_scheduling_group = defer([&unknown_scheduling_group] noexcept {
        destroy_scheduling_group(unknown_scheduling_group).get();
    });

    const auto user_max_result_size = query::max_result_size(
            cfg.db_config->max_memory_for_unlimited_query_soft_limit(),
            cfg.db_config->max_memory_for_unlimited_query_hard_limit(),
            query::result_memory_limiter::maximum_result_size);
    const auto system_max_result_size = query::max_result_size(
            query::result_memory_limiter::unlimited_result_size,
            query::result_memory_limiter::unlimited_result_size,
            query::result_memory_limiter::maximum_result_size);
    const auto maintenance_max_result_size = system_max_result_size;

    std::vector<std::pair<scheduling_group, query::max_result_size>> scheduling_group_and_expected_max_result_size{
        {default_scheduling_group(), system_max_result_size}
    };

    auto sched_groups = get_scheduling_groups().get();

    scheduling_group_and_expected_max_result_size.emplace_back(sched_groups.compaction_scheduling_group, system_max_result_size);
    scheduling_group_and_expected_max_result_size.emplace_back(sched_groups.maintenance_compaction_scheduling_group, system_max_result_size);
    scheduling_group_and_expected_max_result_size.emplace_back(sched_groups.memory_compaction_scheduling_group, system_max_result_size);
    scheduling_group_and_expected_max_result_size.emplace_back(sched_groups.streaming_scheduling_group, maintenance_max_result_size);
    scheduling_group_and_expected_max_result_size.emplace_back(sched_groups.statement_scheduling_group, user_max_result_size);
    scheduling_group_and_expected_max_result_size.emplace_back(sched_groups.memtable_scheduling_group, system_max_result_size);
    scheduling_group_and_expected_max_result_size.emplace_back(sched_groups.memtable_to_cache_scheduling_group, system_max_result_size);
    scheduling_group_and_expected_max_result_size.emplace_back(sched_groups.gossip_scheduling_group, system_max_result_size);
    scheduling_group_and_expected_max_result_size.emplace_back(unknown_scheduling_group, user_max_result_size);

    do_with_cql_env_thread([&scheduling_group_and_expected_max_result_size] (cql_test_env& e) {
        auto& db = e.local_db();
        database_test_wrapper tdb(db);
        for (const auto& [sched_group, expected_max_size] : scheduling_group_and_expected_max_result_size) {
            with_scheduling_group(sched_group, [&db, sched_group = sched_group, expected_max_size = expected_max_size] {
                const auto max_size = db.get_query_max_result_size();
                if (max_size != expected_max_size) {
                    BOOST_FAIL(fmt::format("Unexpected max_size for scheduling group {}, expected {{{}, {}}}, got {{{}, {}}}",
                                sched_group.name(),
                                expected_max_size.soft_limit,
                                expected_max_size.hard_limit,
                                max_size.soft_limit,
                                max_size.hard_limit));
                }
            }).get();
        }
    }, std::move(cfg)).get();
}

// Check that during a multi-page range scan:
// * semaphore mismatch is detected
// * code is exception safe w.r.t. to the mismatch exception, e.g. readers are closed properly
SEASTAR_TEST_CASE(multipage_range_scan_semaphore_mismatch) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        const auto do_abort = set_abort_on_internal_error(false);
        auto reset_abort = defer([do_abort] noexcept {
            set_abort_on_internal_error(do_abort);
        });
        e.execute_cql("CREATE TABLE ks.tbl (pk int, ck int, v int, PRIMARY KEY (pk, ck));").get();

        auto insert_id = e.prepare("INSERT INTO ks.tbl(pk, ck, v) VALUES(?, ?, ?)").get();

        auto& db = e.local_db();
        auto& tbl = db.find_column_family("ks", "tbl");
        auto s = tbl.schema();

        auto dk = tests::generate_partition_key(tbl.schema());
        const auto pk = cql3::raw_value::make_value(managed_bytes(*dk.key().begin(*s)));
        const auto v = cql3::raw_value::make_value(int32_type->decompose(0));
        for (int32_t ck = 0; ck < 100; ++ck) {
            e.execute_prepared(insert_id, {pk, cql3::raw_value::make_value(int32_type->decompose(ck)), v}).get();
        }

        auto sched_groups = get_scheduling_groups().get();

        query::read_command cmd1(
                s->id(),
                s->version(),
                s->full_slice(),
                query::max_result_size(std::numeric_limits<uint64_t>::max(), std::numeric_limits<uint64_t>::max(), std::numeric_limits<uint64_t>::max()),
                query::tombstone_limit::max,
                query::row_limit(4),
                query::partition_limit::max,
                gc_clock::now(),
                std::nullopt,
                query_id::create_random_id(),
                query::is_first_page::yes);

        auto cmd2 = cmd1;
        auto cr = query::clustering_range::make_starting_with({clustering_key::from_single_value(*s, int32_type->decompose(3)), false});
        cmd2.slice = partition_slice_builder(*s).set_specific_ranges(query::specific_ranges(dk.key(), {cr})).build();
        cmd2.is_first_page = query::is_first_page::no;

        auto pr = dht::partition_range::make_starting_with({dk, true});
        auto prs = dht::partition_range_vector{pr};

        auto read_page = [&] (scheduling_group sg, const query::read_command& cmd) {
            with_scheduling_group(sg, [&] {
                return query_data_on_all_shards(e.db(), s, cmd, prs, query::result_options::only_result(), {}, db::no_timeout);
            }).get();
        };

        read_page(default_scheduling_group(), cmd1);
        BOOST_REQUIRE_EXCEPTION(read_page(sched_groups.statement_scheduling_group, cmd2), std::runtime_error,
                testing::exception_predicate::message_contains("semaphore mismatch detected, dropping reader"));
    });
}

// Test `upgrade_sstables` on all keyspaces (including the system keyspace).
// Refs: #9494 (https://github.com/scylladb/scylla/issues/9494)
SEASTAR_TEST_CASE(upgrade_sstables) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.db().invoke_on_all([] (replica::database& db) -> future<> {
            auto& cm = db.get_compaction_manager();
            for (auto& [ks_name, ks] : db.get_keyspaces()) {
                const auto& erm = ks->get_static_effective_replication_map();
                auto owned_ranges_ptr = compaction::make_owned_ranges_ptr(co_await db.get_keyspace_local_ranges(erm));
                for (auto& [cf_name, schema] : ks->metadata()->cf_meta_data()) {
                    auto& t = db.find_column_family(schema->id());
                    constexpr bool exclude_current_version = false;
                    co_await t.parallel_foreach_compaction_group_view([&] (compaction::compaction_group_view& ts) {
                        return cm.perform_sstable_upgrade(owned_ranges_ptr, ts, exclude_current_version, tasks::make_empty_task_info());
                    });
                }
            }
        }).get();
    });
}

SEASTAR_THREAD_TEST_CASE(per_service_level_reader_concurrency_semaphore_test) {
    cql_test_config cfg;
    // This test distributes the whole semaphore-group memory between service
    // levels by weight and verifies the exact split. The shared pool would
    // reserve part of that memory, so disable it to keep the full budget
    // weight-distributed.
    cfg.db_config->reader_concurrency_semaphore_shared_pool_fraction.set(0);
    do_with_cql_env_thread([] (cql_test_env& e) {
        const size_t num_service_levels = 3;
        const size_t num_keys_to_insert = 10;
        const size_t num_individual_reads_to_test = 50;
        auto& db = e.local_db();
        database_test_wrapper dbt(db);
        size_t total_memory = dbt.get_total_user_reader_concurrency_semaphore_memory();
        sharded<qos::service_level_controller>& sl_controller = e.service_level_controller_service();
        std::array<sstring, num_service_levels> sl_names;
        qos::service_level_options slo;
        size_t expected_total_weight = 200; // 200 from `sl:driver`
        auto index_to_weight = [] (size_t i) -> size_t {
            return (i + 1)*100;
        };

        // make the default service level take as little memory as possible
        slo.shares.emplace<int32_t>(1);
        expected_total_weight += 1;
        sl_controller.local().add_service_level(qos::service_level_controller::default_service_level_name, slo).get();

        // Just to make the code more readable.
        auto get_reader_concurrency_semaphore_for_sl = [&] (sstring sl_name) -> reader_concurrency_semaphore& {
            return *sl_controller.local().with_service_level(sl_name, noncopyable_function<reader_concurrency_semaphore*()>([&] {
                return &db.get_reader_concurrency_semaphore();
            })).get();
        };

        for (unsigned i = 0; i < num_service_levels; i++) {
            sstring sl_name = format("sl{}", i);
            slo.shares.emplace<int32_t>(index_to_weight(i));
            sl_controller.local().add_service_level(sl_name, slo).get();
            expected_total_weight += index_to_weight(i);
            // Make sure that the total weight is tracked correctly in the semaphore group
            BOOST_REQUIRE_EQUAL(expected_total_weight, dbt.get_total_user_reader_concurrency_semaphore_weight());
            sl_names[i] = sl_name;
            size_t total_distributed_memory = 0;
            // Include `sl:driver` in computations
            total_distributed_memory += get_reader_concurrency_semaphore_for_sl("driver").available_resources().memory;
            for (unsigned j = 0 ; j <= i ; j++) {
                reader_concurrency_semaphore& sem = get_reader_concurrency_semaphore_for_sl(sl_names[j]);
                // Make sure that all semaphores that has been created until now - have the right amount of available memory
                // after the operation has ended.
                // We allow for a small delta of up to num_service_levels. This allows an off-by-one for each semaphore,
                // the remainder being added to one of the semaphores.
                // We make sure this didn't leak/create memory by checking the total below.
                const auto delta = std::abs(utils::signed_size_t((index_to_weight(j) * total_memory) / expected_total_weight) - sem.available_resources().memory);
                BOOST_REQUIRE_LE(delta, num_service_levels);
                total_distributed_memory += sem.available_resources().memory;
            }
            total_distributed_memory += get_reader_concurrency_semaphore_for_sl(qos::service_level_controller::default_service_level_name).available_resources().memory;
            BOOST_REQUIRE_EQUAL(total_distributed_memory, total_memory);
        }

        auto get_semaphores_stats_snapshot = [&] () {
            std::unordered_map<sstring, reader_concurrency_semaphore::stats> snapshot;
            for (auto&& sl_name : sl_names) {
                snapshot[sl_name] = get_reader_concurrency_semaphore_for_sl(sl_name).get_stats();
            }
            return snapshot;
        };
        e.execute_cql("CREATE TABLE tbl (a int, b int, PRIMARY KEY (a));").get();

        for (unsigned i = 0; i < num_keys_to_insert; i++) {
            for (unsigned j = 0; j < num_keys_to_insert; j++) {
                e.execute_cql(format("INSERT INTO tbl(a, b) VALUES ({}, {});", i, j)).get();
            }
        }

        for (unsigned i = 0; i < num_individual_reads_to_test; i++) {
            int random_service_level = tests::random::get_int(num_service_levels - 1);
            auto snapshot_before = get_semaphores_stats_snapshot();

            sl_controller.local().with_service_level(sl_names[random_service_level], noncopyable_function<future<>()> ([&] {
                return e.execute_cql("SELECT * FROM tbl;").discard_result();
            })).get();
            auto snapshot_after = get_semaphores_stats_snapshot();
            for (auto& [sl_name, stats] : snapshot_before) {
                // Make sure that the only semaphore that experienced any activity (at least measured activity) is
                // the semaphore that belongs to the current service level.
                BOOST_REQUIRE((stats == snapshot_after[sl_name] && sl_name != sl_names[random_service_level]) ||
                        (stats != snapshot_after[sl_name] && sl_name == sl_names[random_service_level]));
            }
        }
    }, std::move(cfg)).get();
}

SEASTAR_TEST_CASE(populate_from_quarantine_works) {
    auto tmpdir_for_data = make_lw_shared<tmpdir>();
    auto db_cfg_ptr = make_shared<db::config>();
    db_cfg_ptr->data_file_directories(std::vector<sstring>({ tmpdir_for_data->path().string() }));
    locator::host_id host_id;

    // populate tmpdir_for_data and
    // move a random sstable to quarantine
    co_await do_with_some_data({"cf"}, [&host_id] (cql_test_env& e) -> future<> {
        host_id = e.local_db().get_token_metadata().get_my_id();
        auto& db = e.db();
        co_await db.invoke_on_all([] (replica::database& db) {
            auto& cf = db.find_column_family("ks", "cf");
            return cf.flush();
        });
        auto shard = tests::random::get_int<unsigned>(0, this_smp_shard_count());
        auto found = false;
        for (unsigned i = 0; i < this_smp_shard_count() && !found; i++) {
            found = co_await db.invoke_on((shard + i) % this_smp_shard_count(), [] (replica::database& db) -> future<bool> {
                auto& cf = db.find_column_family("ks", "cf");
                bool found = false;
                co_await cf.parallel_foreach_compaction_group_view([&] (compaction::compaction_group_view& ts) -> future<> {
                    auto sstables = co_await in_strategy_sstables(ts);
                    if (sstables.empty()) {
                        co_return;
                    }
                    auto idx = tests::random::get_int<size_t>(0, sstables.size() - 1);
                    testlog.debug("Moving sstable #{} out of {} to quarantine", idx, sstables.size());
                    auto sst = sstables[idx];
                    co_await sst->change_state(sstables::sstable_state::quarantine);
                    found |= true;
                });
                co_return found;
            });
        }
        BOOST_REQUIRE(found);
    }, false, db_cfg_ptr);

    // reload the table from tmpdir_for_data and
    // verify that all rows are still there
    size_t row_count = 0;
    cql_test_config test_config(db_cfg_ptr);
    test_config.host_id = host_id;
    co_await do_with_cql_env([&row_count] (cql_test_env& e) -> future<> {
        auto res = co_await e.execute_cql("select * from ks.cf;");
        auto rows = dynamic_pointer_cast<cql_transport::messages::result_message::rows>(res);
        BOOST_REQUIRE(rows);
        row_count = rows->rs().result_set().size();
    }, std::move(test_config));
    BOOST_REQUIRE_EQUAL(row_count, 6);
}

SEASTAR_TEST_CASE(snapshot_with_quarantine_works) {
    return do_with_some_data({"cf"}, [] (cql_test_env& e) -> future<> {
        auto& db = e.db();
        co_await db.invoke_on_all([] (replica::database& db) {
            auto& cf = db.find_column_family("ks", "cf");
            return cf.flush();
        });

        std::set<sstring> expected = {
            "manifest.json",
        };

        // move a random sstable to quarantine
        auto shard = tests::random::get_int<unsigned>(0, this_smp_shard_count());
        auto found = false;
        for (unsigned i = 0; i < this_smp_shard_count(); i++) {
            co_await db.invoke_on((shard + i) % this_smp_shard_count(), [&] (replica::database& db) -> future<> {
                auto& cf = db.find_column_family("ks", "cf");
                co_await cf.parallel_foreach_compaction_group_view([&] (compaction::compaction_group_view& ts) -> future<> {
                    auto sstables = co_await in_strategy_sstables(ts);
                    if (sstables.empty()) {
                        co_return;
                    }
                    // collect all expected sstable data files
                    for (auto sst : sstables) {
                        expected.insert(sst->component_basename(sstables::component_type::Data));
                    }
                    if (std::exchange(found, true)) {
                        co_return;
                    }
                    auto idx = tests::random::get_int<size_t>(0, sstables.size() - 1);
                    auto sst = sstables[idx];
                    co_await sst->change_state(sstables::sstable_state::quarantine);
                });
            });
        }
        BOOST_REQUIRE(found);

        co_await take_snapshot(e, "ks", "cf", "test", db::snapshot_options{.skip_flush = true});

        testlog.debug("Expected: {}", expected);

        // snapshot triggered a flush and wrote the data down.
        BOOST_REQUIRE_GT(expected.size(), 1);

        auto& cf = db.local().find_column_family("ks", "cf");

        auto in_snap_dir = co_await collect_files(table_dir(cf) / sstables::snapshots_dir / "test");
        // all files were copied and manifest was generated
        BOOST_REQUIRE(std::includes(in_snap_dir.begin(), in_snap_dir.end(), expected.begin(), expected.end()));
    });
}

SEASTAR_TEST_CASE(database_drop_column_family_clears_querier_cache) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("create table ks.cf (k text, v int, primary key (k));").get();
        auto& db = e.local_db();
        auto& tbl = db.find_column_family("ks", "cf");

        auto op = std::optional(tbl.read_in_progress());
        auto s = tbl.schema();
        auto q = replica::querier(
                tbl.as_mutation_source(),
                tbl.schema(),
                database_test_wrapper(db).get_user_read_concurrency_semaphore().make_tracking_only_permit(s, "test", db::no_timeout, {}),
                query::full_partition_range,
                s->full_slice(),
                nullptr,
                tombstone_gc_state::no_gc());

        auto f = replica::database::legacy_drop_table_on_all_shards(e.db(), e.get_system_keyspace(), "ks", "cf");

        // we add a querier to the querier cache while the drop is ongoing
        auto& qc = db.get_querier_cache();
        qc.insert_data_querier(query_id::create_random_id(), std::move(q), nullptr);
        BOOST_REQUIRE_EQUAL(qc.get_stats().population, 1);

        op.reset(); // this should allow the drop to finish
        f.get();

        // the drop should have cleaned up all entries belonging to that table
        BOOST_REQUIRE_EQUAL(qc.get_stats().population, 0);
    });
}

static future<> test_drop_table_with_auto_snapshot(bool auto_snapshot) {
    sstring ks_name = "ks";
    sstring table_name = format("table_with_auto_snapshot_{}", auto_snapshot ? "enabled" : "disabled");
    auto tmpdir_for_data = make_lw_shared<tmpdir>();
    auto db_cfg_ptr = make_shared<db::config>();
    db_cfg_ptr->data_file_directories(std::vector<sstring>({ tmpdir_for_data->path().string() }));
    db_cfg_ptr->auto_snapshot(auto_snapshot);

    co_await do_with_some_data({table_name}, [&] (cql_test_env& e) -> future<> {
        auto& cf = e.local_db().find_column_family(ks_name, table_name);
        auto cf_dir = table_dir(cf).native();
        auto id = cf.schema()->id();

        // Pass `with_snapshot=true` to drop_table_on_all
        // to allow auto_snapshot (based on the configuration above).
        // The table directory should therefore exist after the table is dropped if auto_snapshot is disabled in the configuration.
        co_await replica::database::legacy_drop_table_on_all_shards(e.db(), e.get_system_keyspace(), ks_name, table_name, true);
        co_await e.local_db().await_table_directories_unused(ks_name, id);
        auto cf_dir_exists = co_await file_exists(cf_dir);
        BOOST_REQUIRE_EQUAL(cf_dir_exists, auto_snapshot);
        co_return;
    }, false, db_cfg_ptr);
}

SEASTAR_TEST_CASE(drop_table_with_auto_snapshot_enabled) {
    return test_drop_table_with_auto_snapshot(true);
}

SEASTAR_TEST_CASE(drop_table_with_auto_snapshot_disabled) {
    return test_drop_table_with_auto_snapshot(false);
}

SEASTAR_TEST_CASE(drop_table_with_no_snapshot) {
    sstring ks_name = "ks";
    sstring table_name = "table_with_no_snapshot";

    co_await do_with_some_data({table_name}, [&] (cql_test_env& e) -> future<> {
        auto& cf = e.local_db().find_column_family(ks_name, table_name);
        auto cf_dir = table_dir(cf).native();
        auto id = cf.schema()->id();

        // Pass `with_snapshot=false` to drop_table_on_all
        // to disallow auto_snapshot.
        // The table directory should therefore not exist after the table is dropped.
        co_await replica::database::legacy_drop_table_on_all_shards(e.db(), e.get_system_keyspace(), ks_name, table_name, false);
        co_await e.local_db().await_table_directories_unused(ks_name, id);
        auto cf_dir_exists = co_await file_exists(cf_dir);
        BOOST_REQUIRE_EQUAL(cf_dir_exists, false);
        co_return;
    });
}

SEASTAR_TEST_CASE(drop_table_with_explicit_snapshot) {
    sstring ks_name = "ks";
    sstring table_name = "table_with_explicit_snapshot";

    co_await do_with_some_data({table_name}, [&] (cql_test_env& e) -> future<> {
        auto snapshot_tag = format("test-{}", db_clock::now().time_since_epoch().count());
        co_await take_snapshot(e, ks_name, table_name, snapshot_tag);
        auto& cf = e.local_db().find_column_family(ks_name, table_name);
        auto cf_dir = table_dir(cf).native();
        auto id = cf.schema()->id();

        // With explicit snapshot and with_snapshot=false
        // dir should still be kept, regardless of the
        // with_snapshot parameter and auto_snapshot config.
        co_await replica::database::legacy_drop_table_on_all_shards(e.db(), e.get_system_keyspace(), ks_name, table_name, false);
        co_await e.local_db().await_table_directories_unused(ks_name, id);
        auto cf_dir_exists = co_await file_exists(cf_dir);
        BOOST_REQUIRE_EQUAL(cf_dir_exists, true);
        co_return;
    });
}

// Checks that dropping a table keeps the files of its sstables that are still
// referenced, and removes the table directory once the last of them is
// released. Truncate deletes the sstables, but the files of each are removed
// only when the last reference to it is dropped.
SEASTAR_TEST_CASE(drop_table_with_held_sstables) {
    sstring ks_name = "ks";
    sstring table_name = "table_with_held_sstables";

    co_await do_with_some_data({table_name}, [&] (cql_test_env& e) -> future<> {
        auto& cf = e.local_db().find_column_family(ks_name, table_name);
        auto cf_dir = table_dir(cf).native();
        auto id = cf.schema()->id();
        co_await replica::database::flush_table_on_all_shards(e.db(), ks_name, table_name);
        using held_sstables = foreign_ptr<lw_shared_ptr<utils::chunked_vector<sstables::shared_sstable>>>;
        auto held = co_await e.db().map([&] (replica::database& db) -> future<held_sstables> {
            auto& cf = db.find_column_family(ks_name, table_name);
            co_return make_foreign(make_lw_shared(co_await cf.take_sstable_set_snapshot()));
        });
        BOOST_REQUIRE(std::ranges::any_of(held, [] (const held_sstables& ssts) { return !ssts->empty(); }));

        co_await replica::database::legacy_drop_table_on_all_shards(e.db(), e.get_system_keyspace(), ks_name, table_name, false);

        auto files_exist = co_await map_reduce(held, [] (held_sstables& ssts) {
            return smp::submit_to(ssts.get_owner_shard(), [&ssts] () -> future<bool> {
                for (auto& sst : *ssts) {
                    for (auto component : {sstables::component_type::TemporaryTOC, sstables::component_type::Data}) {
                        if (!co_await file_exists(fmt::to_string(sst->get_filename(component)))) {
                            co_return false;
                        }
                    }
                }
                co_return true;
            });
        }, true, std::logical_and<bool>());
        BOOST_REQUIRE(files_exist);
        BOOST_REQUIRE(co_await file_exists(cf_dir));

        co_await parallel_for_each(held, [] (held_sstables& ssts) {
            return smp::submit_to(ssts.get_owner_shard(), [&ssts] {
                ssts->clear();
            });
        });
        co_await e.local_db().await_table_directories_unused(ks_name, id);
        BOOST_REQUIRE(!co_await file_exists(cf_dir));
    });
}

// Checks that creating a table with the ID of a dropped table, as restoring
// the schema.cql of a snapshot does, doesn't wait for the removal of the
// storage of the dropped table, which waits until every sstable of the
// dropped table is released. Both tables use the same directory. The removal
// finds the table open again, and leaves the directory to the new table. The
// files of the sstables of the dropped table are removed once they are
// released.
SEASTAR_TEST_CASE(recreate_dropped_table_with_held_sstables) {
    sstring ks_name = "ks";
    sstring table_name = "recreated_table";
    tmpdir data_dir;
    auto cfg = make_shared<db::config>();
    cfg->data_file_directories({data_dir.path().string()}, db::config::config_source::CommandLine);
    cfg->auto_snapshot.set(false);

    co_await do_with_some_data({table_name}, [&] (cql_test_env& e) -> future<> {
        auto& cf = e.local_db().find_column_family(ks_name, table_name);
        auto cf_dir = table_dir(cf).native();
        auto id = cf.schema()->id();
        co_await replica::database::flush_table_on_all_shards(e.db(), ks_name, table_name);
        using held_sstables = foreign_ptr<lw_shared_ptr<utils::chunked_vector<sstables::shared_sstable>>>;
        auto held = co_await e.db().map([&] (replica::database& db) -> future<held_sstables> {
            auto& cf = db.find_column_family(ks_name, table_name);
            co_return make_foreign(make_lw_shared(co_await cf.take_sstable_set_snapshot()));
        });
        BOOST_REQUIRE(std::ranges::any_of(held, [] (const held_sstables& ssts) { return !ssts->empty(); }));
        std::vector<std::string> held_data_files;
        for (auto& ssts : held) {
            auto files = co_await smp::submit_to(ssts.get_owner_shard(), [&ssts] {
                return *ssts | std::views::transform([] (const sstables::shared_sstable& sst) {
                    return fmt::to_string(sst->get_filename(sstables::component_type::Data));
                }) | std::ranges::to<std::vector<std::string>>();
            });
            std::ranges::move(files, std::back_inserter(held_data_files));
        }
        auto held_data_files_exist = [&] () -> future<size_t> {
            co_return co_await map_reduce(held_data_files, [] (const std::string& f) { return file_exists(f); }, size_t(0), std::plus<size_t>());
        };

        co_await e.execute_cql(format("DROP TABLE {}.{}", ks_name, table_name));
        BOOST_REQUIRE(co_await file_exists(cf_dir));
        BOOST_REQUIRE_EQUAL(co_await held_data_files_exist(), held_data_files.size());

        co_await e.execute_cql(format("CREATE TABLE {}.{} (p int PRIMARY KEY) WITH ID = {}", ks_name, table_name, id));
        BOOST_REQUIRE(co_await file_exists(cf_dir));

        co_await parallel_for_each(held, [] (held_sstables& ssts) {
            return smp::submit_to(ssts.get_owner_shard(), [&ssts] {
                ssts->clear();
            });
        });
        // The new table took the storage over, so the last handle of the
        // dropped table doesn't remove the directory.
        // The files of the sstables of the dropped table are removed when the
        // sstables are destroyed, in the background.
        while (co_await held_data_files_exist()) {
            co_await seastar::yield();
        }
        BOOST_REQUIRE(co_await file_exists(cf_dir));

        // The new table can write sstables to its directory.
        co_await e.execute_cql(format("INSERT INTO {}.{} (p) VALUES (1)", ks_name, table_name));
        co_await replica::database::flush_table_on_all_shards(e.db(), ks_name, table_name);
        auto sstables = co_await e.db().map_reduce0([&] (replica::database& db) {
            return db.find_column_family(ks_name, table_name).sstables_count();
        }, size_t(0), std::plus<size_t>());
        BOOST_REQUIRE(sstables > 0);
        BOOST_REQUIRE(co_await file_exists(cf_dir));
    }, false, cfg);
}

// Checks that clear_snapshot() leaves the directory of a dropped table while
// sstables of the table are still referenced, also when the drop failed after
// truncate, so that no removal of the storage of the table is pending.
SEASTAR_TEST_CASE(clear_snapshot_of_failed_drop_with_held_sstables) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    testlog.debug("Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).\n");
    co_return;
#endif
    sstring ks_name = "ks";
    sstring table_name = "failed_drop_table";
    tmpdir data_dir;
    auto cfg = make_shared<db::config>();
    cfg->data_file_directories({data_dir.path().string()}, db::config::config_source::CommandLine);
    cfg->auto_snapshot.set(false);

    co_await do_with_some_data({table_name}, [&] (cql_test_env& e) -> future<> {
        auto& cf = e.local_db().find_column_family(ks_name, table_name);
        auto cf_dir = table_dir(cf).native();
        auto id = cf.schema()->id();
        co_await replica::database::flush_table_on_all_shards(e.db(), ks_name, table_name);
        using held_sstables = foreign_ptr<lw_shared_ptr<utils::chunked_vector<sstables::shared_sstable>>>;
        auto held = co_await e.db().map([&] (replica::database& db) -> future<held_sstables> {
            auto& cf = db.find_column_family(ks_name, table_name);
            co_return make_foreign(make_lw_shared(co_await cf.take_sstable_set_snapshot()));
        });
        BOOST_REQUIRE(std::ranges::any_of(held, [] (const held_sstables& ssts) { return !ssts->empty(); }));

        utils::get_local_injector().enable("cleanup_drop_table_fail", true);
        auto dropped = co_await coroutine::as_future(replica::database::legacy_drop_table_on_all_shards(e.db(), e.get_system_keyspace(), ks_name, table_name, false));
        BOOST_REQUIRE(dropped.failed());
        dropped.ignore_ready_future();

        co_await e.local_db().clear_snapshot("", {ks_name}, table_name);
        BOOST_REQUIRE(co_await file_exists(cf_dir));
        // Truncate deleted the held sstables, but their files stay until they
        // are released.
        auto files_exist = co_await map_reduce(held, [] (held_sstables& ssts) {
            return smp::submit_to(ssts.get_owner_shard(), [&ssts] () -> future<bool> {
                for (auto& sst : *ssts) {
                    for (auto component : {sstables::component_type::TemporaryTOC, sstables::component_type::Data}) {
                        if (!co_await file_exists(fmt::to_string(sst->get_filename(component)))) {
                            co_return false;
                        }
                    }
                }
                co_return true;
            });
        }, true, std::logical_and<bool>());
        BOOST_REQUIRE(files_exist);

        co_await parallel_for_each(held, [] (held_sstables& ssts) {
            return smp::submit_to(ssts.get_owner_shard(), [&ssts] {
                ssts->clear();
            });
        });
        co_await e.local_db().await_table_directories_unused(ks_name, id);
        // The drop failed, so the storage is not marked as dropped, and its
        // last user left the directory.
        BOOST_REQUIRE(co_await file_exists(cf_dir));
        co_await e.local_db().clear_snapshot("", {ks_name}, table_name);
        BOOST_REQUIRE(!co_await file_exists(cf_dir));
    }, false, cfg);
}

// Checks that clear_snapshot() leaves the directory of a table that is
// dropped but not stopped yet, and that the table can still flush. Drop table
// removes the table from the metadata before it truncates and stops it, and
// clear_snapshot() sees the table as dropped from then on.
SEASTAR_TEST_CASE(clear_snapshot_during_drop_table_cleanup) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    testlog.debug("Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).\n");
    co_return;
#endif
    sstring ks_name = "ks";
    sstring table_name = "dropped_running_table";
    tmpdir data_dir;
    auto cfg = make_shared<db::config>();
    cfg->data_file_directories({data_dir.path().string()}, db::config::config_source::CommandLine);
    cfg->auto_snapshot.set(false);

    co_await do_with_some_data({table_name}, [&] (cql_test_env& e) -> future<> {
        auto& cf = e.local_db().find_column_family(ks_name, table_name);
        auto cf_dir = table_dir(cf).native();
        auto id = cf.schema()->id();
        // The table is not found by name once it is dropped, so hold it.
        auto tables = co_await e.db().map([&] (replica::database& db) {
            return make_foreign(db.find_column_family(ks_name, table_name).shared_from_this());
        });

        static constexpr auto injection = "cleanup_drop_table_wait";
        utils::get_local_injector().enable(injection);
        auto dropped = replica::database::legacy_drop_table_on_all_shards(e.db(), e.get_system_keyspace(), ks_name, table_name, false);
        while (utils::get_local_injector().enter_count(injection) == 0) {
            co_await seastar::yield();
        }
        // The table is dropped from the metadata, but still running.
        BOOST_REQUIRE_THROW(e.local_db().find_column_family(ks_name, table_name), data_dictionary::no_such_column_family);
        co_await e.local_db().clear_snapshot("", {ks_name}, table_name);
        BOOST_REQUIRE(co_await file_exists(cf_dir));

        // do_with_some_data() wrote rows that are not flushed yet.
        co_await parallel_for_each(tables, [] (auto& t) {
            return smp::submit_to(t.get_owner_shard(), [&t] { return t->flush(); });
        });
        auto sstables = co_await map_reduce(tables, [] (auto& t) {
            return smp::submit_to(t.get_owner_shard(), [&t] { return t->sstables_count(); });
        }, size_t(0), std::plus<size_t>());
        BOOST_REQUIRE(sstables > 0);
        BOOST_REQUIRE(co_await file_exists(cf_dir));

        utils::get_local_injector().receive_message(injection);
        co_await std::move(dropped);
        utils::get_local_injector().disable(injection);
        tables.clear();
        co_await e.local_db().await_table_directories_unused(ks_name, id);
        BOOST_REQUIRE(!co_await file_exists(cf_dir));
    }, false, cfg);
}

// Checks that creating a table with the ID of a dropped table, but under
// another name, creates the directory of the new table, even if sstables of
// the dropped table are still held. The two tables have different
// directories, since the name of the directory contains the name of the
// table. The directory of the dropped table is removed once its sstables are
// released.
SEASTAR_TEST_CASE(recreate_dropped_table_under_another_name_with_held_sstables) {
    sstring ks_name = "ks";
    sstring old_name = "renamed_table_old";
    sstring new_name = "renamed_table_new";
    tmpdir data_dir;
    auto cfg = make_shared<db::config>();
    cfg->data_file_directories({data_dir.path().string()}, db::config::config_source::CommandLine);
    cfg->auto_snapshot.set(false);

    co_await do_with_some_data({old_name}, [&] (cql_test_env& e) -> future<> {
        auto& cf = e.local_db().find_column_family(ks_name, old_name);
        auto old_dir = table_dir(cf);
        auto id = cf.schema()->id();
        co_await replica::database::flush_table_on_all_shards(e.db(), ks_name, old_name);
        using held_sstables = foreign_ptr<lw_shared_ptr<utils::chunked_vector<sstables::shared_sstable>>>;
        auto held = co_await e.db().map([&] (replica::database& db) -> future<held_sstables> {
            auto& cf = db.find_column_family(ks_name, old_name);
            co_return make_foreign(make_lw_shared(co_await cf.take_sstable_set_snapshot()));
        });
        BOOST_REQUIRE(std::ranges::any_of(held, [] (const held_sstables& ssts) { return !ssts->empty(); }));

        co_await e.execute_cql(format("DROP TABLE {}.{}", ks_name, old_name));
        BOOST_REQUIRE(co_await file_exists(old_dir.native()));

        co_await e.execute_cql(format("CREATE TABLE {}.{} (p int PRIMARY KEY) WITH ID = {}", ks_name, new_name, id));
        auto new_dir = table_dir(e.local_db().find_column_family(ks_name, new_name));
        BOOST_REQUIRE_NE(new_dir, old_dir);
        BOOST_REQUIRE(co_await file_exists(new_dir.native()));

        // The new table can write sstables to its directory.
        co_await e.execute_cql(format("INSERT INTO {}.{} (p) VALUES (1)", ks_name, new_name));
        co_await replica::database::flush_table_on_all_shards(e.db(), ks_name, new_name);
        auto sstables = co_await e.db().map_reduce0([&] (replica::database& db) {
            return db.find_column_family(ks_name, new_name).sstables_count();
        }, size_t(0), std::plus<size_t>());
        BOOST_REQUIRE(sstables > 0);

        // The last handle of the dropped table removes its directory, in
        // the background, and leaves the directory of the new table.
        co_await parallel_for_each(held, [] (held_sstables& ssts) {
            return smp::submit_to(ssts.get_owner_shard(), [&ssts] {
                ssts->clear();
            });
        });
        co_await seastar::async([&] {
            BOOST_REQUIRE(eventually_true([&] { return !file_exists(old_dir.native()).get(); }));
        });
        BOOST_REQUIRE(co_await file_exists(new_dir.native()));
    }, false, cfg);
}

SEASTAR_TEST_CASE(mutation_dump_generated_schema_deterministic_id_version) {
    simple_schema s;
    auto os1 = replica::mutation_dump::generate_output_schema_from_underlying_schema(s.schema());
    auto os2 = replica::mutation_dump::generate_output_schema_from_underlying_schema(s.schema());

    BOOST_REQUIRE_EQUAL(os1->id(), os2->id());
    BOOST_REQUIRE_EQUAL(os1->version(), os2->version());

    return make_ready_future<>();
}

// Checks that creating a table with the ID of a dropped table waits for a
// removal of the storage of the dropped table that already found the storage
// unused. Otherwise the removal could remove the directory of the new table.
SEASTAR_TEST_CASE(recreate_dropped_table_during_storage_removal) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    testlog.debug("Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).\n");
    co_return;
#endif
    sstring ks_name = "ks";
    sstring table_name = "recreated_during_removal";
    tmpdir data_dir;
    auto cfg = make_shared<db::config>();
    cfg->data_file_directories({data_dir.path().string()}, db::config::config_source::CommandLine);
    cfg->auto_snapshot.set(false);

    co_await do_with_some_data({table_name}, [&] (cql_test_env& e) -> future<> {
        auto& cf = e.local_db().find_column_family(ks_name, table_name);
        auto cf_dir = table_dir(cf).native();
        auto id = cf.schema()->id();
        // Held sstables keep the storage in use past the drop, so that their
        // release removes the directory, in the background.
        co_await replica::database::flush_table_on_all_shards(e.db(), ks_name, table_name);
        using held_sstables = foreign_ptr<lw_shared_ptr<utils::chunked_vector<sstables::shared_sstable>>>;
        auto held = co_await e.db().map([&] (replica::database& db) -> future<held_sstables> {
            auto& cf = db.find_column_family(ks_name, table_name);
            co_return make_foreign(make_lw_shared(co_await cf.take_sstable_set_snapshot()));
        });
        BOOST_REQUIRE(std::ranges::any_of(held, [] (const held_sstables& ssts) { return !ssts->empty(); }));

        co_await e.execute_cql(format("DROP TABLE {}.{}", ks_name, table_name));
        BOOST_REQUIRE(co_await file_exists(cf_dir));

        static constexpr auto injection = "storage_manager_remove_table_directories_wait";
        utils::get_local_injector().enable(injection);
        co_await parallel_for_each(held, [] (held_sstables& ssts) {
            return smp::submit_to(ssts.get_owner_shard(), [&ssts] {
                ssts->clear();
            });
        });
        while (utils::get_local_injector().enter_count(injection) == 0) {
            co_await seastar::yield();
        }

        // The injection is entered right before the create waits for the
        // removal.
        static constexpr auto acquire_injection = "storage_manager_acquire_table_directories";
        utils::get_local_injector().enable(acquire_injection);
        auto created = e.execute_cql(format("CREATE TABLE {}.{} (p int PRIMARY KEY) WITH ID = {}", ks_name, table_name, id));
        while (utils::get_local_injector().enter_count(acquire_injection) == 0) {
            co_await seastar::yield();
        }
        utils::get_local_injector().disable(acquire_injection);
        BOOST_REQUIRE(!created.available());
        BOOST_REQUIRE(!co_await e.db().map_reduce0([id] (replica::database& db) { return db.column_family_exists(id); }, false, std::logical_or<bool>()));

        utils::get_local_injector().receive_message(injection);
        co_await std::move(created);
        utils::get_local_injector().disable(injection);
        BOOST_REQUIRE(co_await file_exists(cf_dir));

        co_await e.execute_cql(format("INSERT INTO {}.{} (p) VALUES (1)", ks_name, table_name));
        co_await replica::database::flush_table_on_all_shards(e.db(), ks_name, table_name);
        auto sstables = co_await e.db().map_reduce0([&] (replica::database& db) {
            return db.find_column_family(ks_name, table_name).sstables_count();
        }, size_t(0), std::plus<size_t>());
        BOOST_REQUIRE(sstables > 0);
        BOOST_REQUIRE(co_await file_exists(cf_dir));
    }, false, cfg);
}

SEASTAR_TEST_CASE(enable_drained_compaction_manager) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.db().invoke_on_all([] (replica::database& db) -> future<> {
            auto& cm = db.get_compaction_manager();
            co_await cm.drain();
            cm.enable();
        }).get();
    });
}

SEASTAR_TEST_CASE(test_drop_quarantined_sstables) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("create table cf (p text PRIMARY KEY, c int)").get();
        for (int i = 0; i < 100; i++) {
            e.execute_cql(format("insert into cf (p, c) values ('key{}', {})", i * i, i)).get();
            e.db().invoke_on_all([] (replica::database& db) {
                auto& cf = db.find_column_family("ks", "cf");
                return cf.flush();
            }).get();
        }

        auto initial_sstable_count = e.db().map_reduce0(
            [] (replica::database& db) -> future<size_t> {
                auto& cf = db.find_column_family("ks", "cf");
                co_return cf.sstables_count();
            },
            0,
            std::plus<size_t>{}
        ).get();
        BOOST_REQUIRE_GT(initial_sstable_count, 0);

        auto quarantined_count = e.db().map_reduce0(
            [] (replica::database& _db) -> future<size_t> {
                auto& cf = _db.find_column_family("ks", "cf");
                size_t quarantined_on_shard = 0;
                auto& cm = cf.get_compaction_manager();
                co_await cf.parallel_foreach_compaction_group_view([&] (compaction::compaction_group_view& ts) -> future<> {
                    return cm.run_with_compaction_disabled(ts, [&] () -> future<> {
                        auto sstables = co_await in_strategy_sstables(ts);
                        if (sstables.empty()) {
                            co_return;
                        }
                        auto quarantine_n = 1 + tests::random::get_int<size_t>(sstables.size() / 5);
                        quarantined_on_shard += quarantine_n;
                        for (size_t i = 0; i < quarantine_n; i++) {
                            co_await sstables[i]->change_state(sstables::sstable_state::quarantine);
                        }
                    });
                });
                co_return quarantined_on_shard;
            },
            size_t(0),
            std::plus<size_t>{}
        ).get();
        BOOST_REQUIRE_GT(quarantined_count, 0);

        e.db().invoke_on_all([] (replica::database& db) {
            auto& cf = db.find_column_family("ks", "cf");
            return cf.drop_quarantined_sstables();
        }).get();

        auto remaining_quarantined = e.db().map_reduce0(
            [] (replica::database& db) -> future<size_t> {
                auto& cf = db.find_column_family("ks", "cf");
                auto& sstables = *cf.get_sstables();
                co_return std::count_if(sstables.begin(), sstables.end(), [] (shared_sstable sst) {
                    return sst->is_quarantined();
                });
            },
            size_t(0),
            std::plus<size_t>{}
        ).get();
        BOOST_REQUIRE_EQUAL(remaining_quarantined, 0);
    });
}

SEASTAR_THREAD_TEST_CASE(test_tombstone_gc_state_snapshot) {
    auto table_gc_mode_timeout = schema_builder(this_smp_shard_count(), "test", "table_gc_mode_timeout")
            .with_column("pk", utf8_type, column_kind::partition_key)
            .with_tombstone_gc_options(tombstone_gc_options({ {"mode", "timeout"} }))
            .set_gc_grace_seconds(10)
            .build();
    auto table_gc_mode_disabled = schema_builder(this_smp_shard_count(), "test", "table_gc_mode_disabled")
            .with_column("pk", utf8_type, column_kind::partition_key)
            .with_tombstone_gc_options(tombstone_gc_options({ {"mode", "disabled"} }))
            .build();
    auto table_gc_mode_immediate = schema_builder(this_smp_shard_count(), "test", "table_gc_mode_immediate")
            .with_column("pk", utf8_type, column_kind::partition_key)
            .with_tombstone_gc_options(tombstone_gc_options({ {"mode", "immediate"} }))
            .build();
    auto table_gc_mode_repair1 = schema_builder(this_smp_shard_count(), "test", "table_gc_mode_repair1")
            .with_column("pk", utf8_type, column_kind::partition_key)
            .with_tombstone_gc_options(tombstone_gc_options({ {"mode", "repair"}, {"propagation_delay_in_seconds", "188"} }))
            .build();
    auto table_gc_mode_repair2 = schema_builder(this_smp_shard_count(), "test", "table_gc_mode_repair2")
            .with_column("pk", utf8_type, column_kind::partition_key)
            .with_tombstone_gc_options(tombstone_gc_options({ {"mode", "repair"}, {"propagation_delay_in_seconds", "288"} }))
            .build();
    auto table_gc_mode_repair3 = schema_builder(this_smp_shard_count(), "test", "table_gc_mode_repair3")
            .with_column("pk", utf8_type, column_kind::partition_key)
            .with_tombstone_gc_options(tombstone_gc_options({ {"mode", "repair"}, {"propagation_delay_in_seconds", "388"} }))
            .build();

    schema_builder::register_schema_initializer([] (schema_builder& builder) {
        if (builder.ks_name() == "test" && builder.cf_name() == "table_gc_mode_group0") {
            builder.set_is_group0_table();
        }
    });
    auto table_gc_mode_group0 = schema_builder(this_smp_shard_count(), "test", "table_gc_mode_group0")
            .with_column("pk", utf8_type, column_kind::partition_key)
            .build();

    BOOST_REQUIRE(table_gc_mode_group0->static_props().is_group0_table);

    // One pk to rule them all, all schemas have the same partition key, so we
    // can reuse a single key for this test.
    const auto pk = partition_key::from_single_value(*table_gc_mode_timeout, utf8_type->decompose(data_value("pk")));
    const auto dk = dht::decorate_key(*table_gc_mode_timeout, pk);

    const auto repair_range = dht::token_range::make(dht::first_token(), dk.token());

    shared_tombstone_gc_state shared_state;

    const auto first_repair_time = gc_clock::now() - gc_clock::duration(std::chrono::hours(6));

    shared_state.update_repair_time(table_gc_mode_repair1->id(), repair_range, first_repair_time);
    shared_state.update_repair_time(table_gc_mode_repair2->id(), repair_range, first_repair_time);

    shared_state.update_group0_refresh_time(first_repair_time);

    const auto snapshot_time = gc_clock::now();
    const auto snapshot = tombstone_gc_state(shared_state).with_commitlog_check_disabled().snapshot(snapshot_time);
    // Disabling the commitlog check on a snapshot must keep it a snapshot, owning its frozen state.
    const auto snapshot_commitlog_check_disabled = tombstone_gc_state(shared_state).snapshot(snapshot_time).with_commitlog_check_disabled();

    // Advance gc clock and change the gc state to simulate a later point in time.
    // Then check that gc-before against the shared-state yields the current
    // state, while gc-before against the snapshot yields the before state.

    const auto now = gc_clock::now() + gc_clock::duration(std::chrono::hours(6));
    const auto gc_state = tombstone_gc_state(shared_state).with_commitlog_check_disabled();

    const auto second_repair_time = gc_clock::now() + gc_clock::duration(std::chrono::hours(3));

    shared_state.update_repair_time(table_gc_mode_repair1->id(), repair_range, second_repair_time);
    shared_state.drop_repair_history_for_table(table_gc_mode_repair2->id());
    shared_state.update_repair_time(table_gc_mode_repair3->id(), repair_range, second_repair_time);

    shared_state.update_group0_refresh_time(second_repair_time);

    BOOST_REQUIRE_EQUAL(gc_state.get_gc_before_for_key(table_gc_mode_timeout, dk, now), now - table_gc_mode_timeout->gc_grace_seconds());
    BOOST_REQUIRE_EQUAL(snapshot.get_gc_before_for_key(table_gc_mode_timeout, dk, now), snapshot_time - table_gc_mode_timeout->gc_grace_seconds());

    BOOST_REQUIRE_EQUAL(gc_state.get_gc_before_for_key(table_gc_mode_disabled, dk, now), gc_clock::time_point::min());
    BOOST_REQUIRE_EQUAL(snapshot.get_gc_before_for_key(table_gc_mode_disabled, dk, now), gc_clock::time_point::min());

    BOOST_REQUIRE_EQUAL(gc_state.get_gc_before_for_key(table_gc_mode_immediate, dk, now), now);
    BOOST_REQUIRE_EQUAL(snapshot.get_gc_before_for_key(table_gc_mode_immediate, dk, now), snapshot_time);

    BOOST_REQUIRE_EQUAL(gc_state.get_gc_before_for_key(table_gc_mode_repair1, dk, now), second_repair_time - table_gc_mode_repair1->tombstone_gc_options().propagation_delay_in_seconds());
    BOOST_REQUIRE_EQUAL(gc_state.get_gc_before_for_key(table_gc_mode_repair2, dk, now), gc_clock::time_point::min());
    BOOST_REQUIRE_EQUAL(gc_state.get_gc_before_for_key(table_gc_mode_repair3, dk, now), second_repair_time - table_gc_mode_repair3->tombstone_gc_options().propagation_delay_in_seconds());
    BOOST_REQUIRE_EQUAL(snapshot.get_gc_before_for_key(table_gc_mode_repair1, dk, now), first_repair_time - table_gc_mode_repair1->tombstone_gc_options().propagation_delay_in_seconds());
    BOOST_REQUIRE_EQUAL(snapshot.get_gc_before_for_key(table_gc_mode_repair2, dk, now), first_repair_time - table_gc_mode_repair2->tombstone_gc_options().propagation_delay_in_seconds());
    BOOST_REQUIRE_EQUAL(snapshot.get_gc_before_for_key(table_gc_mode_repair3, dk, now), gc_clock::time_point::min());

    BOOST_REQUIRE_EQUAL(gc_state.get_gc_before_for_key(table_gc_mode_group0, dk, now), second_repair_time);
    BOOST_REQUIRE_EQUAL(snapshot.get_gc_before_for_key(table_gc_mode_group0, dk, now), first_repair_time);

    // The range variant is frozen the same way.
    const auto snapshot_range_result = snapshot.get_gc_before_for_range(table_gc_mode_repair1, repair_range, now);
    BOOST_REQUIRE_EQUAL(snapshot_range_result.min_gc_before, first_repair_time - table_gc_mode_repair1->tombstone_gc_options().propagation_delay_in_seconds());
    BOOST_REQUIRE_EQUAL(snapshot_range_result.max_gc_before, first_repair_time - table_gc_mode_repair1->tombstone_gc_options().propagation_delay_in_seconds());
    BOOST_REQUIRE_EQUAL(snapshot.get_gc_before_for_range(table_gc_mode_immediate, repair_range, now).min_gc_before, snapshot_time);

    BOOST_REQUIRE(!snapshot_commitlog_check_disabled.is_commitlog_check_enabled());
    BOOST_REQUIRE_EQUAL(snapshot_commitlog_check_disabled.get_gc_before_for_key(table_gc_mode_immediate, dk, now), snapshot_time);
    BOOST_REQUIRE_EQUAL(snapshot_commitlog_check_disabled.get_gc_before_for_key(table_gc_mode_repair1, dk, now), first_repair_time - table_gc_mode_repair1->tombstone_gc_options().propagation_delay_in_seconds());
    BOOST_REQUIRE_EQUAL(snapshot_commitlog_check_disabled.get_gc_before_for_key(table_gc_mode_repair3, dk, now), gc_clock::time_point::min());

    // A snapshot of a snapshot answers like the original.
    const auto snapshot_of_snapshot = snapshot.snapshot(now);
    BOOST_REQUIRE_EQUAL(snapshot_of_snapshot.get_gc_before_for_key(table_gc_mode_immediate, dk, now), snapshot_time);
    BOOST_REQUIRE_EQUAL(snapshot_of_snapshot.get_gc_before_for_key(table_gc_mode_repair1, dk, now), first_repair_time - table_gc_mode_repair1->tombstone_gc_options().propagation_delay_in_seconds());
}

SEASTAR_THREAD_TEST_CASE(test_tombstone_gc_state_snapshot_rf_one_tables) {
    auto table_gc_mode_repair1 = schema_builder(this_smp_shard_count(), "test", "table_gc_mode_repair1")
            .with_column("pk", utf8_type, column_kind::partition_key)
            .with_tombstone_gc_options(tombstone_gc_options({ {"mode", "repair"}, {"propagation_delay_in_seconds", "188"} }))
            .build();

    auto table_gc_mode_repair2 = schema_builder(this_smp_shard_count(), "test", "table_gc_mode_repair2")
            .with_column("pk", utf8_type, column_kind::partition_key)
            .with_tombstone_gc_options(tombstone_gc_options({ {"mode", "repair"}, {"propagation_delay_in_seconds", "188"} }))
            .build();

    // One pk to rule them all, all schemas have the same partition key, so we
    // can reuse a single key for this test.
    const auto pk = partition_key::from_single_value(*table_gc_mode_repair1, utf8_type->decompose(data_value("pk")));
    const auto dk = dht::decorate_key(*table_gc_mode_repair1, pk);

    shared_tombstone_gc_state shared_state;
    shared_state.set_table_rf_one(table_gc_mode_repair1->id());

    const auto now = gc_clock::now();
    const auto gc_state = tombstone_gc_state(shared_state).with_commitlog_check_disabled();

    BOOST_REQUIRE_EQUAL(gc_state.get_gc_before_for_key(table_gc_mode_repair1, dk, now), now);
    BOOST_REQUIRE_EQUAL(gc_state.get_gc_before_for_key(table_gc_mode_repair2, dk, now), gc_clock::time_point::min());

    const auto snapshot_time = now - gc_clock::duration(std::chrono::hours(1));
    const auto snapshot = gc_state.snapshot(snapshot_time);

    BOOST_REQUIRE_EQUAL(gc_state.get_gc_before_for_key(table_gc_mode_repair1, dk, now), now);
    BOOST_REQUIRE_EQUAL(gc_state.get_gc_before_for_key(table_gc_mode_repair2, dk, now), gc_clock::time_point::min());

    BOOST_REQUIRE_EQUAL(snapshot.get_gc_before_for_key(table_gc_mode_repair1, dk, now), snapshot_time);
    BOOST_REQUIRE_EQUAL(snapshot.get_gc_before_for_key(table_gc_mode_repair2, dk, now), gc_clock::time_point::min());

    shared_state.set_table_rf_n(table_gc_mode_repair1->id());
    shared_state.set_table_rf_one(table_gc_mode_repair2->id());

    BOOST_REQUIRE_EQUAL(gc_state.get_gc_before_for_key(table_gc_mode_repair1, dk, now), gc_clock::time_point::min());
    BOOST_REQUIRE_EQUAL(gc_state.get_gc_before_for_key(table_gc_mode_repair2, dk, now), now);

    BOOST_REQUIRE_EQUAL(snapshot.get_gc_before_for_key(table_gc_mode_repair1, dk, now), snapshot_time);
    BOOST_REQUIRE_EQUAL(snapshot.get_gc_before_for_key(table_gc_mode_repair2, dk, now), gc_clock::time_point::min());

    // is_gc_before_repair_based() follows the snapshot too.
    BOOST_REQUIRE(gc_state.is_gc_before_repair_based(*table_gc_mode_repair1));
    BOOST_REQUIRE(!gc_state.is_gc_before_repair_based(*table_gc_mode_repair2));
    BOOST_REQUIRE(!snapshot.is_gc_before_repair_based(*table_gc_mode_repair1));
    BOOST_REQUIRE(snapshot.is_gc_before_repair_based(*table_gc_mode_repair2));
}

SEASTAR_THREAD_TEST_CASE(test_tombstone_gc_state_views_being_built) {
    auto base = schema_builder(this_smp_shard_count(), "test", "base")
            .with_column("pk", utf8_type, column_kind::partition_key)
            .with_column("v", utf8_type)
            .build();
    auto make_view = [&] (const char* name, tombstone_gc_options opts) {
        return schema_builder(this_smp_shard_count(), "test", name)
                .with_column("v", utf8_type, column_kind::partition_key)
                .with_column("pk", utf8_type, column_kind::clustering_key)
                .with_view_info(base, false, "pk IS NOT NULL AND v IS NOT NULL")
                .with_tombstone_gc_options(std::move(opts))
                .build();
    };
    auto view_gc_mode_timeout = make_view("view_gc_mode_timeout", tombstone_gc_options({ {"mode", "timeout"} }));
    auto view_gc_mode_immediate = make_view("view_gc_mode_immediate", tombstone_gc_options({ {"mode", "immediate"} }));
    auto view_gc_mode_repair = make_view("view_gc_mode_repair", tombstone_gc_options({ {"mode", "repair"} }));
    auto view_built = make_view("view_built", tombstone_gc_options({ {"mode", "immediate"} }));

    const auto pk = partition_key::from_single_value(*view_gc_mode_timeout, utf8_type->decompose(data_value("v")));
    const auto dk = dht::decorate_key(*view_gc_mode_timeout, pk);
    const auto range = dht::token_range::make(dht::first_token(), dk.token());

    shared_tombstone_gc_state shared_state;
    shared_state.set_table_rf_one(view_gc_mode_repair->id());

    const auto now = gc_clock::now();
    const auto gc_state = tombstone_gc_state(shared_state).with_commitlog_check_disabled();

    // No view is known to be built: every view counts as being built, tables are not affected.
    BOOST_REQUIRE_EQUAL(gc_state.get_gc_before_for_key(view_built, dk, now), gc_clock::time_point::min());
    BOOST_REQUIRE_EQUAL(gc_state.get_gc_before_for_key(base, dk, now), now - base->gc_grace_seconds());

    shared_state.set_built_views({view_built->id()});
    const auto snapshot = gc_state.snapshot();

    for (const auto& view : {view_gc_mode_timeout, view_gc_mode_immediate, view_gc_mode_repair}) {
        BOOST_REQUIRE_EQUAL(gc_state.get_gc_before_for_key(view, dk, now), gc_clock::time_point::min());
        const auto res = gc_state.get_gc_before_for_range(view, range, now);
        BOOST_REQUIRE_EQUAL(res.min_gc_before, gc_clock::time_point::min());
        BOOST_REQUIRE_EQUAL(res.max_gc_before, gc_clock::time_point::min());
        BOOST_REQUIRE(res.knows_entire_range);
        BOOST_REQUIRE_EQUAL(snapshot.get_gc_before_for_key(view, dk, now), gc_clock::time_point::min());
    }
    BOOST_REQUIRE_EQUAL(gc_state.get_gc_before_for_key(view_built, dk, now), now);

    // The snapshot answers for a view that was built when it was taken.
    BOOST_REQUIRE_NE(snapshot.get_gc_before_for_key(view_built, dk, now), gc_clock::time_point::min());
    BOOST_REQUIRE_NE(snapshot.get_gc_before_for_key(base, dk, now), gc_clock::time_point::min());

    // The build finished on every node: gc resumes.
    shared_state.set_built_views({view_built->id(), view_gc_mode_timeout->id(), view_gc_mode_immediate->id(), view_gc_mode_repair->id()});
    BOOST_REQUIRE_EQUAL(gc_state.get_gc_before_for_key(view_gc_mode_timeout, dk, now), now - view_gc_mode_timeout->gc_grace_seconds());
    BOOST_REQUIRE_EQUAL(gc_state.get_gc_before_for_key(view_gc_mode_immediate, dk, now), now);
    BOOST_REQUIRE_EQUAL(gc_state.get_gc_before_for_key(view_gc_mode_repair, dk, now), now);
    BOOST_REQUIRE_NE(gc_state.snapshot().get_gc_before_for_key(view_gc_mode_immediate, dk, now), gc_clock::time_point::min());

    // The builds ran while the memtable of the older snapshot was filling. It may
    // hold their rows with old timestamps, so that snapshot keeps their tombstones.
    for (const auto& view : {view_gc_mode_timeout, view_gc_mode_immediate, view_gc_mode_repair}) {
        BOOST_REQUIRE_EQUAL(snapshot.get_gc_before_for_key(view, dk, now), gc_clock::time_point::min());
    }
    BOOST_REQUIRE_NE(snapshot.get_gc_before_for_key(view_built, dk, now), gc_clock::time_point::min());
    BOOST_REQUIRE_NE(snapshot.get_gc_before_for_key(base, dk, now), gc_clock::time_point::min());
}

SEASTAR_TEST_CASE(test_max_purgeable_combine) {
    const gc_clock::time_point t_pre_treshold = gc_clock::now();
    const gc_clock::time_point t1 = t_pre_treshold + std::chrono::seconds(10);
    const gc_clock::time_point t2 = t1 + std::chrono::seconds(10);
    const gc_clock::time_point t_post_treshold = t2 + std::chrono::seconds(10);

    auto check_tombstone = [] (const max_purgeable& mp, const max_purgeable& combined, tombstone t, bool expected_can_purge, std::source_location loc = std::source_location::current()) {
        testlog.trace("check_tombstone({}, {}, {}, {}) @ {}:{}", mp, combined, t, expected_can_purge, loc.file_name(), loc.line());
        BOOST_REQUIRE_EQUAL(expected_can_purge, mp.can_purge(t).can_purge);
        if (!expected_can_purge) {
            // The combined max_purgeable can be weaker than this input, if
            // the other input had no expiry threshold.
            BOOST_REQUIRE(!combined.can_purge(t).can_purge);
        }
    };
    auto check_tombstones = [&] (const max_purgeable& mp, const max_purgeable& combined) {
        if (mp) {
            check_tombstone(mp, combined, {mp.timestamp() - 1, t_post_treshold}, true);
            check_tombstone(mp, combined, {mp.timestamp() + 1, t_post_treshold}, false);
            if (mp.expiry_threshold()) {
                check_tombstone(mp, combined, {mp.timestamp() - 1, t_pre_treshold}, true);
                check_tombstone(mp, combined, {mp.timestamp() + 1, t_pre_treshold}, true);
            }
        } else {
            check_tombstone(mp, combined, {1, t_post_treshold}, true);
        }
    };

    auto check = [&] (const max_purgeable& a, const max_purgeable& b, const max_purgeable& expected, std::source_location loc = std::source_location::current()) {
        auto combined = a;
        combined.combine(b);

        testlog.debug("combine({}, {}) => {} == {} @ {}:{}", a, b, combined, expected, loc.file_name(), loc.line());

        BOOST_REQUIRE(a || b);
        BOOST_REQUIRE_EQUAL(combined, expected);

        check_tombstones(a, combined);
        check_tombstones(b, combined);
    };

    check({}, max_purgeable{100}, max_purgeable{100});
    check(max_purgeable{100}, {}, max_purgeable{100});
    check(max_purgeable{10}, max_purgeable{100}, max_purgeable{10});

    const auto ts_mt = max_purgeable::timestamp_source::memtable_possibly_shadowing_data;
    const auto ts_sst = max_purgeable::timestamp_source::other_sstables_possibly_shadowing_data;

    check({}, max_purgeable{100, ts_mt}, max_purgeable{100, ts_mt});
    check(max_purgeable{100, ts_mt}, {}, max_purgeable{100, ts_mt});
    check(max_purgeable{10, ts_sst}, max_purgeable{100, ts_mt}, max_purgeable{10, ts_sst});

    check({}, max_purgeable{100, t1, ts_mt}, max_purgeable{100, t1, ts_mt});
    check(max_purgeable{10, ts_mt}, max_purgeable{100, t1, ts_sst}, max_purgeable{10, ts_mt});
    check(max_purgeable{100, ts_mt}, max_purgeable{10, t1, ts_sst}, max_purgeable{10, ts_sst});
    check(max_purgeable{10, t1, ts_mt}, max_purgeable{100, t2, ts_sst}, max_purgeable{10, t1, ts_mt});
    check(max_purgeable{100, t1, ts_mt}, max_purgeable{10, t2, ts_sst}, max_purgeable{10, t1, ts_sst});

    return make_ready_future<>();
}

SEASTAR_TEST_CASE(test_max_purgeable_can_purge) {
    const gc_clock::time_point t_pre_treshold = gc_clock::now();
    const gc_clock::time_point t1 = t_pre_treshold + std::chrono::seconds(10);
    const gc_clock::time_point t_post_treshold = t1 + std::chrono::seconds(10);

    const auto ts_mt = max_purgeable::timestamp_source::memtable_possibly_shadowing_data;
    const auto ts_sst = max_purgeable::timestamp_source::other_sstables_possibly_shadowing_data;

    auto check = [] (const max_purgeable& mp, tombstone t, bool expected_can_gc) {
        const auto res = mp.can_purge(t);
        BOOST_REQUIRE_EQUAL(res.can_purge, expected_can_gc);
        BOOST_REQUIRE_EQUAL(res.timestamp_source, mp.source());
    };

    check({}, {100, t1}, true);

    check(max_purgeable{10, ts_mt}, tombstone{100, t_post_treshold}, false);
    check(max_purgeable{100, ts_sst}, tombstone{100, t_post_treshold}, false);
    check(max_purgeable{200, ts_sst}, tombstone{100, t_post_treshold}, true);

    check(max_purgeable{10, t1, ts_sst}, tombstone{100, t_post_treshold}, false);
    check(max_purgeable{100, t1, ts_sst}, tombstone{100, t_post_treshold}, false);
    check(max_purgeable{200, t1, ts_sst}, tombstone{100, t_post_treshold}, true);

    check(max_purgeable{10, t1, ts_sst}, tombstone{100, t_pre_treshold}, true);
    check(max_purgeable{100, t1, ts_sst}, tombstone{100, t_pre_treshold}, true);
    check(max_purgeable{200, t1, ts_sst}, tombstone{100, t_pre_treshold}, true);

    return make_ready_future<>();
}

SEASTAR_TEST_CASE(test_query_tombstone_gc) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        const auto keyspace_name = get_name();
        const auto table_name = "tbl";

        // Can use tablets and RF=1 after #21623 is fixed.
        env.execute_cql(std::format("CREATE KEYSPACE {} WITH"
                " replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 3}} AND"
                " tablets = {{'enabled': 'false'}}", keyspace_name)).get();
        env.execute_cql(std::format("CREATE TABLE {}.{} (pk int, ck int, v int, PRIMARY KEY (pk, ck))"
                " WITH compaction = {{'class': 'NullCompactionStrategy'}}"
                " AND tombstone_gc = {{'mode': 'repair', 'propagation_delay_in_seconds': 0}}", keyspace_name, table_name)).get();

        auto& db = env.local_db();
        auto& tbl = db.find_column_family(keyspace_name, table_name);
        const auto schema = tbl.schema();
        const auto tid = schema->id();

        const auto pk_value = 1;
        const auto pk = partition_key::from_exploded(*schema, {data_value(pk_value).serialize_nonnull()});
        const auto dk = dht::decorate_key(*schema, pk);
        const auto key_shard = tbl.shard_for_reads(dk.token());

        env.execute_cql(format("DELETE FROM {}.{} WHERE pk = 1 AND ck = 1", keyspace_name, table_name, pk_value)).get();

        env.db().invoke_on(key_shard, [] (replica::database& db) {
            return db.flush_commitlog();
        }).get();

        const auto repair_range = dht::token_range::make(dht::first_token(), dht::last_token());
        const auto repair_time = gc_clock::now() + gc_clock::duration(std::chrono::hours(1));
        env.db().invoke_on_all([tid, &repair_range, &repair_time] (replica::database& db) {
            auto& tbl = db.find_column_family(tid);
            tbl.get_compaction_manager().get_shared_tombstone_gc_state().update_repair_time(tid, repair_range, repair_time);
        }).get();

        testlog.info("repair_time: {}", repair_time);

        auto slice = partition_slice_builder(*schema, schema->full_slice())
                .with_option<query::partition_slice::option::bypass_cache>()
                .build();
        const auto cmd = query::read_command(schema->id(), schema->version(), slice, db.get_query_max_result_size(), query::tombstone_limit::max);
        const auto pr = dht::partition_range::make_singular(dk);

        env.db().invoke_on(key_shard, [tid, &cmd, &pr] (replica::database& db) -> future<> {
            auto& tbl = db.find_column_family(tid);
            const auto schema = tbl.schema();
            auto permit = co_await db.obtain_reader_permit(tbl, "read", db::no_timeout, {});
            auto accounter = co_await db.get_result_memory_limiter().new_mutation_read(*cmd.max_result_size, query::short_read::no);

            const auto res = co_await tbl.mutation_query(schema, std::move(permit), cmd, pr, {}, std::move(accounter), db::no_timeout);
            BOOST_CHECK_EQUAL(res.partitions().size(), 0);
        }).get();

        {
            const auto res = replica::query_mutations_on_all_shards(env.db(), schema, cmd, {pr}, {}, db::no_timeout).get();
            BOOST_CHECK_EQUAL(std::get<0>(res)->partitions().size(), 0);
        }

        return make_ready_future<>();
    });
}

// Replicas holding the same data must return the same query results, however old
// their commitlogs are, or their digests never match and read repair never ends.
SEASTAR_TEST_CASE(test_query_tombstone_gc_ignores_commitlog) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        const auto keyspace_name = get_name();
        const auto table_name = "tbl";

        env.execute_cql(std::format("CREATE KEYSPACE {} WITH"
                " replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} AND"
                " tablets = {{'enabled': 'false'}}", keyspace_name)).get();
        env.execute_cql(std::format("CREATE TABLE {}.{} (pk int, ck int, v int, PRIMARY KEY (pk, ck))"
                " WITH compaction = {{'class': 'NullCompactionStrategy'}}"
                " AND gc_grace_seconds = 0 AND tombstone_gc = {{'mode': 'timeout'}}", keyspace_name, table_name)).get();

        auto& db = env.local_db();
        auto& tbl = db.find_column_family(keyspace_name, table_name);
        const auto schema = tbl.schema();

        // The commitlog is per shard, so all keys are owned by this one.
        auto next_local_key = [&, pk = 0] () mutable {
            while (true) {
                const auto v = pk++;
                auto dk = dht::decorate_key(*schema, partition_key::from_single_value(*schema, int32_type->decompose(v)));
                if (tbl.shard_for_reads(dk.token()) == this_shard_id()) {
                    return std::pair(v, std::move(dk));
                }
            }
        };
        const auto [pinning_pk, pinning_dk] = next_local_key();
        const auto [expired_pk, expired_dk] = next_local_key();
        const auto [absent_pk, absent_dk] = next_local_key();

        // Written first, so that the table's oldest commitlog entry is not newer than the expired row.
        env.execute_cql(std::format("INSERT INTO {}.{} (pk, ck, v) VALUES ({}, 0, 0)", keyspace_name, table_name, pinning_pk)).get();
        env.execute_cql(std::format("INSERT INTO {}.{} (pk, ck, v) VALUES ({}, 0, 0) USING TTL 1", keyspace_name, table_name, expired_pk)).get();

        auto cmd = query::read_command(schema->id(), schema->version(), schema->full_slice(), db.get_query_max_result_size(), query::tombstone_limit::max);
        cmd.timestamp = gc_clock::now() + std::chrono::hours(1);

        // The commitlog holds back gc_before for the table.
        BOOST_REQUIRE(tbl.get_tombstone_gc_state().get_gc_before_for_key(schema, expired_dk, cmd.timestamp) < cmd.timestamp);

        const auto digest_opts = query::result_options::only_digest(query::digest_algorithm::xxHash);
        auto query_digest = [&] (const dht::decorated_key& dk) {
            const auto res = std::get<0>(db.query(schema, cmd, digest_opts, {dht::partition_range::make_singular(dk)}, {}, db::no_timeout).get());
            return *res->digest();
        };
        auto query_data_on_all_shards_digest = [&] (const dht::decorated_key& dk) {
            const auto res = std::get<0>(replica::query_data_on_all_shards(env.db(), schema, cmd, {dht::partition_range::make_singular(dk)}, digest_opts,
                    {}, db::no_timeout).get());
            return *res->digest();
        };
        BOOST_CHECK(query_digest(expired_dk) == query_digest(absent_dk));
        BOOST_CHECK(query_data_on_all_shards_digest(expired_dk) == query_data_on_all_shards_digest(absent_dk));

        const auto pr = dht::partition_range::make_singular(expired_dk);
        BOOST_CHECK(std::get<0>(db.query_mutations(schema, cmd, pr, {}, db::no_timeout).get()).partitions().empty());
        BOOST_CHECK(std::get<0>(replica::query_mutations_on_all_shards(env.db(), schema, cmd, {pr}, {}, db::no_timeout).get())->partitions().empty());
    });
}

SEASTAR_TEST_CASE(test_tombstone_gc_state_gc_mode) {
    const auto compact_range = dht::token_range::make(dht::token(100), dht::token(200));

    auto check = [&] (tombstone_gc_state tombstone_gc, schema_ptr schema, dht::decorated_key dk, gc_clock::time_point now,
            gc_clock::time_point expected_gc_before, std::source_location loc = std::source_location::current()) {
        testlog.info("check() @ {}:{}", loc.file_name(), loc.line());

        auto gc_before = tombstone_gc.get_gc_before_for_key(schema, dk, now);
        BOOST_REQUIRE_EQUAL(gc_before, expected_gc_before);

        auto gc_res = tombstone_gc.get_gc_before_for_range(schema, compact_range, now);
        BOOST_REQUIRE_EQUAL(gc_res.min_gc_before, expected_gc_before);
        BOOST_REQUIRE_EQUAL(gc_res.max_gc_before, expected_gc_before);
        BOOST_REQUIRE_EQUAL(gc_res.knows_entire_range, true);
    };

    shared_tombstone_gc_state shared_state;

    for (auto gc_mode : {tombstone_gc_mode::timeout, tombstone_gc_mode::disabled, tombstone_gc_mode::immediate, tombstone_gc_mode::repair}) {
        auto schema = schema_builder(this_smp_shard_count(), "ks", "tbl")
            .with_column("pk", int32_type, column_kind::partition_key)
            .with_tombstone_gc_options(tombstone_gc_options({{"mode", fmt::to_string(gc_mode)}}))
            .build();

        const auto repair_time = gc_clock::now() - gc_clock::duration(std::chrono::hours(6));
        const auto repair_range = dht::token_range::make(dht::first_token(), dht::last_token());
        shared_state.update_repair_time(schema->id(), repair_range, repair_time);

        const auto now = gc_clock::now();

        const auto pk = partition_key::from_single_value(*schema, serialized(1));
        const auto dk = dht::decorate_key(*schema, pk);

        // These constructors overrides gc_mode
        check(tombstone_gc_state::no_gc(), schema, dk, now, gc_clock::time_point::min());
        check(tombstone_gc_state::gc_all(), schema, dk, now, gc_clock::time_point::max());

        switch (gc_mode) {
            case tombstone_gc_mode::timeout:
                check(tombstone_gc_state(shared_state, false), schema, dk, now, now - std::chrono::seconds(schema->gc_grace_seconds()));
                break;
            case tombstone_gc_mode::disabled:
                check(tombstone_gc_state(shared_state, false), schema, dk, now, gc_clock::time_point::min());
                break;
            case tombstone_gc_mode::immediate:
                check(tombstone_gc_state(shared_state, false), schema, dk, now, now);
                break;
            case tombstone_gc_mode::repair:
                check(tombstone_gc_state(shared_state, false), schema, dk, now, repair_time - schema->tombstone_gc_options().propagation_delay_in_seconds());
                break;
        }
    }

    return make_ready_future<>();
}

// The range variant of gc_before must pass the lowest replay position of the
// repair history entries it covers to the commitlog check, like the key variant
// passes the position of the entry covering the key.
SEASTAR_TEST_CASE(test_tombstone_gc_range_commitlog_check_replay_position) {
    auto schema = schema_builder(this_smp_shard_count(), "ks", "tbl")
        .with_column("pk", int32_type, column_kind::partition_key)
        .with_tombstone_gc_options(tombstone_gc_options({{"mode", "repair"}, {"propagation_delay_in_seconds", "0"}}))
        .build();

    const auto now = gc_clock::now();
    const auto repair_time = now - gc_clock::duration(std::chrono::hours(6));
    // What the commitlog check returns when it has to consider every segment.
    const auto commitlog_min_time = now - gc_clock::duration(std::chrono::hours(12));

    std::vector<db::replay_position> seen_rps;
    shared_tombstone_gc_state shared_state;
    shared_state.set_gc_time_min_source([&] (const table_id&, const db::replay_position& rp) {
        seen_rps.push_back(rp);
        return rp.valid() ? gc_clock::time_point::max() : commitlog_min_time;
    });

    const auto range0 = dht::token_range::make({dht::token(-100), false}, {dht::token(0), true});
    const auto range1 = dht::token_range::make({dht::token(0), false}, {dht::token(100), true});
    const auto range2 = dht::token_range::make({dht::token(100), false}, {dht::token(200), true});
    const auto range3 = dht::token_range::make({dht::token(200), false}, {dht::token(300), true});
    const auto rp1 = db::replay_position(db::segment_id_type(2), 10);
    const auto rp2 = db::replay_position(db::segment_id_type(1), 20);
    shared_state.update_repair_time(schema->id(), range0, repair_time, std::nullopt);
    shared_state.update_repair_time(schema->id(), range1, repair_time, rp1);
    shared_state.update_repair_time(schema->id(), range2, repair_time, rp2);
    shared_state.update_repair_time(schema->id(), range3, repair_time, std::nullopt);

    const auto gc_state = tombstone_gc_state(shared_state);

    // A range covered by entries with replay positions gets the lowest of them.
    seen_rps.clear();
    auto res = gc_state.get_gc_before_for_range(schema, dht::token_range::make(dht::token(50), dht::token(150)), now);
    BOOST_REQUIRE_EQUAL(res.min_gc_before, repair_time);
    BOOST_REQUIRE_EQUAL(res.max_gc_before, repair_time);
    BOOST_REQUIRE(!seen_rps.empty());
    for (const auto& rp : seen_rps) {
        BOOST_REQUIRE(rp == std::min(rp1, rp2));
    }

    // A range within a single entry gets its position.
    seen_rps.clear();
    res = gc_state.get_gc_before_for_range(schema, dht::token_range::make(dht::token(10), dht::token(90)), now);
    BOOST_REQUIRE_EQUAL(res.min_gc_before, repair_time);
    BOOST_REQUIRE_EQUAL(res.max_gc_before, repair_time);
    BOOST_REQUIRE(res.knows_entire_range);
    BOOST_REQUIRE(!seen_rps.empty());
    for (const auto& rp : seen_rps) {
        BOOST_REQUIRE(rp == rp1);
    }

    // An entry without a replay position disables the filter for the whole range.
    seen_rps.clear();
    res = gc_state.get_gc_before_for_range(schema, dht::token_range::make(dht::token(150), dht::token(250)), now);
    BOOST_REQUIRE_EQUAL(res.min_gc_before, commitlog_min_time);
    BOOST_REQUIRE_EQUAL(res.max_gc_before, commitlog_min_time);
    BOOST_REQUIRE(!seen_rps.empty());
    for (const auto& rp : seen_rps) {
        BOOST_REQUIRE(!rp.valid());
    }

    // Same when the entry without a replay position precedes one with a
    // position in token order: it must not be overridden by a later entry.
    seen_rps.clear();
    res = gc_state.get_gc_before_for_range(schema, dht::token_range::make(dht::token(-50), dht::token(50)), now);
    BOOST_REQUIRE_EQUAL(res.min_gc_before, commitlog_min_time);
    BOOST_REQUIRE_EQUAL(res.max_gc_before, commitlog_min_time);
    BOOST_REQUIRE(!seen_rps.empty());
    for (const auto& rp : seen_rps) {
        BOOST_REQUIRE(!rp.valid());
    }

    return make_ready_future<>();
}

SEASTAR_TEST_CASE(test_tombstone_gc_rf_one) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        const std::string keyspace_name = get_name();
        const std::string table_name = "tbl";

        env.execute_cql(std::format("CREATE KEYSPACE {} WITH"
                " replication = {{'class': 'NetworkTopologyStrategy', 'datacenter1': 1}} AND"
                " tablets = {{'enabled': 'false'}}", keyspace_name)).get();
        env.execute_cql(std::format("CREATE TABLE {}.{} (pk int PRIMARY KEY)"
                " WITH compaction = {{'class': 'NullCompactionStrategy'}}", keyspace_name, table_name)).get();

        auto& db = env.local_db();
        auto& tbl = db.find_column_family(keyspace_name, table_name);
        const auto schema = tbl.schema();

        auto& st = tbl.get_compaction_manager().get_shared_tombstone_gc_state();

        BOOST_REQUIRE(st.is_table_rf_one(schema->id()));

        auto tombstone_gc = tbl.get_tombstone_gc_state();

        const auto pk = partition_key::from_single_value(*schema, serialized(1));
        const auto dk = dht::decorate_key(*schema, pk);

        const auto now = gc_clock::now();

        // With RF=1, tombstone-gc should act as if configured in 'immediate' mode.
        BOOST_REQUIRE_EQUAL(tombstone_gc.get_gc_before_for_key(schema, dk, now), now);

        env.execute_cql(std::format("ALTER KEYSPACE {}"
                    " WITH replication = {{'class': 'NetworkTopologyStrategy', 'datacenter1': 2}}",
                    keyspace_name)).get();

        BOOST_REQUIRE(!st.is_table_rf_one(schema->id()));

        // After changing RF to > 1, tombstone-gc should revert to regular
        // repair-mode behaviour. Since there was no repair yet, this should
        // return min timepoint (no GC).
        BOOST_REQUIRE_EQUAL(tombstone_gc.get_gc_before_for_key(schema, dk, now), gc_clock::time_point::min());

        // Altering back to RF=1 should re-add the table to the rf=1 table list
        env.execute_cql(std::format("ALTER KEYSPACE {}"
                    " WITH replication = {{'class': 'NetworkTopologyStrategy', 'datacenter1': 1}}",
                    keyspace_name)).get();
        BOOST_REQUIRE(st.is_table_rf_one(schema->id()));

        // Dropping the table should clean up (removing the table from the rf=1 list).
        env.execute_cql(std::format("DROP TABLE {}.{}", keyspace_name, table_name)).get();
        BOOST_REQUIRE(!st.is_table_rf_one(schema->id()));
    });
}

SEASTAR_TEST_CASE(test_default_tombstone_gc_local_replication) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        const std::string keyspace_name = get_name();
        const std::string table_name = "tbl";

        env.execute_cql(std::format("CREATE KEYSPACE {} WITH replication = {{'class': 'LocalStrategy'}}", keyspace_name)).get();
        env.execute_cql(std::format("CREATE TABLE {}.{} (pk int PRIMARY KEY)"
                " WITH compaction = {{'class': 'NullCompactionStrategy'}}", keyspace_name, table_name)).get();

        auto& db = env.local_db();
        auto& tbl = db.find_column_family(keyspace_name, table_name);
        const auto schema = tbl.schema();

        BOOST_REQUIRE_EQUAL(schema->tombstone_gc_options().mode(), tombstone_gc_mode::timeout);
    });
}

SEASTAR_TEST_CASE(test_flush_empty_table_waits_on_outstanding_flush) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    testlog.debug("Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).\n");
    return make_ready_future();
#endif
    return do_with_some_data_in_thread({"cf"}, [] (cql_test_env& e) {
        auto found = e.db().map_reduce0([&] (replica::database& db) -> future<bool> {
            auto& cf = db.find_column_family("ks", "cf");

            if (!cf.needs_flush()) {
                co_return false;
            }

            utils::get_local_injector().enable("flush_memtable_to_sstable_wait");

            auto flushed_0 = cf.flush();
            if (flushed_0.available()) {
                testlog.error("Table flush completed too early");
                BOOST_REQUIRE(!flushed_0.available());
            }

            if (!cf.needs_flush()) {
                testlog.error("Expecting needs_flush when waiting in flush_memtable_to_sstable_wait");
                BOOST_REQUIRE(cf.needs_flush());
            }

            // Now flush again when the active memtable is empty.
            // Expect that this waits on the ongoing flush
            auto flushed_1 = cf.flush();

            // While flush_0 is blocked, flush_1 should be blocked behind it
            if (flushed_0.available()) {
                testlog.error("First table flush expected to be blocked on injected wait");
                BOOST_REQUIRE(!flushed_0.available());
            }
            if (flushed_1.available()) {
                testlog.error("Second table flush expected to be blocked behind first flush");
                BOOST_REQUIRE(!flushed_1.available());
            }
            if (!cf.needs_flush()) {
                testlog.error("Expecting needs_flush when waiting in second flush");
                BOOST_REQUIRE(cf.needs_flush());
            }

            utils::get_local_injector().receive_message("flush_memtable_to_sstable_wait");
            co_await std::move(flushed_0);
            co_await std::move(flushed_1);
            
            if (cf.needs_flush()) {
                testlog.error("Table is not expected to need flush after flush completed");
                BOOST_REQUIRE(!cf.needs_flush());
            }

            co_return true;
        }, false, std::logical_or<bool>()).get();
        BOOST_REQUIRE(found);
    });
}

// Several flushes of the same compaction group may wait at once for compaction
// to catch up. Check that they all stop waiting when auto-compaction is
// disabled: stopping the compactions used to wake none of them, and a
// completed compaction woke only one, so the others could wait forever.
SEASTAR_TEST_CASE(test_flushes_waiting_for_compaction_continue_when_it_is_disabled) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    testlog.info("Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).");
    return make_ready_future();
#else
    return do_with_cql_env_thread([] (cql_test_env& e) {
        // Each compaction of table a takes two sstables.
        cquery_nofail(e, "create table a (p int, c int, primary key (p, c)) with compaction = {'class': 'IncrementalCompactionStrategy', 'min_threshold': 2, 'max_threshold': 2}");
        e.db().invoke_on_all([] (replica::database& db) {
            return db.find_column_family("ks", "a").disable_auto_compaction();
        }).get();
        // All rows are in partition 0, so all the sstables are on the same shard.
        for (int i = 0; i < 4; i++) {
            cquery_nofail(e, fmt::format("insert into a (p, c) values (0, {})", i));
            replica::database::flush_table_on_all_shards(e.db(), "ks", "a").get();
        }
        auto& a_local = e.local_db().find_column_family("ks", "a");
        auto key = dht::decorate_key(*a_local.schema(), partition_key::from_singular(*a_local.schema(), 0));
        auto shard = a_local.shard_for_reads(key.token());
        e.db().invoke_on(shard, [] (replica::database& db) -> future<> {
            auto& a = db.find_column_family("ks", "a");
            auto& cm = db.get_compaction_manager();
            auto& view = a.try_get_compaction_group_view_with_static_sharding();

            auto& injector = utils::get_local_injector();
            // The flushes of a wait while a has at least two sstables which
            // aren't being compacted, and the compactions of a pause until the
            // injection is disabled.
            injector.enable("set_sstable_count_reduction_threshold", false, {{"value", "1"}});
            injector.enable("compaction_wait_before_reading", false, {{"table_name", "ks.a"}});
            auto disable_injections = defer([&injector] () noexcept {
                injector.disable("compaction_wait_before_reading");
                injector.disable("set_sstable_count_reduction_threshold");
            });
            a.enable_auto_compaction();

            // Wait for the sstable count to go down twice, as two flushes of a
            // do.
            int waiting = 0;
            shared_future<> wait1(cm.maybe_wait_for_sstable_count_reduction(view, [&waiting] { ++waiting; }));
            shared_future<> wait2(cm.maybe_wait_for_sstable_count_reduction(view, [&waiting] { ++waiting; }));
            auto deadline = lowres_clock::now() + 60s;
            while (waiting < 2) {
                BOOST_REQUIRE(lowres_clock::now() < deadline);
                co_await sleep(1ms);
            }
            // Disable auto-compaction while both wait, so no compaction may
            // run anymore and both should stop waiting.
            auto disabled = a.disable_auto_compaction();
            injector.disable("compaction_wait_before_reading");
            co_await std::move(disabled);
            bool done1 = true;
            bool done2 = true;
            try {
                co_await with_timeout(lowres_clock::now() + 60s, wait1.get_future());
            } catch (const timed_out_error&) {
                done1 = false;
            }
            try {
                co_await with_timeout(lowres_clock::now() + 60s, wait2.get_future());
            } catch (const timed_out_error&) {
                done2 = false;
            }
            // Wake up the waits which didn't end, so they end before the test.
            while (!wait1.available() || !wait2.available()) {
                co_await cm.perform_major_compaction(view, tasks::make_empty_task_info());
            }
            co_await wait1.get_future();
            co_await wait2.get_future();

            // Check that both waits ended when auto-compaction was disabled.
            BOOST_REQUIRE(done1);
            BOOST_REQUIRE(done2);
        }).get();
    });
#endif
}

// Reproduces SCYLLADB-5349 (https://scylladb.atlassian.net/browse/SCYLLADB-5349):
// when a table has too many sstables waiting for compaction, its memtable
// flush waits for compaction to catch up. While waiting, it held the sstable
// write permit, which is shared by all the tables of the shard, so no other
// table on the shard could flush until that compaction finished. Check that
// another table can flush while the flush of the first one waits.
SEASTAR_TEST_CASE(test_flush_not_blocked_by_other_table_waiting_for_compaction) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    testlog.info("Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).");
    return make_ready_future();
#else
    return do_with_cql_env_thread([] (cql_test_env& e) {
        // Each compaction of table a takes two sstables.
        cquery_nofail(e, "create table a (p int, c int, primary key (p, c)) with compaction = {'class': 'IncrementalCompactionStrategy', 'min_threshold': 2, 'max_threshold': 2}");
        cquery_nofail(e, "create table b (p int, c int, primary key (p, c))");
        e.db().invoke_on_all([] (replica::database& db) {
            return db.find_column_family("ks", "a").disable_auto_compaction();
        }).get();
        // All rows are in partition 0, so both tables have them on the same shard.
        for (int i = 0; i < 4; i++) {
            cquery_nofail(e, fmt::format("insert into a (p, c) values (0, {})", i));
            replica::database::flush_table_on_all_shards(e.db(), "ks", "a").get();
        }
        cquery_nofail(e, "insert into a (p, c) values (0, 4)");
        cquery_nofail(e, "insert into b (p, c) values (0, 0)");

        auto& a_local = e.local_db().find_column_family("ks", "a");
        auto key = dht::decorate_key(*a_local.schema(), partition_key::from_singular(*a_local.schema(), 0));
        auto shard = a_local.shard_for_reads(key.token());
        e.db().invoke_on(shard, [] (replica::database& db) -> future<> {
            auto& a = db.find_column_family("ks", "a");
            auto& b = db.find_column_family("ks", "b");
            BOOST_REQUIRE(a.needs_flush());
            BOOST_REQUIRE(b.needs_flush());

            auto& injector = utils::get_local_injector();
            // A flush of table a waits while the next compaction of a would take
            // more than one sstable run, i.e., while a has at least two sstables
            // which aren't being compacted.
            injector.enable("set_sstable_count_reduction_threshold", false, {{"value", "1"}});
            // Compactions of table a pause until the injection is disabled.
            injector.enable("compaction_wait_before_reading", false, {{"table_name", "ks.a"}});
            auto disable_injections = defer([&injector] () noexcept {
                injector.disable("compaction_wait_before_reading");
                injector.disable("set_sstable_count_reduction_threshold");
            });
            // Starts a compaction of two of the four sstables of a, which pauses.
            // The other two sstables keep the flush of a waiting.
            a.enable_auto_compaction();
            auto a_flushed = a.flush();

            // Without the fix, the flush of b waits until the flush of a is
            // done, which waits until the compaction is released below. The
            // timeout turns this hang into a failure.
            bool b_flushed = true;
            try {
                co_await with_timeout(lowres_clock::now() + 60s, b.flush());
            } catch (const timed_out_error&) {
                b_flushed = false;
            }
            bool a_waiting = !a_flushed.available();

            injector.disable("compaction_wait_before_reading");
            co_await std::move(a_flushed);

            // Check that b was flushed while the flush of a was waiting for compaction.
            BOOST_REQUIRE(b_flushed);
            BOOST_REQUIRE(a_waiting);
        }).get();
    });
#endif
}

// Reproduces SCYLLADB-5349 (https://scylladb.atlassian.net/browse/SCYLLADB-5349)
// with tablets, where each tablet of a table has its own compaction group:
// while the flush of one tablet waits for the compaction of its sstables,
// the later flushes of the other tablets of the same table write their
// sstables, but finish only after it, because the flushes of a table finish
// in order. Those flushes held one of the shard's 20 background flush units
// while waiting, so flushing more than 20 other tablets of the table stopped
// all the flushes of the shard. Check that a flush of another table still
// completes.
SEASTAR_TEST_CASE(test_flush_not_blocked_by_flushes_waiting_for_earlier_flush) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    testlog.info("Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).");
    return make_ready_future();
#else
    cql_test_config cfg;
    cfg.initial_tablets = 128;
    return do_with_cql_env_thread([] (cql_test_env& e) {
        // The tablets must stay where they are.
        e.get_storage_service().local().set_tablet_balancing_enabled(false).get();
        // Each compaction of table a takes two sstables.
        cquery_nofail(e, "create table a (p int, c int, primary key (p, c)) with compaction = {'class': 'IncrementalCompactionStrategy', 'min_threshold': 2, 'max_threshold': 2}");
        cquery_nofail(e, "create table b (p int primary key)");
        auto& db = e.local_db();
        auto& a = db.find_column_family("ks", "a");
        auto& b = db.find_column_family("ks", "b");
        BOOST_REQUIRE(a.uses_tablets());

        // Find keys of 26 different tablets of table a on this shard, which
        // runs the test: one whose flush waits for compaction, and 25 others,
        // more than the 20 background flush units.
        const auto& tablet_map = db.get_token_metadata().tablets().get_tablet_map(a.schema()->id());
        auto token_of = [] (const schema& s, int p) {
            return dht::decorate_key(s, partition_key::from_singular(s, p)).token();
        };
        std::vector<int> keys;
        std::unordered_set<size_t> tablets;
        for (int p = 0; p < 10000 && keys.size() < 26; p++) {
            auto token = token_of(*a.schema(), p);
            if (a.shard_for_reads(token) == this_shard_id() && tablets.insert(tablet_map.get_tablet_id(token).value()).second) {
                keys.push_back(p);
            }
        }
        BOOST_REQUIRE_EQUAL(keys.size(), 26);
        int b_key = 0;
        while (b.shard_for_reads(token_of(*b.schema(), b_key)) != this_shard_id()) {
            b_key++;
        }

        // Give the tablet of keys[0] four sstables.
        a.disable_auto_compaction().get();
        for (int i = 0; i < 4; i++) {
            cquery_nofail(e, fmt::format("insert into a (p, c) values ({}, {})", keys[0], i));
            a.flush().get();
        }
        cquery_nofail(e, fmt::format("insert into a (p, c) values ({}, 4)", keys[0]));
        cquery_nofail(e, fmt::format("insert into b (p) values ({})", b_key));

        auto& injector = utils::get_local_injector();
        // A flush of table a waits while the next compaction of its tablet
        // would take more than one sstable run, i.e., while the tablet has at
        // least two sstables which aren't being compacted.
        injector.enable("set_sstable_count_reduction_threshold", false, {{"value", "1"}});
        // Compactions of table a pause until the injection is disabled.
        injector.enable("compaction_wait_before_reading", false, {{"table_name", "ks.a"}});
        auto disable_injections = defer([&injector] () noexcept {
            injector.disable("compaction_wait_before_reading");
            injector.disable("set_sstable_count_reduction_threshold");
        });
        // Starts a compaction of two of the four sstables of the tablet of
        // keys[0], which pauses. The other two keep its flush waiting.
        a.enable_auto_compaction();
        auto a_flushed_first = a.flush();

        // Flush the 25 other tablets. These flushes start after the waiting
        // one, so they finish only after it.
        for (size_t i = 1; i < keys.size(); i++) {
            cquery_nofail(e, fmt::format("insert into a (p, c) values ({}, 0)", keys[i]));
        }
        auto a_flushed_others = a.flush();

        // Without the fix, the flushes of the other tablets of a hold all the
        // background flush units until the compaction is released below, so
        // the flush of b can't start. The timeout turns this hang into a
        // failure.
        bool b_flushed = true;
        try {
            with_timeout(lowres_clock::now() + 60s, b.flush()).get();
        } catch (const timed_out_error&) {
            b_flushed = false;
        }
        bool a_waiting = !a_flushed_first.available() && !a_flushed_others.available();

        injector.disable("compaction_wait_before_reading");
        a_flushed_first.get();
        a_flushed_others.get();

        // Check that b was flushed while the flushes of a were waiting for compaction.
        BOOST_REQUIRE(b_flushed);
        BOOST_REQUIRE(a_waiting);
    }, cfg);
#endif
}

struct scoped_execption_log_level {
    scoped_execption_log_level() {
        smp::invoke_on_all([] {
            global_logger_registry().set_logger_level("exception", log_level::debug);
        }).get();
    }
    ~scoped_execption_log_level() {
        smp::invoke_on_all([] {
            global_logger_registry().set_logger_level("exception", log_level::info);
        }).get();
    }
};

// The sstable format of the table decides which reader reads it from disk,
// and each reader has its own injection point.
static future<> test_replica_read_timeout_no_exception(sstring ks_name, sstring data_format) {
    cql_test_config cfg;
    cfg.test_sstable_data_format_default = data_format;
    cfg.db_config->reader_concurrency_semaphore_preemptive_abort_factor.set(0.0);
    const auto read_timeout = 10ms;
    const auto write_timeout = 10s;
    cfg.query_timeout.emplace(timeout_config{
            .read_timeout = read_timeout,
            .write_timeout = write_timeout,
            .range_read_timeout = read_timeout,
            .counter_write_timeout = write_timeout,
            .truncate_timeout = write_timeout,
            .cas_timeout = write_timeout,
            .other_timeout = read_timeout});

    return do_with_cql_env_thread([ks_name, data_format] (cql_test_env& e) {
        const sstring tbl_name = "tbl";

        // Disable tablets because we want to exercise the legacy range-scan path too.
        // With tablets, only the table::query() path is used. Vnodes cover both.
        e.execute_cql(format("CREATE KEYSPACE {} WITH"
                    " replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} AND"
                    " tablets = {{'enabled': 'false'}}", ks_name)).get();

        e.execute_cql(format("CREATE TABLE {}.{} (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH compaction = {{'class': 'NullCompactionStrategy'}}", ks_name, tbl_name)).get();

        e.execute_cql(format("INSERT INTO {}.{} (pk, ck, v) VALUES (1, 0, 0)", ks_name, tbl_name)).get();
        replica::database::flush_table_on_all_shards(e.db(), ks_name, tbl_name).get();

        e.execute_cql(format("INSERT INTO {}.{} (pk, ck, v) VALUES (1, 1, 1)", ks_name, tbl_name)).get();
        replica::database::flush_table_on_all_shards(e.db(), ks_name, tbl_name).get();

        e.execute_cql(format("INSERT INTO {}.{} (pk, ck, v) VALUES (1, 2, 2)", ks_name, tbl_name)).get();

        // Before starting the test's read loop, we perform a warmup read once.
        // This first read might perform some one-time initialization that uses
        // exceptions internally. We need all these exceptions to happen once,
        // here, so that the real test below can validate that no exceptions at
        // all are thrown during the test itself.
        // We configured read_timeout to the 10ms, and on very loaded systems
        // the read sometimes doesn't finish in 10ms (see SCYLLADB-1774),
        // so we retry this warmup read until it succeeds.
        eventually([&] {
            e.execute_cql(format("SELECT * FROM {}.{} WHERE pk = 1", ks_name, tbl_name)).get();
        });

        auto get_cxx_exceptions = [&e] {
            return e.db().map_reduce0([] (replica::database&) { return engine().cxx_exceptions(); }, 0, std::plus<size_t>()).get();
        };

        auto full_scan_id = e.prepare(format("SELECT * FROM {}.{} BYPASS CACHE", ks_name, tbl_name)).get();
        auto partition_scan_id = e.prepare(format("SELECT * FROM {}.{} WHERE pk = 1 BYPASS CACHE", ks_name, tbl_name)).get();

        auto execute_test = [&] (const char* test_name, bool scan) {
            testlog.info("Executing test: {} scan={}", test_name, scan);

            const auto cxx_exceptions_before = get_cxx_exceptions();
            const size_t num_reads = 1000;

            scoped_execption_log_level exception_log_level_scope;

            const auto query = scan ? full_scan_id  : partition_scan_id;

            testlog.info("Executing {} {}", num_reads, scan ? "full scans" : "partition scans");

            std::vector<future<>> futures;
            for (size_t i = 0; i < num_reads; ++i) {
                futures.emplace_back(e.execute_prepared(query, {}).discard_result());
            }

            // Wait for all futures and check that they all fail with a timeout exception -- without throwing any exception in the process.
            while (!futures.empty()) {
                auto f = std::move(futures.back());
                futures.pop_back();

                f.wait();
                BOOST_REQUIRE(f.failed());
                auto ex = f.get_exception();
                BOOST_REQUIRE(try_catch<exceptions::read_timeout_exception>(ex));
            }
            const auto cxx_exceptions_after = get_cxx_exceptions();

            testlog.info("Exceptions: before={}, after={}", cxx_exceptions_before, cxx_exceptions_after);

            BOOST_REQUIRE_EQUAL(cxx_exceptions_after, cxx_exceptions_before);
        };

        // Test 1: execute reads that reach the disk but time out while reading from the disk.
        // Ensure no exceptions are thrown, but the reads fail with a read timeout exception.
        if constexpr (std::is_same_v<utils::error_injection_type, utils::error_injection<true>>) {
            // The injection has to be armed on every shard: the partition may be
            // owned by a shard other than the one running this test (that depends
            // on the shard count), and the read happens on the owning shard.
            const auto injection_name = data_format == "parquet" ? "sstables_parquet_reader_fill_buffer_timeout" : "sstables_mx_reader_fill_buffer_timeout";
            scoped_error_injection injection(injection_name, {{"table", format("{}.{}", ks_name, tbl_name)}});
            execute_test("disk reads", false);
            execute_test("disk reads", true);
        }

        // Test 2: execute reads that get queued on the semaphore and time out while waiting for the permit.
        // Ensure no exceptions are thrown, but the reads fail with a read timeout exception.
        {
            // Take all semaphore resources and add an active permit
            // Ensures that all new subsequent reads will be queued.
            std::vector<foreign_ptr<std::unique_ptr<reader_permit>>> dummy_permits;
            for (shard_id shard = 0; shard < this_smp_shard_count(); ++shard) {
                dummy_permits.emplace_back();
            }
            e.db().invoke_on_all([&] (replica::database& db) -> future<> {
                auto& sem = db.get_reader_concurrency_semaphore();
                sem.set_resources({1, 1});
                dummy_permits[this_shard_id()] = std::make_unique<reader_permit>(co_await sem.obtain_permit(
                    db.find_column_family(ks_name, tbl_name).schema(),
                    "dummy",
                    1,
                    db::no_timeout,
                    {}));
            }).get();

            execute_test("queued reads", false);
            execute_test("queued reads", true);
        }
    }, cfg);
}

SEASTAR_TEST_CASE(replica_read_timeout_no_exception) {
    return test_replica_read_timeout_no_exception(get_name(), "native");
}

SEASTAR_TEST_CASE(replica_read_timeout_no_exception_parquet) {
    return test_replica_read_timeout_no_exception(get_name(), "parquet");
}

SEASTAR_THREAD_TEST_CASE(test_full_position_cmp_ring_order) {
    auto random_spec = tests::make_random_schema_specification(
            get_name(),
            std::uniform_int_distribution<size_t>(1, 4),
            std::uniform_int_distribution<size_t>(2, 4),
            std::uniform_int_distribution<size_t>(2, 8),
            std::uniform_int_distribution<size_t>(2, 8));
    auto random_schema = tests::random_schema{tests::random::get_int<uint32_t>(), *random_spec};
    auto s = random_schema.schema();

    testlog.info("Random schema:\n{}", random_schema.cql());

    const auto pkeys = random_schema.make_pkeys(100) | std::views::transform([&] (auto&& pkey) {
        return partition_key::from_exploded(*s, pkey);
    }) | std::ranges::to<std::vector<partition_key>>();

    const auto is_sorted_by_full_position = std::ranges::is_sorted(pkeys, [&s] (const partition_key& a, const partition_key& b) {
        auto fa = full_position(a, position_in_partition::for_partition_start());
        auto fb = full_position(b, position_in_partition::for_partition_start());
        return full_position::cmp(*s, fa, fb) < 0;
    });

    BOOST_REQUIRE(is_sorted_by_full_position);
}

// The link from a table to its keyspace reads the keyspace's current state, not a copy.
SEASTAR_TEST_CASE(test_table_links_to_its_keyspace) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("create table ks.cf (k int primary key, v int);").get();
        auto& db = e.local_db();
        auto& table = db.find_column_family("ks", "cf");

        BOOST_REQUIRE_EQUAL(table.get_keyspace(), &db.find_keyspace("ks"));
        auto ks = table.as_data_dictionary().keyspace();
        BOOST_REQUIRE(ks);
        BOOST_REQUIRE_EQUAL(ks->metadata()->name(), "ks");
        BOOST_REQUIRE(ks->metadata()->durable_writes());

        e.execute_cql("alter keyspace ks with durable_writes = false;").get();
        BOOST_REQUIRE_EQUAL(table.get_keyspace(), &db.find_keyspace("ks"));
        BOOST_REQUIRE(!table.as_data_dictionary().keyspace()->metadata()->durable_writes());
    });
}

// A dropped table lives on until its pending operations drain, while its keyspace may be
// destroyed as soon as the drop commits: the link must go, and no routing info be published.
SEASTAR_TEST_CASE(test_dropped_table_has_no_keyspace) {
    cql_test_config cfg;
    cfg.db_config->tablets_mode_for_new_keyspaces(db::tablets_mode_t::mode::enabled);
    cfg.initial_tablets = 2;
    cfg.need_remote_proxy = true; // DROP TABLE on tablets cleans view building state via proxy remote
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("create table ks.cf (k int primary key, v int);").get();
        auto table = e.local_db().find_column_family("ks", "cf").shared_from_this();
        BOOST_REQUIRE(table->uses_tablets());
        BOOST_REQUIRE(table->as_data_dictionary().keyspace()->uses_tablets());

        // Landed on a shard with no replica, so routing info is due if it may be published at all.
        const auto token = dht::token::from_int64(0);
        const auto foreign_shard = this_smp_shard_count();
        BOOST_REQUIRE(table->tablet_routing_info_for(token, foreign_shard));

        e.execute_cql("drop table ks.cf;").get();

        BOOST_REQUIRE(!table->get_keyspace());
        BOOST_REQUIRE(!table->as_data_dictionary().keyspace());
        BOOST_REQUIRE(!table->tablet_routing_info_for(token, foreign_shard));
    }, cfg);
}

// Memtables share the shard's memory with everything else that holds on to it, and
// _dirty_memory_threshold_controller keeps the memtables' share of it in step with how much is
// reserved elsewhere. These check the adjustment it makes: as the reservation grows the threshold
// has to shrink, and as the memory is given back it has to grow again.
SEASTAR_TEST_CASE(test_dirty_memory_threshold_follows_reserved_memory) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        auto& db = e.local_db();
        database_test_wrapper t(db);
        auto& dmm = t.get_dirty_memory_manager();
        const size_t available = t.available_memory();

        // The threshold is half of the memory the reservation left behind, and the region group
        // throttles at half of the threshold - see the "Hard Limit" note on dirty_memory_manager.
        auto expected_throttle_threshold = [&] (size_t reserved) {
            return size_t((available - reserved) * 0.50) / 2;
        };

        db.update_dirty_memory_threshold(0);
        const size_t whole_budget = dmm.throttle_threshold();
        BOOST_REQUIRE_EQUAL(whole_budget, expected_throttle_threshold(0));

        // A quarter of the memory is reserved, so the memtables lose a quarter of theirs.
        db.update_dirty_memory_threshold(available / 4);
        BOOST_REQUIRE_EQUAL(dmm.throttle_threshold(), expected_throttle_threshold(available / 4));
        BOOST_REQUIRE_LT(dmm.throttle_threshold(), whole_budget);

        // More still is reserved.
        db.update_dirty_memory_threshold(available / 2);
        BOOST_REQUIRE_EQUAL(dmm.throttle_threshold(), expected_throttle_threshold(available / 2));

        // And all of it is given back.
        db.update_dirty_memory_threshold(0);
        BOOST_REQUIRE_EQUAL(dmm.throttle_threshold(), whole_budget);

        // Past the floor the threshold stops following the reservation down.
        const size_t floored_threshold = size_t(available * 0.10) / 2;
        db.update_dirty_memory_threshold(available);
        BOOST_REQUIRE_EQUAL(dmm.throttle_threshold(), floored_threshold);

        // More than the shard has is not negative memory.
        db.update_dirty_memory_threshold(available * 2);
        BOOST_REQUIRE_EQUAL(dmm.throttle_threshold(), floored_threshold);

        // The floor takes over at 80% reserved. Exactly 80% lands on either side depending on how
        // the truncations fall, so check either side of it rather than the crossover itself.
        db.update_dirty_memory_threshold(size_t(available * 0.85));
        BOOST_REQUIRE_EQUAL(dmm.throttle_threshold(), floored_threshold);
        db.update_dirty_memory_threshold(size_t(available * 0.70));
        BOOST_REQUIRE_EQUAL(dmm.throttle_threshold(), expected_throttle_threshold(size_t(available * 0.70)));

        db.update_dirty_memory_threshold(0);
        BOOST_REQUIRE_EQUAL(dmm.throttle_threshold(), whole_budget);
    });
}

// Checks that shares_of_backlog() is the inverse of backlog_of_shares(), and that shares above the
// maximum of the controller give a backlog above 1, for which the controller gives its maximum.
SEASTAR_TEST_CASE(test_shares_of_backlog) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        database_test_wrapper t(e.local_db());
        auto& mc = t.get_memtable_controller();
        const float max_shares = 1000;

        for (float shares : {0.0f, 5.0f, 100.0f, 400.0f, 700.0f, max_shares}) {
            BOOST_REQUIRE_CLOSE(mc.shares_of_backlog(mc.backlog_of_shares(shares)), shares, 0.01);
        }
        const float backlog_above_max = mc.backlog_of_shares(max_shares + 100);
        BOOST_REQUIRE_GT(backlog_above_max, 1.0f);
        BOOST_REQUIRE_EQUAL(mc.shares_of_backlog(backlog_above_max), max_shares);
    });
}

// Checks that the memtable flush controller gives the memtable group the shares of the memtable
// backlog while the logstor separator is idle, and adds the shares that the separator needs while
// it is active.
SEASTAR_TEST_CASE(test_memtable_controller_adds_separator_shares) {
    auto db_cfg = make_shared<db::config>();
    db_cfg->experimental_features({db::experimental_features_t::feature::LOGSTOR});
    db_cfg->logstor_disk_size_in_mb(20);
    db_cfg->logstor_file_size_in_mb(1);
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("create table t (pk int primary key, v text)").get();
        for (int i = 0; i < 100; ++i) {
            e.execute_cql(format("insert into t (pk, v) values ({}, '{}')", i, sstring(1024, 'x'))).get();
        }
        e.execute_cql("create keyspace logstor_ks "
                "with replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                "and tablets = {'enabled': true}").get();
        e.execute_cql("create table logstor_ks.t (pk int primary key, v int) with storage_engine = 'logstor'").get();

        // A backlog of 0.8 is halfway between the soft limit and the hard limit, where the
        // controller gives 200 shares.
        constexpr float memtable_backlog = 0.8;
        constexpr float memtable_shares = 200;

        struct shares {
            float separator;
            float group;
        };
        // Returns, for each shard, the shares that the separator needs and the shares that the
        // controller gives the group when the memtable backlog is `memtable_backlog`.
        auto get_shares = [&e] {
            // The function does not yield, so the dirty memory and the shares of the separator do
            // not change between the reads, and the lower threshold does not start a flush.
            return e.db().map([] (replica::database& db) {
                database_test_wrapper t(db);
                auto& dmm = t.get_dirty_memory_manager();
                auto& mc = t.get_memtable_controller();
                // The memtable backlog is measured against half of this threshold.
                dmm.update_threshold(size_t(2 * dmm.unspooled_dirty_memory() / memtable_backlog));
                const shares result{
                    .separator = db.find_column_family("logstor_ks", "t").get_logstor_segment_manager().separator_wanted_shares(),
                    .group = mc.shares_of_backlog(mc.current_backlog()),
                };
                db.update_dirty_memory_threshold(db.get_logstor_memory_usage());
                return result;
            }).get();
        };

        for (const auto& s : get_shares()) {
            BOOST_REQUIRE_EQUAL(s.separator, 0.0f);
            BOOST_REQUIRE_CLOSE(s.group, memtable_shares, 1.0);
        }

        // The separator is active only on the shard that owns the tablet of the key, and only for
        // a short time after a write, so write until a shard has an active separator.
        int pk = 0;
        std::optional<shares> active;
        BOOST_REQUIRE(eventually_true([&] {
            e.execute_cql(format("insert into logstor_ks.t (pk, v) values ({}, 0)", pk++)).get();
            for (const auto& s : get_shares()) {
                if (s.separator > 0) {
                    active = s;
                }
            }
            return active.has_value();
        }));
        BOOST_REQUIRE_CLOSE(active->group, memtable_shares + active->separator, 1.0);
    }, db_cfg);
}

// The flush controller drives the memtable scheduling group from the backlog, which is the dirty
// memory measured against the throttle threshold. Since the threshold moves with the reserved
// memory, the backlog has to be measured against the current one: against the threshold the
// database started with, the same dirty memory would keep reading as a small backlog however
// little room the memtables have left, and the flusher would get the fewest shares just when it
// needs the most.
SEASTAR_TEST_CASE(test_memtable_flush_backlog_follows_dirty_memory_threshold) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("create table t (pk int primary key, v text)").get();
        for (int i = 0; i < 100; ++i) {
            e.execute_cql(format("insert into t (pk, v) values ({}, '{}')", i, sstring(1024, 'x'))).get();
        }

        auto& db = e.local_db();
        database_test_wrapper t(db);
        auto& dmm = t.get_dirty_memory_manager();
        auto& mc = t.get_memtable_controller();
        const size_t available = t.available_memory();

        BOOST_REQUIRE_GT(dmm.unspooled_dirty_memory(), 0);

        db.update_dirty_memory_threshold(0);
        const float backlog_with_whole_budget = mc.current_backlog();
        BOOST_REQUIRE_GT(backlog_with_whole_budget, 0.0f);

        // Halving the memtables' budget doubles the backlog the same dirty memory represents.
        db.update_dirty_memory_threshold(available / 2);
        const float backlog_with_half_budget = mc.current_backlog();
        BOOST_REQUIRE_CLOSE(backlog_with_half_budget, 2 * backlog_with_whole_budget, 1.0);

        // With no budget left at all, the backlog is at its maximum and the flusher gets every
        // share the controller can give it. update_dirty_memory_threshold() never goes below the
        // floor, so set the threshold directly.
        dmm.update_threshold(0);
        BOOST_REQUIRE_GE(mc.current_backlog(), 1.0f);

        // Giving the memory back takes the backlog down again.
        db.update_dirty_memory_threshold(0);
        BOOST_REQUIRE_LT(mc.current_backlog(), backlog_with_half_budget);
    });
}

// Taking memory away from the memtables has to make them flush: the threshold drops under the dirty
// memory already held, that puts the dirty memory manager under soft pressure, and the flusher
// seals the memtable and brings the dirty memory back under the new, smaller budget.
SEASTAR_TEST_CASE(test_lowering_dirty_memory_threshold_triggers_flush) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("create table t (pk int primary key, v text)").get();
        for (int i = 0; i < 100; ++i) {
            e.execute_cql(format("insert into t (pk, v) values ({}, '{}')", i, sstring(1024, 'x'))).get();
        }

        auto& db = e.local_db();
        database_test_wrapper t(db);
        auto& dmm = t.get_dirty_memory_manager();
        const size_t dirty = dmm.unspooled_dirty_memory();
        BOOST_REQUIRE_GT(dirty, 0);
        BOOST_REQUIRE(!dmm.region_group().over_unspooled_soft_limit());

        // Leave the memtables a budget whose soft limit sits below what they already hold, but
        // whose hard limit is above it, so the writes are asked to flush rather than blocked.
        // A threshold of 2 * dirty puts the hard limit at dirty and the soft limit at 0.6 of it.
        // That is far below the floor, so set it directly rather than through a reservation.
        dmm.update_threshold(2 * dirty);
        BOOST_REQUIRE(dmm.region_group().over_unspooled_soft_limit());

        // The flush brings the dirty memory back under the soft limit, which relieves the pressure.
        BOOST_REQUIRE(eventually_true([&] { return !dmm.region_group().over_unspooled_soft_limit(); }));
        BOOST_REQUIRE_LT(dmm.unspooled_dirty_memory(), dirty);
    });
}

// Flushing a memtable merges it into the row cache. If that fails
// before the sstables are added, update_cache() falls back to
// invalidating the cache, and if the invalidation fails as well,
// the row cache clears itself. In all cases the flushed data must
// be readable, and the fallbacks are recognized by leaving the
// cache empty where a merge would have kept it populated.
SEASTAR_TEST_CASE(test_update_cache_error_handling) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    testlog.error("Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev)");
    return make_ready_future<>();
#else
    return do_with_cql_env_thread([] (cql_test_env& e) {
        // Compaction would invalidate the cache concurrently with the reads below,
        // and a read that spans a cache update does not populate the cache.
        cquery_nofail(e, "create table t (part int, row int, val text, primary key(part, row)) with compaction = {'class': 'NullCompactionStrategy'}");

        // The injections are scoped to table t so that cache updates of
        // other tables on the same shard are not affected.
        auto set_injection = [&] (std::string_view injection, bool enabled) {
            e.db().invoke_on_all([injection, enabled] (replica::database&) {
                auto& injector = utils::get_local_injector();
                if (enabled) {
                    injector.enable(injection, false, {{"table", "t"}});
                } else {
                    injector.disable(injection);
                }
            }).get();
        };
        auto disarm = defer([&] () noexcept {
            for (auto name : {"row_cache_update_fail", "row_cache_invalidate_prepare_fail", "row_cache_invalidate_updater_fail"}) {
                set_injection(name, false);
            }
        });
        // The partition lives on a single shard, so the caches of the other shards stay empty.
        auto cache_empty = [&] {
            return e.db().map_reduce0([] (replica::database& db) {
                return db.find_column_family("ks", "t").get_row_cache().empty();
            }, true, std::logical_and<bool>()).get();
        };
        std::vector<std::vector<bytes_opt>> expected;
        auto insert_and_flush = [&] (int row) {
            cquery_nofail(e, format("insert into t (part, row, val) values (0, {}, '{}')", row, row));
            expected.push_back({to_bytes(format("{}", row))});
            replica::database::flush_table_on_all_shards(e.db(), "ks", "t").get();
        };
        auto check_rows = [&] {
            require_rows(e, "select val from t where part = 0", expected);
        };

        insert_and_flush(1);
        check_rows(); // populates the cache
        BOOST_REQUIRE(!cache_empty());

        // Control: a regular flush merges the memtable into the cache.
        insert_and_flush(2);
        BOOST_REQUIRE(!cache_empty());
        check_rows();

        // update() fails before executing the external updater:
        // update_cache() falls back to invalidating the cache.
        set_injection("row_cache_update_fail", true);
        insert_and_flush(3);
        BOOST_REQUIRE(cache_empty());
        check_rows();
        BOOST_REQUIRE(!cache_empty());

        // ... and invalidate() fails to prepare its internal updater:
        // the whole cache is cleared instead.
        set_injection("row_cache_invalidate_prepare_fail", true);
        insert_and_flush(4);
        BOOST_REQUIRE(cache_empty());
        check_rows();
        BOOST_REQUIRE(!cache_empty());
        set_injection("row_cache_invalidate_prepare_fail", false);

        // ... and the internal updater of invalidate() fails:
        // do_update() clears the whole cache.
        set_injection("row_cache_invalidate_updater_fail", true);
        insert_and_flush(5);
        BOOST_REQUIRE(cache_empty());
        check_rows();
    });
#endif
}

struct data_file {
    sstables::sstable_version_types version;
    // The decompressed data component.
    sstring data;
};

// Returns the data files of the sstables of the table.
static std::vector<data_file> read_data_files(sharded<replica::database>& db, table_id id) {
    return db.map_reduce0([id] (replica::database& db) -> future<std::vector<data_file>> {
        auto& t = db.find_column_family(id);
        std::vector<data_file> ret;
        for (const auto& sst : co_await t.take_sstable_set_snapshot()) {
            auto permit = co_await db.obtain_reader_permit(t, "test", db::no_timeout, {});
            // A full scan: data_read() can't take a logical range of an sstable
            // that uses physical positions.
            auto stream = co_await sst->data_stream(sst->full_range(), std::move(permit), nullptr, nullptr);
            sstring data;
            co_await stream->consume(std::nullopt, [&] (temporary_buffer<char> buf) -> consumption_result<char> {
                data.append(buf.get(), buf.size());
                return seastar::continue_consuming{};
            });
            co_await stream->close();
            BOOST_REQUIRE_EQUAL(data.size(), sst->data_size());
            ret.push_back({sst->get_version(), std::move(data)});
        }
        co_return ret;
    }, std::vector<data_file>(), [] (std::vector<data_file> a, std::vector<data_file> b) {
        std::ranges::move(b, std::back_inserter(a));
        return a;
    }).get();
}

// Checks that every sample is a full chunk of some data component, so that
// it contains no uninitialized bytes. Returns the versions of the sstables
// that the samples come from.
static sstables::sstable_version_set check_samples(const utils::chunked_vector<temporary_buffer<char>>& samples,
        const std::vector<data_file>& data_files, uint64_t chunk_size) {
    sstables::sstable_version_set versions;
    for (const auto& sample : samples) {
        BOOST_REQUIRE_EQUAL(sample.size(), chunk_size);
        const std::string_view s(sample.get(), sample.size());
        auto it = std::ranges::find_if(data_files, [&] (const data_file& f) {
            return std::string_view(f.data).find(s) != std::string_view::npos;
        });
        BOOST_REQUIRE(it != data_files.end());
        versions.insert(it->version);
    }
    return versions;
}

// make_table_for_sampling() chooses the version of each sstable with the
// `sstable_format` option, which a table with Parquet sstables does not
// consult. So the tests that use it pin the native format.
static cql_test_config native_format_config() {
    cql_test_config cfg;
    cfg.test_sstable_data_format_default = "native";
    return cfg;
}

// Creates the table ks.`name` with chunks of 1 KiB. For each format in
// `formats`, writes an sstable of about 4 MiB of data, in that format. Then a
// `mu` sstable on each shard has dozens of sampled chunks.
static table_id make_table_for_sampling(cql_test_env& e, std::string_view name, std::vector<std::string_view> formats) {
    e.execute_cql(fmt::format("CREATE TABLE ks.{} (pk int, ck int, v text, PRIMARY KEY (pk, ck))"
            " WITH compaction = {{'class': 'NullCompactionStrategy'}}"
            " AND compression = {{'sstable_compression': 'LZ4Compressor', 'chunk_length_in_kb': 1}}", name)).get();
    const auto id = e.local_db().find_schema("ks", sstring(name))->id();
    auto insert = e.prepare(fmt::format("INSERT INTO ks.{} (pk, ck, v) VALUES (?, ?, ?)", name)).get();
    for (size_t n = 0; n < formats.size(); ++n) {
        e.db_config().sstable_format.set_value_on_all_shards(sstring(formats[n]), utils::config_file::config_source::Internal).get();
        for (int i = 0; i < 400; ++i) {
            e.execute_prepared(insert, {
                cql3::raw_value::make_value(int32_type->decompose(i % 10)),
                cql3::raw_value::make_value(int32_type->decompose(int32_t(n * 1000 + i))),
                cql3::raw_value::make_value(utf8_type->decompose(tests::random::get_sstring(10000))),
            }).get();
        }
        replica::database::flush_table_on_all_shards(e.db(), id).get();
    }
    return id;
}

// Checks that sample_data_files() samples a table with sstables of both an
// older format and `mu`. CompressionInfo.db of `mu` stores only a sample of the
// chunk offsets, so its samples start in the sampled chunks.
SEASTAR_TEST_CASE(test_sample_data_files_mixed_formats) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        const auto id = make_table_for_sampling(e, "t", {"me", "mu", "me", "mu"});
        const auto data_files = read_data_files(e.db(), id);
        const auto all_versions = sstables::sstable_version_set{sstables::sstable_version_types::me, sstables::sstable_version_types::mu};
        sstables::sstable_version_set data_file_versions;
        for (const auto& f : data_files) {
            data_file_versions.insert(f.version);
        }
        BOOST_REQUIRE(data_file_versions == all_versions);

        // Samples smaller than a chunk start at a random place in a chunk.
        // Larger samples continue into the next chunks.
        for (const uint64_t chunk_size : {512, 4096}) {
            testlog.info("chunk_size {}", chunk_size);
            const uint64_t n_chunks = 64;
            auto samples = e.local_db().sample_data_files(id, chunk_size, n_chunks).get();
            BOOST_REQUIRE_EQUAL(samples.size(), n_chunks);
            BOOST_REQUIRE(check_samples(samples, data_files, chunk_size) == all_versions);
        }

        // A sample larger than sampled_chunk_min_data can run past the end of
        // the data of a `mu` sstable. Such a sample is left out, so the result
        // can be short, but the other samples are valid.
        {
            const uint64_t chunk_size = 4 * sstables::sampled_chunk_min_data;
            const uint64_t n_chunks = 64;
            auto samples = e.local_db().sample_data_files(id, chunk_size, n_chunks).get();
            testlog.info("chunk_size {}: {} samples", chunk_size, samples.size());
            BOOST_REQUIRE_LE(samples.size(), n_chunks);
            // Most samples fit in the data, so some samples are left.
            BOOST_REQUIRE_GT(samples.size(), 0);
            check_samples(samples, data_files, chunk_size);
        }
    }, native_format_config());
}

// Checks that sample_data_files() draws with replacement: a request for more
// samples than the `mu` sstables have sampled chunks is met in full, by
// repeating samples.
SEASTAR_TEST_CASE(test_sample_data_files_with_replacement) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        const auto id = make_table_for_sampling(e, "t", {"mu", "mu"});
        const auto data_files = read_data_files(e.db(), id);
        // The number of distinct samples of the size of a chunk.
        const uint64_t n_distinct = e.db().map_reduce0([id] (replica::database& db) -> future<uint64_t> {
            uint64_t n = 0;
            for (const auto& sst : co_await db.find_column_family(id).take_sstable_set_snapshot()) {
                n += sst->get_compression().sample_size();
            }
            co_return n;
        }, uint64_t(0), std::plus<uint64_t>()).get();
        testlog.info("{} distinct samples", n_distinct);
        BOOST_REQUIRE_GT(n_distinct, 50);

        const uint64_t chunk_size = 1024;
        for (const uint64_t n_chunks : {n_distinct / 4, n_distinct, 2 * n_distinct}) {
            testlog.info("n_chunks {}", n_chunks);
            auto samples = e.local_db().sample_data_files(id, chunk_size, n_chunks).get();
            BOOST_REQUIRE_EQUAL(samples.size(), n_chunks);
            check_samples(samples, data_files, chunk_size);
            // The chunks hold random data, so distinct chunks hold distinct bytes.
            const auto distinct = samples
                    | std::views::transform([] (const temporary_buffer<char>& b) { return std::string_view(b.get(), b.size()); })
                    | std::ranges::to<std::set>();
            BOOST_REQUIRE_LE(distinct.size(), n_distinct);
            if (n_chunks > n_distinct) {
                BOOST_REQUIRE_LT(distinct.size(), samples.size());
            }
        }
    }, native_format_config());
}

// The Data file of a `mu_parquet` sstable holds encoded and compressed Parquet
// pages, which are no sample of the data for dictionary training. Only the
// other sstables of a table are sampled.
SEASTAR_TEST_CASE(test_sample_data_files_skips_parquet_data_files) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE ks_sample WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': false}").get();
        e.execute_cql("CREATE TABLE ks_sample.t (pk int PRIMARY KEY, v text)").get();
        auto& db = e.local_db();
        auto& t = db.find_column_family("ks_sample", "t");
        auto s = t.schema();
        constexpr uint64_t chunk_size = 4096;
        constexpr uint64_t n_chunks = 16;

        utils::chunked_vector<mutation> muts;
        const auto& v = *s->get_column_definition("v");
        for (const auto& dk : tests::generate_partition_keys(100, s)) {
            mutation m(s, dk);
            m.set_clustered_cell(clustering_key::make_empty(), v, atomic_cell::make_live(*utf8_type, 1, utf8_type->decompose(sstring(1000, 'x'))));
            muts.push_back(std::move(m));
        }
        auto sst = make_sstable_containing(t.get_sstables_manager().make_sstable(s, t.get_table_storage(), t.get_sstable_generation_generator()(),
                sstables::sstable_state::normal, sstables::sstable_version_types::mu_parquet), std::move(muts)).get();
        BOOST_REQUIRE_GE(sst->data_size(), n_chunks * chunk_size);
        t.add_sstable_and_update_cache(sst).get();
        BOOST_REQUIRE(db.sample_data_files(s->id(), chunk_size, n_chunks).get().empty());

        for (int i = 0; i < 100; ++i) {
            e.execute_cql(format("INSERT INTO ks_sample.t (pk, v) VALUES ({}, '{}')", i, sstring(1000, 'y'))).get();
        }
        t.flush().get();
        const auto samples = db.sample_data_files(s->id(), chunk_size, n_chunks).get();
        BOOST_REQUIRE_EQUAL(samples.size(), n_chunks);
    }, [] {
        // The flush above must write a native sstable.
        cql_test_config cfg;
        cfg.test_sstable_data_format_default = "native";
        return cfg;
    }());
}

BOOST_AUTO_TEST_SUITE_END()
