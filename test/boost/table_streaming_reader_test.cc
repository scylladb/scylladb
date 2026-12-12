/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#undef SEASTAR_TESTING_MAIN
#include <seastar/util/closeable.hh>
#include <seastar/util/defer.hh>
#include <seastar/testing/test_case.hh>

#include <algorithm>
#include <map>
#include <set>

#include "dht/i_partitioner.hh"
#include "test/lib/cql_test_env.hh"
#include "test/lib/reader_concurrency_semaphore.hh"
#include "types/types.hh"
#include "schema/schema.hh"
#include "replica/database.hh"
#include "locator/tablets.hh"
#include "readers/mutation_reader.hh"
#include "mutation/mutation.hh"
#include "sstables/exceptions.hh"
#include "test/lib/sstable_utils.hh"
#include "db/commitlog/commitlog.hh"
#include "db/config.hh"
#include "utils/error_injection.hh"

BOOST_AUTO_TEST_SUITE(table_streaming_reader_test)

// Verifies that the streaming reader can read memtables from multiple tablets
// (storage groups) on the same shard. The test creates a streaming reader on
// two token ranges belonging to different tablets and verifies that the
// memtable data from both tablets is read, while data from other tablets are not.
SEASTAR_TEST_CASE(test_streaming_reader_reads_all_tablets_memtables) {
    if (this_smp_shard_count() > 1) {
        std::cerr << "Cannot run test " << get_name() << " with this_smp_shard_count() > 2" << std::endl;
        return make_ready_future<>();
    }
    return do_with_cql_env_thread([] (cql_test_env& e) {
        auto ks_name = sstring("test_ks");
        // The test runs on a single shard (see custom_args in test_config.yaml),
        // so this shard owns all tablets.
        e.execute_cql(format("CREATE KEYSPACE {} "
                "WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} "
                "AND tablets = {{'enabled': true, 'initial': 4}}", ks_name)).get();
        e.execute_cql(format("CREATE TABLE {}.t (pk int PRIMARY KEY, v int)", ks_name)).get();

        auto& db = e.local_db();
        auto s = db.find_schema(ks_name, "t");
        auto uuid = s->id();
        auto& table = db.find_column_family(uuid);

        auto& stm = db.get_shared_token_metadata();
        const auto& tmap = stm.get()->tablets().get_tablet_map(uuid);

        // Find one representative partition key per tablet.
        // Data is applied to the memtable (not flushed) so that the streaming
        // reader must go through add_memtables_to_reader_list(). The tablet map
        // is ordered by token, so iterating it in ascending tablet_id order also
        // yields keys in ascending token order (required for sorted ranges).
        std::map<locator::tablet_id, dht::decorated_key> keys_by_tablet;
        for (int32_t i = 0; i < 100000 && keys_by_tablet.size() < 3; ++i) {
            auto pkey = partition_key::from_single_value(*s, int32_type->decompose(i));
            auto dk = dht::decorate_key(*s, pkey);
            auto tid = tmap.get_tablet_id(dk.token());
            keys_by_tablet.try_emplace(tid, std::move(dk));
        }
        BOOST_REQUIRE_MESSAGE(keys_by_tablet.size() >= 3, "Could not find keys in three distinct tablets");

        // Pick three tablets in ascending token order. Insert one key to each
        // one of them and then stream the outer two (non-adjacent) tablets.
        auto it = keys_by_tablet.begin();
        const dht::decorated_key& low_key = (it++)->second;
        const dht::decorated_key& mid_key = (it++)->second;
        const dht::decorated_key& high_key = (it++)->second;

        auto apply = [&] (const dht::decorated_key& dk, int32_t v) {
            mutation m(s, dk);
            m.set_clustered_cell(clustering_key_prefix::make_empty(), "v", v, api::new_timestamp());
            db.apply(s, freeze(m), tracing::trace_state_ptr(), db::commitlog::force_sync::no, db::no_timeout).get();
        };
        apply(low_key, 1);
        apply(mid_key, 2);
        apply(high_key, 3);

        // Two sorted, disjoint singular ranges in non-adjacent tablets. The
        // middle tablet is not covered by any range.
        dht::partition_range_vector ranges;
        ranges.push_back(dht::partition_range::make_singular(low_key));
        ranges.push_back(dht::partition_range::make_singular(high_key));

        tests::reader_concurrency_semaphore_wrapper semaphore;
        auto reader = table.make_streaming_reader(s, semaphore.make_permit(), ranges, gc_clock::now());
        auto close_reader = deferred_close(reader);

        std::set<dht::decorated_key, dht::decorated_key::less_comparator> read_keys{
                dht::decorated_key::less_comparator(s)};
        while (auto mutation = read_mutation_from_mutation_reader(reader).get()) {
            read_keys.insert(mutation->decorated_key());
        }

        BOOST_REQUIRE_MESSAGE(read_keys.contains(low_key),
                "Streaming reader missed the partition in the first range's tablet");
        BOOST_REQUIRE_MESSAGE(read_keys.contains(high_key),
                "Streaming reader missed the partition in the second range's tablet");
        BOOST_REQUIRE_MESSAGE(!read_keys.contains(mid_key),
                "Streaming reader returned a partition from an unrequested tablet");
    });
}

// Verifies that the streaming reader checks the integrity of the sstables
// it reads also when it reads a single partition of a table with tablets -
// which the table reads with the sstable set's single-partition reader.
// The test corrupts the Data component of an uncompressed sstable, whose
// checksums are verified only by a reader which checks integrity, and
// expects the read to fail the checksum check.
SEASTAR_TEST_CASE(test_streaming_reader_checks_integrity_of_single_partition) {
    if (this_smp_shard_count() > 1) {
        std::cerr << "Cannot run test " << get_name() << " with this_smp_shard_count() > 1" << std::endl;
        return make_ready_future<>();
    }
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE test_ks "
                "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                "AND tablets = {'enabled': true}").get();
        e.execute_cql("CREATE TABLE test_ks.t (pk int PRIMARY KEY, v int) "
                "WITH compression = {'sstable_compression': ''}").get();
        e.execute_cql("INSERT INTO test_ks.t (pk, v) VALUES (1, 1)").get();

        auto& db = e.local_db();
        auto s = db.find_schema("test_ks", "t");
        auto& table = db.find_column_family(s->id());
        table.flush().get();
        auto sstables = table.get_sstables();
        BOOST_REQUIRE_EQUAL(sstables->size(), 1);
        auto sst = *sstables->begin();

        // Overwrite the beginning of the Data component.
        auto f = open_file_dma(sstables::test(sst).filename(component_type::Data).native(), open_flags::wo).get();
        auto len = f.disk_write_dma_alignment();
        auto buf = temporary_buffer<char>::aligned(f.memory_dma_alignment(), len);
        std::fill(buf.get_write(), buf.get_write() + len, 0xba);
        f.dma_write(0, buf.get(), len).get();
        f.close().get();

        auto dk = dht::decorate_key(*s, partition_key::from_single_value(*s, int32_type->decompose(1)));
        auto range = dht::partition_range::make_singular(dk);
        tests::reader_concurrency_semaphore_wrapper semaphore;
        auto reader = table.make_streaming_reader(s, semaphore.make_permit(), range, gc_clock::now());
        auto close_reader = deferred_close(reader);
        BOOST_REQUIRE_EXCEPTION(read_mutation_from_mutation_reader(reader).get(), sstables::malformed_sstable_exception,
                [] (const sstables::malformed_sstable_exception& e) {
                    return sstring(e.what()).find("failed checksum") != sstring::npos;
                });
    });
}

// Verifies that the streaming reader checks the integrity of the sstables
// it reads also when it reads a single partition of a table with
// TimeWindowCompactionStrategy - which the table reads with the optimized
// single-partition reader of the time-series sstable set.
// The test corrupts the Data component of an uncompressed sstable, whose
// checksums are verified only by a reader which checks integrity, and
// expects the read to fail the checksum check.
SEASTAR_TEST_CASE(test_streaming_reader_checks_integrity_of_single_partition_twcs) {
    if (this_smp_shard_count() > 1) {
        std::cerr << "Cannot run test " << get_name() << " with this_smp_shard_count() > 1" << std::endl;
        return make_ready_future<>();
    }
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE test_ks "
                "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                "AND tablets = {'enabled': false}").get();
        e.execute_cql("CREATE TABLE test_ks.t (pk int, ck int, v int, PRIMARY KEY (pk, ck)) "
                "WITH compaction = {'class': 'TimeWindowCompactionStrategy', 'enable_optimized_twcs_queries': 'true'} "
                "AND compression = {'sstable_compression': ''}").get();
        e.execute_cql("INSERT INTO test_ks.t (pk, ck, v) VALUES (1, 1, 1)").get();

        auto& db = e.local_db();
        auto s = db.find_schema("test_ks", "t");
        auto& table = db.find_column_family(s->id());
        table.flush().get();
        auto sstables = table.get_sstables();
        BOOST_REQUIRE_EQUAL(sstables->size(), 1);
        auto sst = *sstables->begin();

        // Overwrite the beginning of the Data component.
        auto f = open_file_dma(sstables::test(sst).filename(component_type::Data).native(), open_flags::wo).get();
        auto len = f.disk_write_dma_alignment();
        auto buf = temporary_buffer<char>::aligned(f.memory_dma_alignment(), len);
        std::fill(buf.get_write(), buf.get_write() + len, 0xba);
        f.dma_write(0, buf.get(), len).get();
        f.close().get();

        auto dk = dht::decorate_key(*s, partition_key::from_single_value(*s, int32_type->decompose(1)));
        auto range = dht::partition_range::make_singular(dk);
        tests::reader_concurrency_semaphore_wrapper semaphore;
        const auto clustering_filter_count = table.cf_stats()->clustering_filter_count;
        auto reader = table.make_streaming_reader(s, semaphore.make_permit(), range, gc_clock::now());
        auto close_reader = deferred_close(reader);
        // Only the optimized single-partition reader uses the clustering filter.
        BOOST_REQUIRE_EQUAL(table.cf_stats()->clustering_filter_count, clustering_filter_count + 1);
        BOOST_REQUIRE_EXCEPTION(read_mutation_from_mutation_reader(reader).get(), sstables::malformed_sstable_exception,
                [] (const sstables::malformed_sstable_exception& e) {
                    return sstring(e.what()).find("failed checksum") != sstring::npos;
                });
    });
}

// Verifies that the streaming reader of a logstor table can move from one
// singular range to the next one. The multi-range reader asks its source for a
// reader that it can fast-forward, and a logstor reader of a singular range
// supports that only when it gets the forwarding flags.
SEASTAR_TEST_CASE(test_logstor_streaming_reader_forwards_across_singular_ranges) {
    if (this_smp_shard_count() > 1) {
        std::cerr << "Cannot run test " << get_name() << " with this_smp_shard_count() > 1" << std::endl;
        return make_ready_future<>();
    }
    auto db_cfg = make_shared<db::config>();
    db_cfg->experimental_features({db::experimental_features_t::feature::LOGSTOR});
    db_cfg->logstor_disk_size_in_mb(20);
    db_cfg->logstor_file_size_in_mb(1);
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE test_ks "
                "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                "AND tablets = {'enabled': true}").get();
        e.execute_cql("CREATE TABLE test_ks.t (pk int PRIMARY KEY, v int) WITH storage_engine = 'logstor'").get();
        for (int pk = 0; pk < 3; ++pk) {
            e.execute_cql(format("INSERT INTO test_ks.t (pk, v) VALUES ({}, {})", pk, pk)).get();
        }

        auto& db = e.local_db();
        auto s = db.find_schema("test_ks", "t");
        auto& table = db.find_column_family(s->id());

        std::vector<dht::decorated_key> keys;
        for (int pk = 0; pk < 3; ++pk) {
            keys.push_back(dht::decorate_key(*s, partition_key::from_single_value(*s, int32_type->decompose(pk))));
        }
        std::ranges::sort(keys, dht::decorated_key::less_comparator(s));

        auto read_keys = [&] (mutation_reader& reader) {
            std::vector<dht::decorated_key> read;
            while (auto m = read_mutation_from_mutation_reader(reader).get()) {
                read.push_back(m->decorated_key());
            }
            return read;
        };
        auto require_keys = [&] (const std::vector<dht::decorated_key>& actual, const std::vector<dht::decorated_key>& expected) {
            BOOST_REQUIRE_EQUAL(actual.size(), expected.size());
            for (size_t i = 0; i < actual.size(); ++i) {
                BOOST_REQUIRE(actual[i].equal(*s, expected[i]));
            }
        };

        tests::reader_concurrency_semaphore_wrapper semaphore;

        // The multi-range overload, with the middle key left out.
        {
            dht::partition_range_vector ranges{
                    dht::partition_range::make_singular(keys[0]),
                    dht::partition_range::make_singular(keys[2])};
            auto reader = table.make_streaming_reader(s, semaphore.make_permit(), ranges, gc_clock::now());
            auto close_reader = deferred_close(reader);
            require_keys(read_keys(reader), {keys[0], keys[2]});
        }

        // The single-range overload, which the caller fast-forwards.
        {
            auto reader = table.make_streaming_reader(s, semaphore.make_permit(), dht::partition_range::make_singular(keys[0]),
                    s->full_slice(), mutation_reader::forwarding::yes, gc_clock::now());
            auto close_reader = deferred_close(reader);
            require_keys(read_keys(reader), {keys[0]});
            auto next_range = dht::partition_range::make_singular(keys[2]);
            reader.fast_forward_to(next_range).get();
            require_keys(read_keys(reader), {keys[2]});
        }
    }, std::move(db_cfg));
}

// Compaction can't change a stream with no deletion time and no dropped
// column, so the streaming reader skips it.
SEASTAR_TEST_CASE(test_streaming_reader_compacts_only_when_needed) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    std::cerr << "Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).\n";
    return make_ready_future<>();
#else
    if (this_smp_shard_count() > 1) {
        std::cerr << "Cannot run test " << get_name() << " with this_smp_shard_count() > 1" << std::endl;
        return make_ready_future<>();
    }
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE test_ks "
                "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
        tests::reader_concurrency_semaphore_wrapper semaphore;
        utils::get_local_injector().enable("streaming_compaction_needed");
        auto defer_disable = defer([] () noexcept { utils::get_local_injector().disable("streaming_compaction_needed"); });
        // Clears the reported decision first, so a reader that reports nothing fails the test.
        auto needed = [&] (std::function<mutation_reader()> make_reader) {
            utils::get_local_injector().set_parameter("streaming_compaction_needed", "needed", "");
            auto rd = make_reader();
            auto close_rd = deferred_close(rd);
            const auto reported = utils::get_local_injector().get_injection_parameters("streaming_compaction_needed").at("needed");
            BOOST_REQUIRE(reported == "true" || reported == "false");
            return reported == "true";
        };
        auto compaction_needed = [&] (replica::table& table, bool flush) {
            if (flush) {
                table.flush().get();
            }
            auto s = table.schema();
            const auto range = dht::partition_range::make_open_ended_both_sides();
            const bool single_needed = needed([&] {
                return table.make_streaming_reader(s, semaphore.make_permit(), range, s->full_slice(), mutation_reader::forwarding::no, gc_clock::now());
            });
            const auto ranges = dht::partition_range_vector{range};
            BOOST_REQUIRE_EQUAL(needed([&] { return table.make_streaming_reader(s, semaphore.make_permit(), ranges, gc_clock::now()); }), single_needed);
            // This overload reads only the given sstables, so it checks no memtable.
            const bool from_set_needed = needed([&] {
                return table.make_streaming_reader(s, semaphore.make_permit(), range,
                        make_lw_shared<sstables::sstable_set>(table.get_sstable_set()), gc_clock::now());
            });
            if (flush) {
                BOOST_REQUIRE_EQUAL(from_set_needed, single_needed);
            }
            return single_needed;
        };
        // Each case gets a fresh table holding a single live row.
        int tables = 0;
        auto make_table = [&] () -> std::pair<sstring, replica::table*> {
            auto name = format("test_ks.t{}", tables++);
            e.execute_cql(format("CREATE TABLE {} (pk int, ck int, v int, w int, m map<int, int>, s int static, PRIMARY KEY (pk, ck))", name)).get();
            e.execute_cql(format("INSERT INTO {} (pk, ck, v) VALUES (0, 0, 0)", name)).get();
            auto& table = e.local_db().find_column_family("test_ks", format("t{}", tables - 1));
            BOOST_REQUIRE(!compaction_needed(table, false));
            BOOST_REQUIRE(!compaction_needed(table, true));
            return {name, &table};
        };
        for (auto stmt : {"INSERT INTO {} (pk, ck, v) VALUES (0, 1, 1) USING TTL 1000",
                          "DELETE v FROM {} WHERE pk = 0 AND ck = 0",
                          "DELETE FROM {} WHERE pk = 0 AND ck = 0",
                          "DELETE FROM {} WHERE pk = 0 AND ck > 5",
                          "DELETE FROM {} WHERE pk = 0",
                          "UPDATE {} SET m = {{1: 1}} WHERE pk = 0 AND ck = 0",
                          "DELETE s FROM {} WHERE pk = 0"}) {
            auto [name, table] = make_table();
            e.execute_cql(fmt::format(fmt::runtime(stmt), name)).get();
            BOOST_REQUIRE_MESSAGE(compaction_needed(*table, false), stmt);
            BOOST_REQUIRE_MESSAGE(compaction_needed(*table, true), stmt);
        }
        auto [name, table] = make_table();
        e.execute_cql(format("ALTER TABLE {} DROP w", name)).get();
        BOOST_REQUIRE(compaction_needed(*table, false));

        // A deletion in one tablet leaves the streams of the other tablets uncompacted.
        e.execute_cql("CREATE KEYSPACE test_ks_tablets "
                "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                "AND tablets = {'enabled': true, 'initial': 4}").get();
        e.execute_cql("CREATE TABLE test_ks_tablets.t (pk int PRIMARY KEY, v int) WITH tablets = {'min_tablet_count': 4}").get();
        auto& tt = e.local_db().find_column_family("test_ks_tablets", "t");
        auto ts = tt.schema();
        const auto tm = e.local_db().get_shared_token_metadata().get();
        const auto& tmap = tm->tablets().get_tablet_map(ts->id());
        auto key = [&] (int32_t pk) {
            return dht::decorate_key(*ts, partition_key::from_single_value(*ts, int32_type->decompose(pk)));
        };
        int32_t other = 1;
        while (tmap.get_tablet_id(key(other).token()) == tmap.get_tablet_id(key(0).token())) {
            ++other;
        }
        e.execute_cql("INSERT INTO test_ks_tablets.t (pk, v) VALUES (0, 0)").get();
        e.execute_cql(format("INSERT INTO test_ks_tablets.t (pk, v) VALUES ({}, 0)", other)).get();
        e.execute_cql(format("DELETE FROM test_ks_tablets.t WHERE pk = {}", other)).get();
        const auto range_of = [&] (int32_t pk) { return dht::partition_range::make_singular(key(pk)); };
        auto both = dht::partition_range_vector{range_of(0), range_of(other)};
        if (key(other).less_compare(*ts, key(0))) {
            std::ranges::reverse(both);
        }
        for (bool flush : {false, true}) {
            if (flush) {
                tt.flush().get();
            }
            BOOST_REQUIRE(!needed([&] { return tt.make_streaming_reader(ts, semaphore.make_permit(), range_of(0), gc_clock::now()); }));
            BOOST_REQUIRE(needed([&] { return tt.make_streaming_reader(ts, semaphore.make_permit(), range_of(other), gc_clock::now()); }));
            BOOST_REQUIRE(needed([&] { return tt.make_streaming_reader(ts, semaphore.make_permit(), both, gc_clock::now()); }));
        }
        // A reader that can be fast-forwarded may read the other tablet's sstable later.
        BOOST_REQUIRE(needed([&] {
            return tt.make_streaming_reader(ts, semaphore.make_permit(), range_of(0), ts->full_slice(), mutation_reader::forwarding::yes, gc_clock::now());
        }));
    });
#endif
}

BOOST_AUTO_TEST_SUITE_END()
