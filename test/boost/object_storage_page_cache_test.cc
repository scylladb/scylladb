/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

// Tests for the object storage page cache.

#include <filesystem>
#include <set>
#include <boost/test/unit_test.hpp>

#undef SEASTAR_TESTING_MAIN
#include <seastar/core/smp.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/thread.hh>
#include <seastar/core/when_all.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/core/with_timeout.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/testing/thread_test_case.hh>
#include <seastar/util/closeable.hh>
#include <seastar/util/defer.hh>
#include <seastar/util/memory-data-sink.hh>
#include <seastar/util/memory-data-source.hh>

#include "clocks-impl.hh"
#include "compaction/compaction_descriptor.hh"
#include "compaction/compaction_group_view.hh"
#include "compaction/compaction_manager.hh"
#include "compaction/compaction_strategy.hh"
#include "compaction/strategy_control.hh"
#include "cql3/query_processor.hh"
#include "cql3/untyped_result_set.hh"
#include "db/config.hh"
#include "db_clock.hh"
#include "db/object_storage_page_cache_table.hh"
#include "db/schema_tables.hh"
#include "db/snapshot-ctl.hh"
#include "dht/fixed_shard.hh"
#include "replica/database.hh"
#include "replica/distributed_loader.hh"
#include "replica/memtable.hh"
#include "schema/schema_builder.hh"
#include "sstables/compress.hh"
#include "sstables/decompressing_cursor.hh"
#include "sstables/object_storage_page_cache_compaction.hh"
#include "sstables/object_storage_page_cache_geometry.hh"
#include "sstables/object_storage_page_cache_file.hh"
#include "sstables/object_storage_page_cache_source.hh"
#include "sstables/sstables_manager.hh"
#include "test/lib/cql_test_env.hh"
#include "test/lib/eventually.hh"
#include "test/lib/reader_concurrency_semaphore.hh"
#include "test/lib/sstable_test_env.hh"
#include "test/lib/sstable_utils.hh"
#include "tombstone_gc_options.hh"
#include "utils/UUID_gen.hh"
#include "utils/disk_space_monitor.hh"
#include "utils/error_injection.hh"
#include "utils/memory_limit_reached.hh"

BOOST_AUTO_TEST_SUITE(object_storage_page_cache_test)

// The properties of system_cache.pagecache which make it suitable for a cache.
SEASTAR_TEST_CASE(test_pagecache_table_properties) {
    return do_with_cql_env([] (cql_test_env& env) -> future<> {
        auto& table = env.local_db().find_column_family(db::object_storage_page_cache_table::SYSTEM_CACHE, db::object_storage_page_cache_table::PAGECACHE);
        auto s = table.schema();
        // Check that each partition is stored on the shard named in its key.
        BOOST_REQUIRE_EQUAL(s->get_partitioner().name(), dht::fixed_shard_partitioner::classname);
        // Check that the pages are not also cached in the row cache.
        BOOST_REQUIRE(!s->caching_options().enabled());
        // Check that writes skip the commitlog.
        BOOST_REQUIRE(!env.local_db().find_keyspace(db::object_storage_page_cache_table::SYSTEM_CACHE).metadata()->durable_writes());
        BOOST_REQUIRE(!table.durable_writes());
        // Check that tombstones, e.g., of evicted pages, can be purged at once.
        BOOST_REQUIRE(s->tombstone_gc_options().mode() == tombstone_gc_mode::immediate);
        co_return;
    });
}

// The timestamps of the cache's writes increase, even when they are taken in
// the same microsecond - so a write of a row, its deletion, and a write
// again apply in this order.
SEASTAR_THREAD_TEST_CASE(test_page_cache_timestamps_increase) {
    auto previous = db::object_storage_page_cache_table::next_timestamp();
    for (int i = 0; i < 1000; i++) {
        auto ts = db::object_storage_page_cache_table::next_timestamp();
        BOOST_REQUIRE_GT(ts, previous);
        previous = ts;
    }
}

// A row of system_cache.pagecache is stored on the shard named by its
// "shard" column, whichever shard writes it.
SEASTAR_TEST_CASE(test_pagecache_row_stored_on_its_shard) {
    return do_with_cql_env([] (cql_test_env& env) -> future<> {
        auto sstable = utils::UUID_gen::get_time_UUID();
        auto& qp = env.local_qp();
        for (unsigned shard = 0; shard < this_smp_shard_count(); shard++) {
            co_await qp.execute_internal(
                    "INSERT INTO system_cache.pagecache (shard, sstable, component, offset, page) VALUES (?, ?, ?, ?, ?)",
                    {int16_t(shard), sstable, sstring("Data"), int64_t(0), data_value(bytes(1, int8_t(shard)))},
                    cql3::query_processor::cache_internal::no);
        }

        // Check that each shard's memtable holds exactly one partition: the
        // one naming that shard.
        co_await env.db().invoke_on_all([] (replica::database& db) {
            auto& table = db.find_column_family(db::object_storage_page_cache_table::SYSTEM_CACHE, db::object_storage_page_cache_table::PAGECACHE);
            size_t partitions = 0;
            table.for_each_active_memtable([&] (replica::memtable& m) {
                partitions += m.partition_count();
            });
            BOOST_REQUIRE_EQUAL(partitions, 1);
        });

        // Check that each shard's row is read back.
        for (unsigned shard = 0; shard < this_smp_shard_count(); shard++) {
            auto rs = co_await qp.execute_internal(
                    "SELECT page FROM system_cache.pagecache WHERE shard = ? AND sstable = ? AND component = ?",
                    {int16_t(shard), sstable, sstring("Data")},
                    cql3::query_processor::cache_internal::no);
            BOOST_REQUIRE_EQUAL(rs->size(), 1);
            BOOST_REQUIRE_EQUAL(rs->one().get_blob_unfragmented("page"), bytes(1, int8_t(shard)));
        }
    });
}

// An older version of Scylla let users create a keyspace named system_cache,
// which is now the name of a system keyspace. The schema of a system keyspace
// isn't loaded from the schema tables, so the user's keyspace would silently
// disappear: the node refuses to start instead.
SEASTAR_TEST_CASE(test_user_keyspace_named_system_cache_prevents_startup) {
    return do_with_cql_env([] (cql_test_env& env) -> future<> {
        // Check that the system keyspaces whose schema is in the schema tables
        // - system and system_schema - don't stop the node from starting.
        co_await replica::distributed_loader::check_no_user_keyspace_with_system_name(env.db());
        // The row which an older version's CREATE KEYSPACE system_cache wrote.
        co_await env.local_qp().execute_internal(
                "INSERT INTO system_schema.keyspaces (keyspace_name, durable_writes, replication) VALUES (?, ?, ?)",
                {sstring(db::object_storage_page_cache_table::SYSTEM_CACHE), true,
                 make_map_value(map_type_impl::get_instance(utf8_type, utf8_type, false), map_type_impl::native_type{
                        {sstring("class"), sstring("org.apache.cassandra.locator.SimpleStrategy")},
                        {sstring("replication_factor"), sstring("1")}})},
                cql3::query_processor::cache_internal::no);
        // Check that the node refuses to start, naming the keyspace.
        auto f = co_await coroutine::as_future(replica::distributed_loader::check_no_user_keyspace_with_system_name(env.db()));
        BOOST_REQUIRE(f.failed());
        BOOST_REQUIRE_EXCEPTION(f.get(), std::runtime_error, [] (const std::runtime_error& e) {
            return std::string_view(e.what()).find("A user keyspace named system_cache exists") != std::string_view::npos;
        });
    });
}

using page = sstables::object_storage_page_cache::page;
using enum sstables::component_type;

static temporary_buffer<char> make_page(char fill, size_t size = 4096) {
    temporary_buffer<char> buf(size);
    std::fill_n(buf.get_write(), size, fill);
    return buf;
}

// Copies pages of the sstable's Data component to the cache, with the given
// last hit, through a copied_pages_writer - as compaction and caching on
// flush do: "count" pages of 4096 bytes filled with "fill", the first at
// "first", and each one after the previous one. Returns how many of them
// were cached.
static size_t copy_pages(db::object_storage_page_cache_table& cache, sstables::sstable_id sst, uint64_t first, size_t count,
        char fill, std::optional<db_clock::time_point> last_hit) {
    auto writer = cache.make_copied_pages_writer(sst, Data);
    BOOST_REQUIRE(writer);
    auto close_writer = deferred_close(*writer);
    size_t cached = 0;
    for (size_t i = 0; i < count; i++) {
        cached += writer->put(first + i * 4096, make_page(fill), last_hit).get();
    }
    writer->finish().get();
    return cached;
}

struct expected_page {
    uint64_t offset;
    char fill;
    size_t size = 4096;
};

static void check_pages(const std::vector<page>& pages, std::vector<expected_page> expected) {
    BOOST_REQUIRE_EQUAL(pages.size(), expected.size());
    for (size_t i = 0; i < pages.size(); i++) {
        BOOST_REQUIRE_EQUAL(pages[i].offset, expected[i].offset);
        BOOST_REQUIRE_EQUAL(pages[i].data.size(), expected[i].size);
        BOOST_REQUIRE(std::ranges::all_of(pages[i].data, [&] (char c) { return c == expected[i].fill; }));
    }
}

// For the tests of the cache's contents, which don't check its hits.
static const auto no_hits = sstables::populate_disk_cache::no;

// A size limit for the tests of the cache's contents, which don't evict.
static uint64_t unlimited() {
    return 0;
}

// A size limit for the node, in MiB, which tests fill quickly: each shard's
// share of it is at least 512 KiB - 128 pages of 4 KiB - however many shards
// the test runs with, so that a test which caches a fraction of a shard's
// limit, or a little more than it, has enough pages for that.
static uint64_t small_size_in_mb() {
    return (this_smp_shard_count() + 1) / 2;
}

// Each shard's limit with small_size_in_mb().
static uint64_t small_shard_limit() {
    return small_size_in_mb() * 1024 * 1024 / this_smp_shard_count();
}

// The size to which a cache which evicts by compaction evicts: 85% of its
// limit (see object_storage_page_cache_table::eviction_target()).
static uint64_t compaction_eviction_target(uint64_t limit) {
    return limit / 20 * 17;
}

// For how many pages, at most, each shard's filter of the pages whose hits
// it recorded is sized - fewer than by default, to save the tests' memory.
static uint64_t remembered_hits(uint64_t n = 100000) {
    return n;
}

// A new sstable id - the same ids, in the same order, in every run. So each
// test's outcome is the same in every run: which pages the filter of the
// pages hit in a pass misjudges (see test_page_cache_hit_filter) depends on
// the pages' keys, and so on their sstables' ids. The tests call this only on
// one shard, in a fixed order.
static sstables::sstable_id new_sstable_id() {
    static thread_local int64_t count = 0;
    return sstables::sstable_id(utils::UUID(0x5a2e7c40c94b11f1, int64_t(0x8000000000000000ull) + ++count));
}

// Lets a compaction strategy choose among all of a table's sstables, as if no
// compaction were running.
class all_sstables_strategy_control : public compaction::strategy_control {
public:
    bool has_ongoing_compaction(compaction::compaction_group_view&) const noexcept override {
        return false;
    }
    future<std::vector<sstables::shared_sstable>> candidates(compaction::compaction_group_view& t) const override {
        auto set = co_await t.main_sstable_set();
        co_return *set->all() | std::ranges::to<std::vector>();
    }
    future<std::vector<sstables::frozen_sstable_run>> candidates_as_runs(compaction::compaction_group_view& t) const override {
        auto set = co_await t.main_sstable_set();
        co_return set->all_sstable_runs();
    }
};

// system_cache.pagecache_hits is compacted as little as possible: unlike
// other tables, such as system_cache.pagecache, incremental compaction
// doesn't compact a pair of its flushed sstables, but waits for
// min_threshold sstables of a tier.
SEASTAR_TEST_CASE(test_pagecache_hits_compacts_only_min_threshold_sstables) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        using cache_table = db::object_storage_page_cache_table;
        auto& qp = env.local_qp();
        auto& pages_table = env.local_db().find_column_family(cache_table::SYSTEM_CACHE, cache_table::PAGECACHE);
        auto& hits_table = env.local_db().find_column_family(cache_table::SYSTEM_CACHE, cache_table::PAGECACHE_HITS);
        // The test asks the compaction strategy which sstables it would
        // compact, so compactions must not merge them first.
        pages_table.disable_auto_compaction().get();
        hits_table.disable_auto_compaction().get();
        auto sst = new_sstable_id();
        // Writes a row to each table, and flushes both, adding an sstable of
        // the same tiny size to each.
        int64_t offset = 0;
        auto flush_row = [&] {
            qp.execute_internal("INSERT INTO system_cache.pagecache (shard, sstable, component, offset, page) VALUES (?, ?, ?, ?, ?)",
                    {int16_t(this_shard_id()), sst.uuid(), sstring("Data"), offset, data_value(bytes(1, int8_t(1)))},
                    cql3::query_processor::cache_internal::no).get();
            qp.execute_internal("INSERT INTO system_cache.pagecache_hits (shard, sstable, component, offset, size) VALUES (?, ?, ?, ?, ?)",
                    {int16_t(this_shard_id()), sst.uuid(), sstring("Data"), offset, int32_t(1)},
                    cql3::query_processor::cache_internal::no).get();
            offset += 4096;
            pages_table.flush().get();
            hits_table.flush().get();
        };
        all_sstables_strategy_control control;
        auto chosen = [&] (replica::table& t) {
            return t.get_compaction_strategy().get_sstables_for_compaction(t.try_get_compaction_group_view_with_static_sharding(), control).get().sstables.size();
        };
        BOOST_REQUIRE_EQUAL(pages_table.sstables_count(), 0);
        BOOST_REQUIRE_EQUAL(hits_table.sstables_count(), 0);
        flush_row();
        flush_row();
        BOOST_REQUIRE_EQUAL(pages_table.sstables_count(), 2);
        BOOST_REQUIRE_EQUAL(hits_table.sstables_count(), 2);
        // Check that the pair of pagecache's sstables would be compacted...
        BOOST_REQUIRE_EQUAL(chosen(pages_table), 2);
        // ...but not the pair of pagecache_hits' sstables.
        BOOST_REQUIRE_EQUAL(chosen(hits_table), 0);
        // Check that pagecache_hits' sstables are compacted once there are
        // min_threshold of them.
        BOOST_REQUIRE_EQUAL(hits_table.schema()->min_compaction_threshold(), 4);
        flush_row();
        BOOST_REQUIRE_EQUAL(chosen(hits_table), 0);
        flush_row();
        BOOST_REQUIRE_EQUAL(chosen(hits_table), 4);
    });
}

// get_pages() returns the cached pages which start in the given range, in
// offset order.
SEASTAR_TEST_CASE(test_page_cache_get_pages_in_range) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        auto sst = new_sstable_id();
        // The pages are put out of order, so get_pages() has to sort them.
        cache.put_page(sst, Data, 8192, make_page('c')).get();
        cache.put_page(sst, Data, 0, make_page('a')).get();
        cache.put_page(sst, Data, 4096, make_page('b')).get();

        // Check that a range covering all the pages returns all of them.
        check_pages(cache.get_pages(sst, Data, 0, 12288, 100, no_hits).get(), {{0, 'a'}, {4096, 'b'}, {8192, 'c'}});
        // Check that the range includes a page starting at "from", and
        // excludes a page starting at "to".
        check_pages(cache.get_pages(sst, Data, 4096, 8192, 100, no_hits).get(), {{4096, 'b'}});
        // Check that a page starting before "from" is not returned, even if
        // it extends into the range.
        check_pages(cache.get_pages(sst, Data, 1, 4096, 100, no_hits).get(), {});
        // Check that a range without any cached page returns nothing.
        check_pages(cache.get_pages(sst, Data, 12288, 20000, 100, no_hits).get(), {});
    });
}

#ifdef SCYLLA_ENABLE_ERROR_INJECTION
// If writing a page fails after its row in pagecache_hits was written,
// put_page() fails - and still counts the row, because the hand subtracts its
// size when it evicts it.
SEASTAR_TEST_CASE(test_page_cache_put_page_write_error_counts_hits_row) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        auto sst = new_sstable_id();
        const auto write_error = "object_storage_page_cache_put_page_write_error";
        auto& injector = utils::get_local_injector();
        injector.enable(write_error);
        auto disable = defer([&] () noexcept { injector.disable(write_error); });
        // Check that put_page() fails, and the page isn't cached.
        BOOST_REQUIRE_THROW(cache.put_page(sst, Data, 0, make_page('a')).get(), std::runtime_error);
        check_pages(cache.get_pages(sst, Data, 0, 4096, 100, no_hits).get(), {});
        // Check that its row in pagecache_hits is counted.
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), 4096);
    });
}
#endif

// A cursor of read_pages_backwards() returns, for each of the decreasing
// offsets it is asked for, the cached page which ends there - the last page
// which starts before it, in the cursor's range, if it ends there - for a
// reader which reads backwards, in pages of different sizes.
SEASTAR_TEST_CASE(test_page_cache_read_pages_backwards) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        auto sst = new_sstable_id();
        // Pages of different sizes, with a gap between the second and the
        // third - and a page of another component, which ends at the end of
        // the second.
        cache.put_page(sst, Data, 0, make_page('a', 100)).get();
        cache.put_page(sst, Data, 100, make_page('b', 50)).get();
        cache.put_page(sst, Data, 300, make_page('c', 10)).get();
        cache.put_page(sst, Index, 140, make_page('i', 10)).get();
        using result = std::optional<std::pair<uint64_t, sstring>>;
        auto read = [&] (uint64_t from, uint64_t to, std::vector<uint64_t> ends) {
            auto cursor = cache.read_pages_backwards(sst, Data, from, to, no_hits);
            std::vector<result> ret;
            for (auto end : ends) {
                auto page = cursor->get_page_ending_at(end).get();
                ret.push_back(page ? result(std::pair(page->offset, sstring(page->data.get(), page->data.size()))) : std::nullopt);
            }
            cursor->close().get();
            return ret;
        };
        // Check that the pages which end at the offsets are returned, and
        // nothing if the last page before the offset ends before it (200), or
        // after it (120).
        auto pages = read(0, 400, {310, 200, 150, 120, 100});
        BOOST_REQUIRE(pages[0] == std::pair(uint64_t(300), sstring(10, 'c')));
        BOOST_REQUIRE(!pages[1]);
        BOOST_REQUIRE(pages[2] == std::pair(uint64_t(100), sstring(50, 'b')));
        BOOST_REQUIRE(!pages[3]);
        BOOST_REQUIRE(pages[4] == std::pair(uint64_t(0), sstring(100, 'a')));
        // Check that a page which starts before the range, or at its end,
        // isn't returned.
        BOOST_REQUIRE(!read(101, 400, {150})[0]);
        BOOST_REQUIRE(read(100, 400, {150})[0]);
        BOOST_REQUIRE(!read(0, 300, {310})[0]);
    });
}

// A cursor of read_pages() or read_pages_backwards() which is given the
// permit of the read which it serves charges it, without waiting for memory,
// for the memory of its reader of the cache's table, until it closes the
// reader.
SEASTAR_TEST_CASE(test_page_cache_cursor_charges_read_permit) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        auto sst = new_sstable_id();
        for (int i = 0; i < 4; i++) {
            cache.put_page(sst, Data, i * 4096, make_page('a' + i)).get();
        }
        tests::reader_concurrency_semaphore_wrapper semaphore;
        auto permit = semaphore.make_permit();
        auto memory = [&] { return permit.consumed_resources().memory; };

        auto cursor = cache.read_pages(sst, Data, 0, 4 * 4096, no_hits, &permit);
        BOOST_REQUIRE_EQUAL(cursor->get_page(0).get().size(), 4096);
        // Check that the permit is charged for the reader's memory - which
        // holds at least the page after the one returned, which it read
        // ahead.
        BOOST_REQUIRE_GE(memory(), 4096);
        // Check that it is released when the reader is closed.
        cursor->close().get();
        BOOST_REQUIRE_EQUAL(memory(), 0);

        // Check the same for a cursor which reads backwards.
        auto backward = cache.read_pages_backwards(sst, Data, 0, 4 * 4096, no_hits, &permit);
        BOOST_REQUIRE(backward->get_page_ending_at(4 * 4096).get());
        BOOST_REQUIRE_GE(memory(), 4096);
        backward->close().get();
        BOOST_REQUIRE_EQUAL(memory(), 0);
    });
}

// When a read through the cache uses more memory than its semaphore allows
// (its kill limit), with the memory which its cursor charges, the read fails
// - rather than reading the page from the object store, as it does after a
// failure of the cache.
SEASTAR_TEST_CASE(test_page_cache_read_fails_at_kill_limit) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        auto sst = new_sstable_id();
        for (int i = 0; i < 4; i++) {
            cache.put_page(sst, Data, i * 4096, make_page('a' + i)).get();
        }
        // A semaphore of 1 KiB, whose kill limit is 2 KiB, which a read
        // already exceeds.
        reader_concurrency_semaphore semaphore(reader_concurrency_semaphore::for_tests{}, "test", 1, 1024,
                std::numeric_limits<size_t>::max(), utils::updateable_value(std::numeric_limits<uint32_t>::max()),
                utils::updateable_value<uint32_t>(2));
        auto stop_semaphore = deferred_stop(semaphore);
        auto permit = semaphore.make_tracking_only_permit(nullptr, "test", db::no_timeout, {});
        auto units = permit.consume_memory(4096);

        auto read_errors = cache.get_stats().read_errors;
        auto in = input_stream<char>(sstables::make_page_cached_source(cache, sst, Data,
                make_shared<sstables::fixed_size_page_geometry>(4 * 4096), 0, 4096,
                [] (uint64_t, uint64_t) -> future<data_source> {
            BOOST_FAIL("unexpected read from the object store");
            return make_exception_future<data_source>(std::runtime_error("unreachable"));
        }, sstables::populate_disk_cache::no, {}, permit));
        // Check that the read fails, without reading from the object store,
        // and that this isn't counted as a failure of the cache.
        BOOST_REQUIRE_THROW(in.read().get(), utils::memory_limit_reached);
        in.close().get();
        BOOST_REQUIRE_EQUAL(cache.get_stats().read_errors, read_errors);
    });
}

// get_pages() and a cursor of read_pages() complete even when the reads'
// semaphore is short of memory, and lets only one read - the one which looks
// the pages up - proceed, while it makes the others wait for memory. The
// lookup reads the cache's sstables, which request memory, so it must not do
// that from the same semaphore, or it would wait behind the read which waits
// for it.
SEASTAR_TEST_CASE(test_page_cache_get_pages_when_short_of_memory) {
    cql_test_config cfg;
    // Make reads wait for memory as soon as they use more than their
    // semaphore's memory, but never kill them.
    // (cql_test_env makes both unlimited, unless they are set as if on the
    // command line.)
    cfg.db_config->reader_concurrency_semaphore_serialize_limit_multiplier.set(1, utils::config_file::config_source::CommandLine);
    cfg.db_config->reader_concurrency_semaphore_kill_limit_multiplier.set(std::numeric_limits<uint32_t>::max() - 1,
            utils::config_file::config_source::CommandLine);
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        auto sst = new_sstable_id();
        cache.put_page(sst, Data, 0, make_page('a')).get();
        // Flush the page to an sstable, which the lookup reads.
        env.local_db().find_column_family(db::object_storage_page_cache_table::SYSTEM_CACHE,
                db::object_storage_page_cache_table::PAGECACHE).flush().get();

        // In the scheduling group of user reads, a read uses far more memory
        // than its semaphore has, and requests more: it is the one read which
        // may proceed.
        auto user_reads = get_scheduling_groups().get().statement_scheduling_group;
        with_scheduling_group(user_reads, [&] {
            return seastar::async([&] {
                auto& semaphore = env.local_db().get_reader_concurrency_semaphore();
                auto permit = semaphore.make_tracking_only_permit(nullptr, "test", db::no_timeout, {});
                auto consumed = permit.consume_memory(size_t(1) << 40);
                auto requested = permit.request_memory(1).get();

                // Check that the read can look up its pages, with get_pages()
                // and with a cursor.
                auto pages = with_timeout(lowres_clock::now() + std::chrono::seconds(60),
                        cache.get_pages(sst, Data, 0, 4096, 100, no_hits)).get();
                check_pages(pages, {{0, 'a'}});
                auto cursor = cache.read_pages(sst, Data, 0, 4096, no_hits);
                auto close = defer([&] () noexcept { cursor->close().get(); });
                auto page = with_timeout(lowres_clock::now() + std::chrono::seconds(60), cursor->get_page(0)).get();
                BOOST_REQUIRE_EQUAL(sstring(page.get(), page.size()), sstring(4096, 'a'));
            });
        }).get();
    }, std::move(cfg));
}

// get_pages() returns at most max_pages pages, and the caller can continue
// reading the range after the last page returned.
SEASTAR_TEST_CASE(test_page_cache_get_pages_max_pages) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        auto sst = new_sstable_id();
        for (int i = 0; i < 5; i++) {
            cache.put_page(sst, Data, i * 4096, make_page('a' + i)).get();
        }

        auto pages = cache.get_pages(sst, Data, 0, 5 * 4096, 2, no_hits).get();
        check_pages(pages, {{0, 'a'}, {4096, 'b'}});
        pages = cache.get_pages(sst, Data, pages.back().offset + 1, 5 * 4096, 2, no_hits).get();
        check_pages(pages, {{8192, 'c'}, {12288, 'd'}});
        pages = cache.get_pages(sst, Data, pages.back().offset + 1, 5 * 4096, 2, no_hits).get();
        check_pages(pages, {{16384, 'e'}});
    });
}

// Reads the pages at the given offsets with a cursor of read_pages() of the
// range [from, to): the page at each offset, or an empty string if the
// cursor returned none.
static std::vector<sstring> read_with_cursor(db::object_storage_page_cache_table& cache, sstables::sstable_id sst,
        sstables::component_type component, uint64_t from, uint64_t to, std::vector<uint64_t> offsets,
        sstables::populate_disk_cache populate = no_hits) {
    auto cursor = cache.read_pages(sst, component, from, to, populate);
    auto close = defer([&] () noexcept { cursor->close().get(); });
    std::vector<sstring> ret;
    for (auto offset : offsets) {
        auto buf = cursor->get_page(offset).get();
        ret.emplace_back(buf.get(), buf.size());
    }
    return ret;
}

// The contents of a page of make_page().
static sstring page_of(char fill, size_t size = 4096) {
    return sstring(size, fill);
}

// How many lookups the cache made in its table: each lookup reads the table
// with a new permit of the cache's semaphore.
static uint64_t lookups(cql_test_env& env) {
    return env.local_db().object_storage_page_cache_semaphore().get_stats().total_permits;
}

static replica::table& pagecache_table(cql_test_env& env) {
    return env.local_db().find_column_family(db::object_storage_page_cache_table::SYSTEM_CACHE,
            db::object_storage_page_cache_table::PAGECACHE);
}

// A cursor returns the cached pages at the offsets which it is asked for,
// and an empty buffer at an offset where no page is cached, in its range,
// of its sstable's component - and it continues after such an offset.
SEASTAR_TEST_CASE(test_page_cache_cursor_reads_pages) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        auto sst = new_sstable_id();
        cache.put_page(sst, Data, 0, make_page('a')).get();
        cache.put_page(sst, Data, 4096, make_page('b')).get();
        cache.put_page(sst, Data, 8192, make_page('c')).get();
        cache.put_page(sst, Data, 16384, make_page('d')).get();
        // Pages of components whose names sort before and after "Data", and
        // of another sstable, at an offset where Data has no page.
        cache.put_page(sst, CompressionInfo, 20480, make_page('x')).get();
        cache.put_page(sst, Index, 20480, make_page('y')).get();
        cache.put_page(new_sstable_id(), Data, 20480, make_page('z')).get();
        const auto end = std::numeric_limits<int64_t>::max();

        // Check that the cursor returns each page, and nothing where no page
        // is cached, and continues after it.
        BOOST_REQUIRE(read_with_cursor(cache, sst, Data, 0, end, {0, 4096, 12288, 16384, 20480})
                == std::vector<sstring>({page_of('a'), page_of('b'), "", page_of('d'), ""}));
        // Check that it returns a page after one which it wasn't asked for.
        BOOST_REQUIRE(read_with_cursor(cache, sst, Data, 0, end, {0, 8192})
                == std::vector<sstring>({page_of('a'), page_of('c')}));
        // Check that an offset between pages finds nothing, and doesn't
        // stop the cursor from returning the next page.
        BOOST_REQUIRE(read_with_cursor(cache, sst, Data, 0, end, {100, 4096})
                == std::vector<sstring>({"", page_of('b')}));
        // Check that a page starting before "from" isn't returned, and
        // neither is one starting at "to".
        BOOST_REQUIRE(read_with_cursor(cache, sst, Data, 4096, 8192, {0, 4096, 8192})
                == std::vector<sstring>({"", page_of('b'), ""}));
        // Check that an offset beyond "to" finds nothing, even far beyond it.
        BOOST_REQUIRE(read_with_cursor(cache, sst, Data, 0, 4096, {0, 16384})
                == std::vector<sstring>({page_of('a'), ""}));
        BOOST_REQUIRE(read_with_cursor(cache, sst, Data, 0, 4096, {1024 * 1024 * 1024})
                == std::vector<sstring>({""}));
        // Check that a cursor which isn't asked for any page can be closed.
        BOOST_REQUIRE(read_with_cursor(cache, sst, Data, 0, end, {}).empty());
        // Check that a cursor of a component which has no pages finds nothing.
        BOOST_REQUIRE(read_with_cursor(cache, sst, Rows, 0, end, {0}) == std::vector<sstring>({""}));
    });
}

// A cursor looks its range up in the cache's table once, and reads the
// following pages without looking them up again - however many they are -
// unless it is asked for a page far after the previous one, which it looks
// up anew rather than read the pages before it.
SEASTAR_TEST_CASE(test_page_cache_cursor_looks_up_once) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        auto sst = new_sstable_id();
        constexpr int pages = 100;
        for (int i = 0; i < pages; i++) {
            cache.put_page(sst, Data, i * 4096, make_page('a' + i % 26)).get();
        }
        // A page far after the others.
        constexpr uint64_t far = 100 * 1024 * 1024;
        cache.put_page(sst, Data, far, make_page('z')).get();
        // Flush some of the pages, so the cursor reads both the table's
        // memtable and its sstable.
        pagecache_table(env).flush().get();
        cache.put_page(sst, Data, pages * 4096, make_page('y')).get();

        // Check that reading all the consecutive pages takes one lookup.
        std::vector<uint64_t> offsets;
        std::vector<sstring> expected;
        for (int i = 0; i < pages; i++) {
            offsets.push_back(i * 4096);
            expected.push_back(page_of('a' + i % 26));
        }
        offsets.push_back(pages * 4096);
        expected.push_back(page_of('y'));
        auto before = lookups(env);
        BOOST_REQUIRE(read_with_cursor(cache, sst, Data, 0, far + 1, offsets) == expected);
        BOOST_REQUIRE_EQUAL(lookups(env) - before, 1);

        // Check that a page a little after the previous one is read without
        // another lookup, and each page far after the previous one, with
        // another lookup.
        before = lookups(env);
        BOOST_REQUIRE(read_with_cursor(cache, sst, Data, 0, far + 1, {0, 10 * 4096})
                == std::vector<sstring>({page_of('a'), page_of('k')}));
        BOOST_REQUIRE_EQUAL(lookups(env) - before, 1);
        before = lookups(env);
        BOOST_REQUIRE(read_with_cursor(cache, sst, Data, 0, far + 1, {0, 90 * 4096, far})
                == std::vector<sstring>({page_of('a'), page_of('a' + 90 % 26), page_of('z')}));
        BOOST_REQUIRE_EQUAL(lookups(env) - before, 3);

        // Check that after the last page of its range, a cursor is asked for
        // more pages without another lookup.
        before = lookups(env);
        BOOST_REQUIRE(read_with_cursor(cache, sst, Data, far, far + 1, {far, far + 4096, 2 * far})
                == std::vector<sstring>({page_of('z'), "", ""}));
        BOOST_REQUIRE_EQUAL(lookups(env) - before, 1);
    });
}

// A cursor doesn't return a page which a tombstone deleted - whether the
// tombstone and the page are in the same memtable or sstable of the cache's
// table, or in different ones - but returns a page which was cached again,
// after the tombstone.
SEASTAR_TEST_CASE(test_page_cache_cursor_skips_deleted_pages) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        auto s = db::object_storage_page_cache_table::schema();
        auto sst = new_sstable_id();
        auto pk = partition_key::from_exploded(*s, {data_value(int16_t(this_shard_id())).serialize_nonnull(),
                data_value(sst.uuid()).serialize_nonnull(), data_value(sstring("Data")).serialize_nonnull()});
        auto ck = [&] (int64_t offset) {
            return clustering_key::from_exploded(*s, {data_value(offset).serialize_nonnull()});
        };
        auto apply = [&] (mutation m) {
            env.local_db().apply(s, freeze(m), {}, db::commitlog_force_sync::no, db::no_timeout).get();
        };
        auto tomb = [] {
            return tombstone(db::object_storage_page_cache_table::next_timestamp(), gc_clock::now());
        };
        const auto end = std::numeric_limits<int64_t>::max();
        auto read_all = [&] {
            std::vector<uint64_t> offsets;
            for (int i = 0; i < 8; i++) {
                offsets.push_back(i * 4096);
            }
            return read_with_cursor(cache, sst, Data, 0, end, offsets);
        };
        for (int i = 0; i < 8; i++) {
            cache.put_page(sst, Data, i * 4096, make_page('a' + i)).get();
        }
        pagecache_table(env).flush().get();

        // Delete page 1 with a row tombstone in the memtable, over the page
        // in the sstable, and page 2 with a row tombstone which is flushed
        // too. Delete pages 4 and 5 with a range tombstone [4, 6).
        mutation m1(s, pk);
        m1.partition().apply_delete(*s, ck(2 * 4096), tomb());
        apply(std::move(m1));
        pagecache_table(env).flush().get();
        mutation m2(s, pk);
        m2.partition().apply_delete(*s, ck(1 * 4096), tomb());
        m2.partition().apply_delete(*s, range_tombstone(position_in_partition::before_key(ck(4 * 4096)),
                position_in_partition::before_key(ck(6 * 4096)), tomb()));
        apply(std::move(m2));
        // Check that the deleted pages aren't returned, and the others are.
        BOOST_REQUIRE(read_all() == std::vector<sstring>({page_of('a'), "", "", page_of('d'), "", "", page_of('g'), page_of('h')}));
        // Check that a page cached again after its deletion is returned.
        cache.put_page(sst, Data, 4 * 4096, make_page('E')).get();
        BOOST_REQUIRE(read_all() == std::vector<sstring>({page_of('a'), "", "", page_of('d'), page_of('E'), "", page_of('g'), page_of('h')}));

        // Check that evicting the sstable - with a partition tombstone - hides
        // all its pages, in the memtable and in the sstables, and that a page
        // cached after it is returned.
        cache.evict_sstable(sst).get();
        BOOST_REQUIRE(read_all() == std::vector<sstring>(8, ""));
        pagecache_table(env).flush().get();
        cache.put_page(sst, Data, 3 * 4096, make_page('D')).get();
        BOOST_REQUIRE(read_all() == std::vector<sstring>({"", "", "", page_of('D'), "", "", "", ""}));
        pagecache_table(env).flush().get();
        BOOST_REQUIRE(read_all() == std::vector<sstring>({"", "", "", page_of('D'), "", "", "", ""}));
    });
}

// A cursor which a read keeps open - such as one saved in the querier cache,
// between pages of a query - keeps returning the pages after its cache's
// table was flushed or compacted.
SEASTAR_TEST_CASE(test_page_cache_cursor_across_flush_and_compaction) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        auto sst = new_sstable_id();
        for (int i = 0; i < 4; i++) {
            cache.put_page(sst, Data, i * 4096, make_page('a' + i)).get();
        }
        pagecache_table(env).flush().get();
        cache.put_page(sst, Data, 4 * 4096, make_page('e')).get();

        auto cursor = cache.read_pages(sst, Data, 0, 5 * 4096, no_hits);
        auto close = defer([&] () noexcept { cursor->close().get(); });
        auto page = [&] (uint64_t offset) {
            auto buf = cursor->get_page(offset).get();
            return sstring(buf.get(), buf.size());
        };
        BOOST_REQUIRE_EQUAL(page(0), page_of('a'));
        // Check that the cursor continues after a flush.
        pagecache_table(env).flush().get();
        BOOST_REQUIRE_EQUAL(page(4096), page_of('b'));
        // Check that it continues after a major compaction, which replaces the
        // sstables which it reads.
        pagecache_table(env).compact_all_sstables(tasks::make_empty_task_info()).get();
        BOOST_REQUIRE_EQUAL(page(8192), page_of('c'));
        BOOST_REQUIRE_EQUAL(page(12288), page_of('d'));
        BOOST_REQUIRE_EQUAL(page(16384), page_of('e'));
    });
}

// The cached pages of different components of an sstable are separate,
// and so are the cached pages of different sstables.
SEASTAR_TEST_CASE(test_page_cache_components_and_sstables_are_separate) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        auto sst1 = new_sstable_id();
        auto sst2 = new_sstable_id();
        cache.put_page(sst1, Data, 0, make_page('a')).get();
        cache.put_page(sst1, Rows, 0, make_page('b')).get();
        cache.put_page(sst2, Data, 0, make_page('c')).get();

        check_pages(cache.get_pages(sst1, Data, 0, 4096, 100, no_hits).get(), {{0, 'a'}});
        check_pages(cache.get_pages(sst1, Rows, 0, 4096, 100, no_hits).get(), {{0, 'b'}});
        check_pages(cache.get_pages(sst1, Partitions, 0, 4096, 100, no_hits).get(), {});
        check_pages(cache.get_pages(sst2, Data, 0, 4096, 100, no_hits).get(), {{0, 'c'}});
    });
}

// Putting a page at the offset of a cached page replaces it.
SEASTAR_TEST_CASE(test_page_cache_put_replaces_page) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        auto sst = new_sstable_id();
        cache.put_page(sst, Data, 0, make_page('a')).get();
        cache.put_page(sst, Data, 0, make_page('b', 100)).get();

        check_pages(cache.get_pages(sst, Data, 0, 4096, 100, no_hits).get(), {{0, 'b', 100}});
    });
}

// Pages of any size are cached and read back intact - in particular, both
// pages short enough to be stored inline in a bytes object (up to 31 bytes)
// and longer ones.
SEASTAR_TEST_CASE(test_page_cache_page_sizes) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        auto sst = new_sstable_id();
        const std::vector<expected_page> pages = {
            {0, 'a', 1}, {1, 'b', 31}, {32, 'c', 32}, {64, 'd', 100000},
        };
        for (const auto& p : pages) {
            cache.put_page(sst, Data, p.offset, make_page(p.fill, p.size)).get();
        }

        check_pages(cache.get_pages(sst, Data, 0, 100064, 100, no_hits).get(), pages);
    });
}

// evict_sstable() drops the cached pages of all the components of the
// sstable, and only of that sstable.
SEASTAR_TEST_CASE(test_page_cache_evict_sstable) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        auto sst1 = new_sstable_id();
        auto sst2 = new_sstable_id();
        cache.put_page(sst1, Data, 0, make_page('a')).get();
        cache.put_page(sst1, Data, 4096, make_page('b')).get();
        cache.put_page(sst1, Rows, 0, make_page('c')).get();
        cache.put_page(sst2, Data, 0, make_page('d')).get();

        cache.evict_sstable(sst1).get();

        // Check that all of sst1's pages are gone.
        check_pages(cache.get_pages(sst1, Data, 0, 8192, 100, no_hits).get(), {});
        check_pages(cache.get_pages(sst1, Rows, 0, 4096, 100, no_hits).get(), {});
        // Check that sst2's page remains.
        check_pages(cache.get_pages(sst2, Data, 0, 4096, 100, no_hits).get(), {{0, 'd'}});
    });
}

// Two evictions of an sstable may run at once - say, when ALTER KEYSPACE
// removes the 'disk_cache' option of the sstable's keyspace, adds it, and
// removes it again, while the first eviction is still running. The second
// waits for the first, so its pages are subtracted once from the count of the
// cache's bytes. Otherwise, both subtracted them, and the first to end freed
// the record of the eviction, which the second still used.
SEASTAR_TEST_CASE(test_page_cache_concurrent_evictions_of_an_sstable) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        auto sst1 = new_sstable_id();
        auto sst2 = new_sstable_id();
        cache.put_page(sst1, Data, 0, make_page('a')).get();
        cache.put_page(sst1, Data, 4096, make_page('b')).get();
        cache.put_page(sst2, Data, 0, make_page('c')).get();
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), 3 * 4096);

        auto first = cache.evict_sstable(sst1);
        auto second = cache.evict_sstable(sst1);
        when_all_succeed(std::move(first), std::move(second)).get();

        // Check that sst1's pages are gone, and that the count still counts
        // sst2's page.
        check_pages(cache.get_pages(sst1, Data, 0, 8192, 100, no_hits).get(), {});
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), 4096);
    });
}

// Each shard has its own cache: different shards can cache different
// pages for the same sstable, and each shard sees only its own pages,
// which are stored on that shard.
SEASTAR_TEST_CASE(test_page_cache_per_shard) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        auto sst = new_sstable_id();
        smp::invoke_on_all([&env, sst] {
            return seastar::async([&env, sst] {
                db::object_storage_page_cache_table cache(env.db().local(), env.qp().local(), unlimited(), remembered_hits());
                cache.put_page(sst, Data, 0, make_page('a' + this_shard_id())).get();
            });
        }).get();

        smp::invoke_on_all([&env, sst] {
            return seastar::async([&env, sst] {
                db::object_storage_page_cache_table cache(env.db().local(), env.qp().local(), unlimited(), remembered_hits());
                // Check that this shard sees only the page it put.
                check_pages(cache.get_pages(sst, Data, 0, 4096, 100, no_hits).get(), {{0, char('a' + this_shard_id())}});
                // Check that the page was written on this shard: its memtable
                // holds one partition, the cache of this shard.
                auto& table = env.local_db().find_column_family(db::object_storage_page_cache_table::SYSTEM_CACHE,
                        db::object_storage_page_cache_table::PAGECACHE);
                size_t partitions = 0;
                table.for_each_active_memtable([&] (replica::memtable& m) {
                    partitions += m.partition_count();
                });
                BOOST_REQUIRE_EQUAL(partitions, 1);
            });
        }).get();
    });
}

// The (component, offset) of each page of the sstable which the calling
// shard cached, with when it was last hit - if it was.
static std::map<std::pair<sstring, int64_t>, std::optional<db_clock::time_point>> hits(cql_test_env& env, sstables::sstable_id sst) {
    static const auto query = fmt::format("SELECT component, offset, last_hit FROM {}.{} WHERE shard = ? AND sstable = ?",
            db::object_storage_page_cache_table::SYSTEM_CACHE, db::object_storage_page_cache_table::PAGECACHE_HITS);
    auto rs = env.qp().local().execute_internal(query, {int16_t(this_shard_id()), sst.uuid()}, cql3::query_processor::cache_internal::no).get();
    std::map<std::pair<sstring, int64_t>, std::optional<db_clock::time_point>> ret;
    for (const auto& row : *rs) {
        ret[{row.get_as<sstring>("component"), row.get_as<int64_t>("offset")}] = row.get_opt<db_clock::time_point>("last_hit");
    }
    return ret;
}

// The sizes in the rows of pagecache_hits of the sstable's Data pages, by
// offset: nothing for a row without a size.
static std::map<int64_t, std::optional<int32_t>> row_sizes(cql_test_env& env, sstables::sstable_id sst) {
    static const auto query = fmt::format("SELECT offset, size FROM {}.{} WHERE shard = ? AND sstable = ? AND component = 'Data'",
            db::object_storage_page_cache_table::SYSTEM_CACHE, db::object_storage_page_cache_table::PAGECACHE_HITS);
    auto rs = env.qp().local().execute_internal(query, {int16_t(this_shard_id()), sst.uuid()}, cql3::query_processor::cache_internal::no).get();
    std::map<int64_t, std::optional<int32_t>> ret;
    for (const auto& row : *rs) {
        ret[row.get_as<int64_t>("offset")] = row.get_opt<int32_t>("size");
    }
    return ret;
}

// Flushes pagecache: reconcile() reads only its sstables, since a crash
// loses its memtables.
static void flush_pages(cql_test_env& env) {
    env.local_db().find_column_family(db::object_storage_page_cache_table::SYSTEM_CACHE,
            db::object_storage_page_cache_table::PAGECACHE).flush().get();
}

// Caches a page of 4 KiB of the sstable's Data on this shard, without its row
// in pagecache_hits, as a crash may leave it.
static void cache_page_without_row(cql_test_env& env, sstables::sstable_id sst, int64_t offset) {
    env.qp().local().execute_internal(fmt::format("INSERT INTO {}.{} (shard, sstable, component, offset, page) VALUES (?, ?, ?, ?, ?)",
                    db::object_storage_page_cache_table::SYSTEM_CACHE, db::object_storage_page_cache_table::PAGECACHE),
            {int16_t(this_shard_id()), sst.uuid(), sstring("Data"), offset, data_value(bytes(4096, int8_t('b')))},
            cql3::query_processor::cache_internal::no).get();
}

// get_pages() records that the pages it returns were hit - only when it is
// asked to, by a read which may populate the cache - but only once in each
// pass of the hand which evicts pages. Caching a page doesn't count as a
// hit, but adds a row without a hit for the page - unless its hit was
// recorded in this pass - and evict_sstable() drops the sstable's hits too.
SEASTAR_TEST_CASE(test_page_cache_hits) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        auto sst = new_sstable_id();
        const std::pair<sstring, int64_t> page0{"Data", 0}, page1{"Data", 4096};
        cache.put_page(sst, Data, 0, make_page('a')).get();
        cache.put_page(sst, Data, 4096, make_page('b')).get();
        // Check that each cached page has a row, without a hit.
        auto no_hits_yet = hits(env, sst);
        BOOST_REQUIRE_EQUAL(no_hits_yet.size(), 2);
        BOOST_REQUIRE(!no_hits_yet[page0] && !no_hits_yet[page1]);

        // Check that a read which doesn't populate the cache records no hit.
        cache.get_pages(sst, Data, 0, 8192, 100, sstables::populate_disk_cache::no).get();
        BOOST_REQUIRE(hits(env, sst) == no_hits_yet);

        // Check that a read which may populate it records a hit of each page.
        cache.get_pages(sst, Data, 0, 8192, 100, sstables::populate_disk_cache::yes).get();
        auto first_hits = hits(env, sst);
        BOOST_REQUIRE_EQUAL(first_hits.size(), 2);
        BOOST_REQUIRE(first_hits[page0] && first_hits[page1]);

        // Check that hitting the first page again, before the hand which
        // evicts pages started a new pass, doesn't record its hit again. The
        // clock has millisecond resolution, so wait for it to advance.
        sleep(std::chrono::milliseconds(2)).get();
        cache.get_pages(sst, Data, 0, 4096, 100, sstables::populate_disk_cache::yes).get();
        BOOST_REQUIRE(hits(env, sst) == first_hits);

        // Check that caching again a page whose hit was recorded in this
        // pass records a hit of it: the page may have been evicted, with its
        // hit, and its next hit in this pass won't be recorded.
        cache.put_page(sst, Data, 0, make_page('c')).get();
        auto hits_after_put = hits(env, sst);
        BOOST_REQUIRE(*hits_after_put[page0] > *first_hits[page0]);
        BOOST_REQUIRE(hits_after_put[page1] == first_hits[page1]);

        cache.evict_sstable(sst).get();
        BOOST_REQUIRE(hits(env, sst).empty());
    });
}

// A cursor of read_pages_backwards() records that the pages it returns were
// hit only when it is asked to, like get_pages().
SEASTAR_TEST_CASE(test_page_cache_read_pages_backwards_hits) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        auto sst = new_sstable_id();
        cache.put_page(sst, Data, 0, make_page('a', 100)).get();
        cache.put_page(sst, Data, 100, make_page('b', 50)).get();
        const std::pair<sstring, int64_t> page0("Data", 0);
        const std::pair<sstring, int64_t> page100("Data", 100);
        auto ending_at = [&] (uint64_t end, sstables::populate_disk_cache populate) {
            auto cursor = cache.read_pages_backwards(sst, Data, 0, 4096, populate);
            auto page = cursor->get_page_ending_at(end).get();
            cursor->close().get();
            return page;
        };
        // Check that a read which doesn't populate the cache records no hit.
        BOOST_REQUIRE(ending_at(150, no_hits));
        BOOST_REQUIRE(!hits(env, sst)[page100]);
        // Check that a read which may populate it records the hit of the page
        // it returns, and only of it.
        BOOST_REQUIRE(ending_at(150, sstables::populate_disk_cache::yes));
        auto recorded = hits(env, sst);
        BOOST_REQUIRE(recorded[page100]);
        BOOST_REQUIRE(!recorded[page0]);
    });
}

// On shutdown, drain() is called before the query processor stops, while
// readers may still hold the cache until their sstables are released. After
// it, the cache doesn't cache pages, record hits or evict sstables - but its
// readers can still read the pages which it holds.
SEASTAR_TEST_CASE(test_page_cache_drained) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        auto sst = new_sstable_id();
        cache.put_page(sst, Data, 0, make_page('a')).get();
        auto hits_before = hits(env, sst);
        cache.drain().get();

        // Check that a read finds the cached page, but records no hit.
        check_pages(cache.get_pages(sst, Data, 0, 8192, 100, sstables::populate_disk_cache::yes).get(), {{0, 'a'}});
        BOOST_REQUIRE(hits(env, sst) == hits_before);
        // Check that a page isn't cached.
        cache.put_page(sst, Data, 4096, make_page('b')).get();
        check_pages(cache.get_pages(sst, Data, 0, 8192, 100, no_hits).get(), {{0, 'a'}});
        // Check that the sstable isn't evicted: its pages are evicted with the
        // other orphans on the next startup.
        cache.evict_sstable(sst).get();
        check_pages(cache.get_pages(sst, Data, 0, 8192, 100, no_hits).get(), {{0, 'a'}});
        cache.stop().get();
    });
}

// A cursor of a read which may populate the cache records the hits of the
// pages which it returns - but not of the pages which it passes over, nor
// of the offsets where it finds nothing. A cursor of a read which must not
// populate the cache records no hits.
SEASTAR_TEST_CASE(test_page_cache_cursor_hits) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        auto sst = new_sstable_id();
        for (int i = 0; i < 3; i++) {
            cache.put_page(sst, Data, i * 4096, make_page('a' + i)).get();
        }
        const auto end = std::numeric_limits<int64_t>::max();
        const std::pair<sstring, int64_t> page0{"Data", 0}, page1{"Data", 4096}, page2{"Data", 8192};

        read_with_cursor(cache, sst, Data, 0, end, {0, 8192}, sstables::populate_disk_cache::no);
        // Check that a cursor which must not populate the cache recorded no hits.
        auto h = hits(env, sst);
        BOOST_REQUIRE_EQUAL(h.size(), 3);
        BOOST_REQUIRE(!h[page0] && !h[page1] && !h[page2]);

        read_with_cursor(cache, sst, Data, 0, end, {0, 8192, 12288}, sstables::populate_disk_cache::yes);
        // Check that only the returned pages' hits were recorded.
        h = hits(env, sst);
        BOOST_REQUIRE_EQUAL(h.size(), 3);
        BOOST_REQUIRE(h[page0] && !h[page1] && h[page2]);
    });
}

// evict_other_sstables() drops the cached pages of all the sstables except
// the given ones.
SEASTAR_TEST_CASE(test_page_cache_evict_other_sstables) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        auto sst1 = new_sstable_id();
        auto sst2 = new_sstable_id();
        auto sst3 = new_sstable_id();
        cache.put_page(sst1, Data, 0, make_page('a')).get();
        cache.put_page(sst2, Data, 0, make_page('b')).get();
        cache.put_page(sst2, Rows, 0, make_page('c')).get();
        cache.put_page(sst3, Data, 0, make_page('d')).get();
        // Record hits of the pages of sst1 and sst2.
        cache.get_pages(sst1, Data, 0, 4096, 100, sstables::populate_disk_cache::yes).get();
        cache.get_pages(sst2, Data, 0, 4096, 100, sstables::populate_disk_cache::yes).get();

        cache.evict_other_sstables({sst1, sst3}).get();

        // Check that all of sst2's pages, and their hits, are gone.
        check_pages(cache.get_pages(sst2, Data, 0, 4096, 100, no_hits).get(), {});
        check_pages(cache.get_pages(sst2, Rows, 0, 4096, 100, no_hits).get(), {});
        BOOST_REQUIRE(hits(env, sst2).empty());
        BOOST_REQUIRE_EQUAL(hits(env, sst1).size(), 1);
        // Check that the pages of the other sstables remain.
        check_pages(cache.get_pages(sst1, Data, 0, 4096, 100, no_hits).get(), {{0, 'a'}});
        check_pages(cache.get_pages(sst3, Data, 0, 4096, 100, no_hits).get(), {{0, 'd'}});
    });
}

// evict_other_sstables() drops only the calling shard's cached pages.
SEASTAR_TEST_CASE(test_page_cache_evict_other_sstables_per_shard) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        auto sst = new_sstable_id();
        smp::invoke_on_all([&env, sst] {
            return seastar::async([&env, sst] {
                db::object_storage_page_cache_table cache(env.db().local(), env.qp().local(), unlimited(), remembered_hits());
                cache.put_page(sst, Data, 0, make_page('a' + this_shard_id())).get();
            });
        }).get();

        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        cache.evict_other_sstables({}).get();

        smp::invoke_on_all([&env, sst] {
            return seastar::async([&env, sst] {
                db::object_storage_page_cache_table cache(env.db().local(), env.qp().local(), unlimited(), remembered_hits());
                auto pages = cache.get_pages(sst, Data, 0, 4096, 100, no_hits).get();
                if (this_shard_id() == 0) {
                    check_pages(std::move(pages), {});
                } else {
                    check_pages(std::move(pages), {{0, char('a' + this_shard_id())}});
                }
            });
        }).get();
    });
}

// The cached pages of shards which no longer exist - after the node
// restarted with fewer shards - are stored on the last shard, and its
// evict_other_sstables() drops them, even of an sstable which is live.
SEASTAR_TEST_CASE(test_page_cache_evict_other_sstables_removed_shard) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        auto sst = new_sstable_id();
        auto removed_shard = int16_t(this_smp_shard_count());
        static const auto insert = fmt::format("INSERT INTO {}.{} (shard, sstable, component, offset, page) VALUES (?, ?, 'Data', 0, 0x00)",
                db::object_storage_page_cache_table::SYSTEM_CACHE, db::object_storage_page_cache_table::PAGECACHE);
        static const auto select = fmt::format("SELECT offset FROM {}.{} WHERE shard = ? AND sstable = ? AND component = 'Data'",
                db::object_storage_page_cache_table::SYSTEM_CACHE, db::object_storage_page_cache_table::PAGECACHE);
        env.local_qp().execute_internal(insert, {removed_shard, sst.uuid()}, cql3::query_processor::cache_internal::no).get();
        BOOST_REQUIRE_EQUAL(env.local_qp().execute_internal(select, {removed_shard, sst.uuid()}, cql3::query_processor::cache_internal::no).get()->size(), 1);

        smp::submit_to(this_smp_shard_count() - 1, [&env, sst] {
            return seastar::async([&env, sst] {
                db::object_storage_page_cache_table cache(env.db().local(), env.qp().local(), unlimited(), remembered_hits());
                cache.evict_other_sstables({sst}).get();
            });
        }).get();

        BOOST_REQUIRE_EQUAL(env.local_qp().execute_internal(select, {removed_shard, sst.uuid()}, cql3::query_processor::cache_internal::no).get()->size(), 0);
    });
}

// The database's cache, once it adds pages - which it starts to when its
// background fiber found out whether the previous shutdown was clean (see
// object_storage_page_cache_table::check_clean_shutdown()).
static db::object_storage_page_cache_table& database_cache(cql_test_env& env) {
    auto* cache = dynamic_cast<db::object_storage_page_cache_table*>(
            env.local_db().get_user_sstables_manager().get_object_storage_page_cache());
    BOOST_REQUIRE(cache);
    BOOST_REQUIRE(eventually_true([&] { return cache->adds_pages(); }));
    return *cache;
}

#ifdef SCYLLA_ENABLE_ERROR_INJECTION
// evict_other_sstables() runs while the node starts, so it doesn't wait for
// the cache to be recounted without the evicted pages - a count scans all of
// the shard's pagecache_hits - but leaves the count to the background fiber.
SEASTAR_TEST_CASE(test_page_cache_evict_other_sstables_recounts_in_background) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        // The database's cache, whose background fiber runs.
        auto* cache = &database_cache(env);
        auto sst = new_sstable_id();
        auto bytes_before = cache->cached_bytes();
        cache->put_page(sst, Data, 0, make_page('a')).get();
        BOOST_REQUIRE_EQUAL(cache->cached_bytes(), bytes_before + 4096);

        const auto counted = "object_storage_page_cache_counted";
        auto& injector = utils::get_local_injector();
        injector.enable(counted, false);
        auto cleanup = defer([&] () noexcept { injector.disable(counted); });
        // Check that evict_other_sstables() evicts the page, without waiting
        // for the count, which is paused.
        with_timeout(lowres_clock::now() + std::chrono::seconds(60), cache->evict_other_sstables({})).get();
        check_pages(cache->get_pages(sst, Data, 0, 4096, 100, no_hits).get(), {});
        // Check that the background fiber recounts the cache, without the page.
        injector.receive_message(counted);
        BOOST_REQUIRE(eventually_true([&] { return cache->cached_bytes() == bytes_before; }));
    });
}
#endif

// copy_sstable_from_shard() copies to the calling shard's cache all the
// pages which another shard cached for the sstable, and only for it.
SEASTAR_TEST_CASE(test_page_cache_copy_sstable_from_shard) {
    if (this_smp_shard_count() < 2) {
        std::cerr << "Cannot run test " << get_name() << " with less than 2 shards" << std::endl;
        return make_ready_future<>();
    }
    return do_with_cql_env_thread([] (cql_test_env& env) {
        auto sst = new_sstable_id();
        auto other_sst = new_sstable_id();
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        cache.put_page(sst, Data, 0, make_page('a')).get();
        cache.put_page(sst, Data, 4096, make_page('b', 100)).get();
        cache.put_page(sst, Rows, 0, make_page('c')).get();
        cache.put_page(other_sst, Data, 0, make_page('d')).get();
        cache.get_pages(sst, Data, 0, 4096, 100, sstables::populate_disk_cache::yes).get();
        // The three pages have rows, of which one has a hit.
        auto hits_before = hits(env, sst);
        BOOST_REQUIRE_EQUAL(hits_before.size(), 3);

        smp::submit_to(1, [&env, sst, other_sst, &hits_before] {
            return seastar::async([&env, sst, other_sst, &hits_before] {
                // A limited cache, so that it estimates the misses of other sizes.
                db::object_storage_page_cache_table cache(env.db().local(), env.qp().local(), small_size_in_mb(), remembered_hits());
                cache.copy_sstable_from_shard(sst, 0).get();
                // Check that shard 1 now has all of the sstable's pages, and
                // only of that sstable.
                check_pages(cache.get_pages(sst, Data, 0, 8192, 100, no_hits).get(), {{0, 'a'}, {4096, 'b', 100}});
                check_pages(cache.get_pages(sst, Rows, 0, 4096, 100, no_hits).get(), {{0, 'c'}});
                check_pages(cache.get_pages(other_sst, Data, 0, 4096, 100, no_hits).get(), {});
                // Check that the hits were copied too.
                BOOST_REQUIRE(hits(env, sst) == hits_before);
                // Check that the pages - hit or not - were copied to the
                // estimate of the misses of other sizes too: their first
                // reads on this shard aren't estimated to miss.
                cache.get_pages(sst, Data, 0, 8192, 100, sstables::populate_disk_cache::yes).get();
                cache.get_pages(sst, Rows, 0, 4096, 100, sstables::populate_disk_cache::yes).get();
                const auto& estimator = cache.miss_ratio_estimator();
                for (size_t i = 0; i < estimator.size_ratios().size(); i++) {
                    BOOST_REQUIRE_EQUAL(estimator.estimated_misses(i), 0);
                }
            });
        }).get();

        // Check that shard 0 still has its pages.
        check_pages(cache.get_pages(sst, Data, 0, 8192, 100, no_hits).get(), {{0, 'a'}, {4096, 'b', 100}});
    });
}

// The number of cached pages of the sstable's Data, on the calling shard.
static size_t cached_page_count(db::object_storage_page_cache_table& cache, sstables::sstable_id sst) {
    return cache.get_pages(sst, Data, 0, std::numeric_limits<int64_t>::max(), 1000000, no_hits).get().size();
}

// The cache counts the bytes of its pages, as they are cached and evicted,
// and recounting them gives the same number.
SEASTAR_TEST_CASE(test_page_cache_bytes) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        auto sst1 = new_sstable_id();
        auto sst2 = new_sstable_id();
        cache.put_page(sst1, Data, 0, make_page('a')).get();
        cache.put_page(sst1, Data, 4096, make_page('b', 100)).get();
        cache.put_page(sst2, Data, 0, make_page('c')).get();
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), 4096 + 100 + 4096);
        cache.recount_cache().get();
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), 4096 + 100 + 4096);

        cache.evict_sstable(sst1).get();
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), 4096);
        BOOST_REQUIRE_EQUAL(cache.get_stats().sstable_evictions, 2);
        cache.recount_cache().get();
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), 4096);
    });
}

// When the cache is larger than its limit, it evicts pages until it is a
// little smaller - first the pages which were never hit, while the pages
// which were hit stay.
SEASTAR_TEST_CASE(test_page_cache_evicts_pages_never_hit) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        const uint64_t limit = small_shard_limit();
        auto hit_sst = new_sstable_id();
        auto unhit_sst = new_sstable_id();
        const size_t hit_pages = limit / 4096 / 2;
        const size_t unhit_pages = limit / 4096;
        for (size_t i = 0; i < hit_pages; i++) {
            cache.put_page(hit_sst, Data, i * 4096, make_page('a')).get();
        }
        cache.get_pages(hit_sst, Data, 0, hit_pages * 4096, hit_pages, sstables::populate_disk_cache::yes).get();
        for (size_t i = 0; i < unhit_pages; i++) {
            cache.put_page(unhit_sst, Data, i * 4096, make_page('b')).get();
        }
        BOOST_REQUIRE_GT(cache.cached_bytes(), limit);
        // Check that the eviction age is zero before the first eviction.
        BOOST_REQUIRE(cache.eviction_age() == db_clock::duration::zero());

        cache.evict_if_needed().get();
        // Check that the cache is now within its limit, a little smaller.
        BOOST_REQUIRE_LE(cache.cached_bytes(), limit / 10 * 9);
        BOOST_REQUIRE_GT(cache.get_stats().capacity_evictions, 0);
        // Check that all the evicted pages are counted as never hit.
        BOOST_REQUIRE_EQUAL(cache.get_stats().never_hit_evictions, cache.get_stats().capacity_evictions);
        // Check that the pages which were hit all stay, while some of the
        // pages which were never hit were evicted.
        BOOST_REQUIRE_EQUAL(cached_page_count(cache, hit_sst), hit_pages);
        BOOST_REQUIRE_LT(cached_page_count(cache, unhit_sst), unhit_pages);
        // Check that the cache counted its bytes correctly.
        auto bytes = cache.cached_bytes();
        cache.recount_cache().get();
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), bytes);
    });
}

// n new sstable ids, in the order in which the hand passes their pages on
// this shard: the order of the tokens of their partitions of pagecache_hits.
static std::vector<sstables::sstable_id> sstable_ids_in_hand_order(size_t n) {
    auto s = db::object_storage_page_cache_table::hits_schema();
    std::vector<std::pair<dht::decorated_key, sstables::sstable_id>> ids;
    for (size_t i = 0; i < n; i++) {
        auto id = new_sstable_id();
        auto key = partition_key::from_exploded(*s, {short_type->decompose(int16_t(this_shard_id())), uuid_type->decompose(id.uuid())});
        ids.emplace_back(dht::decorate_key(*s, key), id);
    }
    std::ranges::sort(ids, [&] (const auto& a, const auto& b) {
        return a.first.tri_compare(*s, b.first) < 0;
    });
    return ids | std::views::values | std::ranges::to<std::vector>();
}

// When pages are cached faster than the hand evicts them - say, by a scan -
// so the cache is more than 10% over its limit, pages which were never hit
// aren't cached, so that the cache doesn't grow further. A page which
// compaction copies with a hit is still cached.
SEASTAR_TEST_CASE(test_page_cache_stops_caching_never_hit_pages_far_over_limit) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        const uint64_t limit = small_shard_limit();
        auto sst = new_sstable_id();
        // Half again as many pages as the limit holds, all hit.
        const size_t pages = limit / 4096 * 3 / 2;
        BOOST_REQUIRE_EQUAL(copy_pages(cache, sst, 0, pages, 'a', db_clock::now()), pages);
        auto put_never_hit = [&] (uint64_t offset, char c) {
            cache.put_page(sst, Data, offset, make_page(c)).get();
            return cache.get_pages(sst, Data, offset, offset + 4096, 1, no_hits).get().size() == 1;
        };
        BOOST_REQUIRE_GT(cache.cached_bytes(), limit + limit / 10);

        // Check that a page which was never hit isn't cached, but counted -
        // also when compaction copies it - while a page which compaction
        // copies with a hit is cached.
        uint64_t offset = pages * 4096;
        BOOST_REQUIRE(!put_never_hit(offset, 'c'));
        BOOST_REQUIRE_EQUAL(cache.get_stats().overflow_unwritten_pages, 1);
        BOOST_REQUIRE_EQUAL(cache.get_stats().unwritten_pages, 0);
        BOOST_REQUIRE_EQUAL(copy_pages(cache, sst, offset, 1, 'd', std::nullopt), 0);
        BOOST_REQUIRE_EQUAL(cache.get_stats().overflow_unwritten_pages, 2);
        BOOST_REQUIRE_EQUAL(copy_pages(cache, sst, offset, 1, 'e', db_clock::now()), 1);
        check_pages(cache.get_pages(sst, Data, offset, offset + 4096, 1, no_hits).get(), {{offset, 'e'}});

        // Check that once the hand evicted enough pages, pages which were
        // never hit are cached again.
        cache.evict_if_needed().get();
        BOOST_REQUIRE_LE(cache.cached_bytes(), limit / 10 * 9);
        offset += 4096;
        BOOST_REQUIRE(put_never_hit(offset, 'f'));
        BOOST_REQUIRE_EQUAL(cache.get_stats().overflow_unwritten_pages, 2);
    });
}

// While pages which were never hit are cached faster than the hand evicts
// them, so that some aren't cached - say, by a scan - a pass evicts only the
// pages which were never hit, if they are enough, rather than a quarter of the
// cache, which would also include the pages hit longest ago. The pages cached
// since the hand's histogram was built count as never hit.
SEASTAR_TEST_CASE(test_page_cache_evicts_only_never_hit_pages_while_they_overflow) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        const uint64_t limit = small_shard_limit();
        // The hand passes the pages of hit_sst first.
        auto ids = sstable_ids_in_hand_order(2);
        auto hit_sst = ids[0];
        auto never_hit_sst = ids[1];
        // Pages which were hit, in the histogram from which the hand's first
        // pass chooses its cutoff - and then pages which were never hit,
        // until the cache is more than 10% over its limit, and one of them
        // isn't cached. These are more than the cache must evict, but fewer
        // than a quarter of it.
        const size_t hit_pages = limit / 4096 * 86 / 100;
        BOOST_REQUIRE_EQUAL(copy_pages(cache, hit_sst, 0, hit_pages, 'a', db_clock::now()), hit_pages);
        cache.recount_cache().get();
        uint64_t offset = 0;
        while (cache.cached_bytes() <= limit + limit / 10) {
            // Fails, rather than loops forever, if the pages aren't cached.
            BOOST_REQUIRE_LT(offset, limit);
            cache.put_page(never_hit_sst, Data, offset, make_page('b')).get();
            offset += 4096;
        }
        cache.put_page(never_hit_sst, Data, offset, make_page('b')).get();
        BOOST_REQUIRE_EQUAL(cache.get_stats().overflow_unwritten_pages, 1);

        cache.evict_if_needed().get();
        // Check that the cache is within its limit, and that the hand evicted
        // only pages which were never hit, although it reached the pages
        // which were hit first.
        BOOST_REQUIRE_LE(cache.cached_bytes(), limit / 10 * 9);
        BOOST_REQUIRE_EQUAL(cache.get_stats().never_hit_evictions, cache.get_stats().capacity_evictions);
        BOOST_REQUIRE_EQUAL(cached_page_count(cache, hit_sst), hit_pages);
    });
}

// When no page was left uncached because the cache was far over its limit, a
// pass still evicts a quarter of the cache, including the pages hit longest
// ago, even if the pages which were never hit are enough to bring the cache
// within its limit - or else, under a steady stream of misses, whose new
// pages are always enough, a page which was hit once would never be evicted.
SEASTAR_TEST_CASE(test_page_cache_evicts_a_quarter_without_overflow) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        const uint64_t limit = small_shard_limit();
        const size_t limit_pages = limit / 4096;
        // The hand passes the pages of hit_sst first.
        auto ids = sstable_ids_in_hand_order(2);
        auto hit_sst = ids[0];
        auto never_hit_sst = ids[1];
        // Pages which were hit, in the histogram from which the hand's first
        // pass chooses its cutoff - and then pages which were never hit, a
        // fifth of the limit: more than the cache must evict, but less than
        // a quarter of it, and not 10% over its limit.
        const size_t hit_pages = limit_pages * 85 / 100;
        BOOST_REQUIRE_EQUAL(copy_pages(cache, hit_sst, 0, hit_pages, 'a', db_clock::now()), hit_pages);
        cache.recount_cache().get();
        for (size_t i = 0; i < limit_pages / 5; i++) {
            cache.put_page(never_hit_sst, Data, i * 4096, make_page('b')).get();
        }
        BOOST_REQUIRE_GT(cache.cached_bytes(), limit);
        BOOST_REQUIRE_EQUAL(cache.get_stats().overflow_unwritten_pages, 0);

        cache.evict_if_needed().get();
        // Check that the cache is within its limit, and that the hand evicted
        // pages which were hit, which it reached first.
        BOOST_REQUIRE_LE(cache.cached_bytes(), limit / 10 * 9);
        BOOST_REQUIRE_LT(cached_page_count(cache, hit_sst), hit_pages);
    });
}

// A pass's cutoff counts the pages which were cached since the hand's
// histogram was built, which it doesn't have, as never hit: when they are a
// quarter of the cache, the pass evicts only pages which were never hit.
SEASTAR_TEST_CASE(test_page_cache_pass_counts_pages_cached_since_its_histogram) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        const uint64_t limit = small_shard_limit();
        const size_t limit_pages = limit / 4096;
        // The hand passes the pages of hit_sst first.
        auto ids = sstable_ids_in_hand_order(2);
        auto hit_sst = ids[0];
        auto never_hit_sst = ids[1];
        // Pages which were hit, in the histogram from which the hand's first
        // pass chooses its cutoff - and then pages which were never hit,
        // more than a quarter of the cache, but not 10% over its limit.
        const size_t hit_pages = limit_pages * 6 / 10;
        BOOST_REQUIRE_EQUAL(copy_pages(cache, hit_sst, 0, hit_pages, 'a', db_clock::now()), hit_pages);
        cache.recount_cache().get();
        for (size_t i = 0; i < limit_pages * 45 / 100; i++) {
            cache.put_page(never_hit_sst, Data, i * 4096, make_page('b')).get();
        }
        BOOST_REQUIRE_GT(cache.cached_bytes(), limit);
        BOOST_REQUIRE_EQUAL(cache.get_stats().overflow_unwritten_pages, 0);

        cache.evict_if_needed().get();
        // Check that the cache is within its limit, and that the hand evicted
        // only pages which were never hit, although it reached the pages
        // which were hit first.
        BOOST_REQUIRE_LE(cache.cached_bytes(), limit / 10 * 9);
        BOOST_REQUIRE_EQUAL(cache.get_stats().never_hit_evictions, cache.get_stats().capacity_evictions);
        BOOST_REQUIRE_EQUAL(cached_page_count(cache, hit_sst), hit_pages);
    });
}

// Fills the cache with pages which were hit, in the histogram from which the
// hand's next pass chooses its cutoff, and calls add_never_hit_pages(sst,
// pages) to add pages of sst which were never hit - more than a quarter of the
// cache, but not 10% over its limit. Then checks that the pass evicts only
// pages which were never hit, although it reaches the pages which were hit
// first: the pages added since the histogram count as never hit (see
// test_page_cache_pass_counts_pages_cached_since_its_histogram).
static void check_pass_counts_added_never_hit_pages(cql_test_env& env, std::function<void (db::object_storage_page_cache_table&, sstables::sstable_id, size_t)> add_never_hit_pages) {
    db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
    const uint64_t limit = small_shard_limit();
    const size_t limit_pages = limit / 4096;
    // The hand passes the pages of hit_sst first.
    auto ids = sstable_ids_in_hand_order(2);
    auto hit_sst = ids[0];
    auto never_hit_sst = ids[1];
    const size_t hit_pages = limit_pages * 6 / 10;
    BOOST_REQUIRE_EQUAL(copy_pages(cache, hit_sst, 0, hit_pages, 'a', db_clock::now()), hit_pages);
    cache.recount_cache().get();
    add_never_hit_pages(cache, never_hit_sst, limit_pages * 45 / 100);
    BOOST_REQUIRE_GT(cache.cached_bytes(), limit);
    BOOST_REQUIRE_EQUAL(cache.get_stats().overflow_unwritten_pages, 0);

    cache.evict_if_needed().get();
    // Check that the cache is within its limit, and that the hand evicted
    // only pages which were never hit.
    BOOST_REQUIRE_LE(cache.cached_bytes(), limit / 10 * 9);
    BOOST_REQUIRE_EQUAL(cache.get_stats().never_hit_evictions, cache.get_stats().capacity_evictions);
    BOOST_REQUIRE_EQUAL(cached_page_count(cache, hit_sst), hit_pages);
}

// The pages which copy_sstable_from_shard() copies without a hit - with their
// rows in pagecache_hits, or without them, which it adds - count as never hit
// in the cutoff of the hand's next pass.
SEASTAR_TEST_CASE(test_page_cache_pass_counts_pages_copied_from_another_shard) {
    if (this_smp_shard_count() < 2) {
        std::cerr << "Cannot run test " << get_name() << " with less than 2 shards" << std::endl;
        return make_ready_future<>();
    }
    return do_with_cql_env_thread([] (cql_test_env& env) {
        check_pass_counts_added_never_hit_pages(env, [&env] (db::object_storage_page_cache_table& cache, sstables::sstable_id sst, size_t pages) {
            // Shard 1 caches the pages, half of them without their rows.
            smp::submit_to(1, [&env, sst, pages] {
                return seastar::async([&env, sst, pages] {
                    db::object_storage_page_cache_table cache(env.db().local(), env.qp().local(), unlimited(), remembered_hits());
                    for (size_t i = 0; i < pages / 2; i++) {
                        cache.put_page(sst, Data, i * 4096, make_page('b')).get();
                    }
                    for (size_t i = pages / 2; i < pages; i++) {
                        cache_page_without_row(env, sst, i * 4096);
                    }
                });
            }).get();
            cache.copy_sstable_from_shard(sst, 1).get();
        });
    });
}

// The pages which reconcile() finds without their rows in pagecache_hits -
// which a crash may leave - count as never hit in the cutoff of the hand's
// next pass.
SEASTAR_TEST_CASE(test_page_cache_pass_counts_pages_found_by_reconcile) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        check_pass_counts_added_never_hit_pages(env, [&env] (db::object_storage_page_cache_table& cache, sstables::sstable_id sst, size_t pages) {
            for (size_t i = 0; i < pages; i++) {
                cache_page_without_row(env, sst, i * 4096);
            }
            flush_pages(env);
            cache.reconcile().get();
        });
    });
}

// While the cache is more than 10% over its limit, copy_sstable_from_shard()
// doesn't copy the pages which were never hit, as put_page() doesn't cache
// them - with their rows in pagecache_hits, or without them.
SEASTAR_TEST_CASE(test_page_cache_copy_skips_never_hit_pages_far_over_limit) {
    if (this_smp_shard_count() < 2) {
        std::cerr << "Cannot run test " << get_name() << " with less than 2 shards" << std::endl;
        return make_ready_future<>();
    }
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        const uint64_t limit = small_shard_limit();
        // Half again as many pages as the limit holds, all hit.
        auto full_sst = new_sstable_id();
        BOOST_REQUIRE_EQUAL(copy_pages(cache, full_sst, 0, limit / 4096 * 3 / 2, 'a', db_clock::now()), limit / 4096 * 3 / 2);
        BOOST_REQUIRE_GT(cache.cached_bytes(), limit + limit / 10);
        // Shard 1 caches 3 pages of another sstable: one hit, one never hit,
        // and one never hit without its row.
        auto sst = new_sstable_id();
        smp::submit_to(1, [&env, sst] {
            return seastar::async([&env, sst] {
                db::object_storage_page_cache_table cache(env.db().local(), env.qp().local(), unlimited(), remembered_hits());
                BOOST_REQUIRE_EQUAL(copy_pages(cache, sst, 0, 1, 'b', db_clock::now()), 1);
                cache.put_page(sst, Data, 4096, make_page('c')).get();
                cache_page_without_row(env, sst, 8192);
            });
        }).get();

        cache.copy_sstable_from_shard(sst, 1).get();
        // Check that only the page which was hit was copied, with its row,
        // and that the other two are counted as not cached.
        check_pages(cache.get_pages(sst, Data, 0, 3 * 4096, 3, no_hits).get(), {{0, 'b'}});
        BOOST_REQUIRE_EQUAL(hits(env, sst).size(), 1);
        BOOST_REQUIRE_EQUAL(cache.get_stats().overflow_unwritten_pages, 2);
    });
}

// The copy itself may take the cache far over its limit: then it stops
// copying the pages which were never hit, although the cache was within its
// limit when the copy started.
SEASTAR_TEST_CASE(test_page_cache_copy_stops_never_hit_pages_when_far_over_limit) {
    if (this_smp_shard_count() < 2) {
        std::cerr << "Cannot run test " << get_name() << " with less than 2 shards" << std::endl;
        return make_ready_future<>();
    }
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        const uint64_t limit = small_shard_limit();
        // Shard 1 caches twice as many pages as this shard's limit holds,
        // never hit, with their rows.
        auto sst = new_sstable_id();
        const size_t pages = limit / 4096 * 2;
        smp::submit_to(1, [&env, sst, pages] {
            return seastar::async([&env, sst, pages] {
                db::object_storage_page_cache_table cache(env.db().local(), env.qp().local(), unlimited(), remembered_hits());
                for (size_t i = 0; i < pages; i++) {
                    cache.put_page(sst, Data, i * 4096, make_page('c')).get();
                }
            });
        }).get();

        cache.recount_cache().get();
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), 0);
        cache.copy_sstable_from_shard(sst, 1).get();
        // Check that the copy stopped once the cache was more than 10% over
        // its limit, and counted the other pages as not cached.
        auto copied = cached_page_count(cache, sst);
        BOOST_REQUIRE_EQUAL(copied, (limit + limit / 10) / 4096 + 1);
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), copied * 4096);
        BOOST_REQUIRE_EQUAL(cache.get_stats().overflow_unwritten_pages, pages - copied);
    });
}

// Caching a page which was already cached counts its bytes again, but when
// the hand which evicts pages completes a pass, it recounts the bytes in the
// cache.
SEASTAR_TEST_CASE(test_page_cache_pass_recounts_bytes) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        const uint64_t limit = small_shard_limit();
        auto sst = new_sstable_id();
        const size_t pages = limit / 4096 / 2;
        for (size_t i = 0; i < pages; i++) {
            cache.put_page(sst, Data, i * 4096, make_page('a')).get();
        }
        cache.get_pages(sst, Data, 0, pages * 4096, pages, sstables::populate_disk_cache::yes).get();
        // Cache the pages twice more, so the cache seems larger than its
        // limit, although it holds only half of it.
        for (int n = 0; n < 2; n++) {
            for (size_t i = 0; i < pages; i++) {
                cache.put_page(sst, Data, i * 4096, make_page('a')).get();
            }
        }
        BOOST_REQUIRE_GT(cache.cached_bytes(), limit);

        // Check that the hand's pass evicted no page - they were all hit, and
        // the cache is within its limit - and recounted its bytes.
        cache.evict_if_needed().get();
        BOOST_REQUIRE_EQUAL(cached_page_count(cache, sst), pages);
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), pages * 4096);
        BOOST_REQUIRE_EQUAL(cache.get_stats().capacity_evictions, 0);
    });
}

// The hand recounts the bytes in the cache when it completes a pass, also
// when pages were cached and evicted during the pass - before and after the
// hand's position - and so it doesn't evict more than needed.
SEASTAR_TEST_CASE(test_page_cache_pass_recounts_bytes_changed_during_it) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        const uint64_t limit = small_shard_limit();
        const size_t limit_pages = limit / 4096;
        auto put_and_hit = [&] (sstables::sstable_id sst, size_t pages) {
            for (size_t i = 0; i < pages; i++) {
                cache.put_page(sst, Data, i * 4096, make_page('a')).get();
            }
            cache.get_pages(sst, Data, 0, pages * 4096, pages, sstables::populate_disk_cache::yes).get();
        };
        // Pages which were never hit aren't cached while the cache seems far
        // over its limit, as it does below - so the pages cached during the
        // pass are cached with a hit, as compaction copies them.
        auto put_hit = [&] (sstables::sstable_id sst, size_t pages) {
            BOOST_REQUIRE_EQUAL(copy_pages(cache, sst, 0, pages, 'a', db_clock::now()), pages);
        };
        auto hit1 = new_sstable_id();
        auto hit2 = new_sstable_id();
        put_and_hit(hit1, limit_pages / 4);
        put_and_hit(hit2, limit_pages / 4);
        auto old = new_sstable_id();
        const size_t old_pages = limit_pages * 5 / 8;
        for (size_t i = 0; i < old_pages; i++) {
            cache.put_page(old, Data, i * 4096, make_page('b')).get();
        }
        // The hits must be before the hand's pass starts.
        sleep(std::chrono::milliseconds(2)).get();

        // The hand's first pass evicts only pages which were never hit, of
        // "old" - and stops in the middle of it, when the cache is small
        // enough.
        cache.evict_if_needed().get();
        auto evictions = cache.get_stats().capacity_evictions;
        const size_t old_remaining = cached_page_count(cache, old);
        BOOST_REQUIRE_GT(old_remaining, 0);
        BOOST_REQUIRE_LT(old_remaining, old_pages);

        // During the pass, hit the remaining pages of "old", and cache them
        // twice more, cache and hit the pages of new sstables, which are
        // before or after the hand, and evict "hit1". So the cache seems
        // larger than its limit, although it is within it.
        cache.get_pages(old, Data, 0, old_pages * 4096, old_pages, sstables::populate_disk_cache::yes).get();
        auto old_offsets = cache.get_pages(old, Data, 0, old_pages * 4096, old_pages, no_hits).get();
        for (int n = 0; n < 2; n++) {
            for (const auto& page : old_offsets) {
                cache.put_page(old, Data, page.offset, make_page('b')).get();
            }
        }
        const size_t new_pages = limit_pages / 32;
        for (int n = 0; n < 3; n++) {
            put_hit(new_sstable_id(), new_pages);
        }
        cache.evict_sstable(hit1).get();
        BOOST_REQUIRE_GT(cache.cached_bytes(), limit);

        // Check that completing the pass evicted no page - all of them were
        // hit - and recounted the bytes, so the cache, within its limit,
        // didn't start another pass, which would evict the pages of "hit2",
        // hit before the first pass started.
        cache.evict_if_needed().get();
        BOOST_REQUIRE_EQUAL(cache.get_stats().capacity_evictions, evictions);
        BOOST_REQUIRE_EQUAL(cached_page_count(cache, hit2), limit_pages / 4);
        BOOST_REQUIRE_EQUAL(cached_page_count(cache, old), old_remaining);
        const uint64_t expected = (limit_pages / 4 + old_remaining + 3 * new_pages) * 4096;
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), expected);
        cache.recount_cache().get();
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), expected);
    });
}

// Pages which were all hit are evicted too, when the cache needs room - but
// pages which were hit again since then stay, while pages which were never
// hit are evicted.
SEASTAR_TEST_CASE(test_page_cache_evicts_pages_not_hit_recently) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        const uint64_t limit = small_shard_limit();
        auto sst = new_sstable_id();
        const size_t pages = limit / 4096 * 3 / 2;
        for (size_t i = 0; i < pages; i++) {
            cache.put_page(sst, Data, i * 4096, make_page('a')).get();
        }
        cache.get_pages(sst, Data, 0, pages * 4096, pages, sstables::populate_disk_cache::yes).get();
        // The hit times have a resolution of a millisecond, and must be
        // before the hand's next pass starts.
        sleep(std::chrono::milliseconds(2)).get();

        // Check that all the pages were hit, but the hand evicted enough of
        // them, on its second pass.
        cache.evict_if_needed().get();
        BOOST_REQUIRE_LE(cache.cached_bytes(), limit / 10 * 9);
        auto remaining = cache.get_pages(sst, Data, 0, pages * 4096, pages, no_hits).get();
        BOOST_REQUIRE_LT(remaining.size(), pages);

        // Hit the remaining pages again, and cache new pages, which were never
        // hit. Check that the next eviction evicts only the new pages.
        sleep(std::chrono::milliseconds(2)).get();
        cache.get_pages(sst, Data, 0, pages * 4096, pages, sstables::populate_disk_cache::yes).get();
        auto new_sst = new_sstable_id();
        for (size_t i = 0; i < pages; i++) {
            cache.put_page(new_sst, Data, i * 4096, make_page('b')).get();
        }
        cache.evict_if_needed().get();
        BOOST_REQUIRE_LE(cache.cached_bytes(), limit / 10 * 9);
        BOOST_REQUIRE_EQUAL(cached_page_count(cache, sst), remaining.size());
        BOOST_REQUIRE_LT(cached_page_count(cache, new_sst), pages);
    });
}

// The pages which were last hit longest ago are evicted first, even when
// the hand reaches them last, because they are last in the order of keys.
SEASTAR_TEST_CASE(test_page_cache_evicts_least_recently_hit) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        const uint64_t limit = small_shard_limit();
        auto sst = new_sstable_id();
        const size_t pages = limit / 4096 * 3 / 2;
        const size_t half = pages / 2;
        // Pages of the second half were last hit an hour ago, and pages of
        // the first half a second ago. Their ages are in different buckets
        // of the histogram (a bucket spans a factor of 2^(1/4), about 1.19)
        // however long the test takes.
        auto start = db_clock::now();
        BOOST_REQUIRE_EQUAL(copy_pages(cache, sst, 0, half, 'a', start - std::chrono::seconds(1)), half);
        BOOST_REQUIRE_EQUAL(copy_pages(cache, sst, half * 4096, pages - half, 'a', start - std::chrono::hours(1)), pages - half);
        // The histogram of the pages' hits, from which the hand chooses
        // which pages to evict, is built when the node starts.
        cache.recount_cache().get();

        // Check that evicting enough evicts only pages of the second half,
        // which were hit longer ago: there are more than enough of them.
        cache.evict_if_needed().get();
        BOOST_REQUIRE_LE(cache.cached_bytes(), limit / 10 * 9);
        auto first = cache.get_pages(sst, Data, 0, half * 4096, pages, no_hits).get();
        BOOST_REQUIRE_EQUAL(first.size(), half);
        auto second = cache.get_pages(sst, Data, half * 4096, pages * 4096, pages, no_hits).get();
        BOOST_REQUIRE_LT(second.size(), pages - half);
        // Check that no evicted page is counted as never hit: all were hit.
        BOOST_REQUIRE_GT(cache.get_stats().capacity_evictions, 0);
        BOOST_REQUIRE_EQUAL(cache.get_stats().never_hit_evictions, 0);
        // Check that the eviction age is about how long ago the second half
        // was hit: at least an hour, less the precision of the histogram, and
        // at most the time since the second half was hit.
        auto age = cache.eviction_age();
        BOOST_REQUIRE_GE(age, std::chrono::minutes(50));
        BOOST_REQUIRE_LE(age, db_clock::now() - start + std::chrono::hours(1));
    });
}

// A shard which starts with an empty cache counts it, so when the cache first
// fills, the histogram of how long ago its pages were hit is empty. The first
// eviction still keeps the pages which were hit since the count, and evicts
// the pages which were never hit - although the hand reaches the hit pages
// first, because they are first in the order of keys.
SEASTAR_TEST_CASE(test_page_cache_first_eviction_keeps_hit_pages) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        const uint64_t limit = small_shard_limit();
        // Count the empty cache, as when the shard starts. The hit times have
        // a resolution of a millisecond, and the hits must be after the count.
        cache.recount_cache().get();
        sleep(std::chrono::milliseconds(2)).get();
        auto sst = new_sstable_id();
        const size_t pages = limit / 4096 * 3 / 2;
        const size_t hit = pages / 3;
        for (size_t i = 0; i < pages; i++) {
            cache.put_page(sst, Data, i * 4096, make_page('a')).get();
        }
        cache.get_pages(sst, Data, 0, hit * 4096, pages, sstables::populate_disk_cache::yes).get();

        // Check that evicting enough evicts only pages which were never hit:
        // there are more than enough of them.
        cache.evict_if_needed().get();
        BOOST_REQUIRE_LE(cache.cached_bytes(), limit / 10 * 9);
        BOOST_REQUIRE_EQUAL(cache.get_pages(sst, Data, 0, hit * 4096, pages, no_hits).get().size(), hit);
    });
}

// The pages which a memtable flush writes are cached in the middle of the
// order in which pages are evicted, nearer to its end: as if they were hit
// just after the pages which were last hit longest ago and make up a quarter
// of the cache - or as never hit, if the pages which were never hit are a
// quarter of the cache. The pages are cached with explicit last hits, far
// apart, so the test doesn't depend on timing.
SEASTAR_TEST_CASE(test_page_cache_flushed_page_last_hit) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        // Check that a flushed page of an empty cache is never hit.
        cache.recount_cache().get();
        BOOST_REQUIRE(!cache.flushed_page_last_hit());

        // Check that so is a flushed page of a cache which was counted empty,
        // and then got pages which were never hit - as when a flush writes
        // several sstables, and the first ones were cached - although the
        // count doesn't describe them.
        auto flushed = new_sstable_id();
        copy_pages(cache, flushed, 0, 4, 'f', std::nullopt);
        BOOST_REQUIRE(!cache.flushed_page_last_hit());
        cache.evict_sstable(flushed).get();

        auto sst = new_sstable_id();
        auto now = db_clock::now();
        auto old_hit = now - std::chrono::days(10);
        auto recent_hit = now - std::chrono::hours(1);
        copy_pages(cache, sst, 0, 1, 'a', old_hit);
        copy_pages(cache, sst, 4096, 3, 'b', recent_hit);
        cache.recount_cache().get();
        // Check that a flushed page is evicted after the page which was hit
        // longest ago, a quarter of the cache, and before the other pages.
        auto last_hit = cache.flushed_page_last_hit();
        BOOST_REQUIRE(last_hit);
        BOOST_REQUIRE(*last_hit > old_hit);
        BOOST_REQUIRE(*last_hit <= recent_hit);

        // Check that when the pages which were never hit are at least a
        // quarter of the cache, a flushed page is never hit too.
        cache.put_page(sst, Data, 4 * 4096, make_page('c')).get();
        cache.put_page(sst, Data, 5 * 4096, make_page('c')).get();
        cache.recount_cache().get();
        BOOST_REQUIRE(!cache.flushed_page_last_hit());
    });
}

// The miss ratio estimator is told of the pages which a flush or a compaction
// cached as never hit, so their first read, which the cache hits, isn't
// estimated to miss at every size.
SEASTAR_TEST_CASE(test_page_cache_estimate_of_pages_copied_as_never_hit) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        cache.recount_cache().get();
        const auto& estimator = cache.miss_ratio_estimator();
        const auto sizes = estimator.size_ratios().size();
        auto sst = new_sstable_id();
        // Check that a page which a read cached is estimated to miss at
        // every size: it was read for the first time.
        cache.put_page(sst, Data, 0, make_page('a')).get();
        for (size_t i = 0; i < sizes; i++) {
            BOOST_REQUIRE_EQUAL(estimator.estimated_misses(i), 1);
        }
        // Check that reading pages which a flush cached as never hit, as it
        // does in an empty cache, isn't estimated to miss at any size.
        copy_pages(cache, sst, 4096, 4, 'f', std::nullopt);
        BOOST_REQUIRE(!cache.flushed_page_last_hit());
        BOOST_REQUIRE_EQUAL(cache.get_pages(sst, Data, 4096, 5 * 4096, 100, sstables::populate_disk_cache::yes).get().size(), 4);
        for (size_t i = 0; i < sizes; i++) {
            BOOST_REQUIRE_EQUAL(estimator.estimated_misses(i), 1);
        }
    });
}

// The buckets of the histogram of the ages of pages cover all ages, each
// age is in the bucket which starts at it or before it, and the buckets of
// large ages are at most about 19% wide (4 buckets for each doubling).
BOOST_AUTO_TEST_CASE(test_page_cache_age_buckets) {
    using cache = db::object_storage_page_cache_table;
    BOOST_REQUIRE_EQUAL(cache::age_bucket_start(0), 0);
    BOOST_REQUIRE_EQUAL(cache::age_bucket(-5), 0);
    BOOST_REQUIRE_EQUAL(cache::age_bucket(0), 0);
    for (size_t i = 1; i < cache::age_buckets; i++) {
        auto start = cache::age_bucket_start(i);
        BOOST_REQUIRE_GT(start, cache::age_bucket_start(i - 1));
        BOOST_REQUIRE_EQUAL(cache::age_bucket(start), i);
        BOOST_REQUIRE_EQUAL(cache::age_bucket(start - 1), i - 1);
        if (start > 100) {
            BOOST_REQUIRE_LE(double(start) / cache::age_bucket_start(i - 1), 1.2);
        }
    }
    // Check that the buckets reach ages of thousands of years, and that the
    // older ages are all in the last bucket.
    BOOST_REQUIRE_GE(cache::age_bucket_start(cache::age_buckets - 1), int64_t(1) << 47);
    BOOST_REQUIRE_EQUAL(cache::age_bucket(std::numeric_limits<int64_t>::max()), cache::age_buckets - 1);
}

// If the clock went back since the cache's tables were written - say, while
// the node was down - timestamps from the clock are before theirs, and a
// deletion with such a timestamp doesn't delete them. So the cache's
// timestamps are after all of those in its tables' sstables (see
// object_storage_page_cache_table::skip_timestamps_past_tables()).
SEASTAR_TEST_CASE(test_page_cache_timestamps_after_tables) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        // A page and its row, written a minute from now, as if the clock went
        // back a minute since.
        auto sst = new_sstable_id();
        auto later = api::new_timestamp() + std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::minutes(1)).count();
        using cache_table = db::object_storage_page_cache_table;
        // Or else the cache's timestamps would stay a minute ahead of the
        // clock in the tests after this one, on this shard.
        auto reset_timestamps = defer([] () noexcept { cache_table::reset_timestamps(); });
        env.local_qp().execute_internal(fmt::format("INSERT INTO {}.{} (shard, sstable, component, offset, page) VALUES (?, ?, ?, ?, ?) USING TIMESTAMP ?",
                        cache_table::SYSTEM_CACHE, cache_table::PAGECACHE),
                {int16_t(this_shard_id()), sst.uuid(), sstring("Data"), int64_t(0), data_value(bytes(4096, int8_t('a'))), later},
                cql3::query_processor::cache_internal::no).get();
        env.local_qp().execute_internal(fmt::format("INSERT INTO {}.{} (shard, sstable, component, offset, size) VALUES (?, ?, ?, ?, ?) USING TIMESTAMP ?",
                        cache_table::SYSTEM_CACHE, cache_table::PAGECACHE_HITS),
                {int16_t(this_shard_id()), sst.uuid(), sstring("Data"), int64_t(0), int32_t(4096), later},
                cql3::query_processor::cache_internal::no).get();
        for (auto name : {cache_table::PAGECACHE, cache_table::PAGECACHE_HITS}) {
            env.local_db().find_column_family(cache_table::SYSTEM_CACHE, name).flush().get();
        }

        cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        cache.skip_timestamps_past_tables();
        BOOST_REQUIRE_GT(cache_table::next_timestamp(), later);
        // Check that evicting the sstable deletes the page and its row.
        cache.evict_sstable(sst).get();
        BOOST_REQUIRE(cache.get_pages(sst, Data, 0, 4096, 1, no_hits).get().empty());
        BOOST_REQUIRE(hits(env, sst).empty());
    });
}

// flush_if_needed() flushes pagecache_hits only after pages were cached, and
// pagecache's memtable was sealed since - so a crash, which loses the
// memtables, leaves few pages without their rows in pagecache_hits - and
// nothing if nothing changed. It doesn't flush pagecache, whose memtable is
// large: flush_evictions(), which the hand calls when it starts a pass,
// flushes it only after pages were evicted. But while the local disk is
// almost full, flush_if_needed() flushes pagecache after evictions too, so
// the evicted pages free their space.
SEASTAR_TEST_CASE(test_page_cache_flushes_tables_when_needed) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        using cache_table = db::object_storage_page_cache_table;
        auto& pages_table = env.local_db().find_column_family(cache_table::SYSTEM_CACHE, cache_table::PAGECACHE);
        auto& hits_table = env.local_db().find_column_family(cache_table::SYSTEM_CACHE, cache_table::PAGECACHE_HITS);
        // The flushes are counted by the tables' sstables, which compactions
        // would merge.
        pages_table.disable_auto_compaction().get();
        hits_table.disable_auto_compaction().get();
        auto check_flushes = [&] (bool pages_flushed, bool hits_flushed, std::function<future<>()> flush) {
            auto pages_sstables = pages_table.sstables_count();
            auto hits_sstables = hits_table.sstables_count();
            flush().get();
            BOOST_REQUIRE_EQUAL(pages_table.sstables_count(), pages_sstables + pages_flushed);
            BOOST_REQUIRE_EQUAL(hits_table.sstables_count(), hits_sstables + hits_flushed);
        };
        const size_t limit_pages = small_shard_limit() / 4096;
        auto sst = new_sstable_id();

        auto flush_if_needed = [&] { return cache.flush_if_needed(true); };
        auto flush_evictions = [&] { return cache.flush_evictions(); };
        auto flush_pages = [&] { return pages_table.flush(); };

        // Check that caching pages flushes nothing while pagecache's memtable
        // holds them, and that once it is flushed - as when it fills -
        // flush_if_needed() flushes only pagecache_hits, once.
        for (size_t i = 0; i < limit_pages / 2; i++) {
            cache.put_page(sst, Data, i * 4096, make_page('a')).get();
        }
        check_flushes(false, false, flush_if_needed);
        check_flushes(true, false, flush_pages);
        check_flushes(false, true, flush_if_needed);
        check_flushes(false, false, flush_if_needed);
        // Check that hits don't need a flush, nor does nothing.
        cache.get_pages(sst, Data, 0, 4096, 1, sstables::populate_disk_cache::yes).get();
        check_flushes(false, false, flush_if_needed);
        check_flushes(false, false, flush_evictions);
        // Check that evictions don't need a flush of pagecache_hits, and that
        // flush_evictions() flushes pagecache after them, once - and then
        // flush_if_needed() flushes pagecache_hits, after the pages cached
        // before.
        for (size_t i = limit_pages / 2; i < limit_pages + 10; i++) {
            cache.put_page(sst, Data, i * 4096, make_page('a')).get();
        }
        cache.evict_if_needed().get();
        BOOST_REQUIRE_LT(cached_page_count(cache, sst), limit_pages);
        check_flushes(false, false, flush_if_needed);
        check_flushes(true, false, flush_evictions);
        check_flushes(false, false, flush_evictions);
        check_flushes(false, true, flush_if_needed);
        // Check that while the local disk is almost full - 97%, while the
        // tests' critical_disk_utilization_level is 1.0, so the cache shrinks
        // at 95% - flush_if_needed() flushes pagecache after evictions.
        cache.recount_cache().get();
        const uint64_t capacity = 1024 * 1024 * 1024;
        const uint64_t available = capacity * 3 / 100;
        cache.apply_disk_space(std::filesystem::space_info{.capacity = capacity, .free = available, .available = available});
        cache.evict_if_needed().get();
        check_flushes(true, false, flush_if_needed);
        check_flushes(false, false, flush_if_needed);
        // Check that so are the deletions of the pages of sstables which no
        // longer exist, which the node evicts when it starts - here a page
        // without a row, as a crash may leave.
        auto orphan = new_sstable_id();
        env.local_qp().execute_internal(
                "INSERT INTO system_cache.pagecache (shard, sstable, component, offset, page) VALUES (?, ?, ?, ?, ?)",
                {int16_t(this_shard_id()), orphan.uuid(), sstring("Data"), int64_t(0), data_value(bytes(1, int8_t('c')))},
                cql3::query_processor::cache_internal::no).get();
        cache.evict_other_sstables({sst}).get();
        check_flushes(true, false, flush_if_needed);
    });
}

#ifdef SCYLLA_ENABLE_ERROR_INJECTION
// Hits recorded in the background are limited: if recording the hits of the
// pages which get_pages() returns would exceed the limit of writes in
// progress, they aren't recorded - nor remembered as recorded, so their next
// hits are, once the writes in progress are done.
SEASTAR_TEST_CASE(test_page_cache_background_hits_limited) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        cache.record_hits_in_background();
        auto sst = new_sstable_id();
        // One more than the limit of hits being written, 1000.
        constexpr size_t pages = 1001;
        for (size_t i = 0; i < pages; i++) {
            cache.put_page(sst, Data, i * 100, make_page('a', 100)).get();
        }
        const auto write_hits = "object_storage_page_cache_write_hits";
        auto& injector = utils::get_local_injector();
        injector.enable(write_hits, false);
        auto cleanup = defer([&] () noexcept {
            injector.disable(write_hits);
            cache.stop().get();
        });
        auto read = [&] (size_t from, size_t to) {
            BOOST_REQUIRE_EQUAL(cache.get_pages(sst, Data, from * 100, to * 100, pages, sstables::populate_disk_cache::yes).get().size(), to - from);
        };
        // Check that while the writes of the hits of 600 pages are paused,
        // the hits of 401 more pages aren't recorded, but those of 400 are.
        read(0, 600);
        BOOST_REQUIRE_EQUAL(cache.get_stats().unrecorded_hits, 0);
        read(600, pages);
        BOOST_REQUIRE_EQUAL(cache.get_stats().unrecorded_hits, pages - 600);
        read(600, 1000);
        BOOST_REQUIRE_EQUAL(cache.get_stats().unrecorded_hits, pages - 600);
        // Check that when the writes are done, the next hit of the last page,
        // which wasn't recorded, is recorded.
        injector.disable(write_hits);
        auto deadline = lowres_clock::now() + std::chrono::seconds(60);
        // The other pages' hits may be written after the last page's.
        auto all_recorded = [&] {
            auto recorded = hits(env, sst);
            return recorded.at({"Data", 1000 * 100}) && recorded.at({"Data", 0}) && recorded.at({"Data", 999 * 100});
        };
        while (!all_recorded()) {
            BOOST_REQUIRE(lowres_clock::now() < deadline);
            read(1000, pages);
            sleep(std::chrono::milliseconds(1)).get();
        }
    });
}

// Waits until the given injection point has a waiter.
static void wait_for_injection(const sstring& name) {
    auto deadline = lowres_clock::now() + std::chrono::seconds(60);
    while (utils::get_local_injector().waiters(name) == 0) {
        BOOST_REQUIRE(lowres_clock::now() < deadline);
        sleep(std::chrono::milliseconds(1)).get();
    }
}

// A test's background operation, which injections pause. When it is
// destroyed, it disables the injections - which the next test case would
// otherwise find enabled - and waits for the operation, unless the test
// already did, so that also when the test fails before it waits for the
// operation, the operation ends before the test destroys the cache which it
// uses.
template <typename T>
class paused_operation {
    std::vector<sstring> _injections;
    future<T> _f;
    bool _waited = false;
public:
    paused_operation(std::vector<sstring> injections, future<T> f) : _injections(std::move(injections)), _f(std::move(f)) {}
    paused_operation(sstring injection, future<T> f) : paused_operation(std::vector<sstring>{std::move(injection)}, std::move(f)) {}
    paused_operation(paused_operation&&) = delete;
    ~paused_operation() {
        for (const auto& injection : _injections) {
            utils::get_local_injector().disable(injection);
        }
        if (!_waited) {
            _f.wait();
            _f.ignore_ready_future();
        }
    }
    bool available() const noexcept {
        return _f.available();
    }
    decltype(auto) get() {
        _waited = true;
        return _f.get();
    }
};

// The hand recounts the bytes in the cache correctly also when pages are
// cached after its position but among the rows which it already fetched -
// which it doesn't see on this pass, so they are counted when they are
// cached.
SEASTAR_TEST_CASE(test_page_cache_pass_recounts_pages_cached_in_its_batch) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        const uint64_t limit = small_shard_limit();
        const size_t limit_pages = limit / 4096;
        auto put_and_hit = [&] (sstables::sstable_id sst, size_t pages) {
            for (size_t i = 0; i < pages; i++) {
                cache.put_page(sst, Data, i * 4096, make_page('a')).get();
            }
            cache.get_pages(sst, Data, 0, pages * 4096, pages, sstables::populate_disk_cache::yes).get();
        };
        // Pages which were never hit aren't cached while the cache seems far
        // over its limit, as it does below - so the pages cached during the
        // pass are cached with a hit, as compaction copies them.
        auto put_hit = [&] (sstables::sstable_id sst, size_t pages) {
            BOOST_REQUIRE_EQUAL(copy_pages(cache, sst, 0, pages, 'a', db_clock::now()), pages);
        };
        // Cache pages of several sstables, hit them, and cache them twice
        // more, so the cache seems larger than its limit although it holds
        // only half of it.
        std::vector<sstables::sstable_id> ssts;
        for (int i = 0; i < 8; i++) {
            ssts.push_back(new_sstable_id());
            put_and_hit(ssts.back(), limit_pages / 16);
        }
        for (int n = 0; n < 2; n++) {
            for (auto sst : ssts) {
                for (size_t i = 0; i < limit_pages / 16; i++) {
                    cache.put_page(sst, Data, i * 4096, make_page('a')).get();
                }
            }
        }
        BOOST_REQUIRE_GT(cache.cached_bytes(), limit);

        // Pause the hand after it fetched its first batch - all the rows of
        // this small cache - and cache pages of new sstables, most of which
        // are among the fetched rows, after the hand.
        const auto batch_fetched = "object_storage_page_cache_batch_fetched";
        auto& injector = utils::get_local_injector();
        injector.enable(batch_fetched, false);
        auto eviction = paused_operation(batch_fetched, cache.evict_if_needed());
        auto deadline = lowres_clock::now() + std::chrono::seconds(60);
        while (injector.waiters(batch_fetched) == 0) {
            BOOST_REQUIRE(lowres_clock::now() < deadline);
            sleep(std::chrono::milliseconds(1)).get();
        }
        for (int i = 0; i < 8; i++) {
            put_hit(new_sstable_id(), limit_pages / 32);
        }
        // Let the hand complete its pass: it evicts nothing - all the pages
        // were hit - and fetches an empty batch at the end.
        injector.disable(batch_fetched);
        eviction.get();

        // Check that the hand's recount is the cache's real size.
        auto recount = cache.cached_bytes();
        BOOST_REQUIRE_EQUAL(cache.get_stats().capacity_evictions, 0);
        cache.recount_cache().get();
        BOOST_REQUIRE_EQUAL(recount, cache.cached_bytes());
        BOOST_REQUIRE_EQUAL(recount, (8 * (limit_pages / 16) + 8 * (limit_pages / 32)) * 4096);
    });
}

// The hand recounts the bytes in the cache correctly also when pages are
// cached while it fetches a batch - which may or may not have them, so they
// are counted when the batch arrives, unless it has them.
SEASTAR_TEST_CASE(test_page_cache_pass_recounts_pages_cached_during_fetch) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        const uint64_t limit = small_shard_limit();
        const size_t limit_pages = limit / 4096;
        auto put_and_hit = [&] (sstables::sstable_id sst, size_t pages) {
            for (size_t i = 0; i < pages; i++) {
                cache.put_page(sst, Data, i * 4096, make_page('a')).get();
            }
            cache.get_pages(sst, Data, 0, pages * 4096, pages, sstables::populate_disk_cache::yes).get();
        };
        // Pages which were never hit aren't cached while the cache seems far
        // over its limit, as it does below - so the pages cached during the
        // pass are cached with a hit, as compaction copies them.
        auto put_hit = [&] (sstables::sstable_id sst, size_t pages) {
            BOOST_REQUIRE_EQUAL(copy_pages(cache, sst, 0, pages, 'a', db_clock::now()), pages);
        };
        // Cache pages of several sstables, hit them, and cache them twice
        // more, so the cache seems larger than its limit although it holds
        // only half of it.
        std::vector<sstables::sstable_id> ssts;
        for (int i = 0; i < 8; i++) {
            ssts.push_back(new_sstable_id());
            put_and_hit(ssts.back(), limit_pages / 16);
        }
        for (int n = 0; n < 2; n++) {
            for (auto sst : ssts) {
                for (size_t i = 0; i < limit_pages / 16; i++) {
                    cache.put_page(sst, Data, i * 4096, make_page('a')).get();
                }
            }
        }
        BOOST_REQUIRE_GT(cache.cached_bytes(), limit);

        // Pause the hand after the query of its first batch - all the rows
        // of this small cache - returned, but before the batch arrived, and
        // cache pages of new sstables, most of which are among the fetched
        // rows, but not in the batch.
        const auto fetching = "object_storage_page_cache_fetching";
        auto& injector = utils::get_local_injector();
        injector.enable(fetching, false);
        auto eviction = paused_operation(fetching, cache.evict_if_needed());
        wait_for_injection(fetching);
        for (int i = 0; i < 8; i++) {
            put_hit(new_sstable_id(), limit_pages / 32);
        }
        // Let the hand complete its pass: it evicts nothing - all the pages
        // were hit.
        injector.disable(fetching);
        eviction.get();

        // Check that the hand's recount is the cache's real size.
        auto recount = cache.cached_bytes();
        cache.recount_cache().get();
        BOOST_REQUIRE_EQUAL(recount, cache.cached_bytes());
        BOOST_REQUIRE_EQUAL(recount, (8 * (limit_pages / 16) + 8 * (limit_pages / 32)) * 4096);
    });
}

// When the hand stops in the middle of its batch, it stops counting the
// pages cached within the batch after it - which it fetches again when it
// continues - but not those which it already passed: the recount at the end
// of the pass includes them.
SEASTAR_TEST_CASE(test_page_cache_pass_recounts_pages_cached_in_its_batch_and_passed) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        const uint64_t limit = small_shard_limit();
        const size_t limit_pages = limit / 4096;
        // Cache pages of an sstable, at even page numbers, beyond the limit.
        // A third of them, at the start, are never hit, so the hand evicts
        // only them; the others are hit.
        // The cache is over its limit, but not 10% over, even with the two
        // pages cached below, so pages which were never hit are still cached.
        auto sst = new_sstable_id();
        const size_t pages = limit_pages + limit_pages / 20;
        const size_t never_hit = pages / 3;
        for (size_t i = 0; i < pages; i++) {
            cache.put_page(sst, Data, 2 * i * 4096, make_page('a')).get();
        }
        cache.get_pages(sst, Data, 2 * never_hit * 4096, 2 * pages * 4096, pages, sstables::populate_disk_cache::yes).get();

        // Pause the hand after it fetched its batch - all of the sstable's
        // rows - and cache two pages, at odd page numbers near the start,
        // which the hand passes (they aren't in its batch) before it evicts
        // enough, and stops in the middle of its batch.
        const auto batch_fetched = "object_storage_page_cache_batch_fetched";
        auto& injector = utils::get_local_injector();
        injector.enable(batch_fetched, false);
        auto eviction = paused_operation(batch_fetched, cache.evict_if_needed());
        wait_for_injection(batch_fetched);
        cache.put_page(sst, Data, 1 * 4096, make_page('b')).get();
        cache.put_page(sst, Data, 3 * 4096, make_page('b')).get();
        BOOST_REQUIRE_EQUAL(cache.get_pages(sst, Data, 1 * 4096, 2 * 4096, 1, no_hits).get().size(), 1);
        BOOST_REQUIRE_EQUAL(cache.get_pages(sst, Data, 3 * 4096, 4 * 4096, 1, no_hits).get().size(), 1);
        injector.disable(batch_fetched);
        eviction.get();
        BOOST_REQUIRE(cache.get_pages(sst, Data, 0, 4096, 1, no_hits).get().empty());
        BOOST_REQUIRE_EQUAL(cache.get_pages(sst, Data, 4096, 8192, 1, no_hits).get().size(), 1);

        // Complete the pass without evicting anything: hit all the pages,
        // and cache some of them again, which counts them twice, so the
        // cache seems larger than its limit.
        cache.get_pages(sst, Data, 0, 2 * pages * 4096, 2 * pages, sstables::populate_disk_cache::yes).get();
        for (size_t i = never_hit; cache.cached_bytes() <= limit; i++) {
            cache.put_page(sst, Data, 2 * i * 4096, make_page('a')).get();
        }
        auto real = cached_page_count(cache, sst) * 4096;
        cache.evict_if_needed().get();

        // Check that the hand's recount is the cache's real size.
        auto recount = cache.cached_bytes();
        BOOST_REQUIRE_EQUAL(recount, real);
        cache.recount_cache().get();
        BOOST_REQUIRE_EQUAL(recount, cache.cached_bytes());
    });
}

// When a fetch of the hand's batch fails after its first query added rows,
// the hand drops them, and fetches the batch again when it continues - so it
// counts the pages cached during the failed fetch among those rows, which
// aren't in them.
SEASTAR_TEST_CASE(test_page_cache_pass_counts_pages_cached_during_a_failed_fetch) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        const uint64_t limit = small_shard_limit();
        const size_t limit_pages = limit / 4096;
        // Cache two pages of an sstable, which are evicted below to make room,
        // and pages of another sstable, at even page numbers, beyond the
        // limit. A third of them, at the start, are never hit, so the hand
        // evicts only them, and stops among them. The cache is over its
        // limit, but not 10% over, so pages which were never hit are still
        // cached.
        auto room = new_sstable_id();
        cache.put_page(room, Data, 0, make_page('r')).get();
        cache.put_page(room, Data, 4096, make_page('r')).get();
        auto sst = new_sstable_id();
        const size_t pages = limit_pages + limit_pages / 20;
        const size_t never_hit = pages / 3;
        for (size_t i = 0; i < pages; i++) {
            cache.put_page(sst, Data, 2 * i * 4096, make_page('a')).get();
        }
        cache.get_pages(room, Data, 0, 2 * 4096, 2, sstables::populate_disk_cache::yes).get();
        cache.get_pages(sst, Data, 2 * never_hit * 4096, 2 * pages * 4096, pages, sstables::populate_disk_cache::yes).get();
        cache.evict_if_needed().get();
        BOOST_REQUIRE(cache.get_pages(sst, Data, 0, 4096, 1, no_hits).get().empty());
        BOOST_REQUIRE_EQUAL(cache.get_pages(sst, Data, 2 * never_hit * 4096, 2 * never_hit * 4096 + 4096, 1, no_hits).get().size(), 1);

        // Make room, in the real size, for the two pages cached below. Hit
        // all the pages, so that the hand evicts none of them below, and
        // cache some of them again, which counts them twice, so the cache
        // seems larger than its limit.
        cache.evict_sstable(room).get();
        cache.get_pages(sst, Data, 0, 2 * pages * 4096, 2 * pages, sstables::populate_disk_cache::yes).get();
        for (size_t i = never_hit; cache.cached_bytes() <= limit; i++) {
            cache.put_page(sst, Data, 2 * i * 4096, make_page('a')).get();
        }

        // Pause the hand after the first query of its next batch - the rest of
        // the sstable's rows - read them, and cache two pages, at odd page
        // numbers after the hand, which aren't among them. Then fail the
        // fetch, before its second query.
        const auto fetching = "object_storage_page_cache_fetching";
        const auto fetch_error = "object_storage_page_cache_fetch_error";
        auto& injector = utils::get_local_injector();
        injector.enable(fetching, false);
        injector.enable(fetch_error, true);
        auto eviction = paused_operation(fetching, cache.evict_if_needed());
        auto disable = defer([&] () noexcept { injector.disable(fetch_error); });
        wait_for_injection(fetching);
        for (auto page : {2 * never_hit + 1, 2 * never_hit + 3}) {
            cache.put_page(sst, Data, page * 4096, make_page('b')).get();
            // Check that the page was cached.
            BOOST_REQUIRE_EQUAL(cache.get_pages(sst, Data, page * 4096, (page + 1) * 4096, 1, sstables::populate_disk_cache::yes).get().size(), 1);
        }
        injector.disable(fetching);
        BOOST_REQUIRE_THROW(eviction.get(), std::runtime_error);

        // Let the hand complete its pass: it evicts nothing.
        auto real = cached_page_count(cache, sst) * 4096;
        cache.evict_if_needed().get();
        BOOST_REQUIRE_EQUAL(cached_page_count(cache, sst) * 4096, real);

        // Check that the hand's recount is the cache's real size.
        auto recount = cache.cached_bytes();
        BOOST_REQUIRE_EQUAL(recount, real);
        cache.recount_cache().get();
        BOOST_REQUIRE_EQUAL(recount, cache.cached_bytes());
    });
}

// The hand remembers the pages cached while it fetches a batch, and those
// cached within its batch, until it can count them - and however many they
// are, it remembers them without an oversized allocation.
SEASTAR_TEST_CASE(test_page_cache_pass_remembers_many_pages_cached_during_it) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        const uint64_t limit = small_shard_limit();
        const size_t limit_pages = limit / 4096;
        // Enough pages that remembering them in a contiguous vector would
        // allocate more than 128 KiB.
        const size_t many = 2000;
        auto& injector = utils::get_local_injector();
        for (auto injection : {"object_storage_page_cache_fetching", "object_storage_page_cache_batch_fetched"}) {
            BOOST_TEST_INFO(injection);
            // Cache pages of an sstable beyond the limit, with gaps between
            // them, which together have room for many pages.
            auto sst = new_sstable_id();
            const size_t pages = limit_pages + 10;
            const size_t gap = many / pages + 2;
            for (size_t i = 0; i < pages; i++) {
                cache.put_page(sst, Data, i * gap * 4096, make_page('a')).get();
            }
            // Pause the hand while it fetches its first batch - all of the
            // sstable's rows - or after it fetched it, and cache many pages
            // in the gaps, among the fetched rows, after the hand. Check that
            // this makes no oversized allocation.
            injector.enable(injection, false);
            auto eviction = paused_operation(injection, cache.evict_if_needed());
            wait_for_injection(injection);
            {
                const memory::scoped_large_allocation_warning_threshold threshold{128 * 1024 + 1};
                auto large_allocations = memory::stats().large_allocations();
                for (size_t i = 0, n = 0; n < many; i++) {
                    if (i % gap) {
                        cache.put_page(sst, Data, i * 4096, make_page('b')).get();
                        n++;
                    }
                }
                BOOST_REQUIRE_EQUAL(memory::stats().large_allocations(), large_allocations);
            }
            injector.disable(injection);
            eviction.get();
            cache.evict_sstable(sst).get();
        }
    });
}

// Even if all the pages of the cache are hit all the time - so they were
// all hit after the cutoff, which the hand chooses at the start of its
// pass, and are spared - the cache is kept within its limit: if two passes
// didn't evict enough, the third evicts pages regardless of their hits.
SEASTAR_TEST_CASE(test_page_cache_evicts_pages_hit_all_the_time) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        const uint64_t limit = small_shard_limit();
        auto sst = new_sstable_id();
        const size_t pages = limit / 4096 * 3 / 2;
        auto hit_all = [&] {
            cache.get_pages(sst, Data, 0, pages * 4096, pages, sstables::populate_disk_cache::yes).get();
        };
        for (size_t i = 0; i < pages; i++) {
            cache.put_page(sst, Data, i * 4096, make_page('a')).get();
        }
        hit_all();

        // Hit all the pages at the start of each pass, before it chooses its
        // cutoff - and after the hits which the cutoff is chosen from (the
        // clock has millisecond resolution, so wait for it to advance) -
        // until the eviction ends.
        const auto pass_start = "object_storage_page_cache_pass_start";
        auto& injector = utils::get_local_injector();
        injector.enable(pass_start, false);
        auto eviction = paused_operation(pass_start, cache.evict_if_needed());
        auto deadline = lowres_clock::now() + std::chrono::seconds(60);
        // The passes which started and were let go on. A pass which was let
        // go on is among the waiters until it runs, so the passes are told
        // apart by the injection's enter count: otherwise a second message
        // would let the next pass go on before the test hits the pages.
        size_t passes = 0;
        while (!eviction.available()) {
            BOOST_REQUIRE(lowres_clock::now() < deadline);
            if (injector.enter_count(pass_start) == passes || injector.waiters(pass_start) == 0) {
                sleep(std::chrono::milliseconds(1)).get();
                continue;
            }
            ++passes;
            sleep(std::chrono::milliseconds(2)).get();
            hit_all();
            injector.receive_message(pass_start);
        }
        eviction.get();

        // Check that the cache is within its limit.
        BOOST_REQUIRE_LE(cache.cached_bytes(), limit / 10 * 9);
        BOOST_REQUIRE_LT(cached_page_count(cache, sst), pages);
        // Check that the eviction age is zero: the last pass evicted pages
        // regardless of their hits.
        BOOST_REQUIRE(cache.eviction_age() == db_clock::duration::zero());
    });
}

// If pages which were never hit keep the cache over its limit - cached behind
// the hand, faster than it evicts them, as by a scan without BYPASS CACHE -
// two passes of the hand don't evict enough. The third pass then still evicts
// the pages which were never hit, and keeps the pages which were hit: it
// evicts pages regardless of their hits only when the pages which were hit
// are more than the cache keeps (see test_page_cache_evicts_pages_hit_all_the_time).
SEASTAR_TEST_CASE(test_page_cache_third_pass_keeps_hit_pages_when_never_hit_pages_keep_coming) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        const uint64_t limit = small_shard_limit();
        const size_t limit_pages = limit / 4096;
        // On every pass, the hand passes the pages of hit_sst first - so a
        // pass which evicts pages regardless of their hits evicts them first -
        // then those of added2, added1 and never_hit_sst.
        auto ids = sstable_ids_in_hand_order(4);
        auto hit_sst = ids[0];
        auto added2 = ids[1];
        auto added1 = ids[2];
        auto never_hit_sst = ids[3];
        // The cache is over its limit, but not 10% over, so pages which were
        // never hit are still cached.
        const size_t never_hit_pages = limit_pages * 3 / 4;
        const size_t hit_pages = limit_pages * 3 / 10;
        for (size_t i = 0; i < never_hit_pages; i++) {
            cache.put_page(never_hit_sst, Data, i * 4096, make_page('a')).get();
        }
        BOOST_REQUIRE_EQUAL(copy_pages(cache, hit_sst, 0, hit_pages, 'b', db_clock::now()), hit_pages);
        BOOST_REQUIRE_GT(cache.cached_bytes(), limit);
        BOOST_REQUIRE_LE(cache.cached_bytes(), limit + limit / 10);

        // On the first two passes, for every page which the hand evicts,
        // cache a page which was never hit behind it, so that these passes
        // don't evict enough.
        const auto pass_start = "object_storage_page_cache_pass_start";
        const auto between_deletions = "object_storage_page_cache_evict_page_between_deletions";
        auto& injector = utils::get_local_injector();
        injector.enable(pass_start, false);
        injector.enable(between_deletions, false);
        auto eviction = paused_operation(std::vector<sstring>{pass_start, between_deletions}, cache.evict_if_needed());
        // The passes which started, and the evictions, which were let go on.
        size_t pass = 0;
        size_t evictions = 0;
        uint64_t offset = 0;
        auto deadline = lowres_clock::now() + std::chrono::seconds(60);
        while (!eviction.available()) {
            BOOST_REQUIRE(lowres_clock::now() < deadline);
            if (injector.enter_count(pass_start) > pass && injector.waiters(pass_start)) {
                ++pass;
                injector.receive_message(pass_start);
            } else if (injector.enter_count(between_deletions) > evictions && injector.waiters(between_deletions)) {
                ++evictions;
                if (pass <= 2) {
                    cache.put_page(pass == 1 ? added1 : added2, Data, offset, make_page('c')).get();
                    offset += 4096;
                }
                injector.receive_message(between_deletions);
            } else {
                // Sleep rather than yield: a loop of yields slows the flushes
                // of pagecache, at the start of each pass, hundreds of times.
                sleep(std::chrono::milliseconds(1)).get();
            }
        }
        eviction.get();

        // Check that the hand needed a third pass, which brought the cache
        // within its limit.
        BOOST_REQUIRE_EQUAL(pass, 3u);
        BOOST_REQUIRE_LE(cache.cached_bytes(), limit / 10 * 9);
        // Check that it evicted only pages which were never hit, and kept all
        // the pages which were hit.
        BOOST_REQUIRE_EQUAL(cache.get_stats().never_hit_evictions, cache.get_stats().capacity_evictions);
        BOOST_REQUIRE_EQUAL(cached_page_count(cache, hit_sst), hit_pages);
    });
}

// The hand doesn't evict a page which put_page() is writing - between the
// writes of its row in pagecache_hits and of the page - so the page isn't
// left without its row in pagecache_hits, through which eviction finds it.
SEASTAR_TEST_CASE(test_page_cache_hand_skips_page_being_cached) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        const uint64_t limit = small_shard_limit();
        const size_t limit_pages = limit / 4096;
        // Fill the cache beyond its limit with pages of one sstable, never
        // hit, after its first page - which the hand reaches first. The
        // cache is over its limit, but not 10% over, even with the first
        // page, so pages which were never hit are still cached.
        auto sst = new_sstable_id();
        for (size_t i = 1; i <= limit_pages + limit_pages / 20; i++) {
            cache.put_page(sst, Data, i * 4096, make_page('a')).get();
        }

        // Cache the first page, pausing between its two writes, while the
        // hand passes it and evicts the pages which were never hit.
        const auto between_writes = "object_storage_page_cache_put_page_between_writes";
        auto& injector = utils::get_local_injector();
        injector.enable(between_writes, false);
        auto put = paused_operation(between_writes, cache.put_page(sst, Data, 0, make_page('b')));
        wait_for_injection(between_writes);
        cache.evict_if_needed().get();
        BOOST_REQUIRE_LT(cached_page_count(cache, sst), limit_pages);
        injector.disable(between_writes);
        put.get();

        // Check that the first page, and its row in pagecache_hits, are cached.
        auto pages = cache.get_pages(sst, Data, 0, 4096, 1, no_hits).get();
        BOOST_REQUIRE_EQUAL(pages.size(), 1);
        BOOST_REQUIRE_EQUAL(sstring(pages[0].data.get(), pages[0].data.size()), sstring(4096, 'b'));
        BOOST_REQUIRE(hits(env, sst).contains({"Data", 0}));
    });
}

#endif

// When the memory of user writes, in which the cache's tables are written,
// is full, put_page() - and the read which caches the page - waits for it, as
// a write would, until the read's timeout, and caches the page when there is
// memory again. But a
// copied_pages_writer, which a memtable flush uses to cache the pages it
// writes, doesn't wait: the flush would wait for the memory which only it can
// free.
SEASTAR_TEST_CASE(test_page_cache_put_page_waits_for_memory) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        auto sst = new_sstable_id();
        // The database gives only const access to the memory of user writes,
        // which the test fills artificially.
        auto& memory = const_cast<replica::dirty_memory_manager_logalloc::region_group&>(env.local_db().dirty_memory_region_group());
        const ssize_t full = memory.unspooled_throttle_threshold() + 1;
        memory.update_unspooled(full);
        bool filled = true;
        auto release = [&] {
            if (filled) {
                memory.update_unspooled(-full);
                filled = false;
            }
        };
        auto release_at_exit = defer([&] () noexcept { release(); });
        BOOST_REQUIRE(memory.would_block());

        // Check that a copied_pages_writer caches its pages while the memory
        // is full.
        auto writer = cache.make_copied_pages_writer(sst, Index);
        BOOST_REQUIRE(writer->put(0, make_page('b'), std::nullopt).get());
        writer->finish().get();
        writer->close().get();
        check_pages(cache.get_pages(sst, Index, 0, 4096, 1, no_hits).get(), {{0, 'b'}});

        // Check that put_page() with a timeout fails when it passes, and
        // doesn't cache the page.
        auto timeout = db::timeout_clock::now() + std::chrono::milliseconds(10);
        BOOST_REQUIRE_THROW(cache.put_page(sst, Data, 4096, make_page('c'), timeout).get(), timed_out_error);
        BOOST_REQUIRE(cache.get_pages(sst, Data, 4096, 8192, 1, no_hits).get().empty());

        // Check that put_page() waits while the memory is full.
        auto put = cache.put_page(sst, Data, 0, make_page('a'));
        for (int i = 0; i < 100; i++) {
            thread::yield();
        }
        BOOST_REQUIRE(!put.available());
        // Check that it caches the page once there is memory.
        release();
        put.get();
        check_pages(cache.get_pages(sst, Data, 0, 4096, 1, no_hits).get(), {{0, 'a'}});
        BOOST_REQUIRE_EQUAL(cache.get_stats().unwritten_pages, 0);
    });
}

#ifdef SCYLLA_ENABLE_ERROR_INJECTION
// With record_hits_in_background(), get_pages() returns its pages without
// waiting for the writes of their hits - which wait when memtables take too
// much memory - and stop() waits for these writes.
SEASTAR_TEST_CASE(test_page_cache_records_hits_in_background) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        cache.record_hits_in_background();
        auto sst = new_sstable_id();
        cache.put_page(sst, Data, 0, make_page('a')).get();

        const auto write_hits = "object_storage_page_cache_write_hits";
        auto& injector = utils::get_local_injector();
        injector.enable(write_hits, false);
        auto cleanup = defer([&] () noexcept {
            injector.disable(write_hits);
            cache.stop().get();
        });
        // Check that the read returns its page while the write of its hit is
        // paused.
        auto pages = with_timeout(lowres_clock::now() + std::chrono::seconds(60),
                cache.get_pages(sst, Data, 0, 4096, 1, sstables::populate_disk_cache::yes)).get();
        check_pages(pages, {{0, 'a'}});
        wait_for_injection(write_hits);
        BOOST_REQUIRE(!hits(env, sst).at({"Data", 0}));
        // Check that the hit is recorded when the write continues.
        injector.disable(write_hits);
        auto deadline = lowres_clock::now() + std::chrono::seconds(60);
        while (!hits(env, sst).at({"Data", 0})) {
            BOOST_REQUIRE(lowres_clock::now() < deadline);
            sleep(std::chrono::milliseconds(1)).get();
        }
    });
}

// The hand doesn't evict the pages of an sstable which
// copy_sstable_from_shard() is copying - which copies each page's row in
// pagecache_hits, and then the page - so no page is left without its row in
// pagecache_hits, through which eviction finds it.
SEASTAR_TEST_CASE(test_page_cache_hand_skips_sstable_being_copied) {
    if (this_smp_shard_count() < 2) {
        std::cerr << "Cannot run test " << get_name() << " with less than 2 shards" << std::endl;
        return make_ready_future<>();
    }
    return do_with_cql_env_thread([] (cql_test_env& env) {
        // Shard 1 caches pages of an sstable, never hit, whose rows the hand
        // reaches first.
        const size_t limit_pages = small_shard_limit() / 4096;
        const size_t copied_pages = 10;
        auto ids = sstable_ids_in_hand_order(2);
        auto sst = ids[0];
        auto other = ids[1];
        smp::submit_to(1, [&env, sst] {
            return seastar::async([&env, sst] {
                db::object_storage_page_cache_table cache(env.db().local(), env.qp().local(), unlimited(), remembered_hits());
                for (size_t i = 0; i < copied_pages; i++) {
                    cache.put_page(sst, Data, i * 4096, make_page('a')).get();
                }
            });
        }).get();

        // This shard's cache is full of pages of another sstable, never hit.
        // Copy the sstable's pages from shard 1, pausing after the first
        // page's row in pagecache_hits was copied - beyond this shard's limit
        // - but not the page, while the hand passes the row.
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        for (size_t i = 0; i < limit_pages; i++) {
            cache.put_page(other, Data, i * 4096, make_page('b')).get();
        }
        const auto copy_page = "object_storage_page_cache_copy_page";
        auto& injector = utils::get_local_injector();
        injector.enable(copy_page, false);
        auto copy = paused_operation(copy_page, cache.copy_sstable_from_shard(sst, 1));
        wait_for_injection(copy_page);
        BOOST_REQUIRE_GT(cache.cached_bytes(), limit_pages * 4096);
        cache.evict_if_needed().get();
        injector.disable(copy_page);
        copy.get();

        // Check that all the copied pages, and their rows in pagecache_hits,
        // with the pages' sizes, are cached.
        BOOST_REQUIRE_EQUAL(cached_page_count(cache, sst), copied_pages);
        BOOST_REQUIRE_EQUAL(hits(env, sst).size(), copied_pages);
        auto sizes = row_sizes(env, sst);
        for (size_t i = 0; i < copied_pages; i++) {
            BOOST_REQUIRE(sizes.at(int64_t(i * 4096)) == 4096);
        }
    });
}

// copy_sstable_from_shard() stops copying when the cache stops adding pages
// in the middle of the copy - say, because the local disk became almost full.
SEASTAR_TEST_CASE(test_page_cache_copy_stops_when_disk_is_almost_full) {
    if (this_smp_shard_count() < 2) {
        std::cerr << "Cannot run test " << get_name() << " with less than 2 shards" << std::endl;
        return make_ready_future<>();
    }
    return do_with_cql_env_thread([] (cql_test_env& env) {
        auto sst = new_sstable_id();
        smp::submit_to(1, [&env, sst] {
            return seastar::async([&env, sst] {
                db::object_storage_page_cache_table cache(env.db().local(), env.qp().local(), unlimited(), remembered_hits());
                for (size_t i = 0; i < 10; i++) {
                    cache.put_page(sst, Data, i * 4096, make_page('a')).get();
                }
            });
        }).get();

        // Copy the sstable's pages from shard 1, pausing after the first
        // page's row in pagecache_hits was copied, and make the local disk 97%
        // full. The tests' critical_disk_utilization_level is 1.0, so the
        // cache stops adding pages at 95%.
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        const auto copy_page = "object_storage_page_cache_copy_page";
        auto& injector = utils::get_local_injector();
        injector.enable(copy_page, false);
        auto copy = paused_operation(copy_page, cache.copy_sstable_from_shard(sst, 1));
        wait_for_injection(copy_page);
        BOOST_REQUIRE_EQUAL(hits(env, sst).size(), 1);
        const uint64_t capacity = 1024 * 1024 * 1024;
        const uint64_t available = capacity * 3 / 100;
        cache.apply_disk_space(std::filesystem::space_info{.capacity = capacity, .free = available, .available = available});
        injector.disable(copy_page);
        copy.get();

        // Check that only the first page, whose copy had started, was copied,
        // with its row.
        BOOST_REQUIRE_EQUAL(cached_page_count(cache, sst), 1);
        BOOST_REQUIRE_EQUAL(hits(env, sst).size(), 1);
    });
}

// The hand skips the rows of an sstable which evict_sstable() evicts while
// the hand fetches a batch: after its query read the rows, but before they
// are in the batch. Otherwise the hand would evict them again, and subtract
// them from the count of the cache's bytes again.
SEASTAR_TEST_CASE(test_page_cache_hand_skips_sstable_evicted_during_fetch) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        const uint64_t limit = small_shard_limit();
        const size_t limit_pages = limit / 4096;
        // The hand passes the pages of evicted first.
        auto ids = sstable_ids_in_hand_order(2);
        auto evicted = ids[0];
        auto kept = ids[1];
        // Pages which were hit, of kept, and pages which were never hit, of
        // evicted - which bring the cache over its limit, but not 10% over,
        // so pages which were never hit are still cached.
        const size_t kept_pages = limit_pages / 2;
        const size_t evicted_pages = limit_pages * 55 / 100;
        for (size_t i = 0; i < kept_pages; i++) {
            cache.put_page(kept, Data, i * 4096, make_page('a')).get();
        }
        cache.get_pages(kept, Data, 0, kept_pages * 4096, kept_pages, sstables::populate_disk_cache::yes).get();
        for (size_t i = 0; i < evicted_pages; i++) {
            cache.put_page(evicted, Data, i * 4096, make_page('b')).get();
        }
        BOOST_REQUIRE_GT(cache.cached_bytes(), limit);

        // Pause the hand after the query of its first batch returned, but
        // before the batch arrived, and evict the sstable - which leaves the
        // cache within its limit.
        const auto fetching = "object_storage_page_cache_fetching";
        auto& injector = utils::get_local_injector();
        injector.enable(fetching, false);
        auto eviction = paused_operation(fetching, cache.evict_if_needed());
        wait_for_injection(fetching);
        cache.evict_sstable(evicted).get();
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), kept_pages * 4096);
        injector.disable(fetching);
        eviction.get();

        // Check that the hand evicted nothing more, and that the count of the
        // cache's bytes is its real size.
        BOOST_REQUIRE_EQUAL(cached_page_count(cache, kept), kept_pages);
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), kept_pages * 4096);
        cache.recount_cache().get();
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), kept_pages * 4096);
    });
}

// evict_sstable() doesn't subtract again from the count of the cache's bytes
// a page of the sstable which the hand is evicting - which the hand subtracts.
SEASTAR_TEST_CASE(test_page_cache_evict_sstable_while_hand_evicts_its_page) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        const uint64_t limit = small_shard_limit();
        const size_t limit_pages = limit / 4096;
        // Fill the cache beyond its limit with pages of one sstable, never
        // hit, and add a hit page of another sstable - with its hit, because
        // the cache may be far enough over its limit that it doesn't cache
        // pages which were never hit.
        auto sst = new_sstable_id();
        for (size_t i = 0; i <= limit_pages + 10; i++) {
            cache.put_page(sst, Data, i * 4096, make_page('a')).get();
        }
        auto other_sst = new_sstable_id();
        BOOST_REQUIRE_EQUAL(copy_pages(cache, other_sst, 0, 1, 'b', db_clock::now()), 1);

        // Pause the hand between the deletions of the first page it evicts,
        // and evict the sstable meanwhile.
        const auto between_deletions = "object_storage_page_cache_evict_page_between_deletions";
        auto& injector = utils::get_local_injector();
        injector.enable(between_deletions, false);
        auto eviction = paused_operation(between_deletions, cache.evict_if_needed());
        wait_for_injection(between_deletions);
        cache.evict_sstable(sst).get();
        injector.disable(between_deletions);
        eviction.get();

        // Check that the count of the cache's bytes is its real size: the
        // other sstable's page.
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), 4096);
        cache.recount_cache().get();
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), 4096);
    });
}

// Evictions wait for a count of the cache's bytes in progress: a page which
// the count found, and which was evicted before the count ended, would stay
// counted.
SEASTAR_TEST_CASE(test_page_cache_recount_waits_for_evictions) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        const uint64_t limit = small_shard_limit();
        const size_t limit_pages = limit / 4096;
        const auto counted = "object_storage_page_cache_counted";
        auto& injector = utils::get_local_injector();
        // Pauses a count of the cache's bytes after it read the cache, and
        // starts the given eviction meanwhile.
        auto evict_during_count = [&] (auto evict) {
            injector.enable(counted, false);
            auto counting = paused_operation(counted, cache.recount_cache());
            wait_for_injection(counted);
            auto eviction = paused_operation(counted, evict());
            // Check that the eviction waits for the count - long enough for
            // an eviction which doesn't wait to complete.
            sleep(std::chrono::milliseconds(100)).get();
            BOOST_REQUIRE(!eviction.available());
            injector.disable(counted);
            counting.get();
            eviction.get();
        };

        auto sst = new_sstable_id();
        auto other_sst = new_sstable_id();
        cache.put_page(sst, Data, 0, make_page('a')).get();
        cache.put_page(other_sst, Data, 0, make_page('b')).get();
        evict_during_count([&] { return cache.evict_sstable(sst); });
        // Check that the count of the cache's bytes is its real size: the
        // other sstable's page.
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), 4096);

        // Fill the cache beyond its limit, so that the hand evicts pages.
        auto large_sst = new_sstable_id();
        for (size_t i = 0; i <= limit_pages + 10; i++) {
            cache.put_page(large_sst, Data, i * 4096, make_page('a')).get();
        }
        evict_during_count([&] { return cache.evict_if_needed(); });
        // Check that the hand evicted pages, and that the count of the
        // cache's bytes is its real size.
        auto bytes = cache.cached_bytes();
        BOOST_REQUIRE_LE(bytes, limit);
        cache.recount_cache().get();
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), bytes);
    });
}

// put_page() doesn't write a page which the hand is evicting - between the
// deletions of the page and of its row's size in pagecache_hits - so the page
// isn't left with a row without a size, which the hand deletes on its next
// pass (see object_storage_page_cache_table::evict_page()).
SEASTAR_TEST_CASE(test_page_cache_page_being_evicted_not_cached) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        const uint64_t limit = small_shard_limit();
        const size_t limit_pages = limit / 4096;
        // Fill the cache beyond its limit with pages of one sstable, never
        // hit, so the hand evicts its first page first.
        auto sst = new_sstable_id();
        for (size_t i = 0; i <= limit_pages + 10; i++) {
            cache.put_page(sst, Data, i * 4096, make_page('a')).get();
        }

        // Pause the hand between the deletions of the first page, and cache
        // that page again meanwhile.
        const auto between_deletions = "object_storage_page_cache_evict_page_between_deletions";
        auto& injector = utils::get_local_injector();
        injector.enable(between_deletions, false);
        auto eviction = paused_operation(between_deletions, cache.evict_if_needed());
        wait_for_injection(between_deletions);
        cache.put_page(sst, Data, 0, make_page('b')).get();
        injector.disable(between_deletions);
        eviction.get();

        // Check that the first page is evicted, with its row's size in
        // pagecache_hits.
        BOOST_REQUIRE(cache.get_pages(sst, Data, 0, 4096, 1, no_hits).get().empty());
        BOOST_REQUIRE(!row_sizes(env, sst).at(0));
    });
}
#endif

// A hit of a page is recorded once in each pass of the hand which evicts
// pages: a page which was hit is written again when it is hit after the
// hand started a new pass. A page which is cached again keeps its last hit -
// unless its hit was recorded in this pass, when it is written with a hit.
SEASTAR_TEST_CASE(test_page_cache_hit_recorded_once_per_pass) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        const uint64_t limit = small_shard_limit();
        auto sst = new_sstable_id();
        const std::pair<sstring, int64_t> page0{"Data", 0};
        auto hit_page0 = [&] {
            // The clock has millisecond resolution, so wait for it to advance.
            sleep(std::chrono::milliseconds(2)).get();
            cache.get_pages(sst, Data, 0, 4096, 1, sstables::populate_disk_cache::yes).get();
            return hits(env, sst)[page0];
        };
        cache.put_page(sst, Data, 0, make_page('a')).get();
        auto first_hit = hit_page0();
        BOOST_REQUIRE(first_hit);
        BOOST_REQUIRE(hit_page0() == first_hit);

        // Cache more pages than the limit, which were never hit, so that the
        // hand evicts some of them, starting a new pass - but keeps page 0.
        for (size_t i = 1; i < limit / 4096 * 3 / 2; i++) {
            cache.put_page(sst, Data, i * 4096, make_page('b')).get();
        }
        cache.evict_if_needed().get();
        BOOST_REQUIRE(hits(env, sst).contains(page0));
        // Check that caching the page again, before its first hit in the new
        // pass, keeps its last hit.
        cache.put_page(sst, Data, 0, make_page('a')).get();
        BOOST_REQUIRE(hits(env, sst)[page0] == first_hit);
        // Check that a hit after the new pass started is recorded.
        auto second_hit = hit_page0();
        BOOST_REQUIRE(*second_hit > *first_hit);
        BOOST_REQUIRE(hit_page0() == second_hit);

        // Check that caching the page again, after its hit in this pass was
        // recorded, records a hit of it - and that its next hit isn't.
        sleep(std::chrono::milliseconds(2)).get();
        cache.put_page(sst, Data, 0, make_page('a')).get();
        auto third_hit = hits(env, sst)[page0];
        BOOST_REQUIRE(*third_hit > *second_hit);
        BOOST_REQUIRE(hit_page0() == third_hit);
    });
}

// Until the hand starts a pass - before the cache first fills - the filter of
// the pages whose hits were recorded is emptied when it is older than an
// eighth of the time since the cache started, but at least a minute, so that
// a page which is read all the time doesn't keep the hit of its first read.
SEASTAR_TEST_CASE(test_page_cache_hit_filter_emptied_by_age) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        auto start = db_clock::now();
        auto sst = new_sstable_id();
        const std::pair<sstring, int64_t> page0{"Data", 0};
        auto hit_page0 = [&] {
            // The clock has millisecond resolution, so wait for it to advance.
            sleep(std::chrono::milliseconds(2)).get();
            cache.get_pages(sst, Data, 0, 4096, 1, sstables::populate_disk_cache::yes).get();
            return hits(env, sst)[page0];
        };
        cache.put_page(sst, Data, 0, make_page('a')).get();
        auto hit = hit_page0();
        BOOST_REQUIRE(hit);
        BOOST_REQUIRE(hit_page0() == hit);

        // Check that the filter isn't emptied before a minute passed.
        cache.maybe_reset_hit_filter(start + std::chrono::seconds(50)).get();
        BOOST_REQUIRE(hit_page0() == hit);
        // Check that it is emptied after a minute, so the page's next hit is
        // recorded - once.
        cache.maybe_reset_hit_filter(start + std::chrono::seconds(70)).get();
        auto next_hit = hit_page0();
        BOOST_REQUIRE(*next_hit > *hit);
        BOOST_REQUIRE(hit_page0() == next_hit);

        // 80 minutes after the cache started, the filter is emptied when it
        // is older than 10 minutes - and 9 minutes later, when it is older
        // than about 11 minutes.
        auto reset = start + std::chrono::minutes(80);
        cache.maybe_reset_hit_filter(reset).get();
        hit = hit_page0();
        BOOST_REQUIRE(*hit > *next_hit);
        // Check that the filter isn't emptied 9 minutes later.
        cache.maybe_reset_hit_filter(reset + std::chrono::minutes(9)).get();
        BOOST_REQUIRE(hit_page0() == hit);
        // Check that it is emptied 12 minutes later.
        cache.maybe_reset_hit_filter(reset + std::chrono::minutes(12)).get();
        next_hit = hit_page0();
        BOOST_REQUIRE(*next_hit > *hit);
    });
}

#ifdef SCYLLA_ENABLE_ERROR_INJECTION
// If the filter of the pages hit in a pass can't be allocated when the hand
// starts a pass, the pass still evicts pages - which may be needed to free
// disk space - and every hit is recorded until the next pass.
SEASTAR_TEST_CASE(test_page_cache_pass_without_hit_filter) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        const uint64_t limit = small_shard_limit();
        const size_t pages = limit / 4096 * 3 / 2;
        auto sst = new_sstable_id();
        BOOST_REQUIRE_EQUAL(copy_pages(cache, sst, 0, pages, 'a', db_clock::now()), pages);
        const auto allocation = "object_storage_page_cache_hit_filter_allocation";
        auto& injector = utils::get_local_injector();
        injector.enable(allocation);
        auto disable = defer([&] () noexcept { injector.disable(allocation); });
        cache.evict_if_needed().get();
        // Check that the pass evicted pages, without a filter.
        BOOST_REQUIRE_LE(cache.cached_bytes(), limit);
        BOOST_REQUIRE_EQUAL(cache.hit_filter_memory(), 0);
    });
}
#endif

// The filter of the pages hit in a pass takes no memory until a page is
// hit, so a node which has no keyspace with disk_cache doesn't pay for it.
SEASTAR_TEST_CASE(test_page_cache_hit_filter_allocated_on_first_hit) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        auto sst = new_sstable_id();
        // Check that neither caching a page nor emptying the filter allocates
        // it.
        cache.put_page(sst, Data, 0, make_page('a')).get();
        cache.maybe_reset_hit_filter(db_clock::now() + std::chrono::hours(1)).get();
        BOOST_REQUIRE_EQUAL(cache.hit_filter_memory(), 0);
        // Check that the first hit allocates it.
        cache.get_pages(sst, Data, 0, 4096, 1, sstables::populate_disk_cache::yes).get();
        BOOST_REQUIRE_GT(cache.hit_filter_memory(), 0);
    });
}

// A filter larger than a chunk of its chunked_vector is allocated and zeroed
// in the background, with preemption points, rather than by the read which
// makes the first hit, which would stall the shard. Whether it yields
// depends on the task quota, so this only checks that it is allocated.
SEASTAR_TEST_CASE(test_page_cache_large_hit_filter_allocated_on_first_hit) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        // 2M pages take 2.5 MB, in 20 chunks.
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits(2'000'000));
        // Waits for the filter's allocation in the background, which may
        // still hold the cache's gate after the filter is set.
        auto stop = defer([&] () noexcept { cache.stop().get(); });
        auto sst = new_sstable_id();
        cache.put_page(sst, Data, 0, make_page('a')).get();
        cache.get_pages(sst, Data, 0, 4096, 1, sstables::populate_disk_cache::yes).get();
        // Check that the first hit allocates the whole filter, soon.
        for (int i = 0; i < 10000 && !cache.hit_filter_memory(); i++) {
            seastar::thread::yield();
        }
        BOOST_REQUIRE_GE(cache.hit_filter_memory(), 2'000'000 * 10 / 8);
    });
}

// The pages whose hits were recorded in a pass of the hand are remembered
// in a Bloom filter, sized for object_storage_page_cache_max_remembered_hits
// pages here. A page which it holds is never recorded again in the pass, and
// few pages which it doesn't hold seem to be in it - those aren't recorded.
// When it is full, other pages aren't added to it: their hits are recorded
// every time.
SEASTAR_TEST_CASE(test_page_cache_hit_filter) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        constexpr size_t n = 1000;
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits(n));
        // Which pages the filter misjudges depends on the pages' keys (and on
        // the filter's seed, which is the same in every run), so the sstables
        // have fixed ids, which make the test deterministic.
        auto hit = sstables::sstable_id(utils::UUID("6d0f6b30-c94b-11f1-8000-000000000001"));
        auto other = sstables::sstable_id(utils::UUID("6d0f6b30-c94b-11f1-8000-000000000002"));
        for (size_t i = 0; i < n; i++) {
            cache.put_page(hit, Data, i * 4096, make_page('a')).get();
            cache.put_page(other, Data, i * 4096, make_page('b')).get();
        }
        auto recorded = [] (const auto& hits) {
            return std::ranges::count_if(hits, [] (const auto& h) { return bool(h.second); });
        };
        auto hit_all = [&] (sstables::sstable_id sst) {
            // The clock has millisecond resolution, so wait for it to advance.
            sleep(std::chrono::milliseconds(2)).get();
            BOOST_REQUIRE_EQUAL(cache.get_pages(sst, Data, 0, n * 4096, n, sstables::populate_disk_cache::yes).get().size(), n);
            return hits(env, sst);
        };

        // Check that the hit of each of the first n pages is recorded - few
        // of them seem to be in the filter while it fills - and that none of
        // them is recorded again.
        auto first = hit_all(hit);
        BOOST_REQUIRE_GE(recorded(first), n - n / 50);
        BOOST_REQUIRE(hit_all(hit) == first);

        // Check that, when the filter is full, few other pages seem to be in
        // it (about 0.8%), so their hits aren't recorded.
        auto other_first = hit_all(other);
        BOOST_REQUIRE_GE(recorded(other_first), n - n / 50);
        // Check that the hits of the other pages are recorded every time.
        auto other_second = hit_all(other);
        for (const auto& [key, last_hit] : other_first) {
            if (last_hit) {
                BOOST_REQUIRE(*other_second[key] > *last_hit);
            } else {
                BOOST_REQUIRE(!other_second[key]);
            }
        }
    });
}

// With object_storage_page_cache_max_remembered_hits set to 0, every hit
// of a page is recorded, even in the same pass of the hand which evicts
// pages.
SEASTAR_TEST_CASE(test_page_cache_every_hit_recorded) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits(0));
        auto sst = new_sstable_id();
        const std::pair<sstring, int64_t> page0{"Data", 0};
        cache.put_page(sst, Data, 0, make_page('a')).get();
        cache.get_pages(sst, Data, 0, 4096, 1, sstables::populate_disk_cache::yes).get();
        auto first_hit = hits(env, sst)[page0];
        BOOST_REQUIRE(first_hit);
        // The clock has millisecond resolution, so wait for it to advance.
        sleep(std::chrono::milliseconds(2)).get();
        cache.get_pages(sst, Data, 0, 4096, 1, sstables::populate_disk_cache::yes).get();
        BOOST_REQUIRE(*hits(env, sst)[page0] > *first_hit);
    });
}

// When object_storage_page_cache_max_remembered_hits - or the cache's size -
// changes while the node runs, the filter of the pages hit in a pass is
// sized again at once, not only when the hand starts its next pass, which a
// cache that isn't full never does. Before, a cache whose size was raised
// with ALTER CLUSTER remembered only as many pages as its default size held,
// and recorded the hits of the other pages every time.
SEASTAR_TEST_CASE(test_page_cache_hit_filter_resized) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        // The database's cache, which follows the cluster config options
        // while the cluster config manager is plugged in.
        auto* cache = &database_cache(env);
        env.db().invoke_on_all([&env] (replica::database& db) {
            db.plug_cluster_config(env.cluster_config_manager().local());
        }).get();
        auto unplug = defer([&env] () noexcept {
            env.db().invoke_on_all(&replica::database::unplug_cluster_config).get();
        });
        auto set_max_remembered_hits = [&] (size_t max_remembered_hits) {
            env.execute_cql(fmt::format("ALTER CLUSTER WITH object_storage_page_cache_max_remembered_hits = {}",
                    max_remembered_hits)).get();
            env.cluster_config_manager().local().refresh().get();
        };

        constexpr size_t n = 100;
        // Which pages the filter misjudges depends on the pages' keys, so the
        // sstable has a fixed id, which makes the test deterministic.
        auto sst = sstables::sstable_id(utils::UUID("6d0f6b30-c94b-11f1-8000-000000000003"));
        for (size_t i = 0; i < n; i++) {
            cache->put_page(sst, Data, i * 4096, make_page('a')).get();
        }
        // Hits all the pages, and returns their hits once at least "recorded"
        // of them were recorded - in the background, so this waits for them.
        auto hit_all = [&] (size_t recorded) {
            auto before = hits(env, sst);
            // The clock has millisecond resolution, so wait for it to advance.
            sleep(std::chrono::milliseconds(2)).get();
            BOOST_REQUIRE_EQUAL(cache->get_pages(sst, Data, 0, n * 4096, n, sstables::populate_disk_cache::yes).get().size(), n);
            auto deadline = lowres_clock::now() + std::chrono::seconds(60);
            while (true) {
                auto after = hits(env, sst);
                if (std::ranges::count_if(after, [&] (const auto& h) { return h.second != before[h.first]; }) >= ssize_t(recorded)) {
                    return after;
                }
                BOOST_REQUIRE(lowres_clock::now() < deadline);
                sleep(std::chrono::milliseconds(1)).get();
            }
        };

        // Check that lowering the option makes the filter remember only 10
        // pages: when the pages are hit again, the hits of the others - but
        // for few which seem to be in the filter - are recorded again.
        set_max_remembered_hits(10);
        hit_all(n - n / 50);
        hit_all(n - 10 - n / 50);

        // Check that raising the option makes the filter remember all the
        // pages: the hits of all of them are recorded once - the filter is
        // emptied when it is sized again - and then never again.
        set_max_remembered_hits(1000);
        hit_all(n - n / 50);
        sleep(std::chrono::milliseconds(2)).get();
        auto again = db_clock::now();
        BOOST_REQUIRE_EQUAL(cache->get_pages(sst, Data, 0, n * 4096, n, sstables::populate_disk_cache::yes).get().size(), n);
        // Waits for the hits being recorded.
        cache->drain().get();
        for (const auto& [key, last_hit] : hits(env, sst)) {
            BOOST_REQUIRE(!last_hit || *last_hit < again);
        }
    });
}

// The cache compacts all of its pagecache sstables when they take more than
// object_storage_page_cache_space_amplification_limit times the disk space
// which its pages need, and follows that option when it changes.
SEASTAR_TEST_CASE(test_page_cache_space_amplification_limit) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        // The database's cache, which follows the cluster config options
        // while the cluster config manager is plugged in.
        auto* cache = &database_cache(env);
        env.db().invoke_on_all([&env] (replica::database& db) {
            db.plug_cluster_config(env.cluster_config_manager().local());
        }).get();
        auto unplug = defer([&env] () noexcept {
            env.db().invoke_on_all(&replica::database::unplug_cluster_config).get();
        });
        auto set_option = [&] (std::string_view name, auto value) {
            env.execute_cql(fmt::format("ALTER CLUSTER WITH {} = {}", name, value)).get();
            env.cluster_config_manager().local().refresh().get();
        };
        // A small cache, so that it compacts for little garbage (1% of its
        // limit), and a limit which the test's garbage doesn't reach.
        set_option("object_storage_page_cache_size_in_mb", small_size_in_mb());
        set_option("object_storage_page_cache_space_amplification_limit", 1000);
        BOOST_REQUIRE(eventually_true([&] { return cache->bytes_counted(); }));
        auto& table = env.local_db().find_column_family(db::object_storage_page_cache_table::SYSTEM_CACHE,
                db::object_storage_page_cache_table::PAGECACHE);
        auto disk = [&] {
            uint64_t bytes = 0;
            for (const auto& sst : *table.get_sstables()) {
                bytes += sst->bytes_on_disk();
            }
            return bytes;
        };
        // Whether no compaction of pagecache runs - as the flushes, for
        // example, start some.
        auto not_compacting = [&] {
            auto id = table.schema()->id();
            return table.get_compaction_manager().get_compactions([id] (const compaction::compaction_group_view* v) {
                return v->schema()->id() == id;
            }).empty();
        };

        // 96 pages in one sstable of the cache, which are then evicted - so
        // their tombstone is in another sstable, with 64 pages which stay -
        // enough that the fixed sizes of the sstables' components are small
        // next to the pages. The cache's limit holds them all.
        auto evicted = new_sstable_id();
        auto kept = new_sstable_id();
        for (size_t i = 0; i < 96; i++) {
            cache->put_page(evicted, Data, i * 4096, make_page('a')).get();
        }
        table.flush().get();
        cache->evict_sstable(evicted).get();
        for (size_t i = 0; i < 64; i++) {
            cache->put_page(kept, Data, i * 4096, make_page('b')).get();
        }
        table.flush().get();

        // Check that while the sstables may take 1000 times the space of the
        // pages, the cache doesn't compact them, though they take more than
        // 1.2 times that space - with the space of the evicted pages - and no
        // other compaction of pagecache runs, which the cache would wait for.
        BOOST_REQUIRE(eventually_true(not_compacting));
        BOOST_REQUIRE_GT(disk(), 1.2 * cache->cached_bytes());
        BOOST_REQUIRE(!cache->maybe_compact_pages());

        // Check that once they may take only 1.2 times that space, the cache
        // compacts them - when no other compaction of pagecache runs, unless
        // its background fiber already did - and that then they take less
        // than that, and still hold the pages which stay.
        set_option("object_storage_page_cache_space_amplification_limit", 1.2);
        BOOST_REQUIRE(eventually_true([&] {
            return cache->maybe_compact_pages() || disk() < 1.2 * cache->cached_bytes();
        }));
        BOOST_REQUIRE(eventually_true([&] { return disk() < 1.2 * cache->cached_bytes(); }));
        BOOST_REQUIRE_EQUAL(cache->get_pages(kept, Data, 0, 64 * 4096, 100, no_hits).get().size(), 64);
    });
}

// When all the cached pages are evicted - for example, when ALTER KEYSPACE
// removes the 'disk_cache' option from the last keyspace which had it - the
// cache must still compact its sstables, to free the disk space of the
// evicted pages.
SEASTAR_TEST_CASE(test_page_cache_compacts_when_all_pages_evicted) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        // The database's cache, which follows the cluster config options
        // while the cluster config manager is plugged in.
        auto* cache = &database_cache(env);
        env.db().invoke_on_all([&env] (replica::database& db) {
            db.plug_cluster_config(env.cluster_config_manager().local());
        }).get();
        auto unplug = defer([&env] () noexcept {
            env.db().invoke_on_all(&replica::database::unplug_cluster_config).get();
        });
        // A small cache, so that it compacts for little garbage (1% of its
        // limit).
        env.execute_cql(fmt::format("ALTER CLUSTER WITH object_storage_page_cache_size_in_mb = {}", small_size_in_mb())).get();
        env.cluster_config_manager().local().refresh().get();
        BOOST_REQUIRE(eventually_true([&] { return cache->bytes_counted(); }));
        auto& table = env.local_db().find_column_family(db::object_storage_page_cache_table::SYSTEM_CACHE,
                db::object_storage_page_cache_table::PAGECACHE);
        auto disk = [&] {
            uint64_t bytes = 0;
            for (const auto& sst : *table.get_sstables()) {
                bytes += sst->bytes_on_disk();
            }
            return bytes;
        };

        // 96 pages in one sstable of the cache, which are then evicted - so
        // their tombstone is in another sstable.
        auto evicted = new_sstable_id();
        for (size_t i = 0; i < 96; i++) {
            cache->put_page(evicted, Data, i * 4096, make_page('a')).get();
        }
        table.flush().get();
        cache->evict_sstable(evicted).get();
        table.flush().get();
        BOOST_REQUIRE_EQUAL(cache->cached_bytes(), 0);
        BOOST_REQUIRE_GT(disk(), 96 * 4096);

        // Check that the cache then compacts its sstables - unless its
        // background fiber already did - and that they then take little
        // space.
        BOOST_REQUIRE(eventually_true([&] {
            return cache->maybe_compact_pages() || disk() < 96 * 4096 / 4;
        }));
        BOOST_REQUIRE(eventually_true([&] { return disk() < 96 * 4096 / 4; }));
    });
}

// A snapshot of all keyspaces doesn't include the cache's tables: it would
// keep the pages which the cache evicts on the local disk until it is
// cleared, and a backup of all keyspaces would upload them.
SEASTAR_TEST_CASE(test_page_cache_not_in_snapshot_of_all_keyspaces) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        sharded<db::snapshot_ctl> sc;
        sc.start(std::ref(env.db()), std::ref(env.get_storage_proxy()), std::ref(env.qp()), std::ref(env.get_messaging_service()),
                std::ref(env.get_task_manager()), std::ref(env.get_sstorage_manager()), db::snapshot_ctl::config{}).get();
        auto stop_sc = deferred_stop(sc);
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        cache.put_page(new_sstable_id(), Data, 0, make_page('a')).get();

        sc.local().take_snapshot("test").get();
        auto snapshot = sc.local().get_snapshot_details().get().at("test");
        // Check that the snapshot has the other keyspaces' tables, but not the
        // cache's - which the snapshot's flush wrote an sstable of.
        BOOST_REQUIRE(std::ranges::any_of(snapshot, [] (const auto& t) { return t.ks == db::schema_tables::NAME; }));
        BOOST_REQUIRE(std::ranges::none_of(snapshot, [] (const auto& t) {
            return t.ks == db::object_storage_page_cache_table::SYSTEM_CACHE;
        }));
    });
}

// With incremental backups enabled, the cache's tables aren't backed up:
// the backups would keep the pages which the cache evicts on the local disk.
SEASTAR_TEST_CASE(test_page_cache_not_backed_up_incrementally) {
    cql_test_config cfg;
    cfg.db_config->incremental_backups(true);
    return do_with_cql_env_thread([] (cql_test_env& env) {
        auto& db = env.local_db();
        // Check that the other local tables are backed up, but not the
        // cache's.
        BOOST_REQUIRE(db.find_column_family(db::schema_tables::NAME, db::schema_tables::KEYSPACES).incremental_backups_enabled());
        for (auto table : {db::object_storage_page_cache_table::PAGECACHE, db::object_storage_page_cache_table::PAGECACHE_HITS}) {
            BOOST_REQUIRE(!db.find_column_family(db::object_storage_page_cache_table::SYSTEM_CACHE, table).incremental_backups_enabled());
        }
    }, std::move(cfg));
}

// When the local disk is almost full - its utilization within 5 points of
// critical_disk_utilization_level, at which the node rejects user writes and
// stops all compaction - the cache stops adding pages, and lowers its limit
// below what it holds, by its share of the space used beyond that point, so
// that it evicts pages while compaction can still free their space. It
// lowers the limit again only a minute later, when compaction may have freed
// that space. 2 points below that point, it adds pages again, up to the
// lowered limit, and 4 points below it, its configured size applies again.
SEASTAR_TEST_CASE(test_page_cache_shrinks_when_disk_is_almost_full) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        // The database's cache, which follows the disk space monitor.
        auto* cache = &database_cache(env);
        const auto configured = cache->limit();
        // Wait until the cache counted its bytes, as it does when the node
        // starts: until then, it doesn't lower its limit (see
        // test_page_cache_almost_full_disk_before_count).
        BOOST_REQUIRE(eventually_true([&] { return cache->bytes_counted(); }));
        auto sst = new_sstable_id();
        for (size_t i = 0; i < 100; i++) {
            cache->put_page(sst, Data, i * 4096, make_page('a')).get();
        }
        const auto held = cache->cached_bytes();

        // A disk whose utilization is read from "space". The tests'
        // critical_disk_utilization_level is 1.0, so the cache acts at 95%:
        // at 97%, this shard's share of the space used beyond that point is
        // half of what its cache holds.
        const uint64_t capacity = held * this_smp_shard_count() * 25;
        std::filesystem::space_info space{.capacity = capacity, .free = capacity, .available = capacity};
        unsigned polls = 0;
        auto space_source = env.disk_space_monitor().set_space_source([&] {
            ++polls;
            return make_ready_future<std::filesystem::space_info>(space);
        });
        // Sets the disk's utilization, and waits until the cache follows it:
        // a poll of the disk calls its listeners only after those of the
        // previous poll are done, so those of the first poll which sees the
        // new utilization are done when the poll after its next one starts.
        auto set_utilization = [&] (double utilization) {
            space.available = space.free = uint64_t(capacity * (1 - utilization));
            auto target = polls + 3;
            while (polls < target) {
                env.disk_space_monitor().trigger_poll();
                sleep(std::chrono::milliseconds(1)).get();
            }
        };

        // Check that the cache lowers its limit by its share of the space used
        // beyond 95% - half of what it holds - and evicts pages until it is
        // within it.
        set_utilization(0.97);
        const auto lowered = cache->limit();
        BOOST_REQUIRE_GT(lowered, held / 4);
        BOOST_REQUIRE_LT(lowered, held / 4 * 3);
        BOOST_REQUIRE(eventually_true([&] { return cache->cached_bytes() <= lowered; }));
        // Check that it doesn't add pages.
        auto other = new_sstable_id();
        cache->put_page(other, Data, 0, make_page('b')).get();
        BOOST_REQUIRE_EQUAL(cached_page_count(*cache, other), 0);
        // Check that it doesn't lower its limit again less than a minute
        // later.
        set_utilization(0.97);
        BOOST_REQUIRE_EQUAL(cache->limit(), lowered);

        // Check that just below 95%, it still doesn't add pages, so that a
        // disk whose utilization hovers around that point doesn't switch it
        // on and off.
        set_utilization(0.94);
        BOOST_REQUIRE_EQUAL(cache->limit(), lowered);
        cache->put_page(other, Data, 0, make_page('b')).get();
        BOOST_REQUIRE_EQUAL(cached_page_count(*cache, other), 0);
        // Check that below 93%, it adds pages again - but keeps its limit.
        set_utilization(0.92);
        BOOST_REQUIRE_EQUAL(cache->limit(), lowered);
        cache->put_page(other, Data, 0, make_page('b')).get();
        BOOST_REQUIRE_EQUAL(cached_page_count(*cache, other), 1);
        // Check that below 91%, its configured size applies again.
        set_utilization(0.90);
        BOOST_REQUIRE_EQUAL(cache->limit(), configured);
    });
}

#ifdef SCYLLA_ENABLE_ERROR_INJECTION
// A change of the cache's limit applies to an eviction in progress - here,
// when the local disk, which was almost full, no longer is: the hand reads
// the limit again before each eviction, rather than evicting until the cache
// is within 90% of the limit when the eviction started.
SEASTAR_TEST_CASE(test_page_cache_eviction_follows_limit_change) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        auto sst = new_sstable_id();
        const size_t pages = 100;
        for (size_t i = 0; i < pages; i++) {
            cache.put_page(sst, Data, i * 4096, make_page('a')).get();
        }
        // The cache lowers its limit only after it counted its bytes.
        cache.recount_cache().get();
        const auto held = cache.cached_bytes();

        // Make the local disk 97% full. The tests'
        // critical_disk_utilization_level is 1.0, so the cache acts at 95%,
        // and lowers its limit by its share of the space used beyond that
        // point - half of what it holds.
        const uint64_t capacity = held * this_smp_shard_count() * 25;
        auto set_utilization = [&] (double utilization) {
            auto available = uint64_t(capacity * (1 - utilization));
            cache.apply_disk_space(std::filesystem::space_info{.capacity = capacity, .free = available, .available = available});
        };
        set_utilization(0.97);
        BOOST_REQUIRE_LT(cache.limit(), held);

        // Pause the hand between the deletions of the first page it evicts,
        // and make the disk 90% full, so that the cache has no limit again.
        const auto between_deletions = "object_storage_page_cache_evict_page_between_deletions";
        auto& injector = utils::get_local_injector();
        injector.enable(between_deletions, false);
        auto eviction = paused_operation(between_deletions, cache.evict_if_needed());
        wait_for_injection(between_deletions);
        set_utilization(0.90);
        BOOST_REQUIRE_EQUAL(cache.limit(), 0);
        injector.disable(between_deletions);
        eviction.get();

        // Check that the hand evicted no other page.
        BOOST_REQUIRE_EQUAL(cached_page_count(cache, sst), pages - 1);
    });
}
#endif

// Makes a cache which is over its limit start a compaction of its sstables,
// which evicts pages, and waits until it ends.
static void compact_and_evict(db::object_storage_page_cache_table& cache) {
    BOOST_REQUIRE(cache.maybe_compact_pages());
    BOOST_REQUIRE(eventually_true([&] { return !cache.compacting_pages(); }));
}

// When the cache evicts by compaction, once it is over its limit, it compacts
// all of its sstables, without writing the pages which it evicts - until it
// holds 85% of its limit. It evicts pages which were never hit before pages
// which were hit, deletes the rows of the evicted pages in pagecache_hits, and
// frees their disk space at once.
SEASTAR_TEST_CASE(test_page_cache_evicts_by_compaction) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        cache.evict_by_compaction();
        // If a check fails during a compaction, it ends before the cache is destroyed.
        auto stop_cache = deferred_stop(cache);
        // The cache evicts only after it counted its bytes.
        cache.recount_cache().get();
        const uint64_t limit = small_shard_limit();
        const size_t pages = limit / 4096;
        auto never_hit = new_sstable_id();
        auto hit = new_sstable_id();
        copy_pages(cache, never_hit, 0, pages * 3 / 4, 'a', std::nullopt);
        BOOST_REQUIRE(!cache.maybe_compact_pages());
        copy_pages(cache, hit, 0, pages / 2, 'b', db_clock::now());
        const auto total = pages * 3 / 4 + pages / 2;
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), total * 4096);

        compact_and_evict(cache);

        // Check that the cache holds 85% of its limit, up to one page.
        const auto bytes = cache.cached_bytes();
        BOOST_REQUIRE_LE(bytes, compaction_eviction_target(limit));
        BOOST_REQUIRE_GT(bytes, compaction_eviction_target(limit) - 4096);
        // Check that only pages which were never hit were evicted, with their
        // rows.
        BOOST_REQUIRE_EQUAL(cached_page_count(cache, hit), pages / 2);
        const auto left = cached_page_count(cache, never_hit);
        BOOST_REQUIRE_EQUAL((pages / 2 + left) * 4096, bytes);
        BOOST_REQUIRE_EQUAL(row_sizes(env, never_hit).size(), left);
        BOOST_REQUIRE_EQUAL(row_sizes(env, hit).size(), pages / 2);
        BOOST_REQUIRE_EQUAL(cache.get_stats().capacity_evictions, total - bytes / 4096);
        BOOST_REQUIRE_EQUAL(cache.get_stats().never_hit_evictions, total - bytes / 4096);
        // Check that the disk space of the evicted pages was freed.
        uint64_t disk = 0;
        for (const auto& sst : *pagecache_table(env).get_sstables()) {
            disk += sst->bytes_on_disk();
        }
        BOOST_REQUIRE_LT(disk, bytes * 1.2);
        // Check that the cache doesn't compact again.
        BOOST_REQUIRE(!cache.maybe_compact_pages());
    });
}

// When the count of the cache's bytes is over its limit, but the count with
// which the compaction starts is a little under it - as when pages were
// cached again, and counted twice, by caching on flush under overwrites - the
// compaction still evicts pages, to 85% of the limit. Before, it rewrote all
// of the cache without evicting any, and then another compaction started as
// soon as the cache was over its limit again.
SEASTAR_TEST_CASE(test_page_cache_compaction_evicts_when_recount_is_a_little_under_limit) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        cache.evict_by_compaction();
        // If a check fails during a compaction, it ends before the cache is destroyed.
        auto stop_cache = deferred_stop(cache);
        // The cache evicts only after it counted its bytes.
        cache.recount_cache().get();
        const uint64_t limit = small_shard_limit();
        const size_t pages = limit / 4096;
        auto sst = new_sstable_id();
        BOOST_REQUIRE_EQUAL(copy_pages(cache, sst, 0, pages - 2, 'a', std::nullopt), pages - 2);
        BOOST_REQUIRE(!cache.maybe_compact_pages());
        // Caching 3 of these pages again counts them twice.
        BOOST_REQUIRE_EQUAL(copy_pages(cache, sst, 0, 3, 'a', std::nullopt), 3);
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), (pages + 1) * 4096);

        compact_and_evict(cache);

        // Check that the cache holds 85% of its limit, up to one page.
        const auto bytes = cache.cached_bytes();
        BOOST_REQUIRE_LE(bytes, compaction_eviction_target(limit));
        BOOST_REQUIRE_GT(bytes, compaction_eviction_target(limit) - 4096);
        BOOST_REQUIRE_EQUAL(cached_page_count(cache, sst) * 4096, bytes);
        BOOST_REQUIRE_EQUAL(cache.get_stats().capacity_evictions, pages - 2 - bytes / 4096);
        // Check that the cache doesn't compact again.
        BOOST_REQUIRE(!cache.maybe_compact_pages());
    });
}

// When the cache evicts by compaction, it evicts first, among the pages which
// were never hit, those which were cached longest ago, and among those which
// were hit, those which were last hit longest ago.
static void check_compaction_evicts_oldest(cql_test_env& env, bool hit) {
    db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
    cache.evict_by_compaction();
    // If a check fails during a compaction, it ends before the cache is destroyed.
    auto stop_cache = deferred_stop(cache);
    // Two sstables, each with old pages and then new ones, so that evicting
    // pages in the order of their keys would evict new pages of one before
    // old pages of the other. All together, they are over the limit, but not
    // by 10%, at which pages which were never hit aren't cached.
    const size_t quarter = small_shard_limit() / 4096 * 27 / 100;
    std::array<sstables::sstable_id, 2> ssts{new_sstable_id(), new_sstable_id()};
    auto copy = [&] (size_t first, char fill) {
        auto last_hit = hit ? std::optional(db_clock::now()) : std::nullopt;
        for (auto sst : ssts) {
            BOOST_REQUIRE_EQUAL(copy_pages(cache, sst, first * 4096, quarter, fill, last_hit), quarter);
        }
    };
    copy(0, 'a');
    forward_jump_clocks(std::chrono::hours(1));
    copy(quarter, 'b');
    // Counts the pages, and how long ago they were cached and hit.
    cache.recount_cache().get();

    compact_and_evict(cache);

    // Check that enough pages were evicted, and only old ones.
    BOOST_REQUIRE_LE(cache.cached_bytes(), compaction_eviction_target(small_shard_limit()));
    for (auto sst : ssts) {
        BOOST_REQUIRE_EQUAL(cache.get_pages(sst, Data, quarter * 4096, 2 * quarter * 4096, 2 * quarter, no_hits).get().size(), quarter);
    }
}

SEASTAR_TEST_CASE(test_page_cache_compaction_evicts_never_hit_pages_cached_first) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        check_compaction_evicts_oldest(env, false);
    });
}

SEASTAR_TEST_CASE(test_page_cache_compaction_evicts_least_recently_hit) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        check_compaction_evicts_oldest(env, true);
    });
}

#ifdef SCYLLA_ENABLE_ERROR_INJECTION
// While the cache evicts by compaction, pages may be cached, and sstables may
// be evicted: the cached pages stay - even a page which the compaction evicts,
// and which was cached again - and the count of the cache's bytes is right
// when the compaction ends - also if a page which the compaction keeps was
// cached again, and so was counted again.
SEASTAR_TEST_CASE(test_page_cache_changed_while_compaction_evicts) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        cache.evict_by_compaction();
        // If a check fails during a compaction, it ends before the cache is destroyed.
        auto stop_cache = deferred_stop(cache);
        cache.recount_cache().get();
        const size_t pages = small_shard_limit() / 4096;
        // The compaction needs to evict 30% of the limit, which are
        // all in never_hit - whose first pages it reaches first.
        auto never_hit = new_sstable_id();
        auto hit = new_sstable_id();
        auto deleted_first = new_sstable_id();
        auto deleted = new_sstable_id();
        copy_pages(cache, never_hit, 0, pages * 4 / 10, 'a', std::nullopt);
        copy_pages(cache, deleted_first, 0, pages / 20, 'b', db_clock::now());
        copy_pages(cache, deleted, 0, pages / 20, 'b', db_clock::now());
        copy_pages(cache, hit, 0, pages * 55 / 100, 'c', db_clock::now());
        // A row without a page, and a page without a row, as a crash may
        // leave.
        auto crashed = new_sstable_id();
        env.qp().local().execute_internal(fmt::format("INSERT INTO {}.{} (shard, sstable, component, offset, size) VALUES (?, ?, 'Data', ?, ?)",
                        db::object_storage_page_cache_table::SYSTEM_CACHE, db::object_storage_page_cache_table::PAGECACHE_HITS),
                {int16_t(this_shard_id()), crashed.uuid(), int64_t(0), int32_t(4096)}, cql3::query_processor::cache_internal::no).get();
        cache_page_without_row(env, crashed, 4096);

        // Evict an sstable while the cache prepares the compaction, and then
        // pause the compaction before it reads.
        const auto wait = "major_compaction_wait";
        utils::get_local_injector().enable(wait, false);
        auto release = defer([&] () noexcept { utils::get_local_injector().receive_message(wait); utils::get_local_injector().disable(wait); });
        BOOST_REQUIRE(cache.maybe_compact_pages());
        cache.evict_sstable(deleted_first).get();
        auto& table = pagecache_table(env);
        BOOST_REQUIRE(eventually_true([&] {
            return std::ranges::any_of(table.get_compaction_manager().get_compactions([&] (const compaction::compaction_group_view* v) {
                return v->schema()->id() == table.schema()->id();
            }), [] (const auto& info) { return info.type == compaction::compaction_type::Major; });
        }));
        auto added = new_sstable_id();
        cache.put_page(added, Data, 0, make_page('d')).get();
        cache.put_page(never_hit, Data, 0, make_page('a')).get();
        cache.put_page(hit, Data, 0, make_page('c')).get();
        cache.evict_sstable(deleted).get();
        BOOST_REQUIRE_EQUAL(cache.get_stats().sstable_evictions, 2 * (pages / 20));
        release.cancel();
        utils::get_local_injector().receive_message(wait);
        BOOST_REQUIRE(eventually_true([&] { return !cache.compacting_pages(); }));
        utils::get_local_injector().disable(wait);

        // Check that the pages cached during the compaction stay, with their
        // rows.
        check_pages(cache.get_pages(added, Data, 0, 4096, 1, no_hits).get(), {{0, 'd'}});
        check_pages(cache.get_pages(never_hit, Data, 0, 4096, 1, no_hits).get(), {{0, 'a'}});
        BOOST_REQUIRE(row_sizes(env, never_hit).contains(0));
        // Check that the pages of the evicted sstables don't come back.
        BOOST_REQUIRE_EQUAL(cached_page_count(cache, deleted_first), 0);
        BOOST_REQUIRE_EQUAL(cached_page_count(cache, deleted), 0);
        // Check that the row without a page was deleted.
        BOOST_REQUIRE(!row_sizes(env, crashed).contains(0));
        // Check that the count is right - it includes the page without a row,
        // if it wasn't evicted.
        size_t count = 0;
        for (auto sst : {never_hit, hit, deleted, crashed, added}) {
            count += cached_page_count(cache, sst);
        }
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), count * 4096);
        BOOST_REQUIRE_EQUAL(cached_page_count(cache, hit), pages * 55 / 100);
    });
}

// If the cache's limit is lowered to much less than it holds, one compaction
// evicts enough pages, although it needs to evict most of the pages which it
// reads, from its start to its end.
SEASTAR_TEST_CASE(test_page_cache_compaction_evicts_most_pages) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), 4 * small_size_in_mb(), remembered_hits());
        cache.evict_by_compaction();
        // If a check fails during a compaction, it ends before the cache is destroyed.
        auto stop_cache = deferred_stop(cache);
        const size_t per_sst = cache.limit() / 4096 / 20;
        std::vector<sstables::sstable_id> ssts;
        for (int i = 0; i < 19; i++) {
            ssts.push_back(new_sstable_id());
        }
        // In each sstable, pages which were last hit 1 to 10 minutes ago.
        for (int minute = 0; minute < 10; minute++) {
            for (auto sst : ssts) {
                copy_pages(cache, sst, minute * (per_sst / 10) * 4096, per_sst / 10, 'a', db_clock::now());
            }
            forward_jump_clocks(std::chrono::minutes(1));
        }
        cache.recount_cache().get();
        BOOST_REQUIRE(!cache.maybe_compact_pages());

        // A disk 97% full. The tests' critical_disk_utilization_level is 1.0,
        // so the cache acts at 95%, and this shard's share of the space used
        // beyond that point is 60% of what the cache holds.
        const uint64_t held = cache.cached_bytes();
        const uint64_t capacity = held * 6 / 10 * this_smp_shard_count() * 50;
        const uint64_t available = capacity * 3 / 100;
        cache.apply_disk_space({.capacity = capacity, .free = available, .available = available});
        const auto lowered = cache.limit();
        BOOST_REQUIRE_LT(lowered, held * 45 / 100);
        BOOST_REQUIRE_GT(lowered, held * 35 / 100);
        compact_and_evict(cache);

        // Check that the cache holds 85% of its limit, up to one page.
        const auto bytes = cache.cached_bytes();
        BOOST_REQUIRE_LE(bytes, compaction_eviction_target(lowered));
        BOOST_REQUIRE_GT(bytes, compaction_eviction_target(lowered) - 4096);
        BOOST_REQUIRE(!cache.maybe_compact_pages());
    });
}

// Returns two sstables, in the order in which a compaction reads the cached
// pages of their Data: the order of their tokens.
static std::pair<sstables::sstable_id, sstables::sstable_id> new_sstables_in_compaction_order(cql_test_env& env) {
    auto token = [s = pagecache_table(env).schema()] (sstables::sstable_id sst) {
        return dht::get_token(*s, partition_key::from_exploded(*s, {data_value(int16_t(this_shard_id())).serialize_nonnull(),
                data_value(sst.uuid()).serialize_nonnull(), data_value(sstring("Data")).serialize_nonnull()}));
    };
    auto first = new_sstable_id();
    auto second = new_sstable_id();
    if (token(second) < token(first)) {
        std::swap(first, second);
    }
    return {first, second};
}

// If the pages to evict are all among the last pages which a compaction reads -
// here, one sstable, whose pages were never hit - it evicts them, and doesn't
// stop because it needs to evict most of the pages which are left.
SEASTAR_TEST_CASE(test_page_cache_compaction_evicts_pages_read_last) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        cache.evict_by_compaction();
        // If a check fails during a compaction, it ends before the cache is destroyed.
        auto stop_cache = deferred_stop(cache);
        cache.recount_cache().get();
        const size_t pages = small_shard_limit() / 4096;
        auto [hit, never_hit] = new_sstables_in_compaction_order(env);
        copy_pages(cache, hit, 0, pages * 65 / 100, 'a', db_clock::now());
        copy_pages(cache, never_hit, 0, pages * 4 / 10, 'a', std::nullopt);

        compact_and_evict(cache);

        BOOST_REQUIRE_LE(cache.cached_bytes(), compaction_eviction_target(small_shard_limit()));
        BOOST_REQUIRE_EQUAL(cached_page_count(cache, hit), pages * 65 / 100);
        BOOST_REQUIRE(!cache.maybe_compact_pages());
    });
}

// Checks that each cached page of the given sstables' Data has a row in
// pagecache_hits with its size, that no other row has a size, and that the
// cache counts these pages, and no others - also when it counts them again.
// Returns how many pages there are.
static size_t check_count(cql_test_env& env, db::object_storage_page_cache_table& cache, const std::vector<sstables::sstable_id>& ssts) {
    size_t count = 0;
    for (auto sst : ssts) {
        auto pages = cache.get_pages(sst, Data, 0, std::numeric_limits<int64_t>::max(), std::numeric_limits<int32_t>::max(), no_hits).get();
        std::map<int64_t, std::optional<int32_t>> expected;
        for (const auto& page : pages) {
            expected.emplace(page.offset, page.data.size());
        }
        BOOST_REQUIRE(row_sizes(env, sst) == expected);
        count += pages.size();
    }
    BOOST_REQUIRE_EQUAL(cache.cached_bytes(), count * 4096);
    cache.recount_cache().get();
    BOOST_REQUIRE_EQUAL(cache.cached_bytes(), count * 4096);
    return count;
}

// A page's row in pagecache_hits is written before the page. The cache counts
// the pages' ages by the times of their rows, so the compaction which evicts
// pages uses these too. Otherwise it would look for pages which are as old as
// the rows, not find them, and evict pages which were hit instead, or too few.
// Here the rows are much older than the pages, so this would happen to all of
// them.
SEASTAR_TEST_CASE(test_page_cache_compaction_evicts_pages_by_row_time) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        cache.evict_by_compaction();
        // If a check fails during a compaction, it ends before the cache is destroyed.
        auto stop_cache = deferred_stop(cache);
        const size_t pages = small_shard_limit() / 4096;
        auto never_hit = new_sstable_id();
        auto hit = new_sstable_id();
        const auto hour_ago = api::new_timestamp() - std::chrono::microseconds(std::chrono::hours(1)).count();
        for (size_t i = 0; i < pages * 4 / 10; i++) {
            env.qp().local().execute_internal(fmt::format("INSERT INTO {}.{} (shard, sstable, component, offset, size) VALUES (?, ?, 'Data', ?, ?) "
                            "USING TIMESTAMP {}", db::object_storage_page_cache_table::SYSTEM_CACHE,
                            db::object_storage_page_cache_table::PAGECACHE_HITS, hour_ago),
                    {int16_t(this_shard_id()), never_hit.uuid(), int64_t(i * 4096), int32_t(4096)}, cql3::query_processor::cache_internal::no).get();
            cache_page_without_row(env, never_hit, i * 4096);
        }
        copy_pages(cache, hit, 0, pages * 65 / 100, 'a', db_clock::now());
        cache.recount_cache().get();

        compact_and_evict(cache);

        // Check that the cache holds 85% of its limit, up to one page, and
        // that only pages which were never hit were evicted.
        auto count = check_count(env, cache, {never_hit, hit});
        BOOST_REQUIRE_LE(count * 4096, compaction_eviction_target(small_shard_limit()));
        BOOST_REQUIRE_GT(count * 4096, compaction_eviction_target(small_shard_limit()) - 4096);
        BOOST_REQUIRE_EQUAL(cached_page_count(cache, hit), pages * 65 / 100);
        BOOST_REQUIRE(!cache.maybe_compact_pages());
    });
}

// The pages which a compaction evicts are those which were hit longest ago as
// of when it starts, also if most pages were hit only after the previous
// compaction - as when the cache is filled by a scan, compacted, read for a
// while, and then made smaller.
SEASTAR_TEST_CASE(test_page_cache_compaction_evicts_by_hits_since_previous) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), 4 * small_size_in_mb(), remembered_hits());
        cache.evict_by_compaction();
        // If a check fails during a compaction, it ends before the cache is destroyed.
        auto stop_cache = deferred_stop(cache);
        // 19 sstables, which are all together 95% of the limit. Their pages
        // were never hit when they are counted.
        const size_t per_sst = cache.limit() / 4096 / 20;
        std::vector<sstables::sstable_id> ssts;
        for (int i = 0; i < 19; i++) {
            ssts.push_back(new_sstable_id());
            copy_pages(cache, ssts.back(), 0, per_sst, 'a', std::nullopt);
        }
        cache.recount_cache().get();

        // Hit the first 70% of the pages of each sstable, and an hour later, the
        // others.
        const size_t old_per_sst = per_sst * 7 / 10;
        auto hit = [&] (size_t first, size_t last) {
            forward_jump_clocks(std::chrono::hours(1));
            for (auto sst : ssts) {
                for (size_t i = first; i < last; i++) {
                    BOOST_REQUIRE_EQUAL(cache.get_pages(sst, Data, i * 4096, (i + 1) * 4096, 1, sstables::populate_disk_cache::yes).get().size(), 1);
                }
            }
        };
        hit(0, old_per_sst);
        hit(old_per_sst, per_sst);

        // A disk 97% full. The tests' critical_disk_utilization_level is 1.0,
        // so the cache acts at 95%, and this shard's share of the space used
        // beyond that point is half of what the cache holds. So it needs to
        // evict 5/8 of its pages.
        const uint64_t held = cache.cached_bytes();
        const uint64_t capacity = held / 2 * this_smp_shard_count() * 50;
        const uint64_t available = capacity * 3 / 100;
        cache.apply_disk_space({.capacity = capacity, .free = available, .available = available});
        compact_and_evict(cache);

        // Check that one compaction evicted enough pages, and only those which
        // were hit first.
        BOOST_REQUIRE_LE(cache.cached_bytes(), compaction_eviction_target(cache.limit()));
        for (auto sst : ssts) {
            BOOST_REQUIRE_EQUAL(cache.get_pages(sst, Data, old_per_sst * 4096, per_sst * 4096, per_sst, no_hits).get().size(), per_sst - old_per_sst);
        }
        BOOST_REQUIRE(!cache.maybe_compact_pages());
    });
}

// If the cache's limit is lowered when a compaction which evicts pages already
// read most of them, the compaction stops, rather than evict from the rest
// also pages which were hit recently. The sstables which it replaced stay
// replaced, so their evicted pages already freed their disk space. Another
// compaction then starts, and evicts the pages which were hit longest ago.
SEASTAR_TEST_CASE(test_page_cache_compaction_stops_when_limit_lowered) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        // A compaction releases sstables of 1 MB as it goes, so the cache needs
        // to have several.
        auto& table = pagecache_table(env);
        table.set_schema(schema_builder(table.schema()).set_compaction_strategy_options({{"sstable_size_in_mb", "1"}}).build());
        table.set_compaction_strategy(compaction::compaction_strategy_type::incremental);
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), 8 * this_smp_shard_count(), remembered_hits());
        cache.evict_by_compaction();
        // If a check fails during a compaction, it ends before the cache is destroyed.
        auto stop_cache = deferred_stop(cache);
        const uint64_t limit = cache.limit();
        const size_t pages = limit / 4096;

        // 40 sstables, which are all together 5% over the limit. In each, the
        // first 70% of the pages were last hit an hour before the others.
        std::vector<sstables::sstable_id> ssts;
        for (int i = 0; i < 40; i++) {
            ssts.push_back(new_sstable_id());
        }
        const size_t per_sst = pages * 105 / 100 / ssts.size();
        const size_t old_per_sst = per_sst * 7 / 10;
        for (auto sst : ssts) {
            BOOST_REQUIRE_EQUAL(copy_pages(cache, sst, 0, old_per_sst, 'a', db_clock::now()), old_per_sst);
        }
        forward_jump_clocks(std::chrono::hours(1));
        for (auto sst : ssts) {
            BOOST_REQUIRE_EQUAL(copy_pages(cache, sst, old_per_sst * 4096, per_sst - old_per_sst, 'b', db_clock::now()), per_sst - old_per_sst);
        }
        cache.recount_cache().get();
        // Split the pages to sstables of 1 MB.
        table.compact_all_sstables(tasks::make_empty_task_info()).get();
        auto disk_space = [&] {
            uint64_t disk = 0;
            for (const auto& sst : *table.get_sstables()) {
                disk += sst->bytes_on_disk();
            }
            return disk;
        };
        auto run_count = [&] {
            std::unordered_set<sstables::run_id> runs;
            for (const auto& sst : *table.get_sstables()) {
                runs.insert(sst->run_identifier());
            }
            return runs.size();
        };
        BOOST_REQUIRE_GT(table.get_sstables()->size(), 4);
        BOOST_REQUIRE_EQUAL(run_count(), 1);
        const auto disk_before = disk_space();

        // Pause the compaction when 30% of the pages are left to read, and
        // then lower the limit to about half, so the cache needs to evict more
        // pages than are left.
        const auto pause = "object_storage_page_cache_eviction_pass";
        utils::get_local_injector().enable(pause, false, {{"left_bytes", std::to_string(limit * 3 / 10)}});
        auto release = defer([&] () noexcept { utils::get_local_injector().receive_message(pause); utils::get_local_injector().disable(pause); });
        BOOST_REQUIRE(cache.maybe_compact_pages());
        BOOST_REQUIRE(eventually_true([&] { return utils::get_local_injector().waiters(pause) > 0; }));
        BOOST_REQUIRE_LE(cache.cached_bytes(), compaction_eviction_target(limit));
        // A disk 97% full. The tests' critical_disk_utilization_level is 1.0,
        // so the cache acts at 95%, and this shard's share of the space used
        // beyond that point is what the cache holds beyond half its limit.
        const uint64_t capacity = (cache.cached_bytes() - limit / 2) * this_smp_shard_count() * 50;
        const uint64_t available = capacity * 3 / 100;
        cache.apply_disk_space({.capacity = capacity, .free = available, .available = available});
        const auto lowered = cache.limit();
        BOOST_REQUIRE_LT(lowered, limit * 55 / 100);
        BOOST_REQUIRE_GT(lowered, limit * 45 / 100);
        release.cancel();
        utils::get_local_injector().receive_message(pause);
        utils::get_local_injector().disable(pause);
        BOOST_REQUIRE(eventually_true([&] { return !cache.compacting_pages(); }));

        // Check that the compaction stopped before it evicted enough pages,
        // and left its output and the rest of its input, which take less disk
        // space than before it.
        BOOST_REQUIRE_GT(cache.cached_bytes(), lowered);
        BOOST_REQUIRE_EQUAL(run_count(), 2);
        BOOST_REQUIRE_LT(disk_space(), disk_before * 9 / 10);
        auto check_new_pages = [&] {
            for (auto sst : ssts) {
                auto found = cache.get_pages(sst, Data, old_per_sst * 4096, per_sst * 4096, per_sst, no_hits).get();
                BOOST_REQUIRE_EQUAL(found.size(), per_sst - old_per_sst);
                BOOST_REQUIRE(std::ranges::all_of(found, [] (const page& p) { return p.data[0] == 'b'; }));
            }
        };
        check_new_pages();

        compact_and_evict(cache);

        // Check that the second compaction evicted enough pages, and only old
        // ones, and that the cache's count is right.
        BOOST_REQUIRE_LE(cache.cached_bytes(), compaction_eviction_target(lowered));
        BOOST_REQUIRE_EQUAL(run_count(), 1);
        check_new_pages();
        size_t count = 0;
        for (auto sst : ssts) {
            count += cached_page_count(cache, sst);
        }
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), count * 4096);
        BOOST_REQUIRE(!cache.maybe_compact_pages());
    });
}
#endif

// A row in pagecache_hits may stay without its page - say, if a compaction
// evicted the page when memtables took too much memory. If the component has no
// other pages, no compaction reads it, so counting the cache's bytes
// doesn't count its rows, and deletes them - or else they would stay counted,
// and the cache would evict other pages instead.
SEASTAR_TEST_CASE(test_page_cache_count_deletes_rows_of_components_without_pages) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        cache.evict_by_compaction();
        // If a check fails during a compaction, it ends before the cache is destroyed.
        auto stop_cache = deferred_stop(cache);
        const size_t pages = small_shard_limit() / 4096;
        auto add_row = [&] (sstables::sstable_id sst, const char* component, int64_t offset) {
            env.qp().local().execute_internal(fmt::format("INSERT INTO {}.{} (shard, sstable, component, offset, size, last_hit) VALUES (?, ?, ?, ?, ?, ?)",
                            db::object_storage_page_cache_table::SYSTEM_CACHE, db::object_storage_page_cache_table::PAGECACHE_HITS),
                    {int16_t(this_shard_id()), sst.uuid(), sstring(component), offset, int32_t(4096), db_clock::now()},
                    cql3::query_processor::cache_internal::yes).get();
        };
        // An sstable with only rows, and one which has pages of its Index, but
        // only rows of its Data. Together, the rows and the pages are over
        // the cache's limit, but the pages are not.
        auto cached = new_sstable_id();
        auto lost = new_sstable_id();
        auto lost_data = new_sstable_id();
        copy_pages(cache, cached, 0, pages * 9 / 10, 'a', db_clock::now());
        cache.put_page(lost_data, Index, 0, make_page('i')).get();
        for (size_t i = 0; i < pages / 4; i++) {
            add_row(lost, "Data", i * 4096);
            add_row(lost_data, "Data", i * 4096);
        }

        cache.recount_cache().get();

        // Check that only the pages are counted, and the other rows were
        // deleted.
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), (pages * 9 / 10 + 1) * 4096);
        BOOST_REQUIRE_EQUAL(row_sizes(env, cached).size(), pages * 9 / 10);
        BOOST_REQUIRE_EQUAL(row_sizes(env, lost).size(), 0);
        BOOST_REQUIRE_EQUAL(row_sizes(env, lost_data).size(), 0);
        BOOST_REQUIRE_EQUAL(cache.get_page_hits(lost_data, Index, 0, std::numeric_limits<int64_t>::max(), 10).get().size(), 1);
        // Check that the cache doesn't need to evict pages.
        BOOST_REQUIRE(!cache.maybe_compact_pages());
    });
}

#ifdef SCYLLA_ENABLE_ERROR_INJECTION
// A page's row in pagecache_hits is written before the page, so a count of the
// cache's bytes between these writes counts the row, and doesn't delete it,
// although its component has no pages yet.
SEASTAR_TEST_CASE(test_page_cache_count_keeps_row_of_page_being_put) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        cache.evict_by_compaction();
        auto sst = new_sstable_id();
        const auto between_writes = "object_storage_page_cache_put_page_between_writes";
        utils::get_local_injector().enable(between_writes, false);
        auto put = paused_operation(between_writes, cache.put_page(sst, Data, 0, make_page('a')));
        wait_for_injection(between_writes);
        cache.recount_cache().get();
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), 4096);
        utils::get_local_injector().disable(between_writes);
        put.get();

        BOOST_REQUIRE_EQUAL(row_sizes(env, sst).size(), 1);
        check_pages(cache.get_pages(sst, Data, 0, 4096, 1, no_hits).get(), {{0, 'a'}});
        cache.recount_cache().get();
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), 4096);
    });
}

// If the writes of pages fail after the writes of their rows, the cache may be
// over its limit while it holds no page. A compaction which evicts pages then
// has nothing to evict, and the cache isn't over its limit after it.
SEASTAR_TEST_CASE(test_page_cache_compaction_without_pages) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        cache.evict_by_compaction();
        // If a check fails during a compaction, it ends before the cache is destroyed.
        auto stop_cache = deferred_stop(cache);
        cache.recount_cache().get();
        auto sst = new_sstable_id();
        {
            const auto write_error = "object_storage_page_cache_put_page_write_error";
            utils::get_local_injector().enable(write_error);
            auto disable = defer([&] () noexcept { utils::get_local_injector().disable(write_error); });
            for (size_t i = 0; i * 4096 <= small_shard_limit(); i++) {
                BOOST_REQUIRE_THROW(cache.put_page(sst, Data, i * 4096, make_page('a')).get(), std::runtime_error);
            }
        }
        BOOST_REQUIRE_GT(cache.cached_bytes(), small_shard_limit());

        compact_and_evict(cache);

        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), 0);
        BOOST_REQUIRE_EQUAL(row_sizes(env, sst).size(), 0);
        BOOST_REQUIRE(!cache.maybe_compact_pages());
    });
}

// If a user stops a compaction which evicts pages, the pages which it dropped
// from sstables which it didn't replace are still cached, but it already
// deleted their rows in pagecache_hits, so counting the rows doesn't find
// them. So another compaction starts, although the cache doesn't seem to be
// over its limit, and counts these pages as it reads them - also if the node
// shuts down cleanly first, and the compaction starts after it restarts.
SEASTAR_TEST_CASE(test_page_cache_count_after_compaction_was_stopped) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        // A clean shutdown before, so that the cache records one when it is
        // drained, as it does after checking the record (see
        // check_clean_shutdown()). The database's own cache reads and deletes
        // this record once, in its background fiber, so wait for it first.
        database_cache(env);
        env.local_qp().execute_internal("INSERT INTO system.scylla_local (key, value) VALUES (?, 'true')",
                {fmt::format("object_storage_page_cache_clean_shutdown_{}", this_shard_id())}, cql3::query_processor::cache_internal::no).get();
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        cache.evict_by_compaction();
        // If a check fails during a compaction, it ends before the cache is destroyed.
        auto stop_cache = deferred_stop(cache);
        BOOST_REQUIRE(cache.check_clean_shutdown().get());
        // 10 sstables, which are together a little over the limit. In each,
        // most of the pages are older than the others, so the compaction
        // evicts pages from the start.
        const size_t per_sst = small_shard_limit() / (10 * 4096) + 1;
        const size_t old_per_sst = per_sst * 7 / 10;
        std::vector<sstables::sstable_id> ssts;
        for (int i = 0; i < 10; i++) {
            ssts.push_back(new_sstable_id());
            copy_pages(cache, ssts.back(), 0, old_per_sst, 'a', std::nullopt);
        }
        forward_jump_clocks(std::chrono::hours(1));
        for (auto sst : ssts) {
            copy_pages(cache, sst, old_per_sst * 4096, per_sst - old_per_sst, 'a', std::nullopt);
        }
        cache.recount_cache().get();
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), 10 * per_sst * 4096);

        // Pause the compaction after it evicted pages, and stop it.
        const auto pause = "object_storage_page_cache_eviction_pass";
        utils::get_local_injector().enable(pause, false, {{"left_bytes", std::to_string(cache.cached_bytes() / 2)}});
        auto compaction = paused_operation(pause, cache.compact_pages());
        wait_for_injection(pause);
        BOOST_REQUIRE_LT(cache.cached_bytes(), 10 * per_sst * 4096);
        auto stopped = env.local_db().get_compaction_manager().stop_ongoing_compactions("test",
                compaction::compaction_type_set::of<compaction::compaction_type::Major>());
        utils::get_local_injector().disable(pause);
        stopped.get();
        BOOST_REQUIRE_THROW(compaction.get(), std::runtime_error);
        // Check that all the pages are still cached, but aren't all counted.
        size_t count = 0;
        for (auto sst : ssts) {
            count += cached_page_count(cache, sst);
        }
        BOOST_REQUIRE_EQUAL(count, 10 * per_sst);
        cache.recount_cache().get();
        BOOST_REQUIRE_LT(cache.cached_bytes(), count * 4096);

        // Shut down cleanly, and start again.
        cache.drain().get();
        db::object_storage_page_cache_table restarted(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        restarted.evict_by_compaction();
        auto stop_restarted = deferred_stop(restarted);
        BOOST_REQUIRE(restarted.check_clean_shutdown().get());
        restarted.recount_cache().get();
        BOOST_REQUIRE_LT(restarted.cached_bytes(), count * 4096);

        compact_and_evict(restarted);

        // Check that the second compaction evicted enough pages, but not too
        // many, and that all the others are counted.
        count = check_count(env, restarted, ssts);
        BOOST_REQUIRE_LE(count * 4096, compaction_eviction_target(small_shard_limit()));
        BOOST_REQUIRE_GT(count * 4096, small_shard_limit() / 10 * 7);
        BOOST_REQUIRE(!restarted.maybe_compact_pages());
    });
}

// If an sstable is evicted while the cache compacts its sstables, after the
// compaction already wrote its pages, the output still holds these pages.
// Checks that the cache doesn't take their space for the overhead of the other
// pages, so it compacts again, which frees this space.
SEASTAR_TEST_CASE(test_page_cache_compacts_pages_evicted_during_compaction) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        cache.evict_by_compaction();
        // If a check fails during a compaction, it ends before the cache is destroyed.
        auto stop_cache = deferred_stop(cache);
        cache.recount_cache().get();
        const size_t pages = small_shard_limit() / 4096 * 4 / 10;
        auto [evicted, other] = new_sstables_in_compaction_order(env);
        copy_pages(cache, evicted, 0, pages, 'a', db_clock::now());
        copy_pages(cache, other, 0, pages, 'a', db_clock::now());

        // Pause the compaction when it wrote the first sstable's pages, but
        // not the second's, and evict the first.
        const auto pause = "object_storage_page_cache_eviction_pass";
        utils::get_local_injector().enable(pause, false, {{"left_bytes", std::to_string(pages * 4096)}});
        {
            auto compaction = paused_operation(pause, cache.compact_pages());
            wait_for_injection(pause);
            cache.evict_sstable(evicted).get();
            utils::get_local_injector().disable(pause);
            compaction.get();
        }
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), pages * 4096);

        compact_and_evict(cache);

        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), pages * 4096);
        BOOST_REQUIRE_EQUAL(cached_page_count(cache, other), pages);
        BOOST_REQUIRE(!cache.maybe_compact_pages());
    });
}

// Fills the cache over its limit, while memtables take too much memory, so that
// the rows in pagecache_hits of some of its pages are missing, and can't be
// written. Checks that the cache then evicts enough pages. If count_rows, the
// cache counts its bytes from the rows before that, which misses these pages.
static future<> test_compaction_when_rows_cannot_be_written(bool count_rows) {
    return do_with_cql_env_thread([count_rows] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        cache.evict_by_compaction();
        // If a check fails during a compaction, it ends before the cache is destroyed.
        auto stop_cache = deferred_stop(cache);
        const size_t pages = small_shard_limit() / 4096;
        // Few enough pages have no rows that when the cache doesn't count them,
        // it doesn't compact its sstables because of the disk space they take.
        const size_t pages_without_rows = pages * 15 / 100;
        auto [hit, without_rows] = new_sstables_in_compaction_order(env);
        for (size_t i = 0; i < pages_without_rows; i++) {
            cache_page_without_row(env, without_rows, i * 4096);
        }
        cache.recount_cache().get();
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), 0);

        // The database gives only const access to the memory of user writes,
        // which the test fills artificially.
        auto& memory = const_cast<replica::dirty_memory_manager_logalloc::region_group&>(env.local_db().dirty_memory_region_group());
        const ssize_t full = memory.unspooled_throttle_threshold() + 1;
        memory.update_unspooled(full);
        auto release = defer([&] () noexcept { memory.update_unspooled(-full); });
        BOOST_REQUIRE(memory.would_block());
        // Check that a compaction counts the pages, but doesn't write their
        // rows.
        cache.compact_pages().get();
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), pages_without_rows * 4096);
        BOOST_REQUIRE_EQUAL(row_sizes(env, without_rows).size(), 0);

        copy_pages(cache, hit, 0, pages * 88 / 100, 'a', db_clock::now());
        BOOST_REQUIRE_GT(cache.cached_bytes(), small_shard_limit());
        if (count_rows) {
            cache.recount_cache().get();
            BOOST_REQUIRE_LT(cache.cached_bytes(), small_shard_limit());
        }
        // Check that the cache starts a compaction, and that at most three are
        // enough: the first may not know the ages of most pages, and then it
        // stops, and the second may find the pages without rows only at its
        // end. But the third knows all the pages.
        int compactions = 0;
        while (cache.maybe_compact_pages()) {
            BOOST_REQUIRE_LE(++compactions, 3);
            BOOST_REQUIRE(eventually_true([&] { return !cache.compacting_pages(); }));
        }
        BOOST_REQUIRE_GT(compactions, 0);

        // Check that the cache evicted enough pages, and counts the others.
        BOOST_REQUIRE_LE(cache.cached_bytes(), small_shard_limit());
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), (cached_page_count(cache, without_rows) + cached_page_count(cache, hit)) * 4096);

        // Check that once there is memory, a compaction writes the rows.
        release.cancel();
        memory.update_unspooled(-full);
        cache.compact_pages().get();
        check_count(env, cache, {hit, without_rows});
    });
}

// If cached pages have no rows in pagecache_hits, and memtables take too much
// memory, a compaction counts these pages, but doesn't write their rows. So
// counting the rows before the next compaction would miss these pages. Checks
// that if the cache is over its limit, it still evicts enough pages, instead
// of one compaction following another without evicting any - also when they
// read the pages without rows last.
SEASTAR_TEST_CASE(test_page_cache_compaction_evicts_when_rows_cannot_be_written) {
    return test_compaction_when_rows_cannot_be_written(false);
}

// Like the previous test, but the cache counts its rows before the next
// compaction - as it does after evicting an sstable failed. Then the cache
// doesn't seem to be over its limit, but another compaction starts anyway, and
// counts the pages without rows.
SEASTAR_TEST_CASE(test_page_cache_compacts_after_count_missed_pages) {
    return test_compaction_when_rows_cannot_be_written(true);
}

// If a component has cached pages, but also rows in pagecache_hits without
// pages - say, because the writes of the pages failed - a compaction which
// evicts pages subtracts these rows from the cache's bytes when it finds them,
// instead of evicting more pages.
SEASTAR_TEST_CASE(test_page_cache_compaction_uncounts_rows_without_pages) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), 4 * small_size_in_mb(), remembered_hits());
        cache.evict_by_compaction();
        // If a check fails during a compaction, it ends before the cache is destroyed.
        auto stop_cache = deferred_stop(cache);
        // The cache evicts only after it counted its bytes.
        cache.recount_cache().get();
        const auto limit = cache.limit();
        const size_t pages = limit / 4096;
        // The cached pages take 90% of the limit. The compaction needs to evict
        // the older ones, but first it reads the newer ones, and then, after
        // them, rows without pages, of another 17% of the limit.
        auto [newer, older] = new_sstables_in_compaction_order(env);
        const size_t newer_pages = pages * 5 / 100;
        copy_pages(cache, older, 0, pages * 85 / 100, 'a', std::nullopt);
        copy_pages(cache, newer, 0, newer_pages, 'a', db_clock::now());
        {
            const auto write_error = "object_storage_page_cache_put_page_write_error";
            utils::get_local_injector().enable(write_error);
            auto disable = defer([&] () noexcept { utils::get_local_injector().disable(write_error); });
            for (size_t i = 0; i < pages * 17 / 100; i++) {
                BOOST_REQUIRE_THROW(cache.put_page(newer, Data, (newer_pages + i) * 4096, make_page('b')).get(), std::runtime_error);
            }
        }
        BOOST_REQUIRE_GT(cache.cached_bytes(), limit);

        compact_and_evict(cache);

        // Check that the cache holds 85% of its limit, up to one page, rather
        // than less, and that the rows without pages were deleted.
        auto count = check_count(env, cache, {newer, older});
        BOOST_REQUIRE_LE(count * 4096, compaction_eviction_target(limit));
        BOOST_REQUIRE_GT(count * 4096, compaction_eviction_target(limit) - 4096);
        BOOST_REQUIRE_EQUAL(cached_page_count(cache, newer), newer_pages);
        BOOST_REQUIRE(!cache.maybe_compact_pages());
    });
}

// A page's row in pagecache_hits is written before the page, so a compaction
// which starts between these writes may read the row, but not the page. It
// doesn't delete the row, so the page has its row when it is written - also if
// the page was already cached, and the compaction evicted its old copy.
SEASTAR_TEST_CASE(test_page_cache_compaction_keeps_row_of_page_being_put) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        cache.evict_by_compaction();
        // If a check fails during a compaction, it ends before the cache is destroyed.
        auto stop_cache = deferred_stop(cache);
        // The first sstable's pages were never hit, and are enough to evict,
        // so the compaction evicts only them, from the first one.
        const size_t pages = small_shard_limit() / 4096;
        const std::vector<sstables::sstable_id> ssts{new_sstable_id(), new_sstable_id()};
        copy_pages(cache, ssts[0], 0, pages * 4 / 10, 'a', std::nullopt);
        copy_pages(cache, ssts[1], 0, pages * 65 / 100, 'a', db_clock::now());
        cache.recount_cache().get();

        const auto between_writes = "object_storage_page_cache_put_page_between_writes";
        utils::get_local_injector().enable(between_writes, false);
        {
            auto put_new = paused_operation(between_writes, cache.put_page(ssts[0], Data, pages * 4096, make_page('b')));
            auto put_again = paused_operation(between_writes, cache.put_page(ssts[0], Data, 0, make_page('b')));
            BOOST_REQUIRE(eventually_true([&] { return utils::get_local_injector().waiters(between_writes) == 2; }));
            compact_and_evict(cache);
            BOOST_REQUIRE(cache.get_pages(ssts[0], Data, 0, 4096, 1, no_hits).get().empty());
            BOOST_REQUIRE_EQUAL(cached_page_count(cache, ssts[1]), pages * 65 / 100);
            utils::get_local_injector().disable(between_writes);
            put_new.get();
            put_again.get();
        }

        check_pages(cache.get_pages(ssts[0], Data, 0, 4096, 1, no_hits).get(), {{0, 'b'}});
        check_pages(cache.get_pages(ssts[0], Data, pages * 4096, (pages + 1) * 4096, 1, no_hits).get(), {{pages * 4096, 'b'}});
        check_count(env, cache, ssts);
    });
}
#endif

// A cache which starts when the local disk is almost full doesn't know how
// much it holds until it counts its bytes, so until then it only stops
// adding pages - and lowers its limit by its share of the space used beyond
// that point only after the count, rather than to almost nothing, which
// would evict the whole cache.
SEASTAR_TEST_CASE(test_page_cache_almost_full_disk_before_count) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        auto sst = new_sstable_id();
        for (size_t i = 0; i < 100; i++) {
            cache.put_page(sst, Data, i * 4096, make_page('a')).get();
        }
        // The same pages, in a cache which didn't count them yet - as when
        // the node starts.
        db::object_storage_page_cache_table started(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        const auto configured = started.limit();
        const auto held = cache.cached_bytes();
        BOOST_REQUIRE_EQUAL(started.cached_bytes(), 0);
        // A disk 97% full. The tests' critical_disk_utilization_level is 1.0,
        // so the cache acts at 95%, and this shard's share of the space used
        // beyond that point is half of what it holds.
        const uint64_t capacity = held * this_smp_shard_count() * 25;
        const uint64_t available = capacity * 3 / 100;
        const std::filesystem::space_info space{.capacity = capacity, .free = available, .available = available};

        // Check that before the count, the cache stops adding pages, but
        // keeps its limit.
        started.apply_disk_space(space);
        BOOST_REQUIRE_EQUAL(started.limit(), configured);
        auto other = new_sstable_id();
        started.put_page(other, Data, 0, make_page('b')).get();
        BOOST_REQUIRE_EQUAL(cached_page_count(started, other), 0);
        // Check that after the count, it lowers its limit by its share of the
        // space used beyond 95%.
        started.recount_cache().get();
        BOOST_REQUIRE_EQUAL(started.cached_bytes(), held);
        started.apply_disk_space(space);
        BOOST_REQUIRE_GT(started.limit(), held / 4);
        BOOST_REQUIRE_LT(started.limit(), held / 4 * 3);
    });
}

// A crash may leave pages without their rows in pagecache_hits, which
// eviction and the count of the cache's bytes go by. reconcile() - which the
// cache runs when it starts after a crash - adds their rows, without a hit,
// so that they are counted, and evicted first. A page which was hit after
// the crash has a row without a size, which the hit wrote: it gets the size,
// and keeps its hit. reconcile() leaves the rows of the other pages as they
// were.
SEASTAR_TEST_CASE(test_page_cache_reconcile) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        auto sst = new_sstable_id();
        cache.put_page(sst, Data, 0, make_page('a')).get();
        cache.get_pages(sst, Data, 0, 4096, 1, sstables::populate_disk_cache::yes).get();
        auto hit = hits(env, sst).at({"Data", 0});
        BOOST_REQUIRE(hit);
        // Two pages without their rows in pagecache_hits, of which the second
        // is hit.
        for (int64_t offset : {4096, 8192}) {
            env.local_qp().execute_internal(fmt::format("INSERT INTO {}.{} (shard, sstable, component, offset, page) VALUES (?, ?, ?, ?, ?)",
                            db::object_storage_page_cache_table::SYSTEM_CACHE, db::object_storage_page_cache_table::PAGECACHE),
                    {int16_t(this_shard_id()), sst.uuid(), sstring("Data"), offset, data_value(bytes(2048, int8_t('b')))},
                    cql3::query_processor::cache_internal::no).get();
        }
        cache.get_pages(sst, Data, 8192, 12288, 1, sstables::populate_disk_cache::yes).get();
        auto later_hit = hits(env, sst).at({"Data", 8192});
        BOOST_REQUIRE(later_hit);
        auto size_of = [&] (int64_t offset) {
            auto rs = env.local_qp().execute_internal(fmt::format("SELECT size FROM {}.{} WHERE shard = ? AND sstable = ? AND component = ? AND offset = ?",
                            db::object_storage_page_cache_table::SYSTEM_CACHE, db::object_storage_page_cache_table::PAGECACHE_HITS),
                    {int16_t(this_shard_id()), sst.uuid(), sstring("Data"), offset}, cql3::query_processor::cache_internal::no).get();
            return rs->one().get_opt<int32_t>("size");
        };
        BOOST_REQUIRE(!size_of(8192));
        auto bytes_before = cache.cached_bytes();

        flush_pages(env);
        cache.reconcile().get();
        // Check that the page has its row, with its size and without a hit,
        // and is counted.
        auto after = hits(env, sst);
        BOOST_REQUIRE(after.contains({"Data", 4096}));
        BOOST_REQUIRE(!after.at({"Data", 4096}));
        BOOST_REQUIRE(size_of(4096) == 2048);
        // Check that the page which was hit got its size, kept its hit, and
        // is counted too.
        BOOST_REQUIRE(size_of(8192) == 2048);
        BOOST_REQUIRE(after.at({"Data", 8192}) == later_hit);
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), bytes_before + 2 * 2048);
        // Check that the other page kept its hit.
        BOOST_REQUIRE(after.at({"Data", 0}) == hit);
    });
}

// Writes rows without a size in pagecache_hits, of Data pages of the sstable
// which aren't cached, as evicting the pages leaves them.
static void write_rows_without_size(cql_test_env& env, sstables::sstable_id sst, std::initializer_list<int64_t> offsets) {
    for (auto offset : offsets) {
        env.qp().local().execute_internal(fmt::format("INSERT INTO {}.{} (shard, sstable, component, offset, last_hit) VALUES (?, ?, ?, ?, ?)",
                        db::object_storage_page_cache_table::SYSTEM_CACHE, db::object_storage_page_cache_table::PAGECACHE_HITS),
                {int16_t(this_shard_id()), sst.uuid(), sstring("Data"), offset, db_clock::now()},
                cql3::query_processor::cache_internal::no).get();
    }
}

// Evicting a page deletes it, but only the size of its row in pagecache_hits:
// the row is deleted when the hand reaches it on its next pass, after the
// page's deletion was flushed (see object_storage_page_cache_table::evict_page()).
// The cache doesn't count such a row.
SEASTAR_TEST_CASE(test_page_cache_eviction_keeps_rows_without_size) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        const uint64_t limit = small_shard_limit();
        auto sst = new_sstable_id();
        // Pages which were hit, which are cached also far over the limit.
        const size_t pages = limit / 4096 * 3 / 2;
        BOOST_REQUIRE_EQUAL(copy_pages(cache, sst, 0, pages, 'a', db_clock::now()), pages);
        cache.evict_if_needed().get();

        std::set<int64_t> cached;
        for (const auto& page : cache.get_pages(sst, Data, 0, pages * 4096, pages, no_hits).get()) {
            cached.insert(page.offset);
        }
        BOOST_REQUIRE_LT(cached.size(), pages);
        // Check that every page still has its row, and that only the rows of
        // the evicted pages have no size.
        auto sizes = row_sizes(env, sst);
        BOOST_REQUIRE_EQUAL(sizes.size(), pages);
        for (const auto& [offset, size] : sizes) {
            BOOST_REQUIRE_EQUAL(bool(size), cached.contains(offset));
        }
        // Check that the cache counts only the cached pages, as a recount does.
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), cached.size() * 4096);
        cache.recount_cache().get();
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), cached.size() * 4096);
    });
}

// The hand deletes the rows without a size which evicting pages left, when it
// reaches them on a later pass - but after a startup which found no record of
// a clean shutdown, only once reconcile() checked that the crash didn't bring
// back their pages (see object_storage_page_cache_table::evict_page()).
SEASTAR_TEST_CASE(test_page_cache_pass_deletes_rows_without_size) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        const uint64_t limit = small_shard_limit();
        const size_t pages = limit / 4096 * 3 / 2;
        // The rows are of an sstable whose pages the hand reaches first.
        auto ids = sstable_ids_in_hand_order(2);
        auto evicted = ids[0];
        auto sst = ids[1];
        write_rows_without_size(env, evicted, {0, 4096, 8192});
        {
            // A cache which didn't run reconcile() yet, as after a crash.
            db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
            for (size_t i = 0; i < pages; i++) {
                cache.put_page(sst, Data, i * 4096, make_page('a')).get();
            }
            cache.evict_if_needed().get();
            BOOST_REQUIRE_LT(cached_page_count(cache, sst), pages);
            // Check that the hand kept the rows.
            BOOST_REQUIRE_EQUAL(hits(env, evicted).size(), 3);
        }

        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        cache.reconcile().get();
        cache.recount_cache().get();
        for (size_t i = pages; i < 2 * pages; i++) {
            cache.put_page(sst, Data, i * 4096, make_page('a')).get();
        }
        cache.evict_if_needed().get();
        // Check that the hand deleted the rows.
        BOOST_REQUIRE(hits(env, evicted).empty());
    });
}

#ifdef SCYLLA_ENABLE_ERROR_INJECTION
// The hand may fetch the row without a size of a page which it evicted, and
// a read may cache the page again before the hand reaches the row - while
// the hand fetches it, or after. The hand then deletes the row as it was
// fetched, so the page keeps its new row, with its size - and the hand's
// recount, at the end of its pass, counts the page.
SEASTAR_TEST_CASE(test_page_cache_pass_keeps_row_of_page_cached_again) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        cache.reconcile().get();
        const uint64_t limit = small_shard_limit();
        const size_t pages = limit / 4096 / 16;
        auto& injector = utils::get_local_injector();
        for (auto injection : {"object_storage_page_cache_fetching", "object_storage_page_cache_batch_fetched"}) {
            BOOST_TEST_INFO(injection);
            // The row is of an sstable whose pages the hand reaches first.
            auto ids = sstable_ids_in_hand_order(9);
            auto evicted = ids[0];
            auto others = ids | std::views::drop(1);
            write_rows_without_size(env, evicted, {0});
            cache.recount_cache().get();
            // Cache pages of the other sstables, hit them, and cache them
            // twice more, so the cache seems larger than its limit although
            // it holds only half of it. So the hand's pass evicts nothing,
            // and completes - and then its recount is the cache's size.
            for (auto sst : others) {
                for (size_t i = 0; i < pages; i++) {
                    cache.put_page(sst, Data, i * 4096, make_page('a')).get();
                }
                cache.get_pages(sst, Data, 0, pages * 4096, pages, sstables::populate_disk_cache::yes).get();
            }
            for (int n = 0; n < 2; n++) {
                for (auto sst : others) {
                    for (size_t i = 0; i < pages; i++) {
                        cache.put_page(sst, Data, i * 4096, make_page('a')).get();
                    }
                }
            }
            BOOST_REQUIRE_GT(cache.cached_bytes(), limit);
            // Pause the hand after it read its first batch, with the row, and
            // cache the page again - with a hit, as compaction copies it, so
            // that the hand doesn't evict it.
            injector.enable(injection, false);
            auto eviction = paused_operation(injection, cache.evict_if_needed());
            wait_for_injection(injection);
            BOOST_REQUIRE_EQUAL(copy_pages(cache, evicted, 0, 1, 'b', db_clock::now()), 1);
            injector.disable(injection);
            eviction.get();
            // Check that the page kept its row, with its size.
            BOOST_REQUIRE(row_sizes(env, evicted).at(0) == 4096);
            BOOST_REQUIRE_EQUAL(cached_page_count(cache, evicted), 1);
            // Check that the hand's recount counted the page, and is the
            // cache's real size.
            auto recount = cache.cached_bytes();
            BOOST_REQUIRE_EQUAL(recount, (8 * pages + 1) * 4096);
            cache.recount_cache().get();
            BOOST_REQUIRE_EQUAL(recount, cache.cached_bytes());
            for (auto sst : ids) {
                cache.evict_sstable(sst).get();
            }
        }
    });
}

// Like the test above, but the read which caches the page again writes the
// page's row with a timestamp taken before the hand fetched the old row, and
// only after it - as when the write waits for memory.
SEASTAR_TEST_CASE(test_page_cache_pass_keeps_row_of_page_cached_again_by_delayed_write) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), small_size_in_mb(), remembered_hits());
        cache.reconcile().get();
        const uint64_t limit = small_shard_limit();
        const size_t pages = limit / 4096 / 16;
        auto& injector = utils::get_local_injector();
        const sstring applying = "object_storage_page_cache_put_page_applying_hits";
        const sstring fetching = "object_storage_page_cache_fetching";
        auto ids = sstable_ids_in_hand_order(9);
        auto evicted = ids[0];
        auto others = ids | std::views::drop(1);
        write_rows_without_size(env, evicted, {0});
        cache.recount_cache().get();
        // As in the test above, so the hand's pass evicts nothing - but the
        // cache seems only a little larger than its limit: when it seems far
        // larger, put_page() doesn't cache pages which were never hit.
        for (auto sst : others) {
            for (size_t i = 0; i < pages; i++) {
                cache.put_page(sst, Data, i * 4096, make_page('a')).get();
            }
            cache.get_pages(sst, Data, 0, pages * 4096, pages, sstables::populate_disk_cache::yes).get();
        }
        for (auto sst : others) {
            for (size_t i = 0; i < pages; i++) {
                cache.put_page(sst, Data, i * 4096, make_page('a')).get();
            }
        }
        // Cache pages again until the cache seems larger than its limit, by
        // less than a page - how many depends on the number of shards, which
        // the limit of each shard does.
        for (auto sst : others) {
            for (size_t i = 0; i < pages && cache.cached_bytes() <= limit; i++) {
                cache.put_page(sst, Data, i * 4096, make_page('a')).get();
            }
        }
        BOOST_REQUIRE_GT(cache.cached_bytes(), limit);
        BOOST_REQUIRE_LT(cache.cached_bytes(), limit * 11 / 10);
        // Pause the write of the page's row after it took its timestamp, then
        // the hand after it fetched the old row, and let the write finish.
        injector.enable(applying, false);
        auto put = paused_operation(applying, cache.put_page(evicted, Data, 0, make_page('b')));
        wait_for_injection(applying);
        injector.enable(fetching, false);
        auto eviction = paused_operation(fetching, cache.evict_if_needed());
        wait_for_injection(fetching);
        injector.disable(applying);
        put.get();
        injector.disable(fetching);
        eviction.get();
        // Check that the page kept its row, with its size.
        BOOST_REQUIRE(row_sizes(env, evicted).at(0) == 4096);
        BOOST_REQUIRE_EQUAL(cached_page_count(cache, evicted), 1);
        // Check that the hand's recount counted the page, and is the cache's
        // real size.
        auto recount = cache.cached_bytes();
        BOOST_REQUIRE_EQUAL(recount, (8 * pages + 1) * 4096);
        cache.recount_cache().get();
        BOOST_REQUIRE_EQUAL(recount, cache.cached_bytes());
    });
}
#endif

// After a crash, reconcile() reads only the sstables of pagecache with pages
// written since pagecache_hits was last flushed - when the cache records a
// timestamp taken before the flush (see
// object_storage_page_cache_table::flush_if_needed()): a page cached before
// it had its row flushed. The test leaves such a page without its row, which
// a crash can't, to check that reconcile() doesn't read it.
SEASTAR_TEST_CASE(test_page_cache_reconcile_reads_pages_written_since_flush) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        // Without a recorded flush, reconcile() reads all the sstables. Only
        // after it does the cache record its flushes.
        cache.reconcile().get();
        auto sst = new_sstable_id();
        cache_page_without_row(env, sst, 0);
        flush_pages(env);
        cache.put_page(sst, Data, 4096, make_page('a')).get();
        cache.flush_if_needed(true).get();
        cache_page_without_row(env, sst, 8192);
        flush_pages(env);
        auto bytes_before = cache.cached_bytes();

        cache.reconcile().get();
        // Check that the page cached after the flush got its row, and is
        // counted, and that the page cached before it didn't.
        auto sizes = row_sizes(env, sst);
        BOOST_REQUIRE(sizes.at(8192) == 4096);
        BOOST_REQUIRE(!sizes.contains(0));
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), bytes_before + 4096);
    });
}

// A crash may lose the deletion of a page which the hand evicted, but not
// the deletion of its row's size (see object_storage_page_cache_table::evict_page()),
// bringing back the page, with a row without a size - which reconcile()
// finds, because it reads the sizes deleted since pagecache was last flushed
// (see object_storage_page_cache_table::flush_evictions()), although the
// page was written before pagecache_hits was flushed. It gives the row its
// size back.
SEASTAR_TEST_CASE(test_page_cache_reconcile_finds_evicted_page_brought_back) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        cache.reconcile().get();
        auto sst = new_sstable_id();
        cache.put_page(sst, Data, 0, make_page('a')).get();
        flush_pages(env);
        cache.flush_if_needed(true).get();
        // The size's deletion of an eviction which lost its page's deletion.
        env.local_qp().execute_internal(fmt::format("DELETE size FROM {}.{} WHERE shard = ? AND sstable = ? AND component = ? AND offset = ?",
                        db::object_storage_page_cache_table::SYSTEM_CACHE, db::object_storage_page_cache_table::PAGECACHE_HITS),
                {int16_t(this_shard_id()), sst.uuid(), sstring("Data"), int64_t(0)}, cql3::query_processor::cache_internal::no).get();
        env.local_db().find_column_family(db::object_storage_page_cache_table::SYSTEM_CACHE,
                db::object_storage_page_cache_table::PAGECACHE_HITS).flush().get();
        BOOST_REQUIRE(!row_sizes(env, sst).at(0));

        cache.reconcile().get();
        // Check that the row got its size back.
        BOOST_REQUIRE(row_sizes(env, sst).at(0) == 4096);
        // Check that reconcile() flushed the size: otherwise a flush of
        // pagecache alone could record a timestamp after it, and another
        // crash, which loses it, would leave the row without it where
        // reconcile() doesn't look.
        size_t partitions = 0;
        env.local_db().find_column_family(db::object_storage_page_cache_table::SYSTEM_CACHE,
                db::object_storage_page_cache_table::PAGECACHE_HITS).for_each_active_memtable([&] (replica::memtable& m) {
            partitions += m.partition_count();
        });
        BOOST_REQUIRE_EQUAL(partitions, 0);
    });
}

// A crash may leave pages without their rows in pagecache_hits, or with rows
// without a size, until reconcile() adds them on their shard - which doesn't
// see their copies on another shard. So copy_sstable_from_shard() adds their
// rows itself, as reconcile() does, so that they are counted. A row without
// a size whose page is gone is copied as it is, and isn't counted.
SEASTAR_TEST_CASE(test_page_cache_copy_counts_pages_without_their_rows) {
    if (this_smp_shard_count() < 2) {
        std::cerr << "Cannot run test " << get_name() << " with less than 2 shards" << std::endl;
        return make_ready_future<>();
    }
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        auto sst = new_sstable_id();
        cache.put_page(sst, Data, 0, make_page('a')).get();
        // Two pages without their rows in pagecache_hits, of which the second
        // is hit, which writes a row without a size.
        for (int64_t offset : {4096, 8192}) {
            env.local_qp().execute_internal(fmt::format("INSERT INTO {}.{} (shard, sstable, component, offset, page) VALUES (?, ?, ?, ?, ?)",
                            db::object_storage_page_cache_table::SYSTEM_CACHE, db::object_storage_page_cache_table::PAGECACHE),
                    {int16_t(this_shard_id()), sst.uuid(), sstring("Data"), offset, data_value(bytes(2048, int8_t('b')))},
                    cql3::query_processor::cache_internal::no).get();
        }
        cache.get_pages(sst, Data, 8192, 12288, 1, sstables::populate_disk_cache::yes).get();
        // A row without a size, of a page which is gone.
        env.local_qp().execute_internal(fmt::format("INSERT INTO {}.{} (shard, sstable, component, offset, last_hit) VALUES (?, ?, ?, ?, ?)",
                        db::object_storage_page_cache_table::SYSTEM_CACHE, db::object_storage_page_cache_table::PAGECACHE_HITS),
                {int16_t(this_shard_id()), sst.uuid(), sstring("Data"), int64_t(12288), db_clock::now()},
                cql3::query_processor::cache_internal::no).get();
        auto hits_before = hits(env, sst);
        BOOST_REQUIRE(hits_before.at({"Data", 8192}));

        smp::submit_to(1, [&env, sst, &hits_before] {
            return seastar::async([&env, sst, &hits_before] {
                db::object_storage_page_cache_table cache(env.db().local(), env.qp().local(), unlimited(), remembered_hits());
                cache.copy_sstable_from_shard(sst, 0).get();
                auto size_of = [&] (int64_t offset) {
                    auto rs = env.qp().local().execute_internal(fmt::format("SELECT size FROM {}.{} WHERE shard = ? AND sstable = ? AND component = ? AND offset = ?",
                                    db::object_storage_page_cache_table::SYSTEM_CACHE, db::object_storage_page_cache_table::PAGECACHE_HITS),
                            {int16_t(this_shard_id()), sst.uuid(), sstring("Data"), offset}, cql3::query_processor::cache_internal::no).get();
                    return rs->one().get_opt<int32_t>("size");
                };
                // Check that the pages got their rows, with their sizes, and
                // that the page which was hit kept its hit.
                auto after = hits(env, sst);
                BOOST_REQUIRE(after.contains({"Data", 4096}));
                BOOST_REQUIRE(!after.at({"Data", 4096}));
                BOOST_REQUIRE(size_of(4096) == 2048);
                BOOST_REQUIRE(after.at({"Data", 8192}) == hits_before.at({"Data", 8192}));
                BOOST_REQUIRE(size_of(8192) == 2048);
                // Check that the row of the page which is gone was copied as
                // it was.
                BOOST_REQUIRE(after.at({"Data", 12288}) == hits_before.at({"Data", 12288}));
                BOOST_REQUIRE(!size_of(12288));
                // Check that the cache counts all the pages, as a recount does.
                BOOST_REQUIRE_EQUAL(cache.cached_bytes(), 4096 + 2 * 2048);
                cache.recount_cache().get();
                BOOST_REQUIRE_EQUAL(cache.cached_bytes(), 4096 + 2 * 2048);
            });
        }).get();
    });
}

// A cache without a limit never evicts pages.
SEASTAR_TEST_CASE(test_page_cache_unlimited) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        auto sst = new_sstable_id();
        for (size_t i = 0; i < 300; i++) {
            cache.put_page(sst, Data, i * 4096, make_page('a')).get();
        }
        cache.evict_if_needed().get();
        BOOST_REQUIRE_EQUAL(cached_page_count(cache, sst), 300);
    });
}

static void check_page(sstables::page_geometry::page_bounds page, uint64_t start, uint64_t end) {
    BOOST_REQUIRE_EQUAL(page.start, start);
    BOOST_REQUIRE_EQUAL(page.end, end);
}

// Fixed-size pages are aligned to the page size, and the last page ends at
// the end of the file.
BOOST_AUTO_TEST_CASE(test_fixed_size_page_geometry) {
    sstables::fixed_size_page_geometry geometry(10000, 4096);
    BOOST_REQUIRE_EQUAL(geometry.file_size(), 10000);
    check_page(geometry.page_at(0), 0, 4096);
    check_page(geometry.page_at(4095), 0, 4096);
    check_page(geometry.page_at(4096), 4096, 8192);
    // Check that the last page is shorter, and ends at the end of the file.
    check_page(geometry.page_at(8192), 8192, 10000);
    check_page(geometry.page_at(9999), 8192, 10000);
    // Check that a position at or beyond the end of the file is refused.
    BOOST_REQUIRE_THROW(geometry.page_at(10000), std::out_of_range);

    // Check that if the file size is a multiple of the page size, the last
    // page is a whole page.
    sstables::fixed_size_page_geometry whole_pages(8192, 4096);
    check_page(whole_pages.page_at(8191), 4096, 8192);
    BOOST_REQUIRE_THROW(whole_pages.page_at(8192), std::out_of_range);
}

// The pages of a compressed Data component are its compressed chunks.
BOOST_AUTO_TEST_CASE(test_compressed_page_geometry) {
    sstables::compression c;
    c.set_uncompressed_chunk_length(4096);
    auto writer = c.offsets.get_writer();
    for (uint64_t offset : {0, 1000, 2500, 2600}) {
        writer.push_back(offset);
    }
    c.set_compressed_file_length(4000);

    sstables::compressed_page_geometry geometry(c);
    BOOST_REQUIRE_EQUAL(geometry.file_size(), 4000);
    check_page(geometry.page_at(0), 0, 1000);
    check_page(geometry.page_at(999), 0, 1000);
    check_page(geometry.page_at(1000), 1000, 2500);
    check_page(geometry.page_at(2599), 2500, 2600);
    // Check that the last chunk ends at the end of the file.
    check_page(geometry.page_at(2600), 2600, 4000);
    check_page(geometry.page_at(3999), 2600, 4000);
    BOOST_REQUIRE_THROW(geometry.page_at(4000), std::out_of_range);
}

// The chunk containing a position is found among many chunks of different
// sizes.
BOOST_AUTO_TEST_CASE(test_compressed_page_geometry_many_chunks) {
    sstables::compression c;
    c.set_uncompressed_chunk_length(4096);
    auto writer = c.offsets.get_writer();
    std::vector<uint64_t> starts;
    uint64_t offset = 0;
    for (int i = 0; i < 1000; i++) {
        starts.push_back(offset);
        writer.push_back(offset);
        offset += 100 + (i * 37) % 3000;
    }
    c.set_compressed_file_length(offset);

    sstables::compressed_page_geometry geometry(c);
    for (size_t i = 0; i < starts.size(); i++) {
        uint64_t end = i + 1 < starts.size() ? starts[i + 1] : offset;
        check_page(geometry.page_at(starts[i]), starts[i], end);
        check_page(geometry.page_at(end - 1), starts[i], end);
    }
}

// pages_covering() extends a byte range to the whole pages containing it.
BOOST_AUTO_TEST_CASE(test_pages_covering) {
    sstables::fixed_size_page_geometry geometry(10000, 4096);
    // Check a range inside one page.
    check_page(geometry.pages_covering(100, 200), 0, 4096);
    // Check a range of exactly one page.
    check_page(geometry.pages_covering(4096, 8192), 4096, 8192);
    // Check a range crossing a page boundary.
    check_page(geometry.pages_covering(4000, 4100), 0, 8192);
    // Check a range ending at the end of the file.
    check_page(geometry.pages_covering(5000, 10000), 4096, 10000);
    // Check that an empty range is refused.
    BOOST_REQUIRE_THROW(geometry.pages_covering(100, 100), std::out_of_range);
}

// A page cache in memory, which counts its reads. It keeps the pages of
// one sstable.
class fake_page_cache : public sstables::object_storage_page_cache {
public:
    std::map<std::pair<sstables::component_type, uint64_t>, sstring> pages;
    // The last hits of the pages, which a copied_pages_writer sets.
    std::map<std::pair<sstables::component_type, uint64_t>, std::optional<db_clock::time_point>> last_hits;
    // The cached 4 KiB Data pages of other sstables, by their offsets, with
    // their last hits - which only get_page_hits() returns.
    std::map<sstables::sstable_id, std::map<uint64_t, std::optional<db_clock::time_point>>> other_sstables_hits;
    // How many times get_page_hits() was called, and how many pages of
    // test_sstable it returned.
    int reads = 0;
    size_t page_hits_returned = 0;
    // How many pages put_page() cached, and how many pages which were
    // cached were read from the object store (note_cached_page_read()).
    int puts = 0;
    int cached_page_reads = 0;
    // How many cursors read_pages() returned, and how many of them weren't
    // closed yet.
    int cursors = 0;
    int open_cursors = 0;
    // How many hits the cursors recorded.
    size_t hits = 0;
    // Make reads (get_page_hits(), and the cursors' get_page()) or put_page()
    // fail, as a broken cache might - or only the get_page() calls after
    // the first gets_before_failure ones of each cursor, if it is set.
    bool fail_gets = false;
    std::optional<int> gets_before_failure;
    bool fail_puts = false;
    // Make put_page() fail as when its write waits for memory until its
    // timeout - and the timeout which the last put_page() was given.
    bool time_out_puts = false;
    std::optional<db::timeout_clock::time_point> last_put_timeout;
    // What put_page_would_wait() returns.
    bool put_page_waits = false;

    // The cached Data page at the given offset, or an empty string.
    sstring data_page(uint64_t offset) const {
        auto it = pages.find({Data, offset});
        return it == pages.end() ? sstring() : it->second;
    }
    // The last hit of the copied Data page at the given offset.
    std::optional<db_clock::time_point> data_last_hit(uint64_t offset) const {
        auto it = last_hits.find({Data, offset});
        return it == last_hits.end() ? std::nullopt : it->second;
    }

    virtual future<> put_page(sstables::sstable_id, sstables::component_type component,
            uint64_t offset, temporary_buffer<char> data, db::timeout_clock::time_point timeout = db::no_timeout) override {
        last_put_timeout = timeout;
        if (fail_puts) {
            return make_exception_future<>(std::runtime_error("fake_page_cache: put_page failed"));
        }
        if (time_out_puts) {
            return make_exception_future<>(timed_out_error());
        }
        puts++;
        pages[{component, offset}] = sstring(data.get(), data.size());
        return make_ready_future<>();
    }
    virtual bool put_page_would_wait() const noexcept override {
        return put_page_waits;
    }
    virtual void note_cached_page_read(sstables::sstable_id, sstables::component_type, uint64_t, uint64_t) noexcept override {
        cached_page_reads++;
    }
    // Caches a page with the given last hit, as the writer below does.
    future<> put_page_with_hit(sstables::sstable_id sst, sstables::component_type component,
            uint64_t offset, temporary_buffer<char> data, std::optional<db_clock::time_point> last_hit) {
        last_hits[{component, offset}] = last_hit;
        return put_page(sst, component, offset, std::move(data));
    }
    // Caches the pages when it finishes, as the cache's writer does.
    class writer : public copied_pages_writer {
        fake_page_cache& _cache;
        sstables::sstable_id _sst;
        sstables::component_type _component;
        std::vector<std::tuple<uint64_t, temporary_buffer<char>, std::optional<db_clock::time_point>>> _pages;
    public:
        writer(fake_page_cache& cache, sstables::sstable_id sst, sstables::component_type component)
            : _cache(cache), _sst(sst), _component(component) {}
        virtual future<bool> put(uint64_t offset, temporary_buffer<char> data, std::optional<db_clock::time_point> last_hit) override {
            if (_cache.fail_puts) {
                return make_exception_future<bool>(std::runtime_error("fake_page_cache: put failed"));
            }
            _pages.emplace_back(offset, std::move(data), last_hit);
            return make_ready_future<bool>(true);
        }
        virtual future<> finish() override {
            for (auto& [offset, data, last_hit] : _pages) {
                co_await _cache.put_page_with_hit(_sst, _component, offset, std::move(data), last_hit);
            }
        }
        virtual future<> close() noexcept override {
            return make_ready_future<>();
        }
    };
    virtual std::unique_ptr<copied_pages_writer> make_copied_pages_writer(sstables::sstable_id sst,
            sstables::component_type component) override {
        return std::make_unique<writer>(*this, sst, component);
    }
    virtual future<std::vector<page_hits>> get_page_hits(sstables::sstable_id sst, sstables::component_type component,
            uint64_t from, uint64_t to, size_t max_pages) override {
        reads++;
        if (fail_gets) {
            return make_exception_future<std::vector<page_hits>>(std::runtime_error("fake_page_cache: get_page_hits failed"));
        }
        std::vector<page_hits> ret;
        if (auto it = other_sstables_hits.find(sst); it != other_sstables_hits.end()) {
            for (auto [offset, last_hit] : it->second) {
                if (offset >= from && offset < to && ret.size() < max_pages && component == Data) {
                    ret.push_back(page_hits{offset, 4096, last_hit});
                }
            }
            return make_ready_future<std::vector<page_hits>>(std::move(ret));
        }
        for (auto it = pages.lower_bound({component, from});
                it != pages.end() && it->first < std::pair(component, to) && ret.size() < max_pages; ++it) {
            auto lh = last_hits.find(it->first);
            ret.push_back(page_hits{it->first.second, it->second.size(), lh == last_hits.end() ? std::nullopt : lh->second});
        }
        page_hits_returned += ret.size();
        return make_ready_future<std::vector<page_hits>>(std::move(ret));
    }
    class cursor : public page_cursor {
        fake_page_cache& _cache;
        sstables::component_type _component;
        uint64_t _from;
        uint64_t _to;
        sstables::populate_disk_cache _populate;
        std::optional<uint64_t> _last_offset;
        int _gets = 0;
    public:
        cursor(fake_page_cache& cache, sstables::component_type component, uint64_t from, uint64_t to,
                sstables::populate_disk_cache populate)
            : _cache(cache), _component(component), _from(from), _to(to), _populate(populate) {}
        virtual future<temporary_buffer<char>> get_page(uint64_t offset) override {
            // Check that each call is for a larger offset than the previous one.
            BOOST_REQUIRE(!_last_offset || offset > *_last_offset);
            _last_offset = offset;
            if (_cache.fail_gets || (_cache.gets_before_failure && _gets >= *_cache.gets_before_failure)) {
                return make_exception_future<temporary_buffer<char>>(std::runtime_error("fake_page_cache: get_page failed"));
            }
            _gets++;
            auto it = _cache.pages.find({_component, offset});
            if (offset < _from || offset >= _to || it == _cache.pages.end()) {
                return make_ready_future<temporary_buffer<char>>();
            }
            if (_populate) {
                _cache.hits++;
            }
            return make_ready_future<temporary_buffer<char>>(temporary_buffer<char>(it->second.data(), it->second.size()));
        }
        virtual future<> close() noexcept override {
            _cache.open_cursors--;
            return make_ready_future<>();
        }
    };
    virtual std::unique_ptr<page_cursor> read_pages(sstables::sstable_id, sstables::component_type component,
            uint64_t from, uint64_t to, sstables::populate_disk_cache populate, reader_permit*) override {
        cursors++;
        open_cursors++;
        return std::make_unique<cursor>(*this, component, from, to, populate);
    }
    class backward_cursor : public backward_page_cursor {
        fake_page_cache& _cache;
        sstables::component_type _component;
        uint64_t _from;
        uint64_t _to;
        sstables::populate_disk_cache _populate;
        std::optional<uint64_t> _last_end;
    public:
        backward_cursor(fake_page_cache& cache, sstables::component_type component, uint64_t from, uint64_t to,
                sstables::populate_disk_cache populate)
            : _cache(cache), _component(component), _from(from), _to(to), _populate(populate) {}
        virtual future<std::optional<page>> get_page_ending_at(uint64_t end) override {
            // Check that each call is for a smaller offset than the previous one.
            BOOST_REQUIRE(!_last_end || end < *_last_end);
            _last_end = end;
            if (_cache.fail_gets) {
                return make_exception_future<std::optional<page>>(std::runtime_error("fake_page_cache: get_page_ending_at failed"));
            }
            end = std::min(end, _to);
            auto it = _cache.pages.lower_bound({_component, end});
            if (end <= _from || it == _cache.pages.begin() || (--it)->first.first != _component || it->first.second < _from
                    || it->first.second + it->second.size() != end) {
                return make_ready_future<std::optional<page>>();
            }
            if (_populate) {
                _cache.hits++;
            }
            return make_ready_future<std::optional<page>>(page{it->first.second, temporary_buffer<char>(it->second.data(), it->second.size())});
        }
        virtual future<> close() noexcept override {
            _cache.open_cursors--;
            return make_ready_future<>();
        }
    };
    // How many backward cursors read_pages_backwards() returned.
    int backward_cursors = 0;
    virtual std::unique_ptr<backward_page_cursor> read_pages_backwards(sstables::sstable_id, sstables::component_type component,
            uint64_t from, uint64_t to, sstables::populate_disk_cache populate, reader_permit*) override {
        backward_cursors++;
        open_cursors++;
        return std::make_unique<backward_cursor>(*this, component, from, to, populate);
    }
    virtual future<> evict_sstable(sstables::sstable_id) override {
        pages.clear();
        return make_ready_future<>();
    }
    virtual future<> evict_other_sstables(const std::unordered_set<sstables::sstable_id>&) override {
        throw std::logic_error("unsupported operation on fake_page_cache");
    }
    virtual void system_tables_replayed() noexcept override {
    }
    virtual future<> copy_sstable_from_shard(sstables::sstable_id, shard_id) override {
        throw std::logic_error("unsupported operation on fake_page_cache");
    }
    // Whether memtable flushes are cached, and with which last hit.
    bool flushes = true;
    std::optional<db_clock::time_point> flush_last_hit;
    virtual bool caches_flushes(const schema&) const noexcept override {
        return flushes;
    }
    virtual std::optional<db_clock::time_point> flushed_page_last_hit() const override {
        return flush_last_hit;
    }
};

// An object in a fake object store, which records the byte range of every
// request to read it. It returns the data in buffers of 1000 bytes, which
// are not aligned to pages, as a real object store would.
struct fake_object {
    sstring content;
    std::vector<std::pair<uint64_t, uint64_t>> requests;

    explicit fake_object(size_t size) : content(sstring::initialized_later(), size) {
        // A different byte at every offset (mod 251), so data read from the
        // wrong offset is noticed.
        for (size_t i = 0; i < size; i++) {
            content[i] = char(i % 251);
        }
    }

    sstables::object_storage_range_reader reader() {
        return [this] (uint64_t offset, uint64_t length) {
            requests.emplace_back(offset, length);
            std::vector<temporary_buffer<char>> bufs;
            uint64_t end = std::min<uint64_t>(offset + length, content.size());
            for (uint64_t pos = offset; pos < end; pos += 1000) {
                bufs.emplace_back(content.data() + pos, std::min<uint64_t>(1000, end - pos));
            }
            return make_ready_future<data_source>(data_source(std::make_unique<util::memory_data_source>(std::move(bufs))));
        };
    }

    sstring bytes(uint64_t offset, uint64_t length) const {
        return content.substr(offset, length);
    }
};

static const auto test_sstable = sstables::sstable_id(utils::UUID_gen::get_time_UUID());

static input_stream<char> cached_stream(fake_page_cache& cache, fake_object& object,
        shared_ptr<const sstables::page_geometry> geometry, uint64_t offset, uint64_t length,
        sstables::populate_disk_cache populate = sstables::populate_disk_cache::yes) {
    return input_stream<char>(sstables::make_page_cached_source(cache, test_sstable, Data, std::move(geometry),
            offset, length, object.reader(), populate));
}

static sstring read_to_end(input_stream<char>& in) {
    sstring result;
    while (auto buf = in.read().get()) {
        result += sstring(buf.get(), buf.size());
    }
    in.close().get();
    return result;
}

// Reads the byte range [offset, offset + length) through the cache.
static sstring read_cached(fake_page_cache& cache, fake_object& object,
        shared_ptr<const sstables::page_geometry> geometry, uint64_t offset, uint64_t length,
        sstables::populate_disk_cache populate = sstables::populate_disk_cache::yes) {
    auto in = cached_stream(cache, object, std::move(geometry), offset, length, populate);
    return read_to_end(in);
}

using request = std::pair<uint64_t, uint64_t>;

// The first read of a range misses the cache, reads the range from the
// object store in a single request, and caches its pages; reading it again
// is served from the cache without any request.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_miss_then_hit) {
    fake_page_cache cache;
    fake_object object(10000);
    auto geometry = make_shared<sstables::fixed_size_page_geometry>(10000);

    BOOST_REQUIRE_EQUAL(read_cached(cache, object, geometry, 0, 10000), object.bytes(0, 10000));
    BOOST_REQUIRE(object.requests == std::vector<request>({{0, 10000}}));
    // Check that all the pages were cached, with their right contents.
    BOOST_REQUIRE_EQUAL(cache.pages.size(), 3);
    BOOST_REQUIRE_EQUAL(cache.data_page(0), object.bytes(0, 4096));
    BOOST_REQUIRE_EQUAL(cache.data_page(4096), object.bytes(4096, 4096));
    BOOST_REQUIRE_EQUAL(cache.data_page(8192), object.bytes(8192, 1808));

    // Check that reading again sends no request to the object store.
    BOOST_REQUIRE_EQUAL(read_cached(cache, object, geometry, 0, 10000), object.bytes(0, 10000));
    BOOST_REQUIRE_EQUAL(object.requests.size(), 1);
}

// A range which does not start and end at page boundaries is extended to
// whole pages when it is read from the object store and cached, but only
// the requested bytes are returned.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_unaligned_range) {
    fake_page_cache cache;
    fake_object object(10000);
    auto geometry = make_shared<sstables::fixed_size_page_geometry>(10000);

    BOOST_REQUIRE_EQUAL(read_cached(cache, object, geometry, 5000, 1000), object.bytes(5000, 1000));
    BOOST_REQUIRE(object.requests == std::vector<request>({{4096, 4096}}));
    BOOST_REQUIRE_EQUAL(cache.pages.size(), 1);
    BOOST_REQUIRE_EQUAL(cache.data_page(4096), object.bytes(4096, 4096));

    // Check that another range inside the cached page is served from the
    // cache.
    BOOST_REQUIRE_EQUAL(read_cached(cache, object, geometry, 4100, 3900), object.bytes(4100, 3900));
    BOOST_REQUIRE_EQUAL(object.requests.size(), 1);
}

// When the first pages of a range are cached but a later one is not, the
// cached pages are read from the cache, and everything from the first
// missing page to the end of the range is read in a single request - even
// if some of these pages are cached.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_gap) {
    fake_page_cache cache;
    fake_object object(10000);
    auto geometry = make_shared<sstables::fixed_size_page_geometry>(10000);
    // Cache the first and the last page, but not the middle one.
    read_cached(cache, object, geometry, 0, 100);
    read_cached(cache, object, geometry, 9000, 100);
    BOOST_REQUIRE_EQUAL(object.requests.size(), 2);

    BOOST_REQUIRE_EQUAL(read_cached(cache, object, geometry, 0, 10000), object.bytes(0, 10000));
    BOOST_REQUIRE(object.requests.back() == request(4096, 10000 - 4096));
    BOOST_REQUIRE_EQUAL(object.requests.size(), 3);
    BOOST_REQUIRE_EQUAL(cache.data_page(4096), object.bytes(4096, 4096));
}

// The request which reads the rest of the range after a page which isn't
// cached also returns the following pages which are cached - but the source
// caches only the pages which weren't: caching a page again would write it
// again, and count its bytes twice. The source learns which pages are cached
// in batches of cached_ahead_batch pages, so the range has more than two
// batches of cached pages, and a page which isn't cached among them.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_doesnt_cache_cached_pages_again) {
    fake_page_cache cache;
    const uint64_t pages = 2 * sstables::cached_ahead_batch + 100;
    const uint64_t size = pages * 4096;
    fake_object object(size);
    auto geometry = make_shared<sstables::fixed_size_page_geometry>(size);
    // Cache all the pages, except the first one and one after the first two
    // batches of cached pages.
    const uint64_t uncached = 2 * sstables::cached_ahead_batch + 50;
    for (uint64_t i = 1; i < pages; i++) {
        if (i != uncached) {
            cache.pages[{Data, i * 4096}] = object.bytes(i * 4096, 4096);
        }
    }

    BOOST_REQUIRE_EQUAL(read_cached(cache, object, geometry, 0, size), object.bytes(0, size));
    // Check that the whole range was read in one request, from the first
    // page, which wasn't cached.
    BOOST_REQUIRE(object.requests == std::vector<request>({{0, size}}));
    // Check that only the two pages which weren't cached were cached, and
    // that the cache was told of the reads of the others, for its estimate
    // of its misses at other sizes.
    BOOST_REQUIRE_EQUAL(cache.puts, 2);
    BOOST_REQUIRE_EQUAL(cache.cached_page_reads, pages - 2);
    BOOST_REQUIRE_EQUAL(cache.pages.size(), pages);
    BOOST_REQUIRE_EQUAL(cache.data_page(uncached * 4096), object.bytes(uncached * 4096, 4096));
    // Check that the source learned which pages are cached in three batches.
    BOOST_REQUIRE_EQUAL(cache.reads, 3);
}

// After a miss, the source reads which pages of its range are cached - but not
// which pages after its range are: a point read reads one page, and reading
// the rows of the many cached pages which may follow it would cost much more
// CPU than the rest of the read.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_doesnt_look_up_pages_after_its_range) {
    fake_page_cache cache;
    const uint64_t size = 100 * 4096;
    fake_object object(size);
    auto geometry = make_shared<sstables::fixed_size_page_geometry>(size);
    // Cache all the pages, except page 10.
    for (uint64_t i = 0; i < 100; i++) {
        if (i != 10) {
            cache.pages[{Data, i * 4096}] = object.bytes(i * 4096, 4096);
        }
    }

    // Check that a read of a part of page 10 finds no cached pages in its
    // range, and caches the page.
    BOOST_REQUIRE_EQUAL(read_cached(cache, object, geometry, 10 * 4096 + 100, 1000), object.bytes(10 * 4096 + 100, 1000));
    BOOST_REQUIRE_EQUAL(cache.puts, 1);
    BOOST_REQUIRE_EQUAL(cache.page_hits_returned, 0);

    // Check that a read which ends in page 12 finds just the two cached pages
    // after page 10, including the one it reads only a part of.
    cache.pages.erase({Data, 10 * 4096});
    BOOST_REQUIRE_EQUAL(read_cached(cache, object, geometry, 10 * 4096, 2 * 4096 + 100), object.bytes(10 * 4096, 2 * 4096 + 100));
    BOOST_REQUIRE_EQUAL(cache.puts, 2);
    BOOST_REQUIRE_EQUAL(cache.page_hits_returned, 2);
}

// A source which must not populate the cache reads the pages which are
// cached, and the rest of the range from the object store in a single
// request, like any source - but doesn't add the pages it read from the
// object store to the cache.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_no_populate) {
    fake_page_cache cache;
    fake_object object(10000);
    auto geometry = make_shared<sstables::fixed_size_page_geometry>(10000);
    // Cache only the first page.
    read_cached(cache, object, geometry, 0, 100);
    BOOST_REQUIRE_EQUAL(object.requests.size(), 1);
    BOOST_REQUIRE_EQUAL(cache.pages.size(), 1);

    BOOST_REQUIRE_EQUAL(read_cached(cache, object, geometry, 0, 10000, sstables::populate_disk_cache::no), object.bytes(0, 10000));
    // Check that the first page was read from the cache, and the rest from
    // the object store, in one request.
    BOOST_REQUIRE(object.requests.back() == request(4096, 10000 - 4096));
    BOOST_REQUIRE_EQUAL(object.requests.size(), 2);
    // Check that the pages read from the object store were not cached.
    BOOST_REQUIRE_EQUAL(cache.pages.size(), 1);
}

// A source without a read's permit - as the file through which the index
// components are read, which all the reads of the sstable share - has no
// timeout, so it doesn't cache a page whose write would wait for memory,
// rather than wait.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_without_permit_doesnt_wait_for_memory) {
    fake_page_cache cache;
    fake_object object(10000);
    auto geometry = make_shared<sstables::fixed_size_page_geometry>(10000);
    cache.put_page_waits = true;
    // Check that the pages are read, but put_page() isn't called.
    BOOST_REQUIRE_EQUAL(read_cached(cache, object, geometry, 0, 10000), object.bytes(0, 10000));
    BOOST_REQUIRE(!cache.last_put_timeout);
    BOOST_REQUIRE_EQUAL(cache.pages.size(), 0);
    // Check that once put_page() wouldn't wait, the pages are cached.
    cache.put_page_waits = false;
    BOOST_REQUIRE_EQUAL(read_cached(cache, object, geometry, 0, 10000), object.bytes(0, 10000));
    BOOST_REQUIRE_EQUAL(cache.pages.size(), 3);
}

// A source which may populate the cache records the hits of the pages it
// reads from the cache, and a source which must not populate it doesn't.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_hits) {
    fake_page_cache cache;
    fake_object object(10000);
    auto geometry = make_shared<sstables::fixed_size_page_geometry>(10000);
    read_cached(cache, object, geometry, 0, 10000);
    // Check that caching the pages recorded no hit.
    BOOST_REQUIRE_EQUAL(cache.hits, 0);

    read_cached(cache, object, geometry, 0, 10000, sstables::populate_disk_cache::no);
    BOOST_REQUIRE_EQUAL(cache.hits, 0);
    read_cached(cache, object, geometry, 0, 10000);
    BOOST_REQUIRE_EQUAL(cache.hits, 3);
}

// A failure to read the cache doesn't fail the read: the source reads the
// range from the object store, as if it wasn't cached.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_cache_read_fails) {
    fake_page_cache cache;
    fake_object object(10000);
    auto geometry = make_shared<sstables::fixed_size_page_geometry>(10000);
    read_cached(cache, object, geometry, 0, 10000);
    BOOST_REQUIRE_EQUAL(object.requests.size(), 1);

    cache.fail_gets = true;
    BOOST_REQUIRE_EQUAL(read_cached(cache, object, geometry, 0, 10000), object.bytes(0, 10000));
    BOOST_REQUIRE(object.requests.back() == request(0, 10000));
    BOOST_REQUIRE_EQUAL(object.requests.size(), 2);
    // Check that both failed reads of the cache were counted: the cursor's,
    // and that of which pages after the miss are cached.
    BOOST_REQUIRE_EQUAL(cache.get_stats().read_errors, 2);
    // Check that the source closed the cursor which failed.
    BOOST_REQUIRE_EQUAL(cache.open_cursors, 0);
}

// A failure of the cache in the middle of a read doesn't fail the read
// either: the source returns the pages which it read from the cache, and
// reads the rest of the range from the object store.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_cache_read_fails_midway) {
    fake_page_cache cache;
    fake_object object(10000);
    auto geometry = make_shared<sstables::fixed_size_page_geometry>(10000);
    read_cached(cache, object, geometry, 0, 10000);
    BOOST_REQUIRE_EQUAL(object.requests.size(), 1);

    cache.gets_before_failure = 1;
    BOOST_REQUIRE_EQUAL(read_cached(cache, object, geometry, 0, 10000), object.bytes(0, 10000));
    BOOST_REQUIRE(object.requests.back() == request(4096, 10000 - 4096));
    BOOST_REQUIRE_EQUAL(object.requests.size(), 2);
    BOOST_REQUIRE_EQUAL(cache.get_stats().read_errors, 1);
    BOOST_REQUIRE_EQUAL(cache.open_cursors, 0);
}

// A failure to write the cache doesn't fail the read either: the source
// returns the data it read from the object store, and stops caching pages.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_cache_write_fails) {
    fake_page_cache cache;
    fake_object object(10000);
    auto geometry = make_shared<sstables::fixed_size_page_geometry>(10000);
    cache.fail_puts = true;
    BOOST_REQUIRE_EQUAL(read_cached(cache, object, geometry, 0, 10000), object.bytes(0, 10000));
    BOOST_REQUIRE(object.requests == std::vector<request>({{0, 10000}}));
    BOOST_REQUIRE(cache.pages.empty());
    // Check that the source stopped caching after the first failure.
    BOOST_REQUIRE_EQUAL(cache.get_stats().write_errors, 1);
}

// The source counts the pages which it reads from the cache (hits) and from
// the object store (misses) - separately for reads which may populate the
// cache and for those which must not - and its requests to the object
// store, and the bytes they requested.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_stats) {
    fake_page_cache cache;
    fake_object object(10000);
    auto geometry = make_shared<sstables::fixed_size_page_geometry>(10000);
    auto& stats = cache.get_stats();
    read_cached(cache, object, geometry, 0, 10000);
    BOOST_REQUIRE_EQUAL(stats.populating.hits, 0);
    BOOST_REQUIRE_EQUAL(stats.populating.misses, 3);
    BOOST_REQUIRE_EQUAL(stats.object_reads, 1);
    BOOST_REQUIRE_EQUAL(stats.object_read_bytes, 10000);

    read_cached(cache, object, geometry, 0, 10000);
    BOOST_REQUIRE_EQUAL(stats.populating.hits, 3);
    BOOST_REQUIRE_EQUAL(stats.populating.misses, 3);
    BOOST_REQUIRE_EQUAL(stats.object_reads, 1);

    read_cached(cache, object, geometry, 0, 10000, sstables::populate_disk_cache::no);
    BOOST_REQUIRE_EQUAL(stats.non_populating.hits, 3);
    BOOST_REQUIRE_EQUAL(stats.non_populating.misses, 0);
    BOOST_REQUIRE_EQUAL(stats.populating.hits, 3);
}

// When the source is given the statistics of the sstable's table, it counts
// its hits, misses and requests there too.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_table_stats) {
    fake_page_cache cache;
    fake_object object(10000);
    auto geometry = make_shared<sstables::fixed_size_page_geometry>(10000);
    auto table_stats = make_lw_shared<sstables::object_storage_page_cache_table_stats>();
    auto read = [&] (sstables::populate_disk_cache populate) {
        auto in = input_stream<char>(sstables::make_page_cached_source(cache, test_sstable, Data, geometry,
                0, 10000, object.reader(), populate, table_stats));
        return read_to_end(in);
    };
    read(sstables::populate_disk_cache::yes);
    read(sstables::populate_disk_cache::yes);
    read(sstables::populate_disk_cache::no);
    BOOST_REQUIRE_EQUAL(table_stats->populating.misses, 3);
    BOOST_REQUIRE_EQUAL(table_stats->populating.hits, 3);
    BOOST_REQUIRE_EQUAL(table_stats->non_populating.hits, 3);
    BOOST_REQUIRE_EQUAL(table_stats->object_reads, 1);
    BOOST_REQUIRE_EQUAL(table_stats->object_read_bytes, 10000);
    // Check that the cache's statistics count the same.
    BOOST_REQUIRE_EQUAL(cache.get_stats().populating.hits, 3);
}

// A long cached range is read from the cache with a single cursor, without
// any request to the object store, and the source closes the cursor.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_many_cached_pages) {
    fake_page_cache cache;
    fake_object object(100 * 4096);
    auto geometry = make_shared<sstables::fixed_size_page_geometry>(100 * 4096);
    read_cached(cache, object, geometry, 0, 100 * 4096);
    BOOST_REQUIRE_EQUAL(object.requests.size(), 1);
    BOOST_REQUIRE_EQUAL(cache.pages.size(), 100);

    cache.cursors = 0;
    BOOST_REQUIRE_EQUAL(read_cached(cache, object, geometry, 0, 100 * 4096), object.bytes(0, 100 * 4096));
    BOOST_REQUIRE_EQUAL(object.requests.size(), 1);
    BOOST_REQUIRE_EQUAL(cache.cursors, 1);
    BOOST_REQUIRE_EQUAL(cache.open_cursors, 0);
}

// skip() in a cached range skips the pages without reading them.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_skip_cached) {
    fake_page_cache cache;
    fake_object object(10 * 4096);
    auto geometry = make_shared<sstables::fixed_size_page_geometry>(10 * 4096);
    read_cached(cache, object, geometry, 0, 10 * 4096);
    BOOST_REQUIRE_EQUAL(object.requests.size(), 1);

    auto in = cached_stream(cache, object, geometry, 0, 10 * 4096);
    BOOST_REQUIRE_EQUAL(sstring(in.read_exactly(100).get().get(), 100), object.bytes(0, 100));
    in.skip(3 * 4096).get();
    BOOST_REQUIRE_EQUAL(read_to_end(in), object.bytes(100 + 3 * 4096, 10 * 4096 - 100 - 3 * 4096));
    BOOST_REQUIRE_EQUAL(object.requests.size(), 1);
}

// skip() after a request to the object store has started continues with the
// same request, and the pages that it skips are cached too.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_skip_uncached) {
    fake_page_cache cache;
    fake_object object(10 * 4096);
    auto geometry = make_shared<sstables::fixed_size_page_geometry>(10 * 4096);

    auto in = cached_stream(cache, object, geometry, 0, 10 * 4096);
    BOOST_REQUIRE_EQUAL(sstring(in.read_exactly(100).get().get(), 100), object.bytes(0, 100));
    in.skip(3 * 4096).get();
    BOOST_REQUIRE_EQUAL(read_to_end(in), object.bytes(100 + 3 * 4096, 10 * 4096 - 100 - 3 * 4096));
    BOOST_REQUIRE(object.requests == std::vector<request>({{0, 10 * 4096}}));
    BOOST_REQUIRE_EQUAL(cache.pages.size(), 10);
}

// The following tests of skip() call it on the data_source directly, as an
// input_stream does with what it has not buffered.

static data_source cached_source(fake_page_cache& cache, fake_object& object,
        shared_ptr<const sstables::page_geometry> geometry, uint64_t offset, uint64_t length) {
    return sstables::make_page_cached_source(cache, test_sstable, Data, std::move(geometry), offset, length, object.reader(),
            sstables::populate_disk_cache::yes);
}

static sstring read_to_end(data_source& src) {
    sstring result;
    while (auto buf = src.get().get()) {
        result += sstring(buf.get(), buf.size());
    }
    src.close().get();
    return result;
}

// A skip of up to max_read_through_skip bytes beyond what the request to the
// object store returned continues with the same request, and caches the
// pages it skipped.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_skip_up_to_limit) {
    constexpr uint64_t size = sstables::max_read_through_skip + 4 * 4096;
    fake_page_cache cache;
    fake_object object(size);
    auto geometry = make_shared<sstables::fixed_size_page_geometry>(size);

    auto src = cached_source(cache, object, geometry, 0, size);
    BOOST_REQUIRE_EQUAL(sstring(src.get().get().get(), 4096), object.bytes(0, 4096));
    src.skip(sstables::max_read_through_skip).get();
    auto pos = 4096 + sstables::max_read_through_skip;
    BOOST_REQUIRE_EQUAL(read_to_end(src), object.bytes(pos, size - pos));
    BOOST_REQUIRE(object.requests == std::vector<request>({{0, size}}));
    // Check that the skipped pages were cached.
    BOOST_REQUIRE_EQUAL(cache.data_page(4096), object.bytes(4096, 4096));
    BOOST_REQUIRE_EQUAL(cache.pages.size(), size / 4096);
}

// A longer skip closes the request to the object store, without reading or
// caching the pages it skipped, and the read continues with a new request.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_long_skip_uncached) {
    constexpr uint64_t size = sstables::max_read_through_skip + 4 * 4096;
    fake_page_cache cache;
    fake_object object(size);
    auto geometry = make_shared<sstables::fixed_size_page_geometry>(size);

    auto src = cached_source(cache, object, geometry, 0, size);
    BOOST_REQUIRE_EQUAL(sstring(src.get().get().get(), 4096), object.bytes(0, 4096));
    src.skip(sstables::max_read_through_skip + 4096).get();
    auto pos = 2 * 4096 + sstables::max_read_through_skip;
    BOOST_REQUIRE_EQUAL(read_to_end(src), object.bytes(pos, size - pos));
    BOOST_REQUIRE(object.requests == std::vector<request>({{0, size}, {pos, size - pos}}));
    // Check that the skipped pages were not cached.
    BOOST_REQUIRE_EQUAL(cache.data_page(4096), "");
    BOOST_REQUIRE_EQUAL(cache.data_page(pos - 4096), "");
    BOOST_REQUIRE_EQUAL(cache.pages.size(), 3);
}

// After a long skip, the read continues from the cache, so if the rest of
// the range is cached, it needs no new request.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_long_skip_to_cached) {
    constexpr uint64_t size = sstables::max_read_through_skip + 4 * 4096;
    fake_page_cache cache;
    fake_object object(size);
    auto geometry = make_shared<sstables::fixed_size_page_geometry>(size);
    auto pos = 2 * 4096 + sstables::max_read_through_skip;
    read_cached(cache, object, geometry, pos, size - pos);
    BOOST_REQUIRE_EQUAL(object.requests.size(), 1);

    cache.cursors = 0;
    auto src = cached_source(cache, object, geometry, 0, size);
    BOOST_REQUIRE_EQUAL(sstring(src.get().get().get(), 4096), object.bytes(0, 4096));
    // Check that the source closed its cursor at the first page, which
    // missed.
    BOOST_REQUIRE_EQUAL(cache.cursors, 1);
    BOOST_REQUIRE_EQUAL(cache.open_cursors, 0);
    src.skip(sstables::max_read_through_skip + 4096).get();
    BOOST_REQUIRE_EQUAL(read_to_end(src), object.bytes(pos, size - pos));
    // Check that only the first page needed a request.
    BOOST_REQUIRE(object.requests.back() == request(0, size));
    BOOST_REQUIRE_EQUAL(object.requests.size(), 2);
    // Check that the rest of the range was read with a new cursor, which the
    // source closed.
    BOOST_REQUIRE_EQUAL(cache.cursors, 2);
    BOOST_REQUIRE_EQUAL(cache.open_cursors, 0);
}

// skip(0) changes nothing.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_skip_zero) {
    fake_page_cache cache;
    fake_object object(10000);
    auto geometry = make_shared<sstables::fixed_size_page_geometry>(10000);

    auto src = cached_source(cache, object, geometry, 0, 10000);
    BOOST_REQUIRE_EQUAL(src.skip(0).get().size(), 0);
    BOOST_REQUIRE_EQUAL(read_to_end(src), object.bytes(0, 10000));
}

// A skip inside the first page, before anything was read, starts the read
// in the middle of that page, which is still read and cached whole.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_skip_within_page) {
    fake_page_cache cache;
    fake_object object(10000);
    auto geometry = make_shared<sstables::fixed_size_page_geometry>(10000);

    auto src = cached_source(cache, object, geometry, 0, 10000);
    src.skip(100).get();
    BOOST_REQUIRE_EQUAL(read_to_end(src), object.bytes(100, 9900));
    BOOST_REQUIRE(object.requests == std::vector<request>({{0, 10000}}));
    BOOST_REQUIRE_EQUAL(cache.data_page(0), object.bytes(0, 4096));
}

// A skip into the last page of a range which ends in the middle of a page
// returns only the requested part of that page.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_skip_into_last_page) {
    fake_page_cache cache;
    fake_object object(10 * 4096);
    auto geometry = make_shared<sstables::fixed_size_page_geometry>(10 * 4096);

    auto src = cached_source(cache, object, geometry, 0, 10000);
    src.skip(9000).get();
    BOOST_REQUIRE_EQUAL(read_to_end(src), object.bytes(9000, 1000));
    // Only the last page is read, extended to the end of the page.
    BOOST_REQUIRE(object.requests == std::vector<request>({{8192, 4096}}));
}

// A skip to exactly the end of the range leaves nothing to read, and needs
// no read from the cache and no request.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_skip_to_end) {
    fake_page_cache cache;
    fake_object object(10000);
    auto geometry = make_shared<sstables::fixed_size_page_geometry>(10000);

    auto src = cached_source(cache, object, geometry, 1000, 4000);
    src.skip(4000).get();
    BOOST_REQUIRE_EQUAL(read_to_end(src), "");
    BOOST_REQUIRE_EQUAL(cache.cursors, 0);
    BOOST_REQUIRE(object.requests.empty());
}

// A skip beyond the end of the range fails, like the default skip() of a
// data_source.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_skip_beyond_end) {
    fake_page_cache cache;
    fake_object object(10000);
    auto geometry = make_shared<sstables::fixed_size_page_geometry>(10000);

    auto src = cached_source(cache, object, geometry, 1000, 4000);
    BOOST_REQUIRE_THROW(src.skip(4001).get(), std::runtime_error);
    src.close().get();
}

// A skip from cached pages over pages which are not cached does not read the
// skipped pages: the request to the object store starts at the page where
// reading resumes.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_skip_over_uncached) {
    fake_page_cache cache;
    fake_object object(10 * 4096);
    auto geometry = make_shared<sstables::fixed_size_page_geometry>(10 * 4096);
    // Cache only the first two pages.
    read_cached(cache, object, geometry, 0, 2 * 4096);
    BOOST_REQUIRE_EQUAL(object.requests.size(), 1);

    auto src = cached_source(cache, object, geometry, 0, 10 * 4096);
    BOOST_REQUIRE_EQUAL(sstring(src.get().get().get(), 4096), object.bytes(0, 4096));
    src.skip(5 * 4096).get();
    BOOST_REQUIRE_EQUAL(read_to_end(src), object.bytes(6 * 4096, 4 * 4096));
    BOOST_REQUIRE(object.requests.back() == request(6 * 4096, 4 * 4096));
    // Check that the skipped pages were not cached.
    BOOST_REQUIRE_EQUAL(cache.data_page(2 * 4096), "");
    BOOST_REQUIRE_EQUAL(cache.data_page(5 * 4096), "");
}

// The pages of a compressed Data component are its compressed chunks, so
// the source caches whole chunks, which a later read of one chunk finds.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_compressed) {
    sstables::compression c;
    c.set_uncompressed_chunk_length(4096);
    auto writer = c.offsets.get_writer();
    for (uint64_t offset : {0, 1000, 2500, 2600}) {
        writer.push_back(offset);
    }
    c.set_compressed_file_length(4000);
    auto geometry = make_shared<sstables::compressed_page_geometry>(c);
    fake_page_cache cache;
    fake_object object(4000);

    // The compressed reader reads from the start of a chunk to the end of
    // the last chunk it needs.
    BOOST_REQUIRE_EQUAL(read_cached(cache, object, geometry, 1000, 3000), object.bytes(1000, 3000));
    BOOST_REQUIRE(object.requests == std::vector<request>({{1000, 3000}}));
    BOOST_REQUIRE_EQUAL(cache.pages.size(), 3);
    BOOST_REQUIRE_EQUAL(cache.data_page(1000), object.bytes(1000, 1500));
    BOOST_REQUIRE_EQUAL(cache.data_page(2500), object.bytes(2500, 100));
    BOOST_REQUIRE_EQUAL(cache.data_page(2600), object.bytes(2600, 1400));

    // Check that a later read of one chunk is served from the cache.
    BOOST_REQUIRE_EQUAL(read_cached(cache, object, geometry, 2500, 100), object.bytes(2500, 100));
    BOOST_REQUIRE_EQUAL(object.requests.size(), 1);
}

// A cached page whose size is not the size of the page cannot be right, so
// it is read again from the object store, and replaced in the cache.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_wrong_size_page) {
    fake_page_cache cache;
    fake_object object(10000);
    auto geometry = make_shared<sstables::fixed_size_page_geometry>(10000);
    read_cached(cache, object, geometry, 0, 100);
    cache.pages[{Data, 4096}] = sstring(100, 'x');

    BOOST_REQUIRE_EQUAL(read_cached(cache, object, geometry, 0, 10000), object.bytes(0, 10000));
    BOOST_REQUIRE(object.requests.back() == request(4096, 10000 - 4096));
    BOOST_REQUIRE_EQUAL(cache.data_page(4096), object.bytes(4096, 4096));
}

// An empty range is read without any read from the cache or request.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_empty_range) {
    fake_page_cache cache;
    fake_object object(10000);
    auto geometry = make_shared<sstables::fixed_size_page_geometry>(10000);

    BOOST_REQUIRE_EQUAL(read_cached(cache, object, geometry, 5000, 0), "");
    BOOST_REQUIRE_EQUAL(cache.cursors, 0);
    BOOST_REQUIRE(object.requests.empty());
}

// If the object store returns less data than the page geometry expects,
// the read fails rather than return or cache a partial page.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_object_too_short) {
    fake_page_cache cache;
    fake_object object(9000);
    auto geometry = make_shared<sstables::fixed_size_page_geometry>(10000);

    auto in = cached_stream(cache, object, geometry, 0, 10000);
    BOOST_REQUIRE_THROW(read_to_end(in), std::runtime_error);
    in.close().get();
    BOOST_REQUIRE_EQUAL(cache.data_page(8192), "");
}

// The codec of the framed chunks (see sstables::framed_chunk_codec) of the
// tests of the cache's pages of a compressed Data component of the `mu`
// format, which are its chunks.
static const auto test_codec = sstables::framed_chunk_codec::for_framed_chunks(4096);

// The size of an object of framed chunks with the given compressed lengths.
static uint64_t framed_object_size(const std::vector<uint64_t>& compressed_lens) {
    uint64_t size = 0;
    for (auto len : compressed_lens) {
        size += test_codec.extent(len);
    }
    return size;
}

// Writes the frames of chunks with the given compressed lengths in the
// object, of framed_object_size() of them - with the object's bytes as their
// compressed data, which the cache doesn't decompress - and returns the
// offsets where the chunks start, followed by the object's size.
static std::vector<uint64_t> write_framed_chunks(fake_object& object, const std::vector<uint64_t>& compressed_lens) {
    std::vector<uint64_t> starts{0};
    for (auto len : compressed_lens) {
        test_codec.write_frames(object.content.data() + starts.back(), len);
        starts.push_back(starts.back() + test_codec.extent(len));
    }
    BOOST_REQUIRE_EQUAL(starts.back(), object.content.size());
    return starts;
}

static const std::vector<uint64_t> test_compressed_lens{100, 3000, 50, 4000, 10};

// The pages of a compressed Data component of the `mu` format are its chunks,
// which the source finds as it reads them, from the start of its range, by
// their frames. A later read finds them in the cache.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_framed_chunks) {
    fake_object object(framed_object_size(test_compressed_lens));
    auto starts = write_framed_chunks(object, test_compressed_lens);
    auto size = starts.back();
    auto geometry = make_shared<sstables::framed_chunk_page_geometry>(size, test_codec);
    fake_page_cache cache;

    BOOST_REQUIRE_EQUAL(read_cached(cache, object, geometry, 0, size), object.bytes(0, size));
    BOOST_REQUIRE(object.requests == std::vector<request>({{0, size}}));
    // Check that each chunk was cached as a page.
    BOOST_REQUIRE_EQUAL(cache.pages.size(), test_compressed_lens.size());
    for (size_t i = 0; i < test_compressed_lens.size(); i++) {
        BOOST_REQUIRE_EQUAL(cache.data_page(starts[i]), object.bytes(starts[i], starts[i + 1] - starts[i]));
    }

    // Check that a later read, from the start of a chunk, is served from the
    // cache.
    BOOST_REQUIRE_EQUAL(read_cached(cache, object, geometry, starts[2], size - starts[2]), object.bytes(starts[2], size - starts[2]));
    BOOST_REQUIRE_EQUAL(object.requests.size(), 1);
}

// A range which ends inside a chunk is read up to its end - and the part of
// the chunk which it read isn't cached.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_framed_chunks_range_ends_in_chunk) {
    fake_object object(framed_object_size(test_compressed_lens));
    auto starts = write_framed_chunks(object, test_compressed_lens);
    auto geometry = make_shared<sstables::framed_chunk_page_geometry>(starts.back(), test_codec);
    fake_page_cache cache;

    auto end = starts[3] + 10;
    BOOST_REQUIRE_EQUAL(read_cached(cache, object, geometry, starts[1], end - starts[1]), object.bytes(starts[1], end - starts[1]));
    BOOST_REQUIRE(object.requests == std::vector<request>({{starts[1], end - starts[1]}}));
    // Check that only the whole chunks were cached.
    BOOST_REQUIRE_EQUAL(cache.pages.size(), 2);
    BOOST_REQUIRE_EQUAL(cache.data_page(starts[1]), object.bytes(starts[1], starts[2] - starts[1]));
    BOOST_REQUIRE_EQUAL(cache.data_page(starts[2]), object.bytes(starts[2], starts[3] - starts[2]));
}

// A skip to the start of a later chunk, after the source started a request,
// reads through the chunks it skipped, and caches them too.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_framed_chunks_skip) {
    fake_object object(framed_object_size(test_compressed_lens));
    auto starts = write_framed_chunks(object, test_compressed_lens);
    auto size = starts.back();
    auto geometry = make_shared<sstables::framed_chunk_page_geometry>(size, test_codec);
    fake_page_cache cache;

    auto in = cached_stream(cache, object, geometry, 0, size);
    BOOST_REQUIRE_EQUAL(sstring(in.read_exactly(starts[1]).get().get(), starts[1]), object.bytes(0, starts[1]));
    in.skip(starts[3] - starts[1]).get();
    BOOST_REQUIRE_EQUAL(read_to_end(in), object.bytes(starts[3], size - starts[3]));
    BOOST_REQUIRE_EQUAL(object.requests.size(), 1);
    BOOST_REQUIRE_EQUAL(cache.pages.size(), test_compressed_lens.size());
}

// A cached page which isn't a whole chunk can't be one of the component's
// chunks, so it is read again from the object store, and replaced.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_framed_chunks_partial_page) {
    fake_object object(framed_object_size(test_compressed_lens));
    auto starts = write_framed_chunks(object, test_compressed_lens);
    auto size = starts.back();
    auto geometry = make_shared<sstables::framed_chunk_page_geometry>(size, test_codec);
    fake_page_cache cache;
    cache.pages[{Data, starts[1]}] = object.bytes(starts[1], 100);

    BOOST_REQUIRE_EQUAL(read_cached(cache, object, geometry, starts[1], size - starts[1]), object.bytes(starts[1], size - starts[1]));
    BOOST_REQUIRE(object.requests == std::vector<request>({{starts[1], size - starts[1]}}));
    BOOST_REQUIRE_EQUAL(cache.data_page(starts[1]), object.bytes(starts[1], starts[2] - starts[1]));
}

// A source of the chunks of an object of framed chunks, as the reversed
// reads read them from the object store, which counts its reads.
class fake_chunk_source : public sstables::framed_chunk_source {
    fake_object& _object;
    int& _reads;
public:
    fake_chunk_source(fake_object& object, int& reads) : _object(object), _reads(reads) {}
    // With an extent hint, it returns the bytes up to the hint, which may
    // extend past the chunk, as a source which reads the file does.
    virtual future<raw_chunk> read_chunk(uint64_t chunk_start, uint64_t extent_hint, direction, uint64_t) override {
        _reads++;
        auto header = test_codec.decode_header(std::string_view(_object.content).substr(chunk_start));
        auto extent = extent_hint ? std::min<uint64_t>(extent_hint, _object.content.size() - chunk_start) : test_codec.extent(header.compressed_len);
        auto rest = _object.bytes(chunk_start + header.len, extent - header.len);
        co_return raw_chunk{header.compressed_len, temporary_buffer<char>(rest.data(), rest.size())};
    }
    virtual future<raw_previous_chunk> read_previous_chunk(uint64_t chunk_end) override {
        _reads++;
        auto footer = test_codec.decode_footer(std::string_view(_object.content).substr(0, chunk_end));
        auto extent = test_codec.extent(footer.compressed_len);
        auto front = _object.bytes(chunk_end - extent, extent - footer.len);
        co_return raw_previous_chunk{temporary_buffer<char>(front.data(), front.size()), footer.compressed_len};
    }
    virtual future<> close() override {
        co_return;
    }
};

// The source of the chunks of the reversed reads looks up each chunk in the
// cache - read backwards, by where it ends - and reads those which aren't
// cached from its inner source, and caches them, whole, as the forward reads
// do.
SEASTAR_THREAD_TEST_CASE(test_page_cached_chunk_source) {
    fake_object object(framed_object_size(test_compressed_lens));
    auto starts = write_framed_chunks(object, test_compressed_lens);
    auto chunk = [&] (size_t i) {
        return object.bytes(starts[i], starts[i + 1] - starts[i]);
    };
    using direction = sstables::framed_chunk_source::direction;
    tests::reader_concurrency_semaphore_wrapper semaphore;
    for (auto populate : {sstables::populate_disk_cache::yes, sstables::populate_disk_cache::no}) {
        fake_page_cache cache;
        int reads = 0;
        auto permit = semaphore.make_permit();
        auto source = sstables::make_page_cached_chunk_source(cache, test_sstable, test_codec, 0, starts.back(),
                std::make_unique<fake_chunk_source>(object, reads), populate, {}, permit);
        auto previous = source->read_previous_chunk(starts[3]).get();
        auto front = object.bytes(starts[2], starts[3] - starts[2] - test_codec.frame_len(test_compressed_lens[2]));
        BOOST_REQUIRE_EQUAL(sstring(previous.front.get(), previous.front.size()), front);
        BOOST_REQUIRE_EQUAL(previous.compressed_len, test_compressed_lens[2]);
        BOOST_REQUIRE_EQUAL(reads, 1);
        if (!populate) {
            // Check that a read which doesn't populate the cache caches
            // nothing.
            BOOST_REQUIRE(cache.pages.empty());
            source->close().get();
            continue;
        }
        // Check that the chunk was cached, whole, and that reading it again,
        // backwards or forwards, is served from the cache.
        BOOST_REQUIRE_EQUAL(cache.data_page(starts[2]), chunk(2));
        previous = source->read_previous_chunk(starts[3]).get();
        BOOST_REQUIRE_EQUAL(sstring(previous.front.get(), previous.front.size()), front);
        // Check that the permit tracks the memory of the chunk read from the
        // cache.
        BOOST_REQUIRE_EQUAL(permit.consumed_resources().memory, starts[3] - starts[2]);
        previous = {};
        BOOST_REQUIRE_EQUAL(permit.consumed_resources().memory, 0);
        auto next = source->read_chunk(starts[2], 0, direction::forward, starts.back()).get();
        auto header_len = test_codec.frame_len(test_compressed_lens[2]);
        BOOST_REQUIRE_EQUAL(sstring(next.rest.get(), next.rest.size()), object.bytes(starts[2] + header_len, starts[3] - starts[2] - header_len));
        BOOST_REQUIRE_EQUAL(next.compressed_len, test_compressed_lens[2]);
        BOOST_REQUIRE_EQUAL(reads, 1);
        BOOST_REQUIRE_EQUAL(cache.hits, 2);
        // Check that a chunk read forwards is cached too, and found by a
        // read backwards.
        source->read_chunk(starts[4], 0, direction::forward, starts.back()).get();
        BOOST_REQUIRE_EQUAL(cache.data_page(starts[4]), chunk(4));
        source->read_previous_chunk(starts[5]).get();
        BOOST_REQUIRE_EQUAL(reads, 2);
        // Check that a cached page which isn't a whole chunk is read again,
        // and replaced.
        cache.pages[{Data, starts[0]}] = chunk(0).substr(0, 50);
        source->read_previous_chunk(starts[1]).get();
        BOOST_REQUIRE_EQUAL(reads, 3);
        BOOST_REQUIRE_EQUAL(cache.data_page(starts[0]), chunk(0));
        source->close().get();
    }
}

// The source of chunks reads a run of cached chunks backwards with a single
// cursor of the cache, which keeps its position from chunk to chunk.
SEASTAR_THREAD_TEST_CASE(test_page_cached_chunk_source_backwards_with_one_cursor) {
    fake_object object(framed_object_size(test_compressed_lens));
    auto starts = write_framed_chunks(object, test_compressed_lens);
    fake_page_cache cache;
    for (size_t i = 0; i < test_compressed_lens.size(); i++) {
        cache.pages[{Data, starts[i]}] = object.bytes(starts[i], starts[i + 1] - starts[i]);
    }
    int reads = 0;
    tests::reader_concurrency_semaphore_wrapper semaphore;
    auto source = sstables::make_page_cached_chunk_source(cache, test_sstable, test_codec, 0, starts.back(),
            std::make_unique<fake_chunk_source>(object, reads), sstables::populate_disk_cache::yes, {}, semaphore.make_permit());
    for (size_t i = test_compressed_lens.size(); i > 0; i--) {
        auto previous = source->read_previous_chunk(starts[i]).get();
        BOOST_REQUIRE_EQUAL(previous.compressed_len, test_compressed_lens[i - 1]);
    }
    // Check that all the chunks were read from the cache, with one cursor.
    BOOST_REQUIRE_EQUAL(reads, 0);
    BOOST_REQUIRE_EQUAL(cache.backward_cursors, 1);
    source->close().get();
    BOOST_REQUIRE_EQUAL(cache.open_cursors, 0);
}

// A chunk which the inner source returns with the bytes after it - up to the
// extent hint, which bounds the chunk's end from above - is cached exactly.
SEASTAR_THREAD_TEST_CASE(test_page_cached_chunk_source_extent_hint) {
    fake_object object(framed_object_size(test_compressed_lens));
    auto starts = write_framed_chunks(object, test_compressed_lens);
    fake_page_cache cache;
    int reads = 0;
    tests::reader_concurrency_semaphore_wrapper semaphore;
    auto source = sstables::make_page_cached_chunk_source(cache, test_sstable, test_codec, 0, starts.back(),
            std::make_unique<fake_chunk_source>(object, reads), sstables::populate_disk_cache::yes, {}, semaphore.make_permit());
    using direction = sstables::framed_chunk_source::direction;
    auto header_len = test_codec.frame_len(test_compressed_lens[1]);
    auto chunk = source->read_chunk(starts[1], starts[3] - starts[1], direction::forward, starts.back()).get();
    // Check that the chunk's bytes are returned, with the bytes after it, and
    // that the chunk alone is cached.
    BOOST_REQUIRE_EQUAL(sstring(chunk.rest.get(), chunk.rest.size()), object.bytes(starts[1] + header_len, starts[3] - starts[1] - header_len));
    BOOST_REQUIRE_EQUAL(cache.pages.size(), 1);
    BOOST_REQUIRE_EQUAL(cache.data_page(starts[1]), object.bytes(starts[1], starts[2] - starts[1]));
    source->close().get();
}

// The source of chunks caches the chunks which it reads from its inner
// source with the timeout of its read's permit: their writes wait for memory
// only until then. A write which times out doesn't fail the read, nor count
// as an error, and the source stops caching chunks.
SEASTAR_THREAD_TEST_CASE(test_page_cached_chunk_source_put_timeout) {
    fake_object object(framed_object_size(test_compressed_lens));
    auto starts = write_framed_chunks(object, test_compressed_lens);
    fake_page_cache cache;
    int reads = 0;
    tests::reader_concurrency_semaphore_wrapper semaphore;
    auto permit = semaphore.make_permit();
    const auto timeout = db::timeout_clock::now() + std::chrono::hours(1);
    permit.set_timeout(timeout);
    auto source = sstables::make_page_cached_chunk_source(cache, test_sstable, test_codec, 0, starts.back(),
            std::make_unique<fake_chunk_source>(object, reads), sstables::populate_disk_cache::yes, {}, permit);
    using direction = sstables::framed_chunk_source::direction;
    // Check that the chunk is cached with the permit's timeout.
    source->read_chunk(starts[0], starts[1] - starts[0], direction::forward, starts.back()).get();
    BOOST_REQUIRE(cache.last_put_timeout == timeout);
    BOOST_REQUIRE_EQUAL(cache.puts, 1);
    // Check that a write which times out doesn't fail the read, nor count as
    // an error.
    cache.time_out_puts = true;
    source->read_chunk(starts[1], starts[2] - starts[1], direction::forward, starts.back()).get();
    BOOST_REQUIRE_EQUAL(cache.get_stats().write_errors, 0);
    // Check that the source then stops caching chunks.
    cache.last_put_timeout.reset();
    source->read_chunk(starts[2], starts[3] - starts[2], direction::forward, starts.back()).get();
    BOOST_REQUIRE(!cache.last_put_timeout);
    BOOST_REQUIRE_EQUAL(cache.pages.size(), 1);
    source->close().get();
}

// A failure to read the cache, or to write it, doesn't fail a read of the
// source of chunks: it reads the chunks from its inner source, as if they
// weren't cached.
SEASTAR_THREAD_TEST_CASE(test_page_cached_chunk_source_cache_fails) {
    fake_object object(framed_object_size(test_compressed_lens));
    auto starts = write_framed_chunks(object, test_compressed_lens);
    auto front = [&] (size_t i) {
        return object.bytes(starts[i], starts[i + 1] - starts[i] - test_codec.frame_len(test_compressed_lens[i]));
    };
    fake_page_cache cache;
    int reads = 0;
    tests::reader_concurrency_semaphore_wrapper semaphore;
    auto source = sstables::make_page_cached_chunk_source(cache, test_sstable, test_codec, 0, starts.back(),
            std::make_unique<fake_chunk_source>(object, reads), sstables::populate_disk_cache::yes, {}, semaphore.make_permit());
    // Check that a chunk is read when the cache can't be read, or written.
    cache.fail_gets = true;
    auto previous = source->read_previous_chunk(starts[3]).get();
    BOOST_REQUIRE_EQUAL(sstring(previous.front.get(), previous.front.size()), front(2));
    cache.fail_gets = false;
    cache.fail_puts = true;
    previous = source->read_previous_chunk(starts[2]).get();
    BOOST_REQUIRE_EQUAL(sstring(previous.front.get(), previous.front.size()), front(1));
    BOOST_REQUIRE_EQUAL(reads, 2);
    // Check that the chunk read while the cache couldn't be read was cached,
    // but after the failure to write the cache, the source doesn't write it.
    cache.fail_puts = false;
    source->read_previous_chunk(starts[1]).get();
    BOOST_REQUIRE_EQUAL(reads, 3);
    BOOST_REQUIRE_EQUAL(cache.pages.size(), 1);
    BOOST_REQUIRE_EQUAL(cache.data_page(starts[2]), object.bytes(starts[2], starts[3] - starts[2]));
    source->close().get();
}

// make_permit_tracked_source() tracks the memory of the buffers it returns in
// the given permit, as long as the buffers live, without waiting for memory.
SEASTAR_THREAD_TEST_CASE(test_permit_tracked_source) {
    tests::reader_concurrency_semaphore_wrapper semaphore;
    auto permit = semaphore.make_permit();
    std::vector<temporary_buffer<char>> bufs;
    bufs.emplace_back(1000);
    bufs.emplace_back(3000);
    auto src = sstables::make_permit_tracked_source(data_source(std::make_unique<util::memory_data_source>(std::move(bufs))), permit);
    auto memory = [&] { return permit.consumed_resources().memory; };
    BOOST_REQUIRE_EQUAL(memory(), 0);
    auto buf1 = src.get().get();
    BOOST_REQUIRE_EQUAL(buf1.size(), 1000);
    // Check that the permit tracks the returned buffer.
    BOOST_REQUIRE_EQUAL(memory(), 1000);
    auto buf2 = src.get().get();
    BOOST_REQUIRE_EQUAL(memory(), 4000);
    // Check that freeing a buffer releases its memory.
    buf1 = {};
    BOOST_REQUIRE_EQUAL(memory(), 3000);
    buf2 = {};
    BOOST_REQUIRE_EQUAL(memory(), 0);
    BOOST_REQUIRE(src.get().get().empty());
    src.close().get();
}

// A file on a fake object store, whose dma_read_bulk() is one request to read
// the object, like that of a file on S3. Only reading is supported.
class fake_object_file : public file_impl {
    fake_object& _object;
public:
    explicit fake_object_file(fake_object& object) : _object(object) {}

    virtual future<temporary_buffer<uint8_t>> dma_read_bulk(uint64_t offset, size_t range_size, io_intent*) override {
        _object.requests.emplace_back(offset, range_size);
        auto len = offset < _object.content.size() ? std::min<uint64_t>(range_size, _object.content.size() - offset) : 0;
        return make_ready_future<temporary_buffer<uint8_t>>(
                temporary_buffer<uint8_t>(reinterpret_cast<const uint8_t*>(_object.content.data()) + offset, len));
    }
    virtual future<uint64_t> size() override {
        return make_ready_future<uint64_t>(_object.content.size());
    }
    virtual future<> close() override {
        return make_ready_future<>();
    }
    virtual std::unique_ptr<file_handle_impl> dup() override {
        struct handle : public file_handle_impl {
            fake_object& object;
            explicit handle(fake_object& o) : object(o) {}
            virtual std::unique_ptr<file_handle_impl> clone() const override {
                return std::make_unique<handle>(object);
            }
            virtual shared_ptr<file_impl> to_file() && override {
                return make_shared<fake_object_file>(object);
            }
        };
        return std::make_unique<handle>(_object);
    }
    virtual future<size_t> read_dma(uint64_t, void*, size_t, io_intent*) override { unsupported(); }
    virtual future<size_t> read_dma(uint64_t, std::vector<iovec>, io_intent*) override { unsupported(); }
    virtual future<size_t> write_dma(uint64_t, const void*, size_t, io_intent*) override { unsupported(); }
    virtual future<size_t> write_dma(uint64_t, std::vector<iovec>, io_intent*) override { unsupported(); }
    virtual future<> flush() override { unsupported(); }
    virtual future<struct stat> stat() override { unsupported(); }
    virtual future<> truncate(uint64_t) override { unsupported(); }
    virtual future<> discard(uint64_t, uint64_t) override { unsupported(); }
    virtual future<> allocate(uint64_t, uint64_t) override { unsupported(); }
    virtual subscription<directory_entry> list_directory(std::function<future<> (directory_entry)>) override { unsupported(); }
private:
    [[noreturn]] static void unsupported() {
        throw std::logic_error("unsupported operation on fake_object_file");
    }
};

static file cached_file_of(shared_ptr<fake_page_cache> cache, fake_object& object,
        sstables::populate_disk_cache populate = sstables::populate_disk_cache::yes) {
    return sstables::make_page_cached_file(*cache, test_sstable, Rows, file(make_shared<fake_object_file>(object)), populate);
}

static sstring bulk_read(file& f, uint64_t offset, size_t size) {
    auto buf = f.dma_read_bulk<char>(offset, size).get();
    return sstring(buf.get(), buf.size());
}

// The first read of a page misses the cache, reads it with one request, and
// caches it; reading it again is served from the cache.
SEASTAR_THREAD_TEST_CASE(test_page_cached_file_miss_then_hit) {
    auto cache = make_shared<fake_page_cache>();
    fake_object object(10000);
    auto f = cached_file_of(cache, object);

    BOOST_REQUIRE_EQUAL(bulk_read(f, 4096, 4096), object.bytes(4096, 4096));
    BOOST_REQUIRE(object.requests == std::vector<request>({{4096, 4096}}));
    BOOST_REQUIRE_EQUAL(cache->pages.size(), 1);

    BOOST_REQUIRE_EQUAL(bulk_read(f, 4096, 4096), object.bytes(4096, 4096));
    BOOST_REQUIRE_EQUAL(object.requests.size(), 1);
    f.close().get();
}

// A file which must not populate the cache reads the pages which are cached,
// but doesn't add the pages it reads from the object store to the cache.
SEASTAR_THREAD_TEST_CASE(test_page_cached_file_no_populate) {
    auto cache = make_shared<fake_page_cache>();
    fake_object object(10000);
    auto f = cached_file_of(cache, object);
    auto f_no_populate = cached_file_of(cache, object, sstables::populate_disk_cache::no);

    // Check that a page read by the file which doesn't populate is not cached.
    BOOST_REQUIRE_EQUAL(bulk_read(f_no_populate, 0, 4096), object.bytes(0, 4096));
    BOOST_REQUIRE(object.requests == std::vector<request>({{0, 4096}}));
    BOOST_REQUIRE_EQUAL(cache->pages.size(), 0);

    // Check that a page cached by the other file is read from the cache.
    bulk_read(f, 4096, 4096);
    BOOST_REQUIRE_EQUAL(object.requests.size(), 2);
    BOOST_REQUIRE_EQUAL(bulk_read(f_no_populate, 4096, 4096), object.bytes(4096, 4096));
    BOOST_REQUIRE_EQUAL(object.requests.size(), 2);
    BOOST_REQUIRE_EQUAL(cache->pages.size(), 1);
    f.close().get();
    f_no_populate.close().get();
}

// A file reading through a cache which fails reads from the object store.
SEASTAR_THREAD_TEST_CASE(test_page_cached_file_cache_fails) {
    auto cache = make_shared<fake_page_cache>();
    fake_object object(10000);
    auto f = cached_file_of(cache, object);
    cache->fail_gets = true;
    cache->fail_puts = true;
    BOOST_REQUIRE_EQUAL(bulk_read(f, 4096, 4096), object.bytes(4096, 4096));
    BOOST_REQUIRE(object.requests == std::vector<request>({{4096, 4096}}));
    f.close().get();
}

// A read of several pages, e.g., with read-ahead, of which only the first is
// cached, reads the rest in a single request.
SEASTAR_THREAD_TEST_CASE(test_page_cached_file_several_pages) {
    auto cache = make_shared<fake_page_cache>();
    fake_object object(5 * 4096);
    auto f = cached_file_of(cache, object);
    bulk_read(f, 0, 4096);

    BOOST_REQUIRE_EQUAL(bulk_read(f, 0, 3 * 4096), object.bytes(0, 3 * 4096));
    BOOST_REQUIRE(object.requests.back() == request(4096, 2 * 4096));
    BOOST_REQUIRE_EQUAL(object.requests.size(), 2);
    BOOST_REQUIRE_EQUAL(cache->pages.size(), 3);
    f.close().get();
}

// A read beyond the end of the file returns only the bytes up to the end, or
// nothing - like any file - and only whole pages are read and cached.
SEASTAR_THREAD_TEST_CASE(test_page_cached_file_end_of_file) {
    auto cache = make_shared<fake_page_cache>();
    fake_object object(10000);
    auto f = cached_file_of(cache, object);

    // Check a read of a whole page which extends beyond the end of the file.
    BOOST_REQUIRE_EQUAL(bulk_read(f, 8192, 4096), object.bytes(8192, 1808));
    BOOST_REQUIRE(object.requests == std::vector<request>({{8192, 1808}}));
    // Check a read which starts at the end of the file.
    BOOST_REQUIRE_EQUAL(bulk_read(f, 10000, 4096), "");
    BOOST_REQUIRE_EQUAL(object.requests.size(), 1);
    f.close().get();
}

// read_dma(), into a buffer or into an iovec, reads through the cache too.
SEASTAR_THREAD_TEST_CASE(test_page_cached_file_read_dma) {
    auto cache = make_shared<fake_page_cache>();
    fake_object object(10000);
    auto f = cached_file_of(cache, object);

    std::vector<char> buf(100);
    BOOST_REQUIRE_EQUAL(f.dma_read(5000, buf.data(), buf.size()).get(), 100);
    BOOST_REQUIRE_EQUAL(sstring(buf.data(), buf.size()), object.bytes(5000, 100));
    BOOST_REQUIRE(object.requests == std::vector<request>({{4096, 4096}}));

    // Check that a read into an iovec of the same page is served from the cache.
    std::vector<char> buf1(50), buf2(70);
    std::vector<iovec> iov = {{buf1.data(), buf1.size()}, {buf2.data(), buf2.size()}};
    BOOST_REQUIRE_EQUAL(f.dma_read(6000, std::move(iov)).get(), 120);
    BOOST_REQUIRE_EQUAL(sstring(buf1.data(), buf1.size()), object.bytes(6000, 50));
    BOOST_REQUIRE_EQUAL(sstring(buf2.data(), buf2.size()), object.bytes(6050, 70));
    BOOST_REQUIRE_EQUAL(object.requests.size(), 1);
    f.close().get();
}

// A duplicate of the file, which resharding opens on other shards, reads the
// underlying file directly, without the cache.
SEASTAR_THREAD_TEST_CASE(test_page_cached_file_dup) {
    auto cache = make_shared<fake_page_cache>();
    fake_object object(10000);
    auto f = cached_file_of(cache, object);

    auto dup = f.dup().to_file();
    BOOST_REQUIRE_EQUAL(bulk_read(dup, 4096, 4096), object.bytes(4096, 4096));
    BOOST_REQUIRE(object.requests == std::vector<request>({{4096, 4096}}));
    BOOST_REQUIRE(cache->pages.empty());
    // Check that the duplication was counted as a bypass of the cache.
    BOOST_REQUIRE_EQUAL(cache->get_stats().dup_bypasses, 1);
    dup.close().get();
    f.close().get();
}

// Operations other than reads are forwarded to the underlying file.
SEASTAR_THREAD_TEST_CASE(test_page_cached_file_forwards_size) {
    auto cache = make_shared<fake_page_cache>();
    fake_object object(10000);
    auto f = cached_file_of(cache, object);

    BOOST_REQUIRE_EQUAL(f.size().get(), 10000);
    f.close().get();
}

// get_page_hits() returns the cached pages from an offset, with their sizes
// and last hits, and a copied_pages_writer caches a page with a given last
// hit.
SEASTAR_TEST_CASE(test_page_cache_get_page_hits) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        auto sst = new_sstable_id();
        auto copied_hit = db_clock::time_point(std::chrono::milliseconds(123456789));
        cache.put_page(sst, Data, 0, make_page('a')).get();
        cache.put_page(sst, Data, 4096, make_page('b', 100)).get();
        copy_pages(cache, sst, 8192, 1, 'c', copied_hit);
        copy_pages(cache, sst, 12288, 1, 'd', std::nullopt);
        cache.put_page(sst, Index, 0, make_page('e')).get();
        cache.get_pages(sst, Data, 0, 4096, 100, sstables::populate_disk_cache::yes).get();

        auto hits = cache.get_page_hits(sst, Data, 0, std::numeric_limits<int64_t>::max(), 100).get();
        BOOST_REQUIRE_EQUAL(hits.size(), 4);
        // Check that the offsets and sizes are those of the pages, of the
        // component asked for.
        BOOST_REQUIRE_EQUAL(hits[0].offset, 0);
        BOOST_REQUIRE_EQUAL(hits[0].size, 4096);
        BOOST_REQUIRE_EQUAL(hits[1].offset, 4096);
        BOOST_REQUIRE_EQUAL(hits[1].size, 100);
        BOOST_REQUIRE_EQUAL(hits[2].offset, 8192);
        BOOST_REQUIRE_EQUAL(hits[3].offset, 12288);
        // Check that the page which was hit has a last hit, that the page
        // which wasn't has none, and that the copied pages have the last
        // hits they were copied with.
        BOOST_REQUIRE(hits[0].last_hit);
        BOOST_REQUIRE(!hits[1].last_hit);
        BOOST_REQUIRE(hits[2].last_hit == copied_hit);
        BOOST_REQUIRE(!hits[3].last_hit);
        // Check that a copied page is cached like any other.
        check_pages(cache.get_pages(sst, Data, 8192, 8193, 100, no_hits).get(), {{8192, 'c'}});
        // Check that the pages are returned from "from", at most max_pages.
        hits = cache.get_page_hits(sst, Data, 4097, std::numeric_limits<int64_t>::max(), 1).get();
        BOOST_REQUIRE_EQUAL(hits.size(), 1);
        BOOST_REQUIRE_EQUAL(hits[0].offset, 8192);
        // Check that only the pages which start before "to" are returned.
        hits = cache.get_page_hits(sst, Data, 4096, 12288, 100).get();
        BOOST_REQUIRE_EQUAL(hits.size(), 2);
        BOOST_REQUIRE_EQUAL(hits[0].offset, 4096);
        BOOST_REQUIRE_EQUAL(hits[1].offset, 8192);
    });
}

// A read which populates the cache holds memory of the database's result
// memory limiter while it asks which pages are cached (with get_page_hits()),
// so the reads could hold all of that memory, and wait for each other
// forever, if get_page_hits() waited for it too.
SEASTAR_TEST_CASE(test_page_cache_get_page_hits_doesnt_wait_for_result_memory) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        auto sst = new_sstable_id();
        cache.put_page(sst, Data, 0, make_page('a')).get();
        // Hold all of the result memory, as reads would. The last reservation
        // waits for memory.
        auto& limiter = env.local_db().get_result_memory_limiter();
        std::deque<query::result_memory_accounter> held;
        auto reserve = [&] {
            return limiter.new_data_read(query::max_result_size(query::result_memory_limiter::minimum_result_size), query::short_read::no);
        };
        auto waiting = reserve();
        while (waiting.available()) {
            held.push_back(waiting.get());
            waiting = reserve();
        }

        // Check that get_page_hits() doesn't wait for the memory.
        auto hits = cache.get_page_hits(sst, Data, 0, std::numeric_limits<int64_t>::max(), 100);
        const bool done = eventually_true([&] { return hits.available(); });
        held.clear();
        waiting.get();
        BOOST_REQUIRE(done);
        BOOST_REQUIRE_EQUAL(hits.get().size(), 1);
    });
}

static const auto hit1 = db_clock::time_point(std::chrono::milliseconds(1000000));
static const auto hit2 = db_clock::time_point(std::chrono::milliseconds(2000000));

// The names of the files in the directory of one of the cache's tables.
static std::set<std::string> table_files(replica::table& table) {
    std::set<std::string> files;
    auto& dir = std::get<data_dictionary::storage_options::local>(table.get_storage_options().value).dir;
    for (const auto& entry : std::filesystem::directory_iterator(dir)) {
        if (entry.is_regular_file()) {
            files.insert(entry.path().filename().string());
        }
    }
    return files;
}

// A copied_pages_writer writes the pages which compaction and caching on
// flush copy to the cache directly to sstables of the cache's tables - one
// of pagecache and one of pagecache_hits - rather than through memtables
// (see "Copies without memtables" in docs/dev/object_storage_page_cache.md).
// The pages are cached only when it finishes; if it is closed before, none
// are, and its sstables are deleted.
SEASTAR_TEST_CASE(test_page_cache_copied_pages_writer) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        using cache_table = db::object_storage_page_cache_table;
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp(), unlimited(), remembered_hits());
        auto& pages_table = env.local_db().find_column_family(cache_table::SYSTEM_CACHE, cache_table::PAGECACHE);
        auto& hits_table = env.local_db().find_column_family(cache_table::SYSTEM_CACHE, cache_table::PAGECACHE_HITS);
        // The sstables are counted, so compactions mustn't merge them.
        pages_table.disable_auto_compaction().get();
        hits_table.disable_auto_compaction().get();
        auto memtable_partitions = [] (replica::table& table) {
            size_t partitions = 0;
            table.for_each_active_memtable([&] (replica::memtable& m) {
                partitions += m.partition_count();
            });
            return partitions;
        };
        auto pages_sstables = pages_table.sstables_count();
        auto hits_sstables = hits_table.sstables_count();
        auto pages_files = table_files(pages_table);
        auto hits_files = table_files(hits_table);
        auto sst = new_sstable_id();

        auto writer = cache.make_copied_pages_writer(sst, Data);
        BOOST_REQUIRE(writer);
        BOOST_REQUIRE(writer->put(0, make_page('a'), hit1).get());
        BOOST_REQUIRE(writer->put(4096, make_page('b'), std::nullopt).get());
        BOOST_REQUIRE(writer->put(8192, make_page('c', 100), hit2).get());
        // Check that the pages aren't cached before the writer finishes, but
        // are counted.
        BOOST_REQUIRE(cache.get_pages(sst, Data, 0, 1 << 20, 100, no_hits).get().empty());
        BOOST_REQUIRE(cache.get_page_hits(sst, Data, 0, std::numeric_limits<int64_t>::max(), 100).get().empty());
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), 2 * 4096 + 100);
        writer->finish().get();
        writer->close().get();
        // Check that the pages are cached, with their last hits.
        check_pages(cache.get_pages(sst, Data, 0, 1 << 20, 100, no_hits).get(), {{0, 'a'}, {4096, 'b'}, {8192, 'c', 100}});
        auto hits = cache.get_page_hits(sst, Data, 0, std::numeric_limits<int64_t>::max(), 100).get();
        BOOST_REQUIRE_EQUAL(hits.size(), 3);
        BOOST_REQUIRE(hits[0].last_hit == hit1);
        BOOST_REQUIRE(!hits[1].last_hit);
        BOOST_REQUIRE(hits[2].last_hit == hit2);
        BOOST_REQUIRE_EQUAL(hits[2].size, 100);
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), 2 * 4096 + 100);
        // Check that they were written to one new sstable of each table,
        // not to the memtables.
        BOOST_REQUIRE_EQUAL(pages_table.sstables_count(), pages_sstables + 1);
        BOOST_REQUIRE_EQUAL(hits_table.sstables_count(), hits_sstables + 1);
        BOOST_REQUIRE_EQUAL(memtable_partitions(pages_table), 0);
        BOOST_REQUIRE_EQUAL(memtable_partitions(hits_table), 0);

        // Check that the pages of a writer which is closed without finishing
        // aren't cached or counted, and that its sstables are deleted.
        pages_files = table_files(pages_table);
        hits_files = table_files(hits_table);
        writer = cache.make_copied_pages_writer(sst, Index);
        BOOST_REQUIRE(writer->put(0, make_page('d'), hit1).get());
        writer->close().get();
        BOOST_REQUIRE(cache.get_pages(sst, Index, 0, 1 << 20, 100, no_hits).get().empty());
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), 2 * 4096 + 100);
        BOOST_REQUIRE_EQUAL(pages_table.sstables_count(), pages_sstables + 1);
        BOOST_REQUIRE_EQUAL(hits_table.sstables_count(), hits_sstables + 1);
        BOOST_REQUIRE(table_files(pages_table) == pages_files);
        BOOST_REQUIRE(table_files(hits_table) == hits_files);

        // Check that a writer which writes no page adds no sstables.
        writer = cache.make_copied_pages_writer(sst, Index);
        writer->finish().get();
        writer->close().get();
        BOOST_REQUIRE_EQUAL(pages_table.sstables_count(), pages_sstables + 1);
        BOOST_REQUIRE_EQUAL(hits_table.sstables_count(), hits_sstables + 1);

#ifdef SCYLLA_ENABLE_ERROR_INJECTION
        // Check that when finishing fails after the sstables were written,
        // the pages aren't cached or counted, and the sstables are deleted.
        utils::get_local_injector().enable("object_storage_page_cache_copy_finish");
        writer = cache.make_copied_pages_writer(sst, Index);
        BOOST_REQUIRE(writer->put(0, make_page('e'), hit1).get());
        BOOST_REQUIRE_THROW(writer->finish().get(), std::runtime_error);
        utils::get_local_injector().disable("object_storage_page_cache_copy_finish");
        writer->close().get();
        BOOST_REQUIRE(cache.get_pages(sst, Index, 0, 1 << 20, 100, no_hits).get().empty());
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), 2 * 4096 + 100);
        BOOST_REQUIRE_EQUAL(pages_table.sstables_count(), pages_sstables + 1);
        BOOST_REQUIRE_EQUAL(hits_table.sstables_count(), hits_sstables + 1);
        BOOST_REQUIRE(table_files(pages_table) == pages_files);
        BOOST_REQUIRE(table_files(hits_table) == hits_files);
#endif
    });
}

static void check_hotness(sstables::page_cache_hotness h, bool hot, std::optional<db_clock::time_point> last_hit = std::nullopt) {
    BOOST_REQUIRE_EQUAL(h.hot, hot);
    BOOST_REQUIRE(h.last_hit == last_hit);
}

// page_cache_hot_ranges tells whether a range overlaps a hot range, with the
// latest last hit of those it overlaps.
BOOST_AUTO_TEST_CASE(test_page_cache_hot_ranges) {
    sstables::page_cache_hot_ranges ranges;
    ranges.add(0, 4096, hit1);
    ranges.add(4096, 8192, hit1);
    ranges.add(12288, 16384, std::nullopt);
    ranges.add(16384, 20480, hit2);
    // Check a range inside a hot range. The ranges are asked about in
    // increasing order, as hotness() requires.
    check_hotness(ranges.hotness(100, 200), true, hit1);
    // Check that a range overlapping several hot ranges has the latest of
    // their last hits.
    check_hotness(ranges.hotness(8000, 13000), true, hit1);
    // Check a range between hot ranges, and that a range never hit counts
    // as hot.
    check_hotness(ranges.hotness(8192, 12288), false);
    check_hotness(ranges.hotness(12288, 12289), true);
    check_hotness(ranges.hotness(16000, 17000), true, hit2);
    check_hotness(ranges.hotness(20480, 30000), false);
    // Check that a range is decided only up to where the writer says.
    ranges.set_decided_until(50000);
    BOOST_REQUIRE(ranges.decided(50000));
    BOOST_REQUIRE(!ranges.decided(50001));
    ranges.set_all_decided();
    BOOST_REQUIRE(ranges.decided(1000000));
}

static schema_ptr compaction_test_schema() {
    return schema_builder(this_smp_shard_count(), "ks", "cf")
            .with_column("pk", int32_type, column_kind::partition_key)
            .with_column("ck", int32_type, column_kind::clustering_key)
            .with_column("v", int32_type)
            .build();
}

// n partition keys, in the order of their tokens.
static std::vector<dht::decorated_key> sorted_keys(const schema& s, int n) {
    std::vector<dht::decorated_key> keys;
    for (int i = 0; i < n; i++) {
        keys.push_back(dht::decorate_key(s, partition_key::from_singular(s, i)));
    }
    std::ranges::sort(keys, [&] (const dht::decorated_key& a, const dht::decorated_key& b) {
        return a.tri_compare(s, b) < 0;
    });
    return keys;
}

static position_in_partition row(const schema& s, int ck) {
    return position_in_partition::for_key(clustering_key::from_singular(s, ck));
}

// A compression whose chunks have the given (uncompressed) length, which
// sets the size of the pages of an output's Data component.
static sstables::compression chunks_of(unsigned length) {
    sstables::compression c;
    c.set_uncompressed_chunk_length(length);
    return c;
}

// A compaction finds which fragments of its inputs were cached, and copies
// the pages of its output which hold them.
SEASTAR_THREAD_TEST_CASE(test_page_cache_compaction_copies_hot_pages) {
    auto s = compaction_test_schema();
    auto keys = sorted_keys(*s, 4);
    fake_page_cache cache;
    // The input's Data component is uncompressed, so it is cached in 4 KiB
    // pages: the page at 4096 was hit, and the one at 12288 was cached but
    // never hit.
    cache.put_page_with_hit(test_sstable, Data, 4096, make_page('a'), hit1).get();
    cache.put_page_with_hit(test_sstable, Data, 12288, make_page('b'), std::nullopt).get();
    auto compaction = make_lw_shared<sstables::page_cache_compaction>(cache, s);
    auto& input = compaction->add_input(test_sstable, nullptr, false);
    // Another input, with nothing cached.
    auto& other = compaction->add_input(new_sstable_id(), nullptr, false);
    // The output's Data pages have 1000 bytes.
    auto output = compaction->make_output(new_sstable_id());
    auto chunks = chunks_of(1000);
    output->set_data_compression(&chunks);

    // The reader reads the inputs in two buffers, and then their fragments.
    input.on_read(0, 10000).get();
    input.on_read(10000, 20000).get();
    other.on_read(0, 20000).get();
    auto start = position_in_partition::for_partition_start();
    auto end = position_in_partition::after_all_clustered_rows();
    input.on_fragment(keys[0], start, 0);
    input.on_fragment(keys[0], row(*s, 1), 1000);
    input.on_fragment(keys[0], row(*s, 3), 5000);
    input.on_fragment(keys[0], row(*s, 5), 7000);
    input.on_fragment(keys[0], end, 8200);
    input.on_fragment(keys[1], start, 8300);
    input.on_fragment(keys[1], row(*s, 1), 13000);
    input.on_fragment(keys[1], end, 17000);
    other.on_fragment(keys[0], start, 0);
    other.on_fragment(keys[0], row(*s, 4), 100);
    other.on_fragment(keys[0], end, 200);
    other.on_fragment(keys[2], start, 300);
    other.on_fragment(keys[2], end, 400);
    other.on_fragment(keys[3], start, 500);
    other.on_fragment(keys[3], end, 600);

    // The output writes the merged fragments, at its own offsets.
    output->on_data_fragment(keys[0], start, 0);
    output->on_data_fragment(keys[0], row(*s, 1), 1000);
    output->on_data_fragment(keys[0], row(*s, 3), 1500);
    output->on_data_fragment(keys[0], row(*s, 4), 2000);
    output->on_data_fragment(keys[0], row(*s, 5), 2500);
    output->on_data_fragment(keys[0], end, 2900);
    output->on_data_fragment(keys[1], start, 3000);
    output->on_data_fragment(keys[1], row(*s, 1), 3500);
    output->on_data_fragment(keys[1], end, 3900);
    output->on_data_fragment(keys[2], start, 4000);
    output->on_data_fragment(keys[2], end, 4100);
    output->on_data_fragment(keys[3], start, 5000);
    output->on_data_fragment(keys[3], end, 5100);
    output->on_data_end(6000);

    auto& hot = *output->hot_ranges(Data);
    BOOST_REQUIRE(hot.decided(6000));
    // Check that the pages of the first partition - which has no row
    // index, so a read of its rows reads it from its start - are copied,
    // with the hit of the cached page, because they hold rows which the
    // input had in a cached page (and a row of the other input among them).
    check_hotness(hot.hotness(0, 1000), true, hit1);
    check_hotness(hot.hotness(1000, 2000), true, hit1);
    check_hotness(hot.hotness(2000, 3000), true, hit1);
    // Check that the second partition's page is copied, for its row which
    // was cached but never hit - and also has the hit of the start of this
    // page, which a read of the first partition's last row parses.
    check_hotness(hot.hotness(3000, 4000), true, hit1);
    // Check that so is the page after the second partition, without a hit,
    // and that the page with only a partition which wasn't cached isn't.
    check_hotness(hot.hotness(4000, 5000), true);
    check_hotness(hot.hotness(5000, 6000), false);
    // Check that the pages' hits were fetched with one query per input.
    BOOST_REQUIRE_EQUAL(cache.reads, 2);
}

// A partition with a row index is read by blocks: forward reads read from
// the start of a row's block, and reversed reads read the whole block. So
// all of a block with hot data in a copied page is copied - with the start
// of the next row, which a forward read of its last row parses, and the row
// before it, which a reversed read of its first row parses - and the
// block's entry in the row index is hot.
SEASTAR_THREAD_TEST_CASE(test_page_cache_compaction_copies_blocks) {
    auto s = compaction_test_schema();
    auto keys = sorted_keys(*s, 1);
    auto start = position_in_partition::for_partition_start();
    fake_page_cache cache;
    cache.put_page_with_hit(test_sstable, Data, 0, make_page('a'), hit1).get();
    auto compaction = make_lw_shared<sstables::page_cache_compaction>(cache, s);
    auto& input = compaction->add_input(test_sstable, nullptr, false);
    input.on_read(0, 4096).get();
    input.on_fragment(keys[0], row(*s, 21), 10);
    input.on_fragment(keys[0], row(*s, 32), 20);
    auto output = compaction->make_output(new_sstable_id());
    auto chunks = chunks_of(1000);
    output->set_data_compression(&chunks);
    // The partition's blocks start at 0 (A, from the partition's start),
    // 2000 (B), 4000 (C) and 4500 (D). The hot rows are B's last row,
    // ending at the end of a page, and C's last row, in a page which D
    // ends. The writer reports each block when it writes its first row.
    std::vector<uint32_t> block_marks;
    uint32_t partition_mark = 0;
    output->set_block_mark_receiver([&] (uint32_t mark) { block_marks.push_back(mark); });
    output->on_data_fragment(keys[0], start, 0);
    output->on_data_fragment(keys[0], row(*s, 1), 100);
    output->on_row_index_block(100);
    output->on_data_fragment(keys[0], row(*s, 19), 1900);
    output->on_data_fragment(keys[0], row(*s, 20), 2000);
    output->on_row_index_block(2000);
    output->on_data_fragment(keys[0], row(*s, 21), 3700);
    output->on_data_fragment(keys[0], row(*s, 30), 4000);
    output->on_row_index_block(4000);
    output->on_data_fragment(keys[0], row(*s, 32), 4400);
    output->on_data_fragment(keys[0], row(*s, 40), 4500);
    output->on_row_index_block(4500);
    output->on_data_fragment(keys[0], position_in_partition::after_all_clustered_rows(), 6900);
    output->on_partition_end(7000, [&] (uint32_t mark, uint64_t blocks) {
        partition_mark = mark;
        // Check that the partition's mark comes after its blocks' marks.
        BOOST_REQUIRE_EQUAL(blocks, block_marks.size());
    });
    output->on_data_end(7000);
    auto& hot = *output->hot_ranges(Data);
    // Check that blocks B and C are copied, with the page before B, which
    // has the row before B, and the page after it, which has the start of
    // C's first row - and that the rest of A and D aren't.
    check_hotness(hot.hotness(0, 1000), false);
    check_hotness(hot.hotness(1000, 5000), true, hit1);
    check_hotness(hot.hotness(5000, 7000), false);
    // Check that the partition is hot, and so are blocks B and C.
    using output_type = sstables::page_cache_compaction_output;
    check_hotness(output_type::hotness_of_mark(partition_mark), true, hit1);
    BOOST_REQUIRE_EQUAL(block_marks.size(), 4);
    check_hotness(output_type::hotness_of_mark(block_marks[0]), false);
    check_hotness(output_type::hotness_of_mark(block_marks[1]), true, hit1);
    check_hotness(output_type::hotness_of_mark(block_marks[2]), true, hit1);
    check_hotness(output_type::hotness_of_mark(block_marks[3]), false);
}

// A block whose only hot row is its first row is copied, and its entry in the
// row index is hot: the writer tells that the row starts a new block only
// after it tells the row, whose hotness is the new block's.
SEASTAR_THREAD_TEST_CASE(test_page_cache_compaction_copies_block_of_hot_first_row) {
    auto s = compaction_test_schema();
    auto keys = sorted_keys(*s, 1);
    auto start = position_in_partition::for_partition_start();
    fake_page_cache cache;
    cache.put_page_with_hit(test_sstable, Data, 0, make_page('a'), hit1).get();
    auto compaction = make_lw_shared<sstables::page_cache_compaction>(cache, s);
    auto& input = compaction->add_input(test_sstable, nullptr, false);
    input.on_read(0, 4096).get();
    input.on_fragment(keys[0], row(*s, 30), 10);
    auto output = compaction->make_output(new_sstable_id());
    auto chunks = chunks_of(1000);
    output->set_data_compression(&chunks);
    // The blocks of test_page_cache_compaction_copies_blocks - but only C's
    // first row, at 4000, is hot.
    std::vector<uint32_t> block_marks;
    uint32_t partition_mark = 0;
    output->set_block_mark_receiver([&] (uint32_t mark) { block_marks.push_back(mark); });
    output->on_data_fragment(keys[0], start, 0);
    output->on_data_fragment(keys[0], row(*s, 1), 100);
    output->on_row_index_block(100);
    output->on_data_fragment(keys[0], row(*s, 19), 1900);
    output->on_data_fragment(keys[0], row(*s, 20), 2000);
    output->on_row_index_block(2000);
    output->on_data_fragment(keys[0], row(*s, 21), 3700);
    output->on_data_fragment(keys[0], row(*s, 30), 4000);
    output->on_row_index_block(4000);
    output->on_data_fragment(keys[0], row(*s, 32), 4400);
    output->on_data_fragment(keys[0], row(*s, 40), 4500);
    output->on_row_index_block(4500);
    output->on_data_fragment(keys[0], position_in_partition::after_all_clustered_rows(), 6900);
    output->on_partition_end(7000, [&] (uint32_t mark, uint64_t blocks) {
        partition_mark = mark;
        // Check that the partition's mark comes after its blocks' marks.
        BOOST_REQUIRE_EQUAL(blocks, block_marks.size());
    });
    output->on_data_end(7000);
    auto& hot = *output->hot_ranges(Data);
    // Check that block C is copied, with the row before it, and that B and
    // D aren't.
    check_hotness(hot.hotness(0, 3000), false);
    check_hotness(hot.hotness(3000, 5000), true, hit1);
    check_hotness(hot.hotness(5000, 7000), false);
    // Check that the partition is hot, and so is block C, but not B.
    using output_type = sstables::page_cache_compaction_output;
    check_hotness(output_type::hotness_of_mark(partition_mark), true, hit1);
    BOOST_REQUIRE_EQUAL(block_marks.size(), 4);
    check_hotness(output_type::hotness_of_mark(block_marks[0]), false);
    check_hotness(output_type::hotness_of_mark(block_marks[1]), false);
    check_hotness(output_type::hotness_of_mark(block_marks[2]), true, hit1);
    check_hotness(output_type::hotness_of_mark(block_marks[3]), false);
}

// The marks of a partition's blocks are decided as the partition is written -
// at the end of the page in which each block ends - not when the partition
// ends, so the blocks of a large partition don't accumulate, in the output,
// or in the writer, which waits for their marks to write the row index.
SEASTAR_THREAD_TEST_CASE(test_page_cache_compaction_decides_blocks_before_partition_end) {
    auto s = compaction_test_schema();
    auto keys = sorted_keys(*s, 1);
    fake_page_cache cache;
    auto compaction = make_lw_shared<sstables::page_cache_compaction>(cache, s);
    auto output = compaction->make_output(new_sstable_id());
    auto chunks = chunks_of(1000);
    output->set_data_compression(&chunks);
    uint64_t marks = 0;
    output->set_block_mark_receiver([&] (uint32_t) { marks++; });
    // A partition of 1000 rows of 100 bytes, each in a block of its own - in
    // pages of 1000 bytes.
    const uint64_t rows = 1000;
    output->on_data_fragment(keys[0], position_in_partition::for_partition_start(), 0);
    for (uint64_t i = 0; i < rows; i++) {
        output->on_data_fragment(keys[0], row(*s, int(i)), 100 + i * 100);
        output->on_row_index_block(100 + i * 100);
        // Check that the blocks which ended before the last page are decided.
        BOOST_REQUIRE_GE(marks + 20, i);
    }
    output->on_data_fragment(keys[0], position_in_partition::after_all_clustered_rows(), 100 + rows * 100);
    uint64_t partition_blocks = 0;
    output->on_partition_end(100 + rows * 100, [&] (uint32_t, uint64_t blocks) { partition_blocks = blocks; });
    output->on_data_end(100 + rows * 100);
    // Check that the marks of all the blocks were received, and that the
    // partition's mark counts them.
    BOOST_REQUIRE_EQUAL(marks, rows);
    BOOST_REQUIRE_EQUAL(partition_blocks, rows);
}

// Data which was cached in several inputs gets the latest of their last
// hits, in the Data and in the index.
SEASTAR_THREAD_TEST_CASE(test_page_cache_compaction_merges_hits) {
    auto s = compaction_test_schema();
    auto keys = sorted_keys(*s, 1);
    auto start = position_in_partition::for_partition_start();
    auto end = position_in_partition::after_all_clustered_rows();
    fake_page_cache cache;
    auto compaction = make_lw_shared<sstables::page_cache_compaction>(cache, s);
    // Three inputs have the same rows in a cached page, last hit at
    // different times, or never.
    for (auto hit : {std::optional(hit1), std::optional(hit2), std::optional<db_clock::time_point>()}) {
        auto sst = new_sstable_id();
        cache.other_sstables_hits[sst][0] = hit;
        auto& input = compaction->add_input(sst, nullptr, false);
        input.on_read(0, 4096).get();
        input.on_fragment(keys[0], start, 0);
        input.on_fragment(keys[0], row(*s, 1), 100);
        input.on_fragment(keys[0], end, 200);
    }
    // Check that the output copies the page with the latest hit, and marks
    // the partition with it.
    auto output = compaction->make_output(new_sstable_id());
    uint32_t partition_mark = 0;
    output->on_data_fragment(keys[0], start, 0);
    output->on_data_fragment(keys[0], row(*s, 1), 100);
    output->on_data_fragment(keys[0], end, 200);
    output->on_partition_end(300, [&] (uint32_t mark, uint64_t) { partition_mark = mark; });
    output->on_data_end(300);
    check_hotness(output->hot_ranges(Data)->hotness(0, 300), true, hit2);
    check_hotness(sstables::page_cache_compaction_output::hotness_of_mark(partition_mark), true, hit2);
}

// A page of an output is copied only if enough of its data is hot: a row
// which an input had cached, among many which it didn't - as when a cached
// page of a small sstable, with rows of many keys, is merged into a large
// sstable - doesn't make its page hot.
SEASTAR_THREAD_TEST_CASE(test_page_cache_compaction_copies_mostly_hot_pages) {
    auto s = compaction_test_schema();
    auto keys = sorted_keys(*s, 2);
    auto start = position_in_partition::for_partition_start();
    auto end = position_in_partition::after_all_clustered_rows();
    fake_page_cache cache;
    cache.put_page_with_hit(test_sstable, Data, 0, make_page('a'), hit1).get();
    auto compaction = make_lw_shared<sstables::page_cache_compaction>(cache, s);
    auto& input = compaction->add_input(test_sstable, nullptr, false);
    input.on_read(0, 4096).get();
    input.on_fragment(keys[0], row(*s, 1), 10);
    input.on_fragment(keys[1], row(*s, 3), 20);
    // The output's pages have 1600 bytes, and each holds a partition with
    // one hot row between rows which no input had cached: 99 bytes in the
    // first page, one less than a 16th of it, and 100 in the second.
    static_assert(sstables::page_cache_compaction_output::min_hot_fraction_denominator == 16);
    auto output = compaction->make_output(new_sstable_id());
    auto chunks = chunks_of(1600);
    output->set_data_compression(&chunks);
    output->on_data_fragment(keys[0], start, 0);
    output->on_data_fragment(keys[0], row(*s, 1), 100);
    output->on_data_fragment(keys[0], row(*s, 2), 199);
    output->on_data_fragment(keys[0], end, 1599);
    output->on_data_fragment(keys[1], start, 1600);
    output->on_data_fragment(keys[1], row(*s, 3), 1650);
    output->on_data_fragment(keys[1], row(*s, 4), 1750);
    output->on_data_fragment(keys[1], end, 3199);
    output->on_data_end(3200);
    auto& hot = *output->hot_ranges(Data);
    check_hotness(hot.hotness(0, 1600), false);
    check_hotness(hot.hotness(1600, 3200), true, hit1);
}

// The cached pages of a compressed input are its compressed chunks, unless a
// file I/O extension made it cached in 4 KiB pages.
SEASTAR_THREAD_TEST_CASE(test_page_cache_compaction_compressed_input) {
    auto s = compaction_test_schema();
    auto keys = sorted_keys(*s, 1);
    auto start = position_in_partition::for_partition_start();
    sstables::compression c;
    c.set_uncompressed_chunk_length(4096);
    auto writer = c.offsets.get_writer();
    for (uint64_t offset : {0, 1000, 2500, 2600}) {
        writer.push_back(offset);
    }
    c.set_compressed_file_length(4000);
    {
        fake_page_cache cache;
        // The second chunk is cached.
        cache.put_page_with_hit(test_sstable, Data, 1000, make_page('a', 1500), hit1).get();
        auto compaction = make_lw_shared<sstables::page_cache_compaction>(cache, s);
        auto& input = compaction->add_input(test_sstable, &c, false);
        input.on_read(0, 16384).get();
        // Check that only the data of the second chunk is hot.
        input.on_fragment(keys[0], start, 4000);
        check_hotness(compaction->hotness_at(keys[0], start), false);
        input.on_fragment(keys[0], row(*s, 1), 5000);
        check_hotness(compaction->hotness_at(keys[0], row(*s, 1)), true, hit1);
        input.on_fragment(keys[0], row(*s, 2), 9000);
        check_hotness(compaction->hotness_at(keys[0], row(*s, 2)), false);
    }
    {
        fake_page_cache cache;
        // The first 4 KiB of the stored chunks are cached, which holds all
        // of them.
        cache.put_page_with_hit(test_sstable, Data, 0, make_page('a', 4000), hit2).get();
        auto compaction = make_lw_shared<sstables::page_cache_compaction>(cache, s);
        auto& input = compaction->add_input(test_sstable, &c, true);
        input.on_read(0, 16384).get();
        // Check that the data of the last chunk is hot.
        input.on_fragment(keys[0], start, 13000);
        check_hotness(compaction->hotness_at(keys[0], start), true, hit2);
    }
}

// The Index of a "me" sstable is copied by the intervals between the
// Summary's entries, which is how it is read: an interval is hot if any of
// its partitions is hot, and so is the next interval, if the last partition
// of an interval is hot. A partition is hot if its hot data is in pages
// which are copied - which may be decided only after the partition ends, and
// the partitions are added to the index of a BTI sstable when it is.
SEASTAR_THREAD_TEST_CASE(test_page_cache_compaction_index_intervals) {
    auto s = compaction_test_schema();
    auto keys = sorted_keys(*s, 5);
    auto start = position_in_partition::for_partition_start();
    auto end = position_in_partition::after_all_clustered_rows();
    fake_page_cache cache;
    cache.put_page_with_hit(test_sstable, Data, 4096, make_page('a'), hit1).get();
    auto compaction = make_lw_shared<sstables::page_cache_compaction>(cache, s);
    auto& input = compaction->add_input(test_sstable, nullptr, false);
    input.on_read(0, 10000).get();
    // Only the second partition is in the cached page.
    std::vector<uint64_t> input_offsets = {0, 4096, 9000, 9200, 9400};
    for (int i = 0; i < 5; i++) {
        input.on_fragment(keys[i], start, input_offsets[i]);
        input.on_fragment(keys[i], end, input_offsets[i] + 50);
    }
    // The output's Data has a single page, of 4 KiB.
    auto output = compaction->make_output(new_sstable_id());
    auto& index = *output->hot_ranges(Index);
    // The writer writes the partitions, starting an interval of the Index
    // at the first, third and fourth.
    std::vector<std::optional<uint64_t>> intervals = {0, std::nullopt, 100, 200, std::nullopt};
    std::vector<std::pair<int, uint32_t>> added;
    for (int i = 0; i < 5; i++) {
        output->on_data_fragment(keys[i], start, i * 100);
        if (intervals[i]) {
            output->on_index_interval(*intervals[i]);
        }
        output->on_data_fragment(keys[i], end, i * 100 + 50);
        output->on_partition_end(i * 100 + 100, [&added, i] (uint32_t mark, uint64_t) { added.emplace_back(i, mark); });
    }
    // Check that only the first partition was decided - the page which
    // holds the partitions isn't, and may copy the hot partition, which
    // the following ones wait for - and that no interval is decided.
    BOOST_REQUIRE_EQUAL(added.size(), 1);
    BOOST_REQUIRE(!index.decided(1));
    output->on_data_end(500);
    output->on_index_end(300);
    BOOST_REQUIRE(index.decided(1000));
    // Check that the partitions were added in order, and only the hot one
    // with a mark.
    BOOST_REQUIRE_EQUAL(added.size(), 5);
    for (int i = 0; i < 5; i++) {
        BOOST_REQUIRE_EQUAL(added[i].first, i);
        check_hotness(sstables::page_cache_compaction_output::hotness_of_mark(added[i].second), i == 1, i == 1 ? std::optional(hit1) : std::nullopt);
    }
    // Check that the first interval, with the hot partition, is hot; that
    // the second is hot, because the hot partition was the first interval's
    // last; and that the third isn't.
    check_hotness(index.hotness(0, 100), true, hit1);
    check_hotness(index.hotness(100, 200), true, hit1);
    check_hotness(index.hotness(200, 300), false);
}

// The writers of the tries of BTI sstables mark the keys whose data is hot,
// with marks which encode the hotness, and the larger of two marks is that
// of their merged hotness. The output finds the pages of the nodes which
// lead to marked keys, and the headers of hot partitions in Rows.
SEASTAR_THREAD_TEST_CASE(test_page_cache_compaction_trie_marks) {
    using output_type = sstables::page_cache_compaction_output;
    // Check that marks encode the hotness, and are ordered as merged.
    auto cold = sstables::page_cache_hotness{};
    auto never_hit = sstables::page_cache_hotness{true, std::nullopt};
    auto hit = sstables::page_cache_hotness{true, hit1};
    auto later_hit = sstables::page_cache_hotness{true, hit2};
    BOOST_REQUIRE_EQUAL(output_type::mark(cold), 0);
    for (const auto& h : {cold, never_hit, hit, later_hit}) {
        BOOST_REQUIRE(output_type::hotness_of_mark(output_type::mark(h)) == h);
    }
    BOOST_REQUIRE_LT(output_type::mark(never_hit), output_type::mark(hit));
    BOOST_REQUIRE_LT(output_type::mark(hit), output_type::mark(later_hit));

    fake_page_cache cache;
    auto output = make_lw_shared<sstables::page_cache_compaction>(cache, compaction_test_schema())->make_output(new_sstable_id());
    // Check that a marked node makes its page hot.
    output->on_trie_node(Partitions, 5000, output_type::mark(hit));
    check_hotness(output->hot_ranges(Partitions)->hotness(4096, 8192), true, hit1);
    check_hotness(output->hot_ranges(Partitions)->hotness(8192, 12288), false);
    // Check that a Rows entry is undecided while it is written, and that the
    // header of a partition which isn't hot isn't hot.
    auto& rows = *output->hot_ranges(Rows);
    output->on_rows_entry_start(100);
    BOOST_REQUIRE(!rows.decided(101));
    output->on_rows_entry_end(200, 300, 0);
    BOOST_REQUIRE(rows.decided(1000));
    check_hotness(rows.hotness(0, 1000), false);
}

// A failure to look up the cache makes compaction find nothing hot, but
// doesn't fail it.
SEASTAR_THREAD_TEST_CASE(test_page_cache_compaction_lookup_failure) {
    auto s = compaction_test_schema();
    auto keys = sorted_keys(*s, 1);
    fake_page_cache cache;
    cache.put_page_with_hit(test_sstable, Data, 0, make_page('a'), hit1).get();
    cache.fail_gets = true;
    auto compaction = make_lw_shared<sstables::page_cache_compaction>(cache, s);
    auto& input = compaction->add_input(test_sstable, nullptr, false);
    input.on_read(0, 4096).get();
    input.on_fragment(keys[0], position_in_partition::for_partition_start(), 0);
    check_hotness(compaction->hotness_at(keys[0], position_in_partition::for_partition_start()), false);
    BOOST_REQUIRE_EQUAL(cache.get_stats().compaction_errors, 1);
}

// A compaction whose inputs have no Data page cached has nothing to copy, so
// it doesn't track its inputs and outputs at all.
SEASTAR_THREAD_TEST_CASE(test_page_cache_compaction_start) {
    auto s = compaction_test_schema();
    auto other = new_sstable_id();
    std::vector<sstables::sstable_id> inputs{other, test_sstable};
    fake_page_cache cache;
    // Check that a compaction of inputs with nothing cached has nothing to
    // copy - nor if only an input's index is cached, which is copied only
    // for the data it indexes.
    auto compaction = make_lw_shared<sstables::page_cache_compaction>(cache, s);
    compaction->start(inputs).get();
    BOOST_REQUIRE(compaction->nothing_cached());
    cache.put_page_with_hit(test_sstable, Index, 0, make_page('a'), hit1).get();
    compaction = make_lw_shared<sstables::page_cache_compaction>(cache, s);
    compaction->start(inputs).get();
    BOOST_REQUIRE(compaction->nothing_cached());
    // Check that a Data page cached in any of the inputs is found - here, in
    // the second.
    cache.other_sstables_hits[test_sstable][4096] = hit1;
    compaction = make_lw_shared<sstables::page_cache_compaction>(cache, s);
    compaction->start(inputs).get();
    BOOST_REQUIRE(!compaction->nothing_cached());
    // Check that if the cache can't be read, nothing is copied.
    cache.fail_gets = true;
    compaction = make_lw_shared<sstables::page_cache_compaction>(cache, s);
    compaction->start(inputs).get();
    BOOST_REQUIRE(compaction->nothing_cached());
    BOOST_REQUIRE_EQUAL(cache.get_stats().compaction_errors, 1);
}

// The bytes [0, n), with a different byte at every offset (mod 251).
static sstring test_bytes(size_t n) {
    sstring ret(sstring::initialized_later(), n);
    for (size_t i = 0; i < n; i++) {
        ret[i] = char(i % 251);
    }
    return ret;
}

// Writes the bytes through the sink in buffers of 1000 bytes, which aren't
// aligned to pages, and returns what the sink passed on.
static void write_through(data_sink& sink, const sstring& bytes) {
    for (size_t pos = 0; pos < bytes.size(); pos += 1000) {
        auto n = std::min<size_t>(1000, bytes.size() - pos);
        sink.put(temporary_buffer<char>(bytes.data() + pos, n)).get();
    }
}

static void write_and_close(data_sink sink, const sstring& bytes) {
    write_through(sink, bytes);
    sink.close().get();
}

static sstring joined(const std::vector<temporary_buffer<char>>& bufs) {
    sstring ret;
    for (const auto& b : bufs) {
        ret += sstring(b.get(), b.size());
    }
    return ret;
}

// The sink which writes an output of a compaction copies the pages which hold
// hot data to the cache.
SEASTAR_THREAD_TEST_CASE(test_page_cache_compaction_sink_copies_hot_pages) {
    auto s = compaction_test_schema();
    auto bytes = test_bytes(10000);
    {
        // An uncompressed component, cached in 4 KiB pages.
        fake_page_cache cache;
        auto output = make_lw_shared<sstables::page_cache_compaction>(cache, s)->make_output(test_sstable);
        output->hot_ranges(Data)->add(5000, 6000, hit1);
        std::vector<temporary_buffer<char>> written;
        write_and_close(sstables::make_page_cache_compaction_sink(data_sink(std::make_unique<seastar::util::memory_data_sink>(written)),
                output, Data, nullptr, [] { return false; }), bytes);
        // Check that all the bytes were written, and that only the page
        // which holds the hot range was copied, with its last hit.
        BOOST_REQUIRE(joined(written) == bytes);
        BOOST_REQUIRE_EQUAL(cache.pages.size(), 1);
        BOOST_REQUIRE(cache.data_page(4096) == bytes.substr(4096, 4096));
        BOOST_REQUIRE(cache.data_last_hit(4096) == hit1);
        BOOST_REQUIRE_EQUAL(cache.get_stats().compaction_copied_pages, 1);
        BOOST_REQUIRE_EQUAL(cache.get_stats().compaction_copied_bytes, 4096);
    }
    {
        // A compressed component, cached in its chunks.
        sstables::compression c;
        c.set_uncompressed_chunk_length(4096);
        auto writer = c.offsets.get_writer();
        for (uint64_t offset : {0, 1000, 2500, 2600}) {
            writer.push_back(offset);
        }
        c.set_compressed_file_length(4000);
        fake_page_cache cache;
        auto output = make_lw_shared<sstables::page_cache_compaction>(cache, s)->make_output(test_sstable);
        // Hot data in the second chunk, and at the end of the last one.
        output->hot_ranges(Data)->add(5000, 5001, hit1);
        output->hot_ranges(Data)->add(16000, 16001, std::nullopt);
        std::vector<temporary_buffer<char>> written;
        write_and_close(sstables::make_page_cache_compaction_sink(data_sink(std::make_unique<seastar::util::memory_data_sink>(written)),
                output, Data, &c, [] { return false; }), bytes.substr(0, 4000));
        // Check that the two chunks were copied, whole.
        BOOST_REQUIRE_EQUAL(cache.pages.size(), 2);
        BOOST_REQUIRE(cache.data_page(1000) == bytes.substr(1000, 1500));
        BOOST_REQUIRE(cache.data_last_hit(1000) == hit1);
        BOOST_REQUIRE(cache.data_page(2600) == bytes.substr(2600, 1400));
        BOOST_REQUIRE(!cache.data_last_hit(2600));
    }
    {
        // A compressed component, cached in 4 KiB pages: the first page
        // holds all the chunks.
        sstables::compression c;
        c.set_uncompressed_chunk_length(4096);
        auto writer = c.offsets.get_writer();
        for (uint64_t offset : {0, 1000, 2500, 2600}) {
            writer.push_back(offset);
        }
        c.set_compressed_file_length(4000);
        fake_page_cache cache;
        auto output = make_lw_shared<sstables::page_cache_compaction>(cache, s)->make_output(test_sstable);
        output->hot_ranges(Data)->add(16000, 16001, hit2);
        std::vector<temporary_buffer<char>> written;
        // The stored component may be longer than the compressed data.
        write_and_close(sstables::make_page_cache_compaction_sink(data_sink(std::make_unique<seastar::util::memory_data_sink>(written)),
                output, Data, &c, [] { return true; }), bytes.substr(0, 4100));
        // Check that both pages were copied: the second, beyond the
        // compressed data, belongs to the last chunk.
        BOOST_REQUIRE_EQUAL(cache.pages.size(), 2);
        BOOST_REQUIRE(cache.data_page(0) == bytes.substr(0, 4096));
        BOOST_REQUIRE(cache.data_last_hit(0) == hit2);
        BOOST_REQUIRE(cache.data_page(4096) == bytes.substr(4096, 4));
    }
    {
        // A compressed component whose compression doesn't keep the offsets
        // of its chunks (the `mu` format), whose writer reports each chunk's
        // stored range, cached in 4 KiB pages, because a file I/O extension
        // (encryption) transformed it.
        auto c = chunks_of(4096);
        fake_page_cache cache;
        auto output = make_lw_shared<sstables::page_cache_compaction>(cache, s)->make_output(test_sstable);
        output->set_data_compression(&c, true);
        // Hot data in the second chunk, of the three, which is stored in both
        // the first and the second page.
        output->hot_ranges(Data)->add(5000, 5001, hit1);
        for (auto [start, end] : {std::pair{0, 3000}, std::pair{3000, 5000}, std::pair{5000, 9000}}) {
            output->on_data_chunk(start, end);
        }
        std::vector<temporary_buffer<char>> written;
        write_and_close(sstables::make_page_cache_compaction_sink(data_sink(std::make_unique<seastar::util::memory_data_sink>(written)),
                output, Data, &c, [] { return true; }), bytes.substr(0, 9000));
        // Check that the pages which hold the second chunk were copied, and
        // the third page, which holds only the third chunk, wasn't.
        BOOST_REQUIRE(joined(written) == bytes.substr(0, 9000));
        BOOST_REQUIRE_EQUAL(cache.pages.size(), 2);
        BOOST_REQUIRE(cache.data_page(0) == bytes.substr(0, 4096));
        BOOST_REQUIRE(cache.data_last_hit(0) == hit1);
        BOOST_REQUIRE(cache.data_page(4096) == bytes.substr(4096, 4096));
        BOOST_REQUIRE(cache.data_last_hit(4096) == hit1);
    }
    {
        // The same component, untransformed, cached in its chunks, at the
        // stored ranges which its writer reports.
        auto c = chunks_of(4096);
        fake_page_cache cache;
        auto output = make_lw_shared<sstables::page_cache_compaction>(cache, s)->make_output(test_sstable);
        output->set_data_compression(&c, true);
        output->hot_ranges(Data)->add(5000, 5001, hit1);
        for (auto [start, end] : {std::pair{0, 3000}, std::pair{3000, 5000}, std::pair{5000, 9000}}) {
            output->on_data_chunk(start, end);
        }
        std::vector<temporary_buffer<char>> written;
        write_and_close(sstables::make_page_cache_compaction_sink(data_sink(std::make_unique<seastar::util::memory_data_sink>(written)),
                output, Data, &c, [] { return false; }), bytes.substr(0, 9000));
        // Check that exactly the second chunk was copied.
        BOOST_REQUIRE(joined(written) == bytes.substr(0, 9000));
        BOOST_REQUIRE_EQUAL(cache.pages.size(), 1);
        BOOST_REQUIRE(cache.data_page(3000) == bytes.substr(3000, 2000));
        BOOST_REQUIRE(cache.data_last_hit(3000) == hit1);
    }
}

// The storage which writes an output sstable finds its output by the
// sstable's id, while the output exists.
SEASTAR_THREAD_TEST_CASE(test_page_cache_compaction_output_registry) {
    fake_page_cache cache;
    auto compaction = make_lw_shared<sstables::page_cache_compaction>(cache, compaction_test_schema());
    auto sst = new_sstable_id();
    auto output = compaction->make_output(sst);
    BOOST_REQUIRE(sstables::page_cache_compaction_output::find(sst) == output);
    BOOST_REQUIRE(!sstables::page_cache_compaction_output::find(new_sstable_id()));
    output = nullptr;
    BOOST_REQUIRE(!sstables::page_cache_compaction_output::find(sst));
}

// A memtable flush copies all the pages of the sstable it writes to the
// cache, with the last hit which the cache chooses for flushed pages - and
// counts them as copied by a flush, not by a compaction.
SEASTAR_THREAD_TEST_CASE(test_page_cache_flush_copies_all_pages) {
    auto s = compaction_test_schema();
    auto keys = sorted_keys(*s, 2);
    auto bytes = test_bytes(10000);
    fake_page_cache cache;
    auto flush = make_lw_shared<sstables::page_cache_compaction>(cache, s);
    flush->set_all_hot(hit1);
    auto output = flush->make_output(new_sstable_id());
    BOOST_REQUIRE(output->is_flush());
    // An uncompressed Data component, cached in 4 KiB pages.
    output->set_data_compression(nullptr);
    auto start = position_in_partition::for_partition_start();
    auto end = position_in_partition::after_all_clustered_rows();
    output->on_data_fragment(keys[0], start, 0);
    output->on_data_fragment(keys[0], row(*s, 1), 100);
    output->on_data_fragment(keys[0], end, 9000);
    output->on_data_fragment(keys[1], start, 9100);
    output->on_data_fragment(keys[1], end, 9900);
    output->on_data_end(10000);
    std::vector<temporary_buffer<char>> written;
    write_and_close(sstables::make_page_cache_compaction_sink(data_sink(std::make_unique<seastar::util::memory_data_sink>(written)),
            output, Data, nullptr, [] { return false; }), bytes);

    // Check that all the bytes were written, and that every page was copied,
    // with the flush's last hit, without looking up anything in the cache.
    BOOST_REQUIRE(joined(written) == bytes);
    BOOST_REQUIRE_EQUAL(cache.pages.size(), 3);
    for (uint64_t offset : {0, 4096, 8192}) {
        BOOST_REQUIRE(cache.data_page(offset) == bytes.substr(offset, 4096));
        BOOST_REQUIRE(cache.data_last_hit(offset) == hit1);
    }
    BOOST_REQUIRE_EQUAL(cache.reads, 0);
    // Check that the copies are counted as a flush's.
    BOOST_REQUIRE_EQUAL(cache.get_stats().flush_copied_pages, 3);
    BOOST_REQUIRE_EQUAL(cache.get_stats().flush_copied_bytes, 10000);
    BOOST_REQUIRE_EQUAL(cache.get_stats().compaction_copied_pages, 0);
}

// A write monitor which gives the writer an output of the object storage
// page cache.
class page_cache_output_monitor final : public sstables::write_monitor {
    shared_ptr<sstables::page_cache_compaction_output> _output;
public:
    explicit page_cache_output_monitor(shared_ptr<sstables::page_cache_compaction_output> output) : _output(std::move(output)) {}
    virtual void on_write_started(const sstables::writer_offset_tracker&) override {}
    virtual void on_data_write_completed() override {}
    virtual sstables::page_cache_compaction_output* page_cache_output() noexcept override {
        return _output.get();
    }
};

// An output of the object storage page cache - which the writer tells where
// it writes each fragment, and which decides the marks of the index entries of
// a BTI sstable, possibly after their partitions end - doesn't change what the
// writer writes: the sstable's Data and index are the same as without an
// output, in the "me" format, with an Index component, and in the BTI formats,
// with Partitions and Rows, with logical positions ("mt") and with physical
// ones (a compressed sstable of the "mu" format), whose index entries the
// writer writes only after their chunks are written.
SEASTAR_TEST_CASE(test_page_cache_output_keeps_sstable_contents) {
    return sstables::test_env::do_with_async([] (sstables::test_env& env) {
        using sstables::sstable_version_types;
        for (auto version : {sstable_version_types::me, sstable_version_types::mt, sstable_version_types::mu}) {
            for (auto compression : {compression_parameters::no_compression(),
                                     compression_parameters(compression_parameters::algorithm::lz4)}) {
                auto s = schema_builder(this_smp_shard_count(), "ks", "cf")
                        .with_column("pk", int32_type, column_kind::partition_key)
                        .with_column("ck", int32_type, column_kind::clustering_key)
                        .with_column("v", utf8_type)
                        .set_compressor_params(compression)
                        .build();
                // Partitions of a few rows, and wide partitions, with many
                // blocks in their row index.
                utils::chunked_vector<mutation> muts;
                for (int pk = 0; pk < 20; pk++) {
                    mutation m(s, partition_key::from_singular(*s, pk));
                    int rows = pk % 4 == 0 ? 300 : 3;
                    for (int ck = 0; ck < rows; ck++) {
                        m.set_clustered_cell(clustering_key::from_singular(*s, ck), "v",
                                data_value(fmt::format("{:0>200}", pk * 1000 + ck)), api::timestamp_type(1));
                    }
                    muts.push_back(std::move(m));
                }
                std::ranges::sort(muts, mutation_decorated_key_less_comparator());
                auto write = [&] (sstables::write_monitor* monitor) {
                    auto cfg = env.manager().configure_writer();
                    cfg.promoted_index_block_size = 1024;
                    if (monitor) {
                        cfg.monitor = monitor;
                    }
                    return make_sstable_easy(env, make_memtable(s, muts).get(), cfg, version, muts.size());
                };
                auto without_output = write(nullptr);
                auto components = version == sstable_version_types::me
                        ? std::vector{Data, sstables::component_type::Index}
                        : std::vector{Data, sstables::component_type::Partitions, sstables::component_type::Rows};
                // A compaction's output, of which nothing is hot, and a
                // memtable flush's output, all of whose data is hot, so every
                // index entry is marked.
                for (bool flush : {false, true}) {
                    fake_page_cache cache;
                    auto compaction = make_lw_shared<sstables::page_cache_compaction>(cache, s);
                    if (flush) {
                        compaction->set_all_hot(hit1);
                    }
                    page_cache_output_monitor monitor(compaction->make_output(new_sstable_id()));
                    auto with_output = write(&monitor);
                    // Check that the components are the same.
                    BOOST_REQUIRE_EQUAL(with_output->uses_physical_positions(),
                            version == sstable_version_types::mu && compression.get_algorithm() != compression_parameters::algorithm::none);
                    for (auto type : components) {
                        BOOST_REQUIRE_EQUAL(with_output->get_components_digests().map.at(type),
                                without_output->get_components_digests().map.at(type));
                    }
                }
            }
        }
    });
}

// The sink copies a page only when the writer decided whether its data is
// hot, which may be after the page was written.
SEASTAR_THREAD_TEST_CASE(test_page_cache_compaction_sink_waits_for_decision) {
    auto s = compaction_test_schema();
    auto bytes = test_bytes(10000);
    fake_page_cache cache;
    auto output = make_lw_shared<sstables::page_cache_compaction>(cache, s)->make_output(test_sstable);
    auto& ranges = *output->hot_ranges(Data);
    ranges.set_decided_until(4096);
    std::vector<temporary_buffer<char>> written;
    auto sink = sstables::make_page_cache_compaction_sink(data_sink(std::make_unique<seastar::util::memory_data_sink>(written)),
            output, Data, nullptr, [] { return false; });
    write_through(sink, bytes);
    // Check that the page whose hotness isn't decided wasn't copied yet.
    BOOST_REQUIRE(cache.pages.empty());
    ranges.add(4096, 4097, hit1);
    sink.close().get();
    // Check that it was copied when the component was closed.
    BOOST_REQUIRE_EQUAL(cache.pages.size(), 1);
    BOOST_REQUIRE(cache.data_page(4096) == bytes.substr(4096, 4096));
}

// A failure to copy a page stops the copying, but doesn't fail the write.
SEASTAR_THREAD_TEST_CASE(test_page_cache_compaction_sink_copy_failure) {
    auto s = compaction_test_schema();
    auto bytes = test_bytes(10000);
    fake_page_cache cache;
    cache.fail_puts = true;
    auto output = make_lw_shared<sstables::page_cache_compaction>(cache, s)->make_output(test_sstable);
    output->hot_ranges(Data)->add(0, 10000, hit1);
    std::vector<temporary_buffer<char>> written;
    write_and_close(sstables::make_page_cache_compaction_sink(data_sink(std::make_unique<seastar::util::memory_data_sink>(written)),
            output, Data, nullptr, [] { return false; }), bytes);
    BOOST_REQUIRE(joined(written) == bytes);
    BOOST_REQUIRE(cache.pages.empty());
    BOOST_REQUIRE_EQUAL(cache.get_stats().compaction_errors, 1);
    // Check that the output no longer keeps what only copying the rest of
    // the component would need: its hot ranges, and the stored ranges of the
    // compressed chunks of a Data component.
    output->hot_ranges(Data)->add(20000, 30000, hit1);
    BOOST_REQUIRE(output->hot_ranges(Data)->empty());
    output->on_data_chunk(0, 100);
    BOOST_REQUIRE_EQUAL(output->data_chunks_end(), 0);
}

#ifdef SCYLLA_ENABLE_ERROR_INJECTION
// A failure to split the written bytes into pages, for copying them - such
// as a failure to allocate - stops the copying too, but doesn't fail the
// write: neither while the component is written, nor when it is closed.
SEASTAR_THREAD_TEST_CASE(test_page_cache_compaction_sink_staging_failure) {
    auto s = compaction_test_schema();
    const auto end_page = "object_storage_page_cache_compaction_end_page";
    auto& injector = utils::get_local_injector();
    // 10000 bytes end two pages while they are written, and 1000 bytes end
    // their only page when the component is closed.
    for (size_t n : {10000, 1000}) {
        auto bytes = test_bytes(n);
        fake_page_cache cache;
        auto output = make_lw_shared<sstables::page_cache_compaction>(cache, s)->make_output(test_sstable);
        output->hot_ranges(Data)->add(0, n, hit1);
        std::vector<temporary_buffer<char>> written;
        injector.enable(end_page);
        auto disable = defer([&] () noexcept { injector.disable(end_page); });
        write_and_close(sstables::make_page_cache_compaction_sink(data_sink(std::make_unique<seastar::util::memory_data_sink>(written)),
                output, Data, nullptr, [] { return false; }), bytes);
        // Check that the write succeeded, and that nothing was copied.
        BOOST_REQUIRE(joined(written) == bytes);
        BOOST_REQUIRE(cache.pages.empty());
        BOOST_REQUIRE_EQUAL(cache.get_stats().compaction_errors, 1);
    }
}
#endif

// An input keeps the hot fragments which its reader found until the output
// passes them - but the output may never pass some of them, when compaction
// drops their data - so it keeps at most about a MiB of them, forgetting
// the oldest.
SEASTAR_THREAD_TEST_CASE(test_page_cache_compaction_hot_fragments_limited) {
    auto s = compaction_test_schema();
    auto keys = sorted_keys(*s, 1);
    fake_page_cache cache;
    cache.put_page_with_hit(test_sstable, Data, 0, make_page('a'), hit1).get();
    auto compaction = make_lw_shared<sstables::page_cache_compaction>(cache, s);
    auto& input = compaction->add_input(test_sstable, nullptr, false);
    input.on_read(0, 4096).get();
    // Many hot fragments, in the cached page, which the output doesn't pass.
    const int rows = 100000;
    for (int ck = 0; ck < rows; ck++) {
        input.on_fragment(keys[0], row(*s, ck), 0);
    }
    // Check that their memory is limited, and that the oldest were
    // forgotten, but not the latest.
    BOOST_REQUIRE_LE(input.hot_fragments_memory(), 1024 * 1024);
    BOOST_REQUIRE(!input.hotness_at(keys[0], row(*s, 0)).hot);
    BOOST_REQUIRE(input.hotness_at(keys[0], row(*s, rows - 1)).hot);
}

BOOST_AUTO_TEST_SUITE_END()
