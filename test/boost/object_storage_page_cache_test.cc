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
#include <seastar/util/defer.hh>
#include <seastar/util/closeable.hh>
#include <seastar/util/memory-data-sink.hh>
#include <seastar/util/memory-data-source.hh>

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
#include "utils/error_injection.hh"
#include "utils/memory_limit_reached.hh"
#include "utils/signed_size.hh"

// The code of the Data component in the cache's tables - which the CQL
// statements of these tests write as the literal 3.
static const int8_t data_code = db::object_storage_page_cache_table::encode_component(sstables::component_type::Data);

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
                    {int16_t(shard), sstable, data_code, int64_t(0), data_value(bytes(1, int8_t(shard)))},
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
                    {int16_t(shard), sstable, data_code},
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

static sstables::sstable_id new_sstable_id() {
    return sstables::sstable_id(utils::UUID_gen::get_time_UUID());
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
                    {int16_t(this_shard_id()), sst.uuid(), data_code, offset, data_value(bytes(1, int8_t(1)))},
                    cql3::query_processor::cache_internal::no).get();
            qp.execute_internal("INSERT INTO system_cache.pagecache_hits (shard, sstable, component, offset, size) VALUES (?, ?, ?, ?, ?)",
                    {int16_t(this_shard_id()), sst.uuid(), data_code, offset, int32_t(1)},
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
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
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
// put_page() fails - and still counts the row, which recount_cache() counts
// too, until its sstable is evicted.
SEASTAR_TEST_CASE(test_page_cache_put_page_write_error_counts_hits_row) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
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

// When the memory of user writes, in which the cache's tables are written,
// is full, put_page() - and the read which caches the page - waits for it, as
// a write would, until the read's timeout, and caches the page when there is
// memory again. But a copied_pages_writer, which a memtable flush uses to
// cache the pages it writes, doesn't wait: the flush would wait for the
// memory which only it can free.
SEASTAR_TEST_CASE(test_page_cache_put_page_waits_for_memory) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
        auto sst = new_sstable_id();
        // The database gives only const access to the memory of user writes,
        // which the test fills artificially.
        auto& memory = const_cast<replica::dirty_memory_manager_logalloc::region_group&>(env.local_db().dirty_memory_region_group());
        const utils::signed_size_t full = memory.unspooled_throttle_threshold() + 1;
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

// A cursor of read_pages_backwards() returns, for each of the decreasing
// offsets it is asked for, the cached page which ends there - the last page
// which starts before it, in the cursor's range, if it ends there - for a
// reader which reads backwards, in pages of different sizes.
SEASTAR_TEST_CASE(test_page_cache_read_pages_backwards) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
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

// get_pages() and a cursor of read_pages() complete even when the reads'
// semaphore is short of memory, and lets only one read - the one which looks
// the pages up - proceed, while it makes the others wait for memory. The
// lookup reads the cache's sstables, which request memory, so it must not do
// that with another permit of the same semaphore, or it would wait behind the
// read which waits for it - only with the read's own permit, or with a permit
// of the cache's semaphore, which has no limits.
SEASTAR_TEST_CASE(test_page_cache_get_pages_when_short_of_memory) {
    cql_test_config cfg;
    // Make reads wait for memory as soon as they use more than their
    // semaphore's memory, but never kill them. (cql_test_env makes both
    // unlimited, unless they are set as if on the command line.)
    cfg.db_config->reader_concurrency_semaphore_serialize_limit_multiplier.set(1, utils::config_file::config_source::CommandLine);
    cfg.db_config->reader_concurrency_semaphore_kill_limit_multiplier.set(std::numeric_limits<uint32_t>::max() - 1,
            utils::config_file::config_source::CommandLine);
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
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
                // Check that it can look them up with a cursor which reads
                // with the read's permit.
                auto permit_cursor = cache.read_pages(sst, Data, 0, 4096, no_hits, &permit);
                auto close_permit_cursor = defer([&] () noexcept { permit_cursor->close().get(); });
                page = with_timeout(lowres_clock::now() + std::chrono::seconds(60), permit_cursor->get_page(0)).get();
                BOOST_REQUIRE_EQUAL(sstring(page.get(), page.size()), sstring(4096, 'a'));
            });
        }).get();
    }, std::move(cfg));
}

// get_pages() returns at most max_pages pages, and the caller can continue
// reading the range after the last page returned.
SEASTAR_TEST_CASE(test_page_cache_get_pages_max_pages) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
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

// A cursor of read_pages() or read_pages_backwards() which is given the
// permit of the read which it serves reads the cache's table with it: the
// permit holds the memory of the cursor's reader, until the cursor closes the
// reader - and the cursor makes no permit of its own.
SEASTAR_TEST_CASE(test_page_cache_cursor_reads_with_read_permit) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
        auto sst = new_sstable_id();
        for (int i = 0; i < 4; i++) {
            cache.put_page(sst, Data, i * 4096, make_page('a' + i)).get();
        }
        tests::reader_concurrency_semaphore_wrapper semaphore;
        auto permit = semaphore.make_permit();
        auto memory = [&] { return permit.consumed_resources().memory; };
        auto lookups_before = lookups(env);

        auto cursor = cache.read_pages(sst, Data, 0, 4 * 4096, no_hits, &permit);
        BOOST_REQUIRE_EQUAL(cursor->get_page(0).get().size(), 4096);
        // Check that the permit holds the reader's memory - at least the page
        // after the one returned, which the reader read ahead.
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

        // Check that neither cursor made a permit of the cache's semaphore.
        BOOST_REQUIRE_EQUAL(lookups(env), lookups_before);
    });
}

// When a read through the cache uses more memory than its semaphore allows
// (its kill limit), with the memory of its cursor's reader, the read fails -
// rather than reading the page from the object store, as it does after a
// failure of the cache.
SEASTAR_TEST_CASE(test_page_cache_read_fails_at_kill_limit) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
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

// A cursor returns the cached pages at the offsets which it is asked for,
// and an empty buffer at an offset where no page is cached, in its range,
// of its sstable's component - and it continues after such an offset.
SEASTAR_TEST_CASE(test_page_cache_cursor_reads_pages) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
        auto sst = new_sstable_id();
        cache.put_page(sst, Data, 0, make_page('a')).get();
        cache.put_page(sst, Data, 4096, make_page('b')).get();
        cache.put_page(sst, Data, 8192, make_page('c')).get();
        cache.put_page(sst, Data, 16384, make_page('d')).get();
        // Pages of components whose codes sort before and after Data's, and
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
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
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
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
        auto s = db::object_storage_page_cache_table::schema();
        auto sst = new_sstable_id();
        auto pk = partition_key::from_exploded(*s, {data_value(int16_t(this_shard_id())).serialize_nonnull(),
                data_value(sst.uuid()).serialize_nonnull(), data_value(data_code).serialize_nonnull()});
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
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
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
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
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
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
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
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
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
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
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
// removes it again, while the first eviction is still running. The
// sstable's pages are subtracted once from the count of the cache's bytes:
// the first eviction forgets the sstable's count, so the second finds none.
SEASTAR_TEST_CASE(test_page_cache_concurrent_evictions_of_an_sstable) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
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
                db::object_storage_page_cache_table cache(env.db().local(), env.qp().local());
                cache.put_page(sst, Data, 0, make_page('a' + this_shard_id())).get();
            });
        }).get();

        smp::invoke_on_all([&env, sst] {
            return seastar::async([&env, sst] {
                db::object_storage_page_cache_table cache(env.db().local(), env.qp().local());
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
static std::map<std::pair<int8_t, int64_t>, std::optional<db_clock::time_point>> hits(cql_test_env& env, sstables::sstable_id sst) {
    static const auto query = fmt::format("SELECT component, offset, last_hit FROM {}.{} WHERE shard = ? AND sstable = ?",
            db::object_storage_page_cache_table::SYSTEM_CACHE, db::object_storage_page_cache_table::PAGECACHE_HITS);
    auto rs = env.qp().local().execute_internal(query, {int16_t(this_shard_id()), sst.uuid()}, cql3::query_processor::cache_internal::no).get();
    std::map<std::pair<int8_t, int64_t>, std::optional<db_clock::time_point>> ret;
    for (const auto& row : *rs) {
        ret[{row.get_as<int8_t>("component"), row.get_as<int64_t>("offset")}] = row.get_opt<db_clock::time_point>("last_hit");
    }
    return ret;
}

// The sizes in the rows of pagecache_hits of the sstable's Data pages, by
// offset: nothing for a row without a size.
static std::map<int64_t, std::optional<int32_t>> row_sizes(cql_test_env& env, sstables::sstable_id sst) {
    static const auto query = fmt::format("SELECT offset, size FROM {}.{} WHERE shard = ? AND sstable = ? AND component = {}",
            db::object_storage_page_cache_table::SYSTEM_CACHE, db::object_storage_page_cache_table::PAGECACHE_HITS, data_code);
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
            {int16_t(this_shard_id()), sst.uuid(), data_code, offset, data_value(bytes(4096, int8_t('b')))},
            cql3::query_processor::cache_internal::no).get();
}

// get_pages() records that the pages it returns were hit - only when it is
// asked to, by a read which may populate the cache - and a later hit
// replaces the time of the earlier one. Caching a page doesn't count as a
// hit, but adds a row without a hit for the page, and evict_sstable() drops
// the sstable's hits too.
SEASTAR_TEST_CASE(test_page_cache_hits) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
        auto sst = new_sstable_id();
        const std::pair<int8_t, int64_t> page0{data_code, 0}, page1{data_code, 4096};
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

        // Check that hitting only the first page again updates only its hit.
        // The clock has millisecond resolution, so wait for it to advance.
        sleep(std::chrono::milliseconds(2)).get();
        cache.get_pages(sst, Data, 0, 4096, 100, sstables::populate_disk_cache::yes).get();
        auto second_hits = hits(env, sst);
        BOOST_REQUIRE(*second_hits[page0] > *first_hits[page0]);
        BOOST_REQUIRE(second_hits[page1] == first_hits[page1]);

        // Check that caching a page which was hit again keeps its hit.
        cache.put_page(sst, Data, 0, make_page('c')).get();
        BOOST_REQUIRE(hits(env, sst) == second_hits);

        cache.evict_sstable(sst).get();
        BOOST_REQUIRE(hits(env, sst).empty());
    });
}

// A cursor of read_pages_backwards() records that the pages it returns were
// hit only when it is asked to, like get_pages().
SEASTAR_TEST_CASE(test_page_cache_read_pages_backwards_hits) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
        auto sst = new_sstable_id();
        cache.put_page(sst, Data, 0, make_page('a', 100)).get();
        cache.put_page(sst, Data, 100, make_page('b', 50)).get();
        const std::pair<int8_t, int64_t> page0(data_code, 0);
        const std::pair<int8_t, int64_t> page100(data_code, 100);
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
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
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
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
        auto sst = new_sstable_id();
        for (int i = 0; i < 3; i++) {
            cache.put_page(sst, Data, i * 4096, make_page('a' + i)).get();
        }
        const auto end = std::numeric_limits<int64_t>::max();
        const std::pair<int8_t, int64_t> page0{data_code, 0}, page1{data_code, 4096}, page2{data_code, 8192};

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
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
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
                db::object_storage_page_cache_table cache(env.db().local(), env.qp().local());
                cache.put_page(sst, Data, 0, make_page('a' + this_shard_id())).get();
            });
        }).get();

        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
        cache.evict_other_sstables({}).get();

        smp::invoke_on_all([&env, sst] {
            return seastar::async([&env, sst] {
                db::object_storage_page_cache_table cache(env.db().local(), env.qp().local());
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
        static const auto insert = fmt::format("INSERT INTO {}.{} (shard, sstable, component, offset, page) VALUES (?, ?, {}, 0, 0x00)",
                db::object_storage_page_cache_table::SYSTEM_CACHE, db::object_storage_page_cache_table::PAGECACHE, data_code);
        static const auto select = fmt::format("SELECT offset FROM {}.{} WHERE shard = ? AND sstable = ? AND component = {}",
                db::object_storage_page_cache_table::SYSTEM_CACHE, db::object_storage_page_cache_table::PAGECACHE, data_code);
        env.local_qp().execute_internal(insert, {removed_shard, sst.uuid()}, cql3::query_processor::cache_internal::no).get();
        BOOST_REQUIRE_EQUAL(env.local_qp().execute_internal(select, {removed_shard, sst.uuid()}, cql3::query_processor::cache_internal::no).get()->size(), 1);

        smp::submit_to(this_smp_shard_count() - 1, [&env, sst] {
            return seastar::async([&env, sst] {
                db::object_storage_page_cache_table cache(env.db().local(), env.qp().local());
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
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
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
                db::object_storage_page_cache_table cache(env.db().local(), env.qp().local());
                cache.copy_sstable_from_shard(sst, 0).get();
                // Check that shard 1 now has all of the sstable's pages, and
                // only of that sstable.
                check_pages(cache.get_pages(sst, Data, 0, 8192, 100, no_hits).get(), {{0, 'a'}, {4096, 'b', 100}});
                check_pages(cache.get_pages(sst, Rows, 0, 4096, 100, no_hits).get(), {{0, 'c'}});
                check_pages(cache.get_pages(other_sst, Data, 0, 4096, 100, no_hits).get(), {});
                // Check that the hits were copied too.
                BOOST_REQUIRE(hits(env, sst) == hits_before);
            });
        }).get();

        // Check that shard 0 still has its pages.
        check_pages(cache.get_pages(sst, Data, 0, 8192, 100, no_hits).get(), {{0, 'a'}, {4096, 'b', 100}});
    });
}

// The cache counts the bytes of its pages, as they are cached and evicted,
// and recounting them gives the same number.
SEASTAR_TEST_CASE(test_page_cache_bytes) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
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
                {int16_t(this_shard_id()), sst.uuid(), data_code, int64_t(0), data_value(bytes(4096, int8_t('a'))), later},
                cql3::query_processor::cache_internal::no).get();
        env.local_qp().execute_internal(fmt::format("INSERT INTO {}.{} (shard, sstable, component, offset, size) VALUES (?, ?, ?, ?, ?) USING TIMESTAMP ?",
                        cache_table::SYSTEM_CACHE, cache_table::PAGECACHE_HITS),
                {int16_t(this_shard_id()), sst.uuid(), data_code, int64_t(0), int32_t(4096), later},
                cql3::query_processor::cache_internal::no).get();
        for (auto name : {cache_table::PAGECACHE, cache_table::PAGECACHE_HITS}) {
            env.local_db().find_column_family(cache_table::SYSTEM_CACHE, name).flush().get();
        }

        cache_table cache(env.local_db(), env.local_qp());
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
// large.
SEASTAR_TEST_CASE(test_page_cache_flushes_tables_when_needed) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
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
        auto sst = new_sstable_id();

        auto flush_if_needed = [&] { return cache.flush_if_needed(true); };
        auto flush_pages = [&] { return pages_table.flush(); };

        // Check that caching pages flushes nothing while pagecache's memtable
        // holds them, and that once it is flushed - as when it fills -
        // flush_if_needed() flushes only pagecache_hits, once.
        for (size_t i = 0; i < 10; i++) {
            cache.put_page(sst, Data, i * 4096, make_page('a')).get();
        }
        check_flushes(false, false, flush_if_needed);
        check_flushes(true, false, flush_pages);
        check_flushes(false, true, flush_if_needed);
        check_flushes(false, false, flush_if_needed);
        // Check that hits don't need a flush, nor does nothing.
        cache.get_pages(sst, Data, 0, 4096, 1, sstables::populate_disk_cache::yes).get();
        check_flushes(false, false, flush_if_needed);
        // Check that a page cached after pagecache's memtable was sealed -
        // here with evictions, which don't need a flush of pagecache_hits -
        // doesn't need one either, until that memtable is sealed again.
        auto evicted_after_seal = new_sstable_id();
        cache.put_page(evicted_after_seal, Data, 0, make_page('b')).get();
        check_flushes(true, false, flush_pages);
        check_flushes(false, true, flush_if_needed);
        cache.evict_sstable(evicted_after_seal).get();
        check_flushes(true, false, flush_pages);
        cache.put_page(sst, Data, 1000 * 4096, make_page('a')).get();
        check_flushes(false, false, flush_if_needed);
        check_flushes(true, false, flush_pages);
        check_flushes(false, true, flush_if_needed);
    });
}

#ifdef SCYLLA_ENABLE_ERROR_INJECTION
// Waits until the given injection point has a waiter.
static void wait_for_injection(const sstring& name) {
    auto deadline = lowres_clock::now() + std::chrono::seconds(60);
    while (utils::get_local_injector().waiters(name) == 0) {
        BOOST_REQUIRE(lowres_clock::now() < deadline);
        sleep(std::chrono::milliseconds(1)).get();
    }
}

// A test's background operation, which an injection pauses. When it is
// destroyed, it disables the injection - which the next test case would
// otherwise find enabled - and waits for the operation, unless the test
// already did, so that also when the test fails before it waits for the
// operation, the operation ends before the test destroys the cache which it
// uses.
template <typename T>
class paused_operation {
    sstring _injection;
    future<T> _f;
    bool _waited = false;
public:
    paused_operation(sstring injection, future<T> f) : _injection(std::move(injection)), _f(std::move(f)) {}
    paused_operation(paused_operation&&) = delete;
    ~paused_operation() {
        utils::get_local_injector().disable(_injection);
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

// Evictions wait for a count of the cache's bytes in progress: a page which
// the count found, and which was evicted before the count ended, would stay
// counted.
SEASTAR_TEST_CASE(test_page_cache_evictions_wait_for_recount) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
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
        cache.recount_cache().get();
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), 4096);
    });
}
#endif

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
        // A limit which the test's garbage doesn't reach.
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

        // 384 pages in one sstable of the cache, which are then evicted - so
        // their tombstone is in another sstable, with 256 pages which stay -
        // more than the 1 MiB of garbage below which the cache doesn't
        // compact, and enough that the fixed sizes of the sstables'
        // components are small next to the pages.
        auto evicted = new_sstable_id();
        auto kept = new_sstable_id();
        for (size_t i = 0; i < 384; i++) {
            cache->put_page(evicted, Data, i * 4096, make_page('a')).get();
        }
        table.flush().get();
        cache->evict_sstable(evicted).get();
        for (size_t i = 0; i < 256; i++) {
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
        BOOST_REQUIRE_EQUAL(cache->get_pages(kept, Data, 0, 256 * 4096, 300, no_hits).get().size(), 256);
    });
}

// When all the cached pages are evicted - for example, when the last keyspace
// whose pages the cache held is dropped - the cache must still compact its
// sstables, to free the disk space of the evicted pages.
SEASTAR_TEST_CASE(test_page_cache_compacts_when_all_pages_evicted) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        auto* cache = &database_cache(env);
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

        // 384 pages in one sstable of the cache, which are then evicted - so
        // their tombstone is in another sstable - more than the 1 MiB of
        // garbage below which the cache doesn't compact.
        auto evicted = new_sstable_id();
        for (size_t i = 0; i < 384; i++) {
            cache->put_page(evicted, Data, i * 4096, make_page('a')).get();
        }
        table.flush().get();
        cache->evict_sstable(evicted).get();
        table.flush().get();
        BOOST_REQUIRE_EQUAL(cache->cached_bytes(), 0);
        BOOST_REQUIRE_GT(disk(), 384 * 4096);

        // Check that the cache then compacts its sstables - unless its
        // background fiber already did - and that they then take little
        // space.
        BOOST_REQUIRE(eventually_true([&] {
            return cache->maybe_compact_pages() || disk() < 384 * 4096 / 4;
        }));
        BOOST_REQUIRE(eventually_true([&] { return disk() < 384 * 4096 / 4; }));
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
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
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

// A crash may leave pages without their rows in pagecache_hits, which the
// count of the cache's bytes goes by. reconcile() - which the cache runs when
// it starts after a crash - adds their rows, without a hit, so that they are
// counted. A page which was hit after
// the crash has a row without a size, which the hit wrote: it gets the size,
// and keeps its hit. reconcile() leaves the rows of the other pages as they
// were.
SEASTAR_TEST_CASE(test_page_cache_reconcile) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
        auto sst = new_sstable_id();
        cache.put_page(sst, Data, 0, make_page('a')).get();
        cache.get_pages(sst, Data, 0, 4096, 1, sstables::populate_disk_cache::yes).get();
        auto hit = hits(env, sst).at({data_code, 0});
        BOOST_REQUIRE(hit);
        // Two pages without their rows in pagecache_hits, of which the second
        // is hit.
        for (int64_t offset : {4096, 8192}) {
            env.local_qp().execute_internal(fmt::format("INSERT INTO {}.{} (shard, sstable, component, offset, page) VALUES (?, ?, ?, ?, ?)",
                            db::object_storage_page_cache_table::SYSTEM_CACHE, db::object_storage_page_cache_table::PAGECACHE),
                    {int16_t(this_shard_id()), sst.uuid(), data_code, offset, data_value(bytes(2048, int8_t('b')))},
                    cql3::query_processor::cache_internal::no).get();
        }
        cache.get_pages(sst, Data, 8192, 12288, 1, sstables::populate_disk_cache::yes).get();
        auto later_hit = hits(env, sst).at({data_code, 8192});
        BOOST_REQUIRE(later_hit);
        auto size_of = [&] (int64_t offset) {
            auto rs = env.local_qp().execute_internal(fmt::format("SELECT size FROM {}.{} WHERE shard = ? AND sstable = ? AND component = ? AND offset = ?",
                            db::object_storage_page_cache_table::SYSTEM_CACHE, db::object_storage_page_cache_table::PAGECACHE_HITS),
                    {int16_t(this_shard_id()), sst.uuid(), data_code, offset}, cql3::query_processor::cache_internal::no).get();
            return rs->one().get_opt<int32_t>("size");
        };
        BOOST_REQUIRE(!size_of(8192));
        auto bytes_before = cache.cached_bytes();

        flush_pages(env);
        cache.reconcile().get();
        // Check that the page has its row, with its size and without a hit,
        // and is counted.
        auto after = hits(env, sst);
        BOOST_REQUIRE(after.contains({data_code, 4096}));
        BOOST_REQUIRE(!after.at({data_code, 4096}));
        BOOST_REQUIRE(size_of(4096) == 2048);
        // Check that the page which was hit got its size, kept its hit, and
        // is counted too.
        BOOST_REQUIRE(size_of(8192) == 2048);
        BOOST_REQUIRE(after.at({data_code, 8192}) == later_hit);
        BOOST_REQUIRE_EQUAL(cache.cached_bytes(), bytes_before + 2 * 2048);
        // Check that the other page kept its hit.
        BOOST_REQUIRE(after.at({data_code, 0}) == hit);
    });
}

// After a crash, reconcile() reads only the sstables of pagecache with pages
// written since pagecache_hits was last flushed - when the cache records a
// timestamp taken before the flush (see
// object_storage_page_cache_table::flush_if_needed()): a page cached before
// it had its row flushed. The test leaves such a page without its row, which
// a crash can't, to check that reconcile() doesn't read it.
SEASTAR_TEST_CASE(test_page_cache_reconcile_reads_pages_written_since_flush) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
        // Without a recorded flush, reconcile() reads all the sstables. Only
        // after it does the cache record its flushes.
        cache.reconcile().get();
        auto sst = new_sstable_id();
        cache_page_without_row(env, sst, 0);
        flush_pages(env);
        cache.put_page(sst, Data, 4096, make_page('a')).get();
        // pagecache_hits is flushed after the page's memtable is sealed.
        flush_pages(env);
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
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
        auto sst = new_sstable_id();
        cache.put_page(sst, Data, 0, make_page('a')).get();
        // Two pages without their rows in pagecache_hits, of which the second
        // is hit, which writes a row without a size.
        for (int64_t offset : {4096, 8192}) {
            env.local_qp().execute_internal(fmt::format("INSERT INTO {}.{} (shard, sstable, component, offset, page) VALUES (?, ?, ?, ?, ?)",
                            db::object_storage_page_cache_table::SYSTEM_CACHE, db::object_storage_page_cache_table::PAGECACHE),
                    {int16_t(this_shard_id()), sst.uuid(), data_code, offset, data_value(bytes(2048, int8_t('b')))},
                    cql3::query_processor::cache_internal::no).get();
        }
        cache.get_pages(sst, Data, 8192, 12288, 1, sstables::populate_disk_cache::yes).get();
        // A row without a size, of a page which is gone.
        env.local_qp().execute_internal(fmt::format("INSERT INTO {}.{} (shard, sstable, component, offset, last_hit) VALUES (?, ?, ?, ?, ?)",
                        db::object_storage_page_cache_table::SYSTEM_CACHE, db::object_storage_page_cache_table::PAGECACHE_HITS),
                {int16_t(this_shard_id()), sst.uuid(), data_code, int64_t(12288), db_clock::now()},
                cql3::query_processor::cache_internal::no).get();
        auto hits_before = hits(env, sst);
        BOOST_REQUIRE(hits_before.at({data_code, 8192}));

        smp::submit_to(1, [&env, sst, &hits_before] {
            return seastar::async([&env, sst, &hits_before] {
                db::object_storage_page_cache_table cache(env.db().local(), env.qp().local());
                cache.copy_sstable_from_shard(sst, 0).get();
                auto size_of = [&] (int64_t offset) {
                    auto rs = env.qp().local().execute_internal(fmt::format("SELECT size FROM {}.{} WHERE shard = ? AND sstable = ? AND component = ? AND offset = ?",
                                    db::object_storage_page_cache_table::SYSTEM_CACHE, db::object_storage_page_cache_table::PAGECACHE_HITS),
                            {int16_t(this_shard_id()), sst.uuid(), data_code, offset}, cql3::query_processor::cache_internal::no).get();
                    return rs->one().get_opt<int32_t>("size");
                };
                // Check that the pages got their rows, with their sizes, and
                // that the page which was hit kept its hit.
                auto after = hits(env, sst);
                BOOST_REQUIRE(after.contains({data_code, 4096}));
                BOOST_REQUIRE(!after.at({data_code, 4096}));
                BOOST_REQUIRE(size_of(4096) == 2048);
                BOOST_REQUIRE(after.at({data_code, 8192}) == hits_before.at({data_code, 8192}));
                BOOST_REQUIRE(size_of(8192) == 2048);
                // Check that the row of the page which is gone was copied as
                // it was.
                BOOST_REQUIRE(after.at({data_code, 12288}) == hits_before.at({data_code, 12288}));
                BOOST_REQUIRE(!size_of(12288));
                // Check that the cache counts all the pages, as a recount does.
                BOOST_REQUIRE_EQUAL(cache.cached_bytes(), 4096 + 2 * 2048);
                cache.recount_cache().get();
                BOOST_REQUIRE_EQUAL(cache.cached_bytes(), 4096 + 2 * 2048);
            });
        }).get();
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
    // How many pages put_page() cached.
    int puts = 0;
    // How many pages the copied pages writers were given.
    int copies = 0;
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
            _cache.copies++;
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
    // Whether memtable flushes are cached.
    bool flushes = true;
    virtual bool caches_flushes(const schema&) const noexcept override {
        return flushes;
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

// A source without a read's permit - as the file through which the index
// components are read, which all the reads of the sstable share - has no
// timeout, so it caches the pages which it reads with no timeout: their
// writes wait for memory until there is some.
SEASTAR_THREAD_TEST_CASE(test_page_cached_source_without_permit_puts_without_timeout) {
    fake_page_cache cache;
    fake_object object(10000);
    auto geometry = make_shared<sstables::fixed_size_page_geometry>(10000);
    // Check that the pages are cached, with no timeout.
    BOOST_REQUIRE_EQUAL(read_cached(cache, object, geometry, 0, 10000), object.bytes(0, 10000));
    BOOST_REQUIRE(cache.last_put_timeout == db::no_timeout);
    BOOST_REQUIRE_EQUAL(cache.pages.size(), 3);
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
    // Check that only the two pages which weren't cached were cached.
    BOOST_REQUIRE_EQUAL(cache.puts, 2);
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
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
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
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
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
        db::object_storage_page_cache_table cache(env.local_db(), env.local_qp());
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
        // Check that a count of the cache's bytes meanwhile, which doesn't
        // read the pages, counts them too.
        cache.recount_cache().get();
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
        // A count meanwhile counts the pages, as above, and closing the
        // writer subtracts them.
        cache.recount_cache().get();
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
// cache, with the last hit which it is given - and counts them as copied by a
// flush, not by a compaction.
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
    BOOST_REQUIRE_EQUAL(cache.copies, 0);
    ranges.add(4096, 4097, hit1);
    sink.close().get();
    // Check that it was copied when the component was closed.
    BOOST_REQUIRE_EQUAL(cache.copies, 1);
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
