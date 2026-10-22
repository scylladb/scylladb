/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

// Tests for the object storage page cache.

#include <boost/test/unit_test.hpp>

#undef SEASTAR_TESTING_MAIN
#include <seastar/core/smp.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/testing/test_case.hh>

#include "cql3/query_processor.hh"
#include "cql3/untyped_result_set.hh"
#include "db/config.hh"
#include "db/object_storage_page_cache_table.hh"
#include "dht/fixed_shard.hh"
#include "replica/database.hh"
#include "replica/distributed_loader.hh"
#include "replica/memtable.hh"
#include "test/lib/cql_test_env.hh"
#include "tombstone_gc_options.hh"
#include "utils/UUID_gen.hh"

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

BOOST_AUTO_TEST_SUITE_END()
