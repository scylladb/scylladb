/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

// This file is part of the object storage page cache (the 'disk_cache': 'pages'
// keyspace storage option). It defines the system_cache.pagecache table, which
// stores the cache, and implements the cache's interface
// (sstables/object_storage_page_cache.hh) over it.

#pragma once

#include "mutation/timestamp.hh"
#include "schema/schema_fwd.hh"
#include "sstables/component_type.hh"
#include "sstables/object_storage_page_cache.hh"

class column_definition;
class mutation;
class reader_permit;

namespace cql3 {
class query_processor;
}

namespace replica {
class database;
class table;
}

namespace db {

// The object storage page cache, which is stored in the system_cache.pagecache
// table - and in the system_cache.pagecache_hits table, which records when each
// cached page was last hit.
class object_storage_page_cache_table : public sstables::object_storage_page_cache {
    // The cursor which read_pages() returns.
    class page_cursor_impl;
    class backward_page_cursor_impl;
    // The reader of the pages which a cursor reads from the table.
    class cached_pages_reader;
    // The database, which holds the cache's tables: reads and writes of
    // pages go to it directly. The query processor executes the cache's
    // internal queries.
    replica::database& _db;
    cql3::query_processor& _qp;
    // The table of the pages, its schema and reversed schema, and its page
    // column, which every lookup needs - looked up only once, by the first
    // lookup (see pages_table()).
    struct pages_table_info {
        replica::table& table;
        schema_ptr schema;
        schema_ptr reversed_schema;
        const column_definition& page_column;
    };
    std::optional<pages_table_info> _pages_table;
public:
    // A node-local keyspace for caches. Unlike the system keyspace, writes
    // to it skip the commitlog, and it may grow very large.
    //
    // Unlike system and system_schema, the other node-local system keyspaces,
    // it isn't listed in system_schema.keyspaces. This matters to management
    // tools which read that table, and expect every keyspace which they don't
    // know to be a user's keyspace - for example, to use
    // NetworkTopologyStrategy: they don't see this one. DESCRIBE KEYSPACES and
    // the REST API do list it.
    static constexpr auto SYSTEM_CACHE = "system_cache";
    static constexpr auto PAGECACHE = "pagecache";
    static constexpr auto PAGECACHE_HITS = "pagecache_hits";

    static schema_ptr schema();
    // The code of an sstable component in the component column of the
    // cache's tables. The codes are stored, so they are fixed, rather than
    // follow the order of sstables::component_type.
    static int8_t encode_component(sstables::component_type component);
    static schema_ptr hits_schema();
    // The timestamp of a write to the tables. The writes of a shard's cache -
    // of the same rows, which it writes, deletes and writes again - must be
    // ordered by their timestamps, but api::new_timestamp() may return the
    // same timestamp twice (in the same microsecond), or an earlier one (if
    // the clock is set back). So this returns timestamps which increase on
    // each shard - which writes only its own partitions.
    static api::timestamp_type next_timestamp() noexcept;

    object_storage_page_cache_table(replica::database& db, cql3::query_processor& qp) : _db(db), _qp(qp) {}

    virtual future<> put_page(sstables::sstable_id sst, sstables::component_type component,
            uint64_t offset, temporary_buffer<char> data, db::timeout_clock::time_point timeout = db::no_timeout) override;
    virtual std::unique_ptr<page_cursor> read_pages(sstables::sstable_id sst, sstables::component_type component,
            uint64_t from, uint64_t to, sstables::populate_disk_cache populate, reader_permit* read_permit = nullptr) override;
    virtual std::unique_ptr<backward_page_cursor> read_pages_backwards(sstables::sstable_id sst, sstables::component_type component,
            uint64_t from, uint64_t to, sstables::populate_disk_cache populate, reader_permit* read_permit = nullptr) override;
    // Returns the cached pages of the sstable's component whose start offset
    // is in [from, to), in offset order, but at most max_pages of them - and
    // records their hits, like a cursor of read_pages() which returned all of
    // them. For tests, which check which pages the cache holds.
    future<std::vector<page>> get_pages(sstables::sstable_id sst, sstables::component_type component,
            uint64_t from, uint64_t to, size_t max_pages, sstables::populate_disk_cache populate);
    virtual future<> evict_sstable(sstables::sstable_id sst) override;
    virtual future<> evict_other_sstables(const std::unordered_set<sstables::sstable_id>& live) override;
    virtual future<> copy_sstable_from_shard(sstables::sstable_id sst, shard_id from) override;
private:
    const pages_table_info& pages_table();
    // The permit with which a lookup reads the table: that of the read which
    // it serves, if given, or else a tracking-only permit, named op_name, of
    // database::object_storage_page_cache_semaphore() (see
    // cached_pages_reader).
    reader_permit lookup_permit(const std::optional<reader_permit>& read_permit, const char* op_name);
    // Records that the given pages of an sstable's component were hit. The
    // writes may wait for memory until the timeout - that of the read which
    // hit the pages - after which the hits aren't recorded.
    future<> record_hits(sstables::sstable_id sst, int8_t component_code, std::vector<int64_t> offsets,
            db::timeout_clock::time_point timeout = db::no_timeout);
    future<> apply(mutation m, db::timeout_clock::time_point timeout = db::no_timeout);
};

} // namespace db
