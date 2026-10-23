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

#include <optional>
#include <set>
#include <unordered_map>
#include <vector>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/metrics_registration.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/core/shared_mutex.hh>
#include "db/cluster_config_manager.hh"
#include "mutation/timestamp.hh"
#include "schema/schema_fwd.hh"
#include "sstables/component_type.hh"
#include "sstables/object_storage_page_cache.hh"
#include "utils/UUID.hh"

class column_definition;
class mutation;
class reader_permit;

namespace cql3 {
class query_processor;
}

namespace query {
class result_memory_limiter;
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
    // pages go to it directly. The query processor executes the internal
    // queries of the count of the cache's pages, and of the operations on
    // whole sstables, which drain() waits for and disables - because the
    // query processor stops before the database, and before the readers
    // which use the cache are gone (see drain()).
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
    // The number of bytes in this shard's cache: the sum of the sizes of its
    // pages. It is counted in memory, as pages are cached and evicted, and
    // recounted when the node starts (see recount_cache()) - because caching
    // a page which was already cached counts it again.
    uint64_t _bytes = 0;
    // The number of bytes ever added to this shard's cache, for finding out
    // whether the cache changes (see maybe_compact_pages()).
    uint64_t _bytes_added = 0;
    // Whether _bytes was counted since the cache started (see
    // recount_cache()): before that, it is zero, and doesn't tell the disk
    // space which the pages need (see maybe_compact_pages()).
    bool _bytes_counted = false;
    // The disk space which this shard's pagecache sstables took per byte of
    // their pages, after the cache last compacted them all: the overhead of
    // the pages' rows, which depends on the sizes of the pages (see
    // maybe_compact_pages()). 1 until the first such compaction.
    double _disk_overhead = 1;
    // The most disk space which this shard's pagecache sstables may take per
    // byte which their pages need, before the cache compacts them (see
    // maybe_compact_pages()).
    double _space_amplification_limit;
    // Whether the cache is compacting all of this shard's pagecache sstables
    // (see compact_pages()).
    bool _compacting_pages = false;
    // Since when, and from which _bytes_added, the cache changed little (see
    // maybe_compact_pages()).
    lowres_clock::time_point _quiet_since = lowres_clock::now();
    uint64_t _quiet_since_bytes_added = 0;
    // Held by recount_cache(), exclusively, and by evict_sstable(), which
    // subtracts the pages it evicts from _bytes, shared: a page which the
    // count found, and which was evicted before the count ended, would stay
    // counted.
    shared_mutex _count_lock;
    // From start() until the background fiber deletes the record of the
    // previous clean shutdown (see check_clean_shutdown()), the cache adds no
    // pages: a crash before the deletion could lose their rows in
    // pagecache_hits, while the record says that the shutdown was clean.
    bool _clearing_clean_shutdown = false;
    // Whether every page of this shard's cache which a crash may leave has
    // its row in pagecache_hits: the previous shutdown was clean, or
    // reconcile() completed since. Only then does drain() record a clean
    // shutdown, and does flush_if_needed() advance the flushed-before
    // timestamp.
    bool _reconciled = false;
    // Whether the commitlog of the system tables was replayed (see
    // system_tables_replayed()), and the condition variable which the
    // background fiber's task, which reads the flushed-before timestamp
    // then, waits on.
    bool _system_tables_replayed = false;
    condition_variable _system_tables_replayed_cv;
    // A timestamp before all of the cache's writes since it was constructed
    // (see next_timestamp()) - for lowering the flushed-before timestamp if
    // the clock went back since it was recorded (see
    // after_system_tables_replayed()).
    api::timestamp_type _started_ts = next_timestamp();

    // The cached pages of each user sstable, and their bytes, whose sum is
    // _bytes - so that evicting an sstable doesn't need to read its pages to
    // find out how many bytes it evicts. An sstable takes some tens of bytes
    // here, however many pages it has.
    struct page_count {
        uint64_t bytes = 0;
        uint64_t pages = 0;
        void add(const page_count& c) noexcept {
            bytes += c.bytes;
            pages += c.pages;
        }
        void subtract(const page_count& c) noexcept {
            bytes -= std::min(bytes, c.bytes);
            pages -= std::min(pages, c.pages);
        }
    };
    using page_counts = std::unordered_map<utils::UUID, page_count>;
    page_counts _counts;
    // While recount_cache() counts the pages, those cached since it started,
    // which are added to its count when it ends.
    std::optional<page_counts> _counts_added;
    // The pages which copies wrote, and counted, but whose sstables they
    // didn't add to the cache's tables yet (see copied_pages_writer_impl).
    // recount_cache() doesn't read them, so it counts them as if they were
    // cached when it started (see count_pages_being_copied()).
    page_counts _pages_being_copied;

    // The background fiber, which counts the cache's bytes when the node
    // starts, and flushes pagecache_hits as needed (see flush_if_needed()).
    condition_variable _background_wakeup;
    std::optional<future<>> _background_fiber;

    // The cluster config manager, from which caches_flushes() reads the
    // object_storage_page_cache_populate_on_flush option of each table, while
    // it is plugged in (see plug_cluster_config()).
    cluster_config_manager* _cluster_config = nullptr;
    // Logs each table's changes of the option, on shard 0: the tables for
    // which it is true, by keyspace and name - so that a table which never
    // set it, as most don't, isn't logged.
    std::optional<cluster_config_manager::config_callback_registration> _populate_on_flush_logger;
    std::set<std::pair<sstring, sstring>> _tables_caching_flushes;
    // Follows the cluster config option which is _space_amplification_limit,
    // on shard 0, which sets it on every shard (see plug_cluster_config()).
    std::optional<cluster_config_manager::config_callback_registration> _space_amplification_limit_registration;
    bool _stopping = false;
    // Whether the background fiber should recount the cache (see
    // recount_cache()), because evict_other_sstables() deleted pages without
    // counting them, or because evict_sstable() failed to delete pages after
    // it subtracted them from the count.
    bool _recount_needed = false;
    // The writes of pages and hits, and the operations on whole sstables,
    // which drain() waits for - and after which they do nothing.
    gate _operations;
    // The memory of the results of get_page_hits()'s queries. A read which
    // populates the cache holds memory of the database's result memory
    // limiter while it asks which pages are cached, so if these queries
    // waited for the same memory, such reads could wait for each other
    // forever.
    std::unique_ptr<query::result_memory_limiter> _page_hits_result_memory;

    // Whether pages were written since the background fiber last flushed
    // pagecache_hits (see flush_if_needed()), when it last checked whether to
    // flush it, and how many times pagecache's memtable was sealed before the
    // first of those pages was written.
    bool _pages_written = false;
    lowres_clock::time_point _last_flush = lowres_clock::now();
    int64_t _pages_memtable_switches = 0;

    seastar::metrics::metric_groups _metrics;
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
    // Makes next_timestamp() return timestamps after all of those in the
    // sstables of the cache's tables. When the clock went back since they
    // were written, timestamps from the clock would be before theirs, and a
    // deletion with such a timestamp, as by eviction, wouldn't delete them.
    // Called by the background fiber once the tables are loaded, and by
    // tests.
    void skip_timestamps_past_tables();
    // For tests which skipped timestamps: lets next_timestamp() return the
    // clock's timestamps again, for the tests after them.
    static void reset_timestamps() noexcept;
    // How often the background fiber checks whether to flush pagecache_hits
    // (see flush_if_needed()).
    static constexpr auto flush_period = std::chrono::minutes(1);

    object_storage_page_cache_table(replica::database& db, cql3::query_processor& qp);
    ~object_storage_page_cache_table();

    // The cache's life cycle: start() starts the background fiber, which
    // counts the bytes in this shard's cache when the node starts, and
    // flushes pagecache_hits as needed, in the given scheduling group. It is
    // called before the cache is given to any sstable.
    //
    // On shutdown, drain() is called before the query processor stops. It
    // stops the background fiber, waits for the writes of pages and hits
    // and for the operations on whole sstables which are in progress, and
    // disables them: after it, the cache doesn't cache pages, record hits,
    // evict sstables or copy them between shards. But readers which still
    // hold the cache - the sstables are released only later - can read the
    // pages already in it, from the database.
    //
    // stop() is called after all the sstables, and so all their readers,
    // were released, and before the database stops - and before the cache
    // is destroyed. It drains the cache, if it wasn't drained.
    void start(scheduling_group sg);
    future<> drain() noexcept;
    future<> stop() noexcept;
    // Plugs in the cluster config manager, after it starts, and unplugs it,
    // before it stops - on every shard. While it is plugged in,
    // caches_flushes() reads the option of each table.
    void plug_cluster_config(cluster_config_manager& ccm);
    future<> unplug_cluster_config() noexcept;
    // Whether the cache may add pages now (see _clearing_clean_shutdown).
    // Public for tests, which wait until the database's cache, which they
    // use, starts adding pages.
    bool adds_pages() const noexcept {
        return !_clearing_clean_shutdown;
    }
    // Adds the missing rows in pagecache_hits of this shard's pages - which
    // a crash may leave (see check_clean_shutdown()). Reads only the
    // sstables of pagecache with writes since its flushed-before timestamp
    // (see flush_if_needed()) - all of them if none was recorded. Called by
    // the background fiber, after a startup which found no record of a
    // clean shutdown, and by tests.
    future<> reconcile();

    virtual future<> put_page(sstables::sstable_id sst, sstables::component_type component,
            uint64_t offset, temporary_buffer<char> data, db::timeout_clock::time_point timeout = db::no_timeout) override;
    virtual std::unique_ptr<copied_pages_writer> make_copied_pages_writer(sstables::sstable_id sst,
            sstables::component_type component) override;
    virtual future<std::vector<page_hits>> get_page_hits(sstables::sstable_id sst, sstables::component_type component,
            uint64_t from, uint64_t to, size_t max_pages) override;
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
    virtual void system_tables_replayed() noexcept override;
    virtual future<> copy_sstable_from_shard(sstables::sstable_id sst, shard_id from) override;
    // Whether the table's object_storage_page_cache_populate_on_flush option,
    // which may be set for the table, its keyspace or the cluster, is true.
    // False while the cluster config manager isn't plugged in - while the
    // node starts, before the manager does, and while it stops.
    virtual bool caches_flushes(const ::schema& s) const noexcept override;

    // The number of bytes in this shard's cache.
    uint64_t cached_bytes() const noexcept {
        return _bytes;
    }
    // Whether this shard's bytes were counted since the cache started (see
    // recount_cache()). For tests.
    bool bytes_counted() const noexcept {
        return _bytes_counted;
    }
    // Recounts the bytes in this shard's cache, by scanning all of the
    // shard's rows of pagecache_hits - which may take minutes in a large
    // cache. The background fiber does it when the node starts, and when
    // requested (see _recount_needed).
    future<> recount_cache();
    // Flushes this shard's memtable of pagecache_hits, if pages were written
    // since it was last flushed, and pagecache's memtable was sealed - to be
    // flushed - after the first of them was written (see the comment in the
    // .cc file). Called by the background fiber, at most once per
    // flush_period - unless "now" - and by tests.
    future<> flush_if_needed(bool now = false);
    // Called before a page is written to pagecache's memtable, or a row of a
    // page which is already in pagecache's sstables to pagecache_hits' (see
    // flush_if_needed()).
    void note_page_written();
    // Starts a compaction of all of this shard's pagecache sstables, in the
    // background, if they take much more disk space than their pages need,
    // or if the cache changed little for a while and its pages are spread
    // over several sstable runs (see the comment in the .cc file). Returns
    // whether the cache is then compacting them. Called by the background
    // fiber, and by tests.
    bool maybe_compact_pages();
private:
    const pages_table_info& pages_table();
    // The permit with which a lookup reads the table: that of the read which
    // it serves, if given, or else a tracking-only permit, named op_name, of
    // database::object_storage_page_cache_semaphore() (see
    // cached_pages_reader).
    reader_permit lookup_permit(const std::optional<reader_permit>& read_permit, const char* op_name);
    // Counts a page of an sstable which was added to the cache.
    void add_page_bytes(utils::UUID sstable, uint64_t size);
    // Replaces the count of the cache's pages by the given count, and the
    // pages which were cached since it started.
    void replace_counts(page_counts counts);
    void count_pages_being_copied();
    // Stops counting an sstable's pages, and returns how many there were.
    page_count forget_sstable(utils::UUID sstable);
    future<> compact_pages();
    // Sets the space amplification limit of every shard's cache, from shard
    // 0 (see plug_cluster_config()).
    future<> set_space_amplification_limit(double space_amplification_limit);
    void register_metrics();
    // Returns whether this shard's previous shutdown was recorded as clean,
    // and deletes the record. drain() records a clean shutdown.
    future<bool> check_clean_shutdown();
    future<> record_clean_shutdown() noexcept;
    // Waits until the commitlog of the system tables was replayed (see
    // system_tables_replayed()) - which may hold the last flushed-before
    // timestamp - and then lowers it if the clock went back since it was
    // recorded, and, if the previous shutdown wasn't clean, calls
    // reconcile().
    future<> after_system_tables_replayed(bool clean_shutdown);
    // A flushed-before timestamp of this shard, by its key in
    // system.scylla_local, if one was recorded - and the timestamp of its
    // write (see flush_if_needed()).
    future<std::optional<std::pair<api::timestamp_type, api::timestamp_type>>> read_flushed_before(const sstring& key);
    // Records a flushed-before timestamp of this shard, through the
    // commitlog of the system tables - with the given write timestamp, if
    // any.
    future<> record_flushed_before(const sstring& key, api::timestamp_type flushed_before,
            std::optional<api::timestamp_type> ts = std::nullopt);
    future<> run_in_background();
    // Records that the given pages of an sstable's component were hit. The
    // writes may wait for memory until the timeout - that of the read which
    // hit the pages - after which the hits aren't recorded.
    future<> record_hits(sstables::sstable_id sst, int8_t component_code, std::vector<int64_t> offsets,
            db::timeout_clock::time_point timeout = db::no_timeout);
    future<> apply(mutation m, db::timeout_clock::time_point timeout = db::no_timeout);
    class copied_pages_writer_impl;
    // Implements put_page(). Returns whether it wrote the page - which it
    // doesn't while the cache starts, for example.
    future<bool> do_put_page(sstables::sstable_id sst, sstables::component_type component,
            uint64_t offset, temporary_buffer<char> data, db::timeout_clock::time_point timeout = db::no_timeout);
};

} // namespace db
