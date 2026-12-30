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

#include <array>
#include <filesystem>
#include <map>
#include <optional>
#include <set>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/metrics_registration.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/core/shared_mutex.hh>
#include "db/cluster_config_manager.hh"
#include "db_clock.hh"
#include "mutation/timestamp.hh"
#include "schema/schema_fwd.hh"
#include "sstables/component_type.hh"
#include "sstables/hyperloglog.hh"
#include "sstables/object_storage_page_cache.hh"
#include "utils/UUID.hh"
#include "utils/chunked_vector.hh"
#include "utils/disk_space_monitor.hh"
#include "utils/miss_ratio_estimator.hh"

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
//
// Each shard's cache is limited to its share of the local disk space which
// the node's cache may take (see disk_limit()). When it grows beyond it, a
// background fiber evicts the pages which were least recently hit,
// approximately, in a compaction of the cache's sstables (see
// compact_pages()).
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
    // The settings which limit the disk space of the node's cache (see
    // disk_limit()): its size, in MiB, and its fraction of the local disk -
    // 0 for no such limit.
    uint64_t _size_in_mb;
    double _disk_fraction;
    // Whether _size_in_mb and _disk_fraction are the cache's configured
    // settings. A cache whose settings are cluster config options has the
    // options' defaults until the cluster config manager delivers them (see
    // plug_cluster_config()), and meanwhile doesn't apply them: a cache
    // configured to be larger than the default would otherwise evict most of
    // its pages whenever the node starts. A setting which isn't known only
    // raises the limit, so the cache never evicts more than it should.
    bool _size_known;
    bool _disk_fraction_known;
    // Follow the cluster config options which are these settings, on shard
    // 0, which sets them on every shard (see plug_cluster_config()).
    std::optional<cluster_config_manager::config_callback_registration> _size_in_mb_registration;
    std::optional<cluster_config_manager::config_callback_registration> _disk_fraction_registration;
    // Whether the limit applies to the disk space of the cache's tables,
    // which the cache measures (see disk_usage()), as it does - except in
    // the tests which check the eviction of pages by their bytes, in which
    // the limit applies to the bytes of the pages.
    bool _measures_disk;
    // The capacity of the local disk, from the disk space monitor (see
    // plug_disk_space_monitor()) - 0 until it tells it.
    uint64_t _disk_capacity = 0;
    // While the node's local disk is almost full, a lower limit of the disk
    // space of this shard's cache's tables, in bytes, than the configured
    // limit - see apply_disk_space() - and when it was last lowered.
    std::optional<uint64_t> _disk_limit;
    lowres_clock::time_point _disk_limit_lowered_at;
    // Whether the local disk is so full that the cache adds no pages.
    bool _disk_full = false;
    // Whether _bytes was counted (see recount_cache()): before that, it is
    // zero, and doesn't tell how much to lower _disk_limit.
    bool _bytes_counted = false;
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
    // On shard 0, tells every shard's cache of the local disk's usage after
    // each poll of the disk space monitor (see plug_disk_space_monitor()).
    utils::disk_space_monitor::signal_connection_type _disk_space_listener;
    // The number of bytes in this shard's cache: the sum of the sizes of its
    // pages. It is counted in memory, as pages are cached and evicted, and
    // each eviction pass replaces the count by its count of the pages which
    // it kept (see compact_pages()) - because caching a page which was
    // already cached counts it again.
    uint64_t _bytes = 0;
    // The number of bytes ever added to this shard's cache, for finding out
    // whether the cache changes (see maybe_compact_pages()).
    uint64_t _bytes_added = 0;
    // The disk space which this shard's pagecache sstables took per byte of
    // their pages, after the cache last compacted them all: the overhead of
    // the pages' rows, which depends on the sizes of the pages (see
    // maybe_compact_pages()). 1 until the first such compaction.
    double _disk_overhead = 1;
    // The most disk space which this shard's pagecache sstables may take per
    // byte which their pages need, before the cache compacts them (see
    // maybe_compact_pages()).
    double _space_amplification_limit;
    // The fraction of its limit to which eviction by compaction shrinks the
    // cache (see eviction_target()).
    double _eviction_target;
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

    // How many bytes of this shard's cache were last hit how long ago, for
    // choosing the cutoffs of the next eviction pass. Bucket i holds the pages
    // whose age, when the histogram was started, was at least
    // age_bucket_start(i) milliseconds, and less than the start of the next
    // bucket. The buckets grow exponentially, so they need few counters for
    // all ages, with the same relative precision.
    struct age_histogram {
        db_clock::time_point counted_at;
        uint64_t never_hit = 0;
        std::vector<uint64_t> buckets;
        // The pages which never_hit counts, by how long ago they were cached,
        // in the same buckets.
        std::vector<uint64_t> never_hit_buckets;
    };
    // The histogram of the pages, as of their last count (see
    // recount_cache()), or of the end of the last eviction pass, which
    // counts the pages which it keeps.
    age_histogram _ages;
    // The number of hits of pages which were recorded since _ages was built,
    // by the minute of the hit (since the epoch). The pages' ages in _ages are
    // of their earlier hits, so an eviction pass, which starts with _ages,
    // corrects them with these (see count_pages_left()). When it has
    // max_hits_since_ages entries, pairs of them are merged, each at the later
    // minute, as in _never_hit_added.
    static constexpr size_t max_hits_since_ages = 1024;
    std::map<int64_t, uint64_t> _hits_since_ages;
    // About how many distinct pages these hits were of: a page which was hit
    // all the time had its hit recorded many times. And likewise since the
    // count which builds the next _ages started, which replaces it then (see
    // replace_ages()). With 4096 registers of a byte, the estimate's standard
    // error is 1.6%.
    static constexpr uint8_t hit_pages_precision = 12;
    hll::HyperLogLog _hit_pages_since_ages{hit_pages_precision};
    hll::HyperLogLog _hit_pages_since_count{hit_pages_precision};
    // The bytes of the pages cached without a hit since _ages was built -
    // also those copied from another shard, and those which reconcile()
    // found - by the time when they were cached, or a little later: when it
    // has max_never_hit_added entries, pairs of them are merged, each at the
    // later time, so that a page is never taken to be older than it is.
    static constexpr size_t max_never_hit_added = 1024;
    std::map<db_clock::time_point, uint64_t> _never_hit_added;
    // The bytes of the pages cached with a hit since _ages was built - which
    // flushes and compactions copy with their last hits - by the time of the
    // hit, merged like _never_hit_added. A page cached during an eviction pass
    // with a hit from before the pass started is dropped with the pages which
    // the pass read (see replace_ages()), until the next pass reads it.
    static constexpr size_t max_hit_added = 1024;
    std::map<db_clock::time_point, uint64_t> _hit_added;
    // _stats.overflow_unwritten_pages when the last eviction pass started.
    uint64_t _overflow_unwritten_at_pass_start = 0;
    // The last eviction pass evicts the pages which were last hit before
    // this time (see choose_cutoffs()) - none if it is min(), and all of
    // them if it is max().
    db_clock::time_point _cutoff = db_clock::time_point::min();
    // The pages hit since this time are kept by the last eviction pass, and
    // older ones may be evicted - nothing before the first pass. See
    // eviction_age().
    std::optional<db_clock::time_point> _keeps_hits_since;

    // Estimates how many misses this shard's cache would have if it were
    // smaller or larger - by the given factors - from the pages which the
    // reads which may populate the cache read: their hits and misses (see
    // note_reference()). The estimate is of an LRU cache, which the order of
    // eviction approximates, and the factors multiply the cache's
    // average size (see estimated_size()). With at most 8192 sampled pages,
    // it takes about 1 MiB of memory.
    static constexpr std::array<double, 6> estimated_size_ratios{0.25, 0.5, 1, 2, 4, 8};
    utils::miss_ratio_estimator _miss_ratio_estimator{
            std::vector<double>(estimated_size_ratios.begin(), estimated_size_ratios.end()), 8192};

    // The pages whose hits were recorded since the last eviction pass
    // started. Another hit of such a page isn't recorded, to save writes: a
    // page which is read many times is written at most once per pass. So a
    // page's recorded last hit is its first hit in the last pass in which
    // it was hit, which makes the order in which pages are evicted accurate
    // only to within a pass.
    //
    // They are remembered in a Bloom filter, of 10 bits per page with 7 hash
    // functions - about 1.2 bytes per page, rather than tens of bytes for a
    // set of the pages' keys - so it remembers all the pages hit in a pass,
    // not just a few of them. But about 1% of the pages which it doesn't
    // hold seem to be in it: the first hit of such a page in a pass isn't
    // recorded, so the page keeps the last hit it had - from an earlier
    // pass, or none - and it may be evicted a pass earlier than it should.
    // The filter is emptied, with a new seed, when an eviction pass starts,
    // so the same pages aren't misjudged on every pass.
    //
    // But a pass starts only when the cache is full, so until it first fills
    // - which may take days - the filter would hold every page hit since the
    // cache started, and record only its first hit: a page which is read all
    // the time would keep the hit of its first read, and look older than a
    // page which was read once, recently - and the first pass which evicts
    // pages which were hit would evict it first. So the filter is also
    // emptied when it is older than an eighth of the span of time whose hits
    // eviction must order (see maybe_reset_hit_filter()): the age of the last
    // pass's cutoff (see _cutoff), or the time since the cache started, while
    // no pass evicted pages by their hits. So a page which is read all the
    // time is recorded as hit within an eighth of that span, much later than
    // the cutoff. And as the span grows, the filter
    // is emptied ever more rarely, which bounds the writes of the hits of
    // pages which are read all the time: the time since the cache started
    // grows by an eighth with each reset, so a cache which fills in a month
    // empties its filter about 80 times. Its bits are
    // in a chunked_vector, which allocates small chunks, not one large array
    // - which may fail or stall when memory is fragmented.
    //
    // The filter is sized for as many pages as the cache can hold (see
    // hit_filter_pages()), in at most the memory of
    // object_storage_page_cache_hit_filter_size_in_kb, and emptied and sized
    // again when these settings change. When it holds that many pages, more
    // pages aren't added to it, which would make it misjudge more pages: their
    // hits are recorded every time. A Bloom filter can't forget a page, so a
    // page which is cached while it is in the filter - cached again after it
    // was evicted, say - is written with a hit now (see do_put_page()), rather
    // than with its next hit.
    struct page_key {
        utils::UUID sstable;
        sstables::component_type component;
        uint64_t offset;
    };
    utils::chunked_vector<uint64_t> _hit_filter;
    // How many pages the filter is sized for, how many it holds, and the
    // seed of its hash functions.
    uint64_t _hit_filter_pages = 0;
    uint64_t _hit_filter_size = 0;
    uint64_t _hit_filter_seed = 0;
    // Whether a page was hit. Until then, the filter takes no memory - on a
    // node which has no keyspace with disk_cache, never. The first hit sizes
    // it, only once (see remember_hit()).
    bool _hit_filter_needed = false;
    // When the filter was last emptied, and when the cache started.
    db_clock::time_point _hit_filter_reset_at = db_clock::now();
    db_clock::time_point _started_at = db_clock::now();
    // The most memory, in KiB, which the filter takes. 0 means to record
    // every hit.
    uint64_t _hit_filter_size_in_kb;
    // Follows the cluster config option which is _hit_filter_size_in_kb,
    // like _size_in_mb_registration.
    std::optional<cluster_config_manager::config_callback_registration> _hit_filter_size_in_kb_registration;
    // Follows the cluster config option which is _space_amplification_limit,
    // like _size_in_mb_registration.
    std::optional<cluster_config_manager::config_callback_registration> _space_amplification_limit_registration;
    // Follows the cluster config option which is _eviction_target, like
    // _size_in_mb_registration.
    std::optional<cluster_config_manager::config_callback_registration> _eviction_target_registration;
    // The cluster config manager, from which caches_flushes() reads the
    // object_storage_page_cache_populate_on_flush option of each table, while
    // it is plugged in (see plug_cluster_config()).
    cluster_config_manager* _cluster_config = nullptr;
    // Logs each table's changes of the option, on shard 0: the tables for
    // which it is true, by keyspace and name - so that a table which never
    // set it, as most don't, isn't logged.
    std::optional<cluster_config_manager::config_callback_registration> _populate_on_flush_logger;
    std::set<std::pair<sstring, sstring>> _tables_caching_flushes;

    // The keys of the pages which put_page() is writing, with how many writes
    // of each are in progress. put_page() writes a page's row in
    // pagecache_hits and then the page, so until it wrote both, the row may
    // have no page - and the count of the cache's bytes, and an eviction
    // pass, which delete the rows without pages, must not delete it (see
    // get_writes_in_progress()).
    //
    // A compaction or a flush which copies pages writes many pages of a
    // component, so it has one entry for all of them, whose offset is
    // whole_component.
    static constexpr int64_t whole_component = -1;
    struct page_being_put {
        int16_t shard;
        utils::UUID sstable;
        int8_t component;
        int64_t offset;
        bool operator==(const page_being_put&) const = default;
    };
    struct page_being_put_hash {
        size_t operator()(const page_being_put& k) const noexcept;
    };
    std::unordered_map<page_being_put, size_t, page_being_put_hash> _pages_being_put;
    // The sstables whose pages copy_sstable_from_shard() is copying to this
    // shard. It copies all of an sstable's rows in pagecache_hits, and then
    // all of its pages, so their rows may have no pages yet, as above.
    std::unordered_set<utils::UUID> _sstables_being_copied;
    // The pages which are being written now, whose rows in pagecache_hits may
    // not have pages yet: those in _pages_being_put, and all those of the
    // sstables in _sstables_being_copied.
    struct writes_in_progress {
        std::unordered_map<utils::UUID, std::unordered_map<int8_t, std::unordered_set<int64_t>>> pages;
        std::unordered_set<utils::UUID> sstables;
        // Whether any page of the component is being written.
        bool contains(utils::UUID sstable, int8_t component) const;
        bool contains(utils::UUID sstable, int8_t component, int64_t offset) const;
    };
    writes_in_progress get_writes_in_progress() const;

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
    // While the pages are being counted - by an eviction pass, or by
    // recount_cache() - those cached since it started, which are added to its
    // count when it ends.
    std::optional<page_counts> _counts_added;
    // The pages which copies wrote, and counted, but whose sstables they
    // didn't add to the cache's tables yet (see copied_pages_writer_impl).
    // A count, or an eviction pass, doesn't read them, so it counts them as
    // if they were cached when it started (see count_pages_being_copied()).
    page_counts _pages_being_copied;
    // An eviction pass: a compaction of all of this shard's pagecache
    // sstables which doesn't write the pages which it evicts to its output
    // (see compact_pages()).
    struct eviction_pass {
        // Whether the cache was over its limit when the pass started.
        // Otherwise, the pass evicts nothing.
        bool evicts;
        // Evicts the pages which were never hit and were cached before
        // never_hit_cutoff, and those last hit before hit_cutoff - until
        // the cache is at its eviction_target(). They are chosen again as the
        // pass advances (see choose_cutoffs()).
        db_clock::time_point never_hit_cutoff = db_clock::time_point::min();
        db_clock::time_point hit_cutoff = db_clock::time_point::min();
        // Whether the pass found that the pages which were never hit aren't
        // enough to evict, so that it evicts pages which were hit too.
        bool evicts_hit_pages = false;
        // How the pass corrects the count as it reads the pages (see
        // evicting_reader): whether it counts the pages which have no row
        // with a size, and the rows without a page which it stops counting -
        // those whose size was written since this time (see
        // _rows_counted_since). A pass which doesn't evict doesn't correct
        // the count until it ends.
        bool counts_pages_without_rows = false;
        api::timestamp_type uncounts_rows_since = api::max_timestamp;
        // Whether the pass kept pages without writing their missing rows.
        bool rows_missing = false;
        // Before all of the cache's writes since the pass started, and after
        // all those whose pages the pass reads.
        api::timestamp_type started_ts;
        // The writes which were in progress at started_ts: the pass may not
        // read their pages, although their rows are older.
        writes_in_progress being_written;
        // The pages which the pass kept, and the histogram of their ages,
        // for choosing the cutoffs of the next pass.
        page_counts kept;
        // The bytes of all the pages which the pass kept, also of sstables
        // which were evicted later in the pass: these pages are in the
        // compaction's output too, and take disk space.
        uint64_t written_bytes = 0;
        age_histogram ages;
        page_count evicted;
        // The pages which the pass didn't read yet: their bytes, and the
        // histogram of their ages. The pages are counted when the pass starts,
        // and some may be hit since.
        uint64_t left_bytes = 0;
        age_histogram left;
        // The fraction of the bytes which the pass planned to keep when it
        // started.
        double planned_to_keep = 1;
        // How many more bytes of pages the pass reads before it chooses the
        // cutoffs again.
        uint64_t until_choice = 0;
        // Whether pages which were never hit were cached faster than they
        // were evicted before the pass, so that some weren't cached.
        bool overflowed = false;
        // Whether the pass may stop before it read all the pages (see
        // advance_pass()), and whether it did.
        bool may_stop;
        bool stopped = false;
        // The sstables which were evicted during the pass, which drops their
        // pages.
        std::unordered_set<utils::UUID> evicted_sstables;
        // Whether the pass read all the pages.
        bool finished = false;
    };
    std::optional<eviction_pass> _eviction_pass;
    // Whether the last eviction pass evicted pages but didn't read all of them
    // - because it stopped (see advance_pass()), failed, or was stopped by a
    // user - so another one needs to start. The pages which the pass dropped
    // from the sstables which it didn't replace are still cached, without rows
    // in pagecache_hits, so only another pass finds them (see
    // evicting_reader). Also set when recount_cache() missed such pages (see
    // _rows_missing).
    bool _pass_incomplete = false;
    // Whether pagecache_hits has no rows for some of the pages which the last
    // eviction pass counted, because it couldn't write them (see
    // evicting_reader::apply_changes()). Then the pass's count is right, so
    // the next pass doesn't count these pages again - while recount_cache()
    // would miss them, so if it is called, it sets _pass_incomplete.
    bool _rows_missing = false;
    // The rows of pagecache_hits whose size was written since this time are
    // in the count, also if their page is gone (see evicting_reader): all of
    // them after recount_cache(), and those written since the last eviction
    // pass started after a pass - whose count drops the rows which it doesn't
    // find with their pages, and the older rows of the pages which it
    // evicts.
    api::timestamp_type _rows_counted_since = api::min_timestamp;
    // How many of the last eviction passes, in a row, left the pages which
    // they found over the cache's limit, without those cached during them.
    unsigned _insufficient_passes = 0;
    // How many of the last completed eviction passes, in a row, left the
    // cache over its limit, the time until which the next pass waits after
    // them, and the limit which they left the cache over (see
    // waits_before_pass()).
    unsigned _passes_left_over_limit = 0;
    lowres_clock::time_point _next_pass_after = lowres_clock::time_point::min();
    uint64_t _limit_left_over = 0;
    // The reader of an eviction pass, and the reader of pagecache_hits which
    // it uses.
    class evicting_reader;
    class page_hits_reader;

    // The background fiber which evicts pages when the cache is too large.
    condition_variable _eviction_needed;
    std::optional<future<>> _evictor;
    bool _stopping = false;
    // Whether the background fiber should recount the cache (see
    // recount_cache()), because evict_other_sstables() deleted pages without
    // counting them, because evict_sstable() failed to delete pages after it
    // subtracted them from the count, or because an eviction pass which
    // evicted pages didn't complete (see compact_pages()).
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
    // first of those pages was written - and whether pages were evicted since
    // pagecache was last flushed (see flush_evictions()).
    bool _pages_written = false;
    lowres_clock::time_point _last_flush = lowres_clock::now();
    int64_t _pages_memtable_switches = 0;
    bool _pages_evicted = false;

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

    // A cache whose settings are cluster config options - its limit is
    // object_storage_page_cache_disk_fraction of the local disk, or
    // object_storage_page_cache_size_in_mb, and the memory of the filter of
    // the pages whose hits it recorded is
    // object_storage_page_cache_hit_filter_size_in_kb - which it follows
    // while the cluster config manager is plugged in (see
    // plug_cluster_config()).
    object_storage_page_cache_table(replica::database& db, cql3::query_processor& qp);
    ~object_storage_page_cache_table();
    // A cache with the given settings, for tests - which limits the bytes of
    // its pages, unless it is told to measure the disk space of its tables
    // (see set_measures_disk()).
    object_storage_page_cache_table(replica::database& db, cql3::query_processor& qp, uint64_t size_in_mb,
            uint64_t hit_filter_size_in_kb);

    // The cache's life cycle: start() starts the background fiber which
    // evicts pages when this shard's cache is too large, which runs in the
    // given scheduling group. It is called before the cache is given to any
    // sstable.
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
    // before it stops - on every shard. While it is plugged in, the cache
    // follows the options which are its settings: shard 0 is told of their
    // values, and sets them on every shard - and caches_flushes() reads the
    // option of each table.
    void plug_cluster_config(cluster_config_manager& ccm);
    future<> unplug_cluster_config() noexcept;
    // Whether the cache may add pages now (see _disk_full and
    // _clearing_clean_shutdown). Public for tests, which wait until the
    // database's cache, which they use, starts adding pages.
    bool adds_pages() const noexcept {
        return !_disk_full && !_clearing_clean_shutdown;
    }
    // Adds the missing rows in pagecache_hits of this shard's pages - which
    // a crash may leave (see check_clean_shutdown()). Reads only the
    // sstables of pagecache with writes since its flushed-before timestamp
    // (see flush_if_needed()) - all of them if none was recorded. Called by
    // the background fiber, after a startup which found no record of a
    // clean shutdown, and by tests.
    future<> reconcile();
    // Returns whether this shard's previous shutdown was recorded as clean,
    // and deletes the record. drain() records a clean shutdown - and whether
    // an eviction pass is needed to find pages without rows, which then
    // starts even if the cache isn't over its limit. Called by the background
    // fiber, and by tests.
    future<bool> check_clean_shutdown();
    // Plugs in the disk space monitor of the node's local disk, on shard 0,
    // which tells the caches of all the shards of the disk's usage, until
    // drain() (see apply_disk_space()).
    void plug_disk_space_monitor(utils::disk_space_monitor& dsm);
    // Follows the local disk's capacity - which the limit, and the size of
    // the filter of the pages whose hits were recorded, depend on - and
    // lowers this shard's limit, or restores it, and stops adding pages, or
    // resumes, by the disk's usage. Called by the disk space monitor (see
    // plug_disk_space_monitor()), and by tests.
    future<> apply_disk_space(const std::filesystem::space_info& space);
    // This shard's limit of the disk space of the cache's tables, in bytes,
    // or 0 if the cache is unlimited: its share of the lower of the
    // configured limits (see _size_in_mb) - or less, while the local disk is
    // almost full. For metrics, and tests.
    uint64_t disk_limit() const noexcept;
    // disk_limit(), unless the local disk is almost full.
    uint64_t configured_disk_limit() const noexcept;
    // The disk space which this shard's sstables of the cache's tables take
    // - 0 if the cache doesn't measure it (see _measures_disk). For metrics,
    // and tests.
    uint64_t disk_usage() const noexcept;
    // This shard's limit of the bytes of its pages, or 0 if the cache is
    // unlimited: the bytes of pages which, with their rows, take disk_limit()
    // on disk, without the space of evicted pages (see
    // disk_per_page_byte()). For metrics, and tests.
    uint64_t limit() const noexcept;
    // Sets the configured size of this shard's cache, as set_size_in_mb() does
    // on every shard. For tests, whose caches aren't the database's.
    future<> set_local_size_in_mb(uint64_t size_in_mb);
    // Likewise, for the fraction of the local disk.
    future<> set_local_disk_fraction(double disk_fraction);
    // Sets whether the limit applies to the disk space of the cache's tables
    // (see _measures_disk). For tests.
    void set_measures_disk(bool measures) noexcept {
        _measures_disk = measures;
        _eviction_needed.signal();
    }
    // Whether the cache is compacting all of this shard's pagecache sstables
    // (see maybe_compact_pages()). For tests.
    bool compacting_pages() const noexcept {
        return _compacting_pages;
    }
    // Whether this shard's bytes were counted since the cache started (see
    // recount_cache()). For tests.
    bool bytes_counted() const noexcept {
        return _bytes_counted;
    }

    virtual future<> put_page(sstables::sstable_id sst, sstables::component_type component,
            uint64_t offset, temporary_buffer<char> data, db::timeout_clock::time_point timeout = db::no_timeout) override;
    virtual void note_cached_page_read(sstables::sstable_id sst, sstables::component_type component,
            uint64_t offset, uint64_t size) noexcept override;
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
    // How long a page which isn't hit stays in this shard's cache, now that
    // it is full: the last eviction pass kept the pages which were hit more
    // recently than this, and may have evicted older ones - while the pages
    // which were never hit since they were cached are evicted first,
    // regardless. Zero before the cache first needed to evict, when it
    // evicts pages regardless of their hits (see choose_cutoffs()), or when
    // it evicts only pages which were never hit, and holds no page which
    // was.
    db_clock::duration eviction_age() const noexcept;
    // The miss ratio estimator (see _miss_ratio_estimator).
    const utils::miss_ratio_estimator& miss_ratio_estimator() const noexcept {
        return _miss_ratio_estimator;
    }
    // Recounts the bytes in this shard's cache, and rebuilds the histogram of
    // how long ago they were last hit, by scanning all of the shard's rows of
    // pagecache_hits - which may take minutes in a large cache. It also
    // deletes the rows of components which have no pages. The background
    // fiber does it when the node starts, and when requested (see
    // _recount_needed) - but not before each eviction pass, which starts with
    // the count of the previous one (see compact_pages()).
    future<> recount_cache();
    // The cutoffs for evicting at least "to_free" bytes from this shard's
    // cache, according to the given histogram of the pages, when evicting only
    // pages which were never hit wasn't enough: the pages which were last hit
    // longest ago, and those which were never hit and were cached longest
    // ago - taking such a page to be never_hit_age_factor times older than it
    // is (see choose_cutoffs()).
    struct eviction_cutoffs {
        db_clock::time_point never_hit;
        db_clock::time_point hit;
    };
    static constexpr int never_hit_age_factor = 4;
    static eviction_cutoffs choose_eviction_cutoffs(const age_histogram& ages, uint64_t to_free);
    // Sets _keeps_hits_since, when an eviction pass chooses a new _cutoff.
    void set_keeps_hits_since();
    // Tells _miss_ratio_estimator of a page which a read which may populate
    // the cache read - from the cache or from the object store - and of a
    // page which a compaction or a flush cached, with the last hit it gave it
    // (if any).
    void note_reference(sstables::sstable_id sst, sstables::component_type component, uint64_t offset, uint64_t size) noexcept;
    void note_copy(sstables::sstable_id sst, sstables::component_type component, uint64_t offset, uint64_t size,
            std::optional<db_clock::time_point> last_hit) noexcept;
    static uint64_t estimator_group(sstables::sstable_id sst) noexcept;
    // The size of the cache which _miss_ratio_estimator estimates as 1x: its
    // average size when it is full.
    uint64_t estimated_size() const noexcept;
    // The number of buckets of an age_histogram, the start of bucket i, in
    // milliseconds, and the bucket of the given age.
    static constexpr size_t age_buckets = 1 + 4 * 48;
    static int64_t age_bucket_start(size_t i);
    static size_t age_bucket(int64_t age_ms);
    // Empties the filter of pages hit in a pass if, at the given time, it is
    // older than its lifetime (see _hit_filter). Called by the background
    // fiber at least once per flush_period, and by tests.
    future<> maybe_reset_hit_filter(db_clock::time_point now = db_clock::now());
    // The memory of the filter of pages hit in a pass. For tests.
    size_t hit_filter_memory() const noexcept {
        return _hit_filter.size() * sizeof(uint64_t);
    }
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
    // Flushes this shard's memtable of pagecache, if pages were evicted since
    // it was last flushed - by evict_sstable() or evict_other_sstables(),
    // whose deletions free disk space only once they are flushed and
    // compacted. Called by compact_pages(), by flush_if_needed() while the
    // local disk is almost full, and by tests.
    future<> flush_evictions();
    // Starts a compaction of all of this shard's pagecache sstables, in the
    // background, if the cache is larger than its limit, to evict pages, or if
    // they take much more disk space than their pages need, or if the cache
    // changed little for a while and its pages are spread over several sstable
    // runs (see the comment in the .cc file). Returns whether the cache is
    // then compacting them. Called by the background fiber, and by tests.
    bool maybe_compact_pages();
    // Compacts all of this shard's pagecache sstables, and evicts pages if
    // the cache is larger than its limit. Called by maybe_compact_pages(), in
    // the background, and by tests.
    future<> compact_pages();
private:
    // Compacts all of this shard's pagecache_hits sstables, after an eviction
    // pass which deleted most of its rows (see compact_pages()).
    future<> compact_hits();
    const pages_table_info& pages_table();
    // The permit with which a lookup reads the table: that of the read which
    // it serves, if given, or else a tracking-only permit, named op_name, of
    // database::object_storage_page_cache_semaphore() (see
    // cached_pages_reader).
    reader_permit lookup_permit(const std::optional<reader_permit>& read_permit, const char* op_name);
    // Starts counting the pages left for an eviction pass to read, which are
    // all of the cache's pages.
    void count_pages_left(eviction_pass& pass) const;
    // Replaces _ages by a histogram built at the given time, and forgets the
    // hits recorded before it.
    void replace_ages(age_histogram ages);
    // Chooses the cutoffs of an eviction pass, for the pages left for it to
    // read.
    void choose_cutoffs(eviction_pass& pass);
    // The bytes of the pages which the pass didn't read yet, and which it
    // will evict with the cutoffs which it has.
    static uint64_t evictable_bytes_left(const eviction_pass& pass);
    // Called for each page which an eviction pass reads, before it decides
    // whether to evict the page. Once in a while it chooses the pass's
    // cutoffs again, or throws a compaction_stopped_exception to stop it.
    void advance_pass(eviction_pass& pass, uint64_t size, std::optional<db_clock::time_point> last_hit, db_clock::time_point cached_at);
    // Whether an eviction pass evicts a page, given when it was last hit, and
    // when it was cached.
    bool should_evict(const eviction_pass& pass, std::optional<db_clock::time_point> last_hit, db_clock::time_point cached_at) const;
    // Counts a page of an sstable which was added to the cache, with its last
    // hit, if any.
    void add_page_bytes(utils::UUID sstable, uint64_t size, std::optional<db_clock::time_point> last_hit);
    // Replaces the count of the cache's pages by the given count, and the
    // pages which were cached since it started.
    void replace_counts(page_counts counts);
    void count_pages_being_copied();
    // Stops counting an sstable's pages, and returns how many there were.
    page_count forget_sstable(utils::UUID sstable);
    static void add_never_hit_to_histogram(age_histogram& h, db_clock::time_point cached_at, int64_t size);
    // Set the settings of every shard's cache, from shard 0 (see
    // plug_cluster_config()).
    future<> set_size_in_mb(uint64_t size_in_mb);
    future<> set_disk_fraction(double disk_fraction);
    future<> set_hit_filter_size_in_kb(uint64_t hit_filter_size_in_kb);
    future<> set_space_amplification_limit(double space_amplification_limit);
    future<> set_eviction_target(double eviction_target);
    future<> record_clean_shutdown() noexcept;
    // Waits until the commitlog of the system tables was replayed (see
    // system_tables_replayed()) - which may hold the last flushed-before
    // timestamps - and then lowers them if the clock went back since they
    // were recorded, and, if the previous shutdown wasn't clean, calls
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
    // The disk space which the cache's tables take per byte of its pages,
    // without the space of evicted pages: the overhead of the pages' rows in
    // pagecache, as of the last compaction of all its sstables
    // (_disk_overhead), and the rows in pagecache_hits. 1 if the cache
    // doesn't measure its disk space (see _measures_disk).
    double disk_per_page_byte() const noexcept;
    // Whether this shard's cache is larger than its limit, and should evict
    // pages: its tables take more disk space than disk_limit() - also when
    // that is the space of evicted pages - or its pages, some of which may
    // not be on disk yet, are more than limit(). Not before its settings are
    // known (see _size_known).
    bool over_limit() const noexcept;
    // Whether an eviction pass which the cache needs waits, after passes which
    // left it over its limit, because the limit wasn't lowered since (see
    // compact_pages()).
    bool waits_before_pass() const noexcept;
    // Whether the cache is more than 10% over its limit: its tables' disk
    // space over disk_limit(), or its pages over limit().
    bool far_over_limit() const noexcept;
    // Whether a write to the cache's tables would now wait for memory. The
    // cache's own writes which make room - the deletions of the recount, and
    // the changes of an eviction pass - don't wait for it, but are skipped,
    // because the pass may be what frees the disk on which the memtables are
    // flushed, and waiting could deadlock.
    bool put_page_would_wait() const noexcept;
    void register_metrics();
    future<> evict_in_background();
    // The size to which an eviction pass evicts the cache. The limit may
    // change during a pass - with the configured limits, or with the local
    // disk's usage - so the pass reads it again for each page (see
    // should_evict()).
    uint64_t eviction_target() const noexcept;
    // Adds a page to a histogram, or removes it.
    static void add_to_histogram(age_histogram& h, std::optional<db_clock::time_point> last_hit, int64_t size);
    // The bytes of the pages in the histogram which were hit.
    static uint64_t hit_bytes(const age_histogram& h) noexcept;
    // Records that the given pages of an sstable's component were hit -
    // except those whose hits were already recorded since the last eviction
    // pass started (see _hit_filter). The writes may wait for memory until
    // the timeout - that of the read which hit the pages - after which the
    // hits aren't recorded.
    future<> record_hits(sstables::sstable_id sst, sstables::component_type component,
            int8_t component_code, std::vector<int64_t> offsets,
            db::timeout_clock::time_point timeout = db::no_timeout);
    // How many pages the filter of pages hit in a pass should be sized for.
    uint64_t hit_filter_pages() const noexcept;
    // Empties the filter of pages hit in a pass, and sizes it again. The
    // former yields while it fills the filter's bits; the latter doesn't.
    // "now" is when it is emptied - given by tests.
    future<> reset_hit_filter(db_clock::time_point now = db_clock::now());
    void reset_hit_filter_now();
    // Resets the filter if the settings changed the size it should have.
    future<> resize_hit_filter();
    // How long the filter is kept before it is emptied, if no eviction pass
    // starts (see _hit_filter).
    db_clock::duration hit_filter_lifetime(db_clock::time_point now) const noexcept;
    // Whether the filter holds the page, and adds it to the filter.
    bool hit_in_pass(const page_key& key) const noexcept;
    void remember_hit(const page_key& key) noexcept;
    future<> apply(mutation m, db::timeout_clock::time_point timeout = db::no_timeout);
    class copied_pages_writer_impl;
    // Counts a page which is cached, whose hits row was written - which
    // put_page() and copied_pages_writer do for each page they write.
    void count_cached_page(sstables::sstable_id sst, int8_t component_code, uint64_t offset, uint64_t size,
            std::optional<db_clock::time_point> last_hit);
    // Implements put_page(). Returns whether it wrote the page - which it
    // doesn't when the local disk is almost full, for example.
    future<bool> do_put_page(sstables::sstable_id sst, sstables::component_type component,
            uint64_t offset, temporary_buffer<char> data, db::timeout_clock::time_point timeout = db::no_timeout);
};

} // namespace db
