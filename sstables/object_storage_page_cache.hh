/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

// This file is part of the object storage page cache (the 'disk_cache': 'pages'
// keyspace storage option). It defines the interface through which the sstables
// code uses the cache, which is implemented in
// db/object_storage_page_cache_table.hh. How the cache splits sstable
// components into pages is in object_storage_page_cache_geometry.hh.

#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <unordered_set>
#include <vector>
#include <seastar/core/future.hh>
#include <seastar/core/shard_id.hh>
#include <seastar/core/temporary_buffer.hh>
#include "schema/schema_fwd.hh"
#include "sstables/component_type.hh"
#include "sstables/object_storage_page_cache_stats.hh"
#include "sstables/types.hh"
#include "sstables/types_fwd.hh"
#include "db_clock.hh"
#include "db/timeout_clock.hh"
#include "seastarx.hh"

class reader_permit;

namespace sstables {

// An abstract interface to the object storage page cache: byte ranges ("pages")
// of sstable components, which were read from the object store and are kept on
// the node's disk, so that reading them again does not need another request to
// the object store.
//
// The only implementation is db::object_storage_page_cache_table (in
// db/object_storage_page_cache_table.hh), which stores the pages in the
// system_cache.pagecache table. The sstables code uses only this interface,
// so it does not depend on the code that reads and writes tables, and can
// be tested with a fake cache.
//
// Each shard has its own cache, of the sstables that it owns, and all the
// methods work on the cache of the calling shard.
//
// All offsets are positions in the component's file as it is stored on the
// object store. In particular, a compressed Data component is cached in
// compressed chunks, and the offset of a page is the position of its chunk
// in the compressed file - never a position in the uncompressed data.
class object_storage_page_cache {
public:
    struct page {
        uint64_t offset;
        temporary_buffer<char> data;
    };

    // A cached page's offset and size, and when it was last hit (nothing if
    // it was never hit since it was cached). A size of 0 means that the page
    // isn't cached after all: its hit was recorded after it was evicted.
    struct page_hits {
        uint64_t offset;
        uint64_t size;
        std::optional<db_clock::time_point> last_hit;
    };

    virtual ~object_storage_page_cache() = default;

    // Caches a page of the sstable's component, which starts at the given
    // offset. A page already cached at the same offset is replaced. Caching
    // a page doesn't count as a hit of it (see read_pages()). Writing the page
    // may wait for memory, until the timeout - the timeout of the read which
    // caches the page - and then fails with timed_out_error.
    virtual future<> put_page(sstable_id sst, component_type component,
            uint64_t offset, temporary_buffer<char> data, db::timeout_clock::time_point timeout = db::no_timeout) = 0;

    // Whether put_page() would now wait for memory - for a read which has no
    // timeout, and which therefore doesn't cache the page rather than wait.
    virtual bool put_page_would_wait() const noexcept = 0;

    // Tells the cache that a read which may populate it read a page from the
    // object store which was already cached, and so didn't cache it again
    // (see make_page_cached_source()). The cache's estimate of the misses
    // which it would have at other sizes counts it as a read of the page,
    // as it counts the pages which put_page() caches.
    virtual void note_cached_page_read(sstable_id sst, component_type component, uint64_t offset, uint64_t size) noexcept = 0;

    // Caches the pages of an sstable's component which a compaction wrote
    // with the data of pages that were cached, or which a memtable flush
    // caches (see object_storage_page_cache_compaction.hh). Each page gets
    // the last hit of the pages whose data it holds, if any, so it is evicted
    // when they would have been.
    //
    // A flush must not wait for the memory of memtables, which only flushes
    // free - nor must a compaction, which a flush may wait for (see
    // compaction_manager::maybe_wait_for_sstable_count_reduction()). So the
    // pages aren't written through memtables, as those of put_page() are,
    // but directly to sstables of the cache's tables, as they come, in
    // offset order. They are cached only when finish() adds these sstables
    // to the tables.
    class copied_pages_writer {
    public:
        virtual ~copied_pages_writer() = default;
        // Writes the page which starts at the given offset, after the pages
        // written before it. Returns whether it will be cached: it isn't,
        // for example, when the local disk is almost full.
        virtual future<bool> put(uint64_t offset, temporary_buffer<char> data, std::optional<db_clock::time_point> last_hit) = 0;
        // Caches the written pages. If it isn't called, or fails, none of
        // them are cached.
        virtual future<> finish() = 0;
        // Should be called, and waited for, before the writer is destroyed:
        // a writer which is destroyed without it deletes what it wrote in
        // the background.
        virtual future<> close() noexcept = 0;
    };

    // Returns a writer of the copied pages of the sstable's component - or
    // nothing, if the cache stopped, and caches no more pages.
    virtual std::unique_ptr<copied_pages_writer> make_copied_pages_writer(sstable_id sst, component_type component) = 0;

    // Returns which pages of the sstable's component are cached, and when
    // they were last hit: those whose start offset is in [from, to), in
    // offset order - but at most max_pages of them, so fewer than max_pages
    // means that there are no more. Unlike read_pages(), it doesn't read the
    // pages themselves, and never records hits.
    virtual future<std::vector<page_hits>> get_page_hits(sstable_id sst, component_type component,
            uint64_t from, uint64_t to, size_t max_pages) = 0;

    // A read of the cached pages of a range of an sstable component, which
    // returns the pages one by one, at increasing offsets (see read_pages()).
    // It keeps its position in the cache between pages, so reading a long
    // range of cached pages looks it up in the cache only once - and a read
    // which saves its sstable reader between pages of a query (in the
    // querier cache) keeps its cursor with it.
    class page_cursor {
    public:
        virtual ~page_cursor() = default;
        // Returns the cached page which starts at the given offset, or an
        // empty buffer if no page starts there. Each call must be for a
        // larger offset than the previous one. With populate_disk_cache::yes
        // (see read_pages()), it records that the page was hit.
        virtual future<temporary_buffer<char>> get_page(uint64_t offset) = 0;
        // Must be called, and waited for, before the cursor is destroyed.
        virtual future<> close() noexcept = 0;
    };

    // Returns a cursor over the cached pages of the sstable's component whose
    // start offset is in [from, to).
    //
    // "from" and "to" may be any offsets, but only the start offset of each
    // page is compared to them: a page that starts before "to" is returned
    // whole even if it extends beyond "to", while a page that starts before
    // "from" is not returned even if it extends into the range. So "from" is
    // normally the start offset of the first page the caller needs, and "to"
    // any offset after the start offset of the last page it needs.
    //
    // With populate_disk_cache::yes - for a user's read, which may populate
    // the cache - the cursor records that the pages it returns were hit, for
    // choosing which pages to evict when the cache is full. A read which
    // must not populate the cache, such as a scan with BYPASS CACHE, reads
    // whole sstables, and its hits would only make all of their pages look
    // recently used (see populate_disk_cache).
    //
    // The cursor doesn't see pages which are cached after it starts reading
    // the cache, so they look missing to it; and it may return a page which
    // was evicted after it started. Both are harmless: the object store has
    // all the pages, and a page of an sstable never changes.
    //
    // If read_permit is given - the permit of the read which the cursor
    // serves - it is charged, without waiting, for the memory which the
    // cursor uses to read the cache (see db::object_storage_page_cache_table).
    // If the read then uses more memory than its semaphore allows (its kill
    // limit), the cursor fails with utils::memory_limit_reached - a failure
    // of the read, not of the cache.
    virtual std::unique_ptr<page_cursor> read_pages(sstable_id sst, component_type component,
            uint64_t from, uint64_t to, populate_disk_cache populate, reader_permit* read_permit = nullptr) = 0;

    // A read of the cached pages of a range of an sstable component
    // backwards (see read_pages_backwards()), which keeps its position in the
    // cache between pages, like a page_cursor.
    class backward_page_cursor {
    public:
        virtual ~backward_page_cursor() = default;
        // Returns the cached page which ends at "end" - the cached page which
        // starts last before it, if it ends there - or nothing. Each call
        // must be for a smaller offset than the previous one. With
        // populate_disk_cache::yes (see read_pages_backwards()), it records
        // that the page was hit.
        virtual future<std::optional<page>> get_page_ending_at(uint64_t end) = 0;
        // Must be called, and waited for, before the cursor is destroyed.
        virtual future<> close() noexcept = 0;
    };

    // Returns a cursor over the cached pages of the sstable's component whose
    // start offset is in [from, to), which reads them backwards: for a reader
    // which reads a component backwards, in pages of different sizes, so it
    // knows where the page before the one it read ends, but not where it
    // starts (see make_page_cached_chunk_source()). With
    // populate_disk_cache::yes, the cursor records the hits of the pages it
    // returns, like a cursor of read_pages(), and charges read_permit for
    // its memory, like it.
    virtual std::unique_ptr<backward_page_cursor> read_pages_backwards(sstable_id sst, component_type component,
            uint64_t from, uint64_t to, populate_disk_cache populate, reader_permit* read_permit = nullptr) = 0;

    // Drops all the cached pages of the sstable, of all its components.
    virtual future<> evict_sstable(sstable_id sst) = 0;

    // Drops all the cached pages of all the sstables except those in "live" -
    // the pages left in the cache by sstables which no longer exist on this
    // shard (see sstables_manager::evict_orphans_from_page_cache()).
    virtual future<> evict_other_sstables(const std::unordered_set<sstable_id>& live) = 0;

    // Tells the cache that the commitlog of the system tables was replayed,
    // so their writes before a crash can be read (see
    // sstables_manager::evict_orphans_from_page_cache()).
    virtual void system_tables_replayed() noexcept = 0;

    // Copies to this shard's cache the pages which another shard cached for
    // the sstable - which moved from that shard to this one, keeping its
    // sstable_id (see sstables_manager::copy_cached_pages()).
    virtual future<> copy_sstable_from_shard(sstable_id sst, shard_id from) = 0;

    // Whether the pages of the sstables of the table which memtable flushes
    // write are cached as they are written (see make_page_cache_flush_output()).
    virtual bool caches_flushes(const schema& s) const noexcept = 0;
    // The last hit with which the pages which a memtable flush writes are
    // cached, which places them in the order in which pages are evicted -
    // or nothing, to cache them as never hit, which are evicted first.
    virtual std::optional<db_clock::time_point> flushed_page_last_hit() const = 0;

    // The cache's statistics (see object_storage_page_cache_stats.hh).
    object_storage_page_cache_stats& get_stats() noexcept {
        return _stats;
    }
protected:
    object_storage_page_cache_stats _stats;
};

} // namespace sstables
