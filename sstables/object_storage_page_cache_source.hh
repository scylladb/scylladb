/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

// This file is part of the object storage page cache (the 'disk_cache': 'pages'
// keyspace storage option). It defines a data_source which reads a byte range
// of an sstable component through the cache (object_storage_page_cache.hh),
// split into pages as defined in object_storage_page_cache_geometry.hh.

#pragma once

#include <cstdint>
#include <seastar/core/iostream.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/util/noncopyable_function.hh>
#include "sstables/component_type.hh"
#include "sstables/object_storage_page_cache.hh"
#include "sstables/object_storage_page_cache_geometry.hh"
#include "sstables/types.hh"
#include "sstables/types_fwd.hh"
#include "reader_permit.hh"
#include "seastarx.hh"

namespace sstables {

class framed_chunk_source;

// Starts a single request to the object store, which reads the byte range
// [offset, offset + length) of the component, and returns the data as it
// arrives.
using object_storage_range_reader = noncopyable_function<future<data_source>(uint64_t offset, uint64_t length)>;

// The longest skip which a data_source returned by make_page_cached_source()
// reads through, from a request to the object store which has started,
// rather than closing the request. Reading through a skip saves a request,
// but downloads, and caches, pages which the read doesn't need: a read of
// rows far apart in a wide partition - say, WHERE c IN (0, 2999) - reads
// the first row, and then skips to the next, possibly over megabytes. A new
// request takes tens of milliseconds before its first byte arrives, about
// the time it takes a request to return a megabyte or a few, so reading
// through skips of up to 1 MiB costs little time, and few pages.
constexpr uint64_t max_read_through_skip = 1024 * 1024;

// After a miss, the source reads the rest of its range from the object store,
// with the pages which are already cached, and doesn't cache those again. It
// learns which pages are cached from their rows in pagecache_hits, which it
// reads this many at a time: one read of the table per 1 MiB of 4 KiB pages
// which are cached, and just one if none is.
constexpr size_t cached_ahead_batch = 256;

// Returns a data_source of the bytes [offset, offset + length) of an sstable
// component, which reads them through the object storage page cache:
//
// * The source reads whole pages, in order. The first pages of the range
//   which are cached are read from the cache, with a cursor of the cache
//   (object_storage_page_cache::read_pages()), which keeps its position in
//   the cache between pages. The source keeps the cursor between reads, so
//   when a query's sstable reader is saved between pages of the query (in
//   the querier cache), it continues reading the cache where it stopped.
//
// * At the first page which is not cached, the source starts a single
//   request to the object store (read_range), which reads everything from
//   that page to the end of the range - even if some of the following pages
//   are cached. A request to the object store costs the same regardless of
//   its size, so one large request is cheaper than splitting the rest of the
//   range into several requests around the cached pages. The source splits
//   the data that arrives into pages, and caches each of them which isn't
//   cached already - which it learns from the rows of the following pages in
//   pagecache_hits, cached_ahead_batch of them at a time - unless "populate"
//   is populate_disk_cache::no, for a read which may use the pages which are
//   already cached, but must not add pages to the cache (see
//   populate_disk_cache).
//
// * The range is extended to whole pages (see page_geometry::pages_covering()),
//   so whole pages are read from the object store and cached, but only the
//   requested bytes are returned. Framed chunks (see
//   framed_chunk_page_geometry) aren't at known positions: the source finds
//   each one where the one before it ends, from the position of its first
//   get() - the start of the range, or the position to which the reader
//   skipped first - which must be at the start of a chunk, as must be the
//   positions to which it skips. The part of a chunk at the end of the range
//   which the range holds is returned, but not cached.
//
// skip() only moves the position: the pages it skips are not looked up in
// the cache, nor counted as hits (although the cursor may read over them in
// the cache's table, to the next page). Once a request to the object store has started, the source keeps
// reading from it, and also caches the pages that a short skip() passed
// over, as they arrive anyway (if it caches pages). But after a skip of more
// than max_read_through_skip bytes beyond what the request returned, the
// source closes the request, and continues as at the start of the range:
// from the cache, with a new cursor, and with a new request at the first page
// which isn't cached.
//
// The source counts its hits, misses and requests in the cache's statistics,
// and also in table_stats, if given: the statistics of the sstable's table.
//
// The buffers which the source returns are not tracked by any permit: their
// holder tracks them, for example with make_permit_tracked_source(). The
// cache tracks the memory of its cursors itself (see
// db::object_storage_page_cache_table) - and if the read's permit is given,
// the cursors charge it for their memory too (see
// object_storage_page_cache::read_pages()).
//
// The cache must outlive the returned source.
data_source make_page_cached_source(object_storage_page_cache& cache, sstable_id sst, component_type component,
        shared_ptr<const page_geometry> geometry, uint64_t offset, uint64_t length,
        object_storage_range_reader read_range, populate_disk_cache populate,
        lw_shared_ptr<object_storage_page_cache_table_stats> table_stats = {}, std::optional<reader_permit> permit = {});

// Returns a data_source of the bytes [offset, offset + length) of an sstable
// component like make_page_cached_source(), but which doesn't look up the cache:
// it reads the whole range from the object store, with a single request, and
// - if "populate" - caches its pages, replacing the pages which were cached -
// for a reader which found that bytes which it read through the cache are
// corrupt (see storage::reread_data()). A page is replaced only when the
// source caches it; until then, other reads may still read the page which was
// cached.
data_source make_page_refreshing_source(object_storage_page_cache& cache, sstable_id sst, component_type component,
        shared_ptr<const page_geometry> geometry, uint64_t offset, uint64_t length,
        object_storage_range_reader read_range, populate_disk_cache populate,
        lw_shared_ptr<object_storage_page_cache_table_stats> table_stats = {}, std::optional<reader_permit> permit = {});

// Returns a source of the chunks of a compressed Data component of the `mu`
// format, whose cached pages are its chunks (see framed_chunk_page_geometry),
// which reads them through the object storage page cache: it looks up each
// chunk in the cache, and reads the chunks which aren't cached from "inner" -
// which reads them from the object store - and caches them, unless "populate"
// is populate_disk_cache::no. It counts its hits and misses like
// make_page_cached_source(), while the file of the inner source counts the
// requests to the object store (see make_object_read_counting_file()). The
// memory of the chunks which it reads from the cache is tracked by the read's
// permit, like that of a source of make_permit_tracked_source() (the inner
// source tracks that of the others), and so is that of its cursors (see
// object_storage_page_cache::read_pages()).
//
// It is for the readers which read the chunks one by one, in either
// direction, in the range [from, to) of the component: the reversed reads (see
// make_bidirectional_decompressing_cursor()), which mostly read backwards. A
// reader which reads backwards knows where the chunk before the one it read
// ends, but not where it starts, so the source looks up the cached chunk which
// ends there, with a cursor which reads the cache backwards (see
// object_storage_page_cache::read_pages_backwards()). Like the cursors of a
// source of make_page_cached_source(), the source's cursors keep their
// positions in the cache from chunk to chunk.
//
// The cache must outlive the returned source.
std::unique_ptr<framed_chunk_source> make_page_cached_chunk_source(object_storage_page_cache& cache, sstable_id sst,
        framed_chunk_codec codec, uint64_t from, uint64_t to, std::unique_ptr<framed_chunk_source> inner, populate_disk_cache populate,
        lw_shared_ptr<object_storage_page_cache_table_stats> table_stats, reader_permit permit);

// Returns a data_source which returns the buffers of the given source, with
// their memory tracked by a read's permit - as reading through the read's
// tracked file would (see make_tracked_file()). The memory is consumed
// without waiting (reader_permit::consume_memory()): a read through the page
// cache must not wait for memory while it holds buffers, which could stall
// the reads of its semaphore - but its semaphore counts the memory, when it
// decides whether to admit other reads, or to make them wait for memory.
data_source make_permit_tracked_source(data_source source, reader_permit permit);

} // namespace sstables
