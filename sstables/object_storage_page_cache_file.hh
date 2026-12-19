/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

// This file is part of the object storage page cache (the 'disk_cache': 'pages'
// keyspace storage option). It defines a seastar::file implementation which
// reads an sstable component through the cache, for the components that are
// read through a seastar::file rather than a data_source: the index components.

#pragma once

#include <functional>
#include <seastar/core/file.hh>
#include <seastar/core/shared_ptr.hh>
#include "sstables/component_type.hh"
#include "sstables/object_storage_page_cache.hh"
#include "sstables/types.hh"
#include "sstables/types_fwd.hh"
#include "seastarx.hh"

namespace sstables {

// Returns a seastar::file which reads the given sstable component through the
// object storage page cache, in fixed-size pages (fixed_size_page_geometry).
// "underlying" is the component's file on the object store, which this file
// reads in a single request whenever a read misses the cache - so, like the
// data_source of object_storage_page_cache_source.hh, a read is served from the
// cache up to its first page that is not cached, and from one request to the
// object store from there to its end.
//
// The sstable index readers read the index components (Partitions, Rows and
// Index) through a file, in aligned 4 KiB pages which they cache in memory (see
// utils::cached_file). So each of their reads from this file is one or a few
// whole pages of the object storage page cache.
//
// With populate_disk_cache::no, the file reads the pages which are already
// cached, but doesn't add pages to the cache (see populate_disk_cache).
//
// Only reads go through the cache; other operations are forwarded to the
// underlying file. The cache must outlive the returned file.
//
// If "caches" is given, a read goes through the cache only while it returns
// true, and otherwise reads the underlying file directly: for a component
// opened while its sstable didn't cache pages, which may start to cache them,
// or vice versa (see table_storage_handle::caches_pages()).
file make_page_cached_file(object_storage_page_cache& cache, sstable_id sst, component_type component, file underlying,
        populate_disk_cache populate, lw_shared_ptr<object_storage_page_cache_table_stats> table_stats = {},
        std::function<bool()> caches = {});

// Returns a seastar::file which reads the given file - a component's file on
// the object store - and counts each of its reads as a request to the object
// store, in the cache's statistics, and in table_stats if given: for a reader
// which reads the pages which aren't cached through a file of its own (see
// make_page_cached_chunk_source()).
file make_object_read_counting_file(object_storage_page_cache& cache, file underlying,
        lw_shared_ptr<object_storage_page_cache_table_stats> table_stats = {});

} // namespace sstables
