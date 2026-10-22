/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <functional>
#include "db/object_storage_page_cache_table.hh"
#include "dht/fixed_shard.hh"
#include "schema/caching_options.hh"
#include "schema/schema_builder.hh"
#include "sstables/compressor.hh"
#include "tombstone_gc_options.hh"
#include "types/types.hh"
#include "utils/on_internal_error.hh"

namespace db {

// The object storage page cache: byte ranges ("pages") of sstable components,
// which were read from the object store.
//
// The table is in the system_cache keyspace, not in the system keyspace:
// the cache may fill most of the node's disk, while the system keyspace
// holds small metadata tables. Moreover, the system_cache keyspace has
// durable_writes = false, so writes to this table skip the commitlog. A
// crash may then lose the most recently cached pages, which is fine: they
// are only copies of data that the object store holds.
schema_ptr object_storage_page_cache_table::schema() {
    static thread_local auto schema = std::invoke([] {
        auto id = generate_legacy_id(SYSTEM_CACHE, PAGECACHE);
        return schema_builder(this_smp_shard_count(), SYSTEM_CACHE, PAGECACHE, id)
            // The shard that owns the sstable. The fixed_shard_partitioner
            // (below) stores the partition on that shard, so a shard reads
            // and writes the cache of its sstables without crossing shards.
            .with_column("shard", short_type, column_kind::partition_key)
            // The sstable's sstable_id (sstable::sstable_identifier()), which
            // is also in the names of its objects on the object store.
            .with_column("sstable", uuid_type, column_kind::partition_key)
            // Every lookup reads the pages of one component, so each component
            // of an sstable has a partition of its own: a lookup doesn't read
            // the sstables of this table which hold only other components of
            // the sstable, whose bloom filters exclude them. Dropping the
            // cache of an sstable takes a partition tombstone for each
            // component.
            .with_column("component", byte_type, column_kind::partition_key)
            // The pages of each component are sorted by offset, so reading a
            // range of consecutive pages is a sequential scan.
            .with_column("offset", long_type, column_kind::clustering_key)
            .with_column("page", bytes_type)
            .set_comment("The object storage page cache: pages of sstables on object storage, cached on the local disk")
            .with_hash_version()
            .with_partitioner(dht::fixed_shard_partitioner::classname)
            .with_sharder(dht::fixed_shard_sharder::instance())
            // A page read from this table is cached in memory anyway, by the
            // user table's caches (its row cache for Data pages, its index
            // cache for index pages), so the row cache would only hold a
            // second copy. Unlike BYPASS CACHE, disabling the row cache in the
            // schema keeps this table's own index cached.
            .set_caching_options(caching_options::get_disabled_caching_options())
            // Most pages are already compressed - the compressed chunks of
            // a Data component - or encrypted, so compressing them again
            // would cost CPU on every write, read and compaction, and save
            // almost nothing.
            .set_compressor_params(compression_parameters::no_compression())
            // The table is local, so it has no other replicas which a
            // tombstone needs to reach before it may be dropped.
            .with_tombstone_gc_options(tombstone_gc_options(tombstone_gc_mode::immediate))
            .build();
    });
    return schema;
}

// The codes follow the alphabetical order of the components' names. A
// component added to sstables::component_type fails the build here until it is
// given a code - a new one, since codes may be stored already.
int8_t object_storage_page_cache_table::encode_component(sstables::component_type component) {
    using enum sstables::component_type;
    switch (component) {
    case CRC: return 1;
    case CompressionInfo: return 2;
    case Data: return 3;
    case Digest: return 4;
    case Filter: return 5;
    case Index: return 6;
    case Partitions: return 7;
    case Rows: return 8;
    case Scylla: return 9;
    case Statistics: return 10;
    case Summary: return 11;
    case TOC: return 12;
    case TemporaryHashes: return 13;
    case TemporaryStatistics: return 14;
    case TemporaryTOC: return 15;
    case Unknown:
        break;
    }
    utils::on_internal_error(fmt::format("No page cache code for sstable component {}", int(component)));
}

} // namespace db
