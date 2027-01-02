/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "utils/lru.hh"
#include "utils/logalloc.hh"
#include "utils/estimated_histogram.hh"
#include "utils/updateable_value.hh"
#include "utils/chunked_vector.hh"
#include "mutation/partition_version.hh"
#include "mutation/mutation_cleaner.hh"
#include "utils/cached_file_stats.hh"
#include "sstables/partition_index_cache_stats.hh"
#include "sstables/parquet/metadata_cache_stats.hh"

#include <seastar/core/metrics_registration.hh>
#include <seastar/core/timer.hh>
#include <seastar/core/lowres_clock.hh>

#include <stdint.h>

class cache_entry;

namespace cache {

class autoupdating_underlying_reader;
class cache_streamed_mutation;
class cache_mutation_reader;
class read_context;
class lsa_manager;

}

// Tracks accesses and performs eviction of cache entries.
class cache_tracker final {
public:
    friend class row_cache;
    friend class cache::read_context;
    friend class cache::autoupdating_underlying_reader;
    friend class cache::cache_mutation_reader;
    struct stats {
        uint64_t partition_hits;
        uint64_t partition_misses;
        uint64_t row_hits;
        uint64_t dummy_row_hits;
        uint64_t row_misses;
        uint64_t partition_insertions;
        uint64_t row_insertions;
        uint64_t static_row_insertions;
        uint64_t concurrent_misses_same_key;
        uint64_t partition_merges;
        uint64_t rows_processed_from_memtable;
        uint64_t rows_dropped_from_memtable;
        uint64_t rows_merged_from_memtable;
        uint64_t rows_inserted_into_new_partitions_from_memtable;
        uint64_t rows_evicted_unread_from_memtable;
        uint64_t bytes_evicted_unread_from_memtable;
        uint64_t dummy_processed_from_memtable;
        uint64_t rows_covered_by_range_tombstones_from_memtable;
        uint64_t partition_evictions;
        uint64_t partition_removals;
        uint64_t row_evictions;
        uint64_t row_removals;
        uint64_t partitions;
        uint64_t rows;
        uint64_t mispopulations;
        uint64_t underlying_recreations;
        uint64_t underlying_partition_skips;
        uint64_t underlying_row_skips;
        uint64_t reads;
        uint64_t reads_with_misses;
        uint64_t reads_done;
        uint64_t pinned_dirty_memory_overload;
        uint64_t range_tombstone_reads;
        uint64_t row_tombstone_reads;
        uint64_t rows_compacted;
        uint64_t rows_compacted_away;

        uint64_t active_reads() const {
            return reads - reads_done;
        }
    };
    using eviction_age_histogram = utils::approx_exponential_histogram<1, 1 << 17, 4>;
    // 1 MB to 128 GB.
    using ghost_bytes_histogram = utils::approx_exponential_histogram<1 << 20, 1ULL << 37, 4>;
private:
    // A partition evicted under memory pressure; fingerprint 0 marks a free slot.
    struct ghost {
        uint64_t fingerprint = 0;
        uint32_t evicted_at = 0; // seconds since _ghost_epoch
        uint32_t evicted_before = 0; // _pressure_evicted_bytes at eviction, in 4 KB units
    };
    // LRU sentinel: entries behind it were last touched after _ts, which bounds their age at eviction.
    class age_marker final : public evictable {
    public:
        cache_tracker* _tracker = nullptr;
        seastar::lowres_clock::time_point _ts;
        void on_evicted() noexcept override;
    };
    static constexpr unsigned max_age_markers = 256;
    static constexpr seastar::lowres_clock::duration min_age_marker_interval = std::chrono::milliseconds(250);
    // The histogram tops out at 36h, so a full ring needs no coarser spacing than this.
    static constexpr seastar::lowres_clock::duration max_age_marker_interval = std::chrono::minutes(8);
    stats _stats{};
    cached_file_stats _index_cached_file_stats{};
    partition_index_cache_stats _partition_index_cache_stats{};
    sstables::parquet::metadata_cache_stats _parquet_metadata_cache_stats{};
    seastar::metrics::metric_groups _metrics;
    logalloc::region _region;
    // Declared before _lru so markers outlive it. Linked markers form a ring in time order.
    std::array<age_marker, max_age_markers> _age_markers;
    unsigned _age_markers_head = 0;
    unsigned _age_markers_linked = 0;
    // Set for trackers that export metrics or get markers placed by hand; others skip the bookkeeping.
    bool _track_eviction_age = false;
    seastar::lowres_clock::time_point _front_ts = seastar::lowres_clock::now();
    seastar::lowres_clock::time_point _last_age_marker_ts = _front_ts;
    seastar::lowres_clock::duration _age_marker_interval = min_age_marker_interval;
    seastar::timer<seastar::lowres_clock> _age_timer;
    eviction_age_histogram _eviction_age;
    // Empty unless enabled; a slot is overwritten by any later eviction hashing to it.
    utils::chunked_vector<ghost> _ghosts;
    seastar::lowres_clock::time_point _ghost_epoch = seastar::lowres_clock::now();
    uint64_t _pressure_evicted_bytes = 0;
    bool _evicting_under_pressure = false;
    // Set when the current eviction removed a row inserted by a flush and never read.
    bool _evicted_unread_from_memtable = false;
    eviction_age_histogram _ghost_hit_age;
    ghost_bytes_histogram _ghost_hit_evicted_bytes;
    eviction_age_histogram _row_ghost_hit_age;
    ghost_bytes_histogram _row_ghost_hit_evicted_bytes;
    lru _lru;
    mutation_cleaner _garbage;
    mutation_cleaner _memtable_cleaner;
    mutation_application_stats& _app_stats;
    utils::updateable_value<double> _index_cache_fraction;
private:
    void setup_metrics();
    void coarsen_age_markers() noexcept;
    void pop_front_age_markers() noexcept;
    void on_age_timer() noexcept;
    void account_evicted_unread_from_memtable(size_t freed) noexcept {
        if (_evicted_unread_from_memtable) {
            _stats.bytes_evicted_unread_from_memtable += freed;
            _evicted_unread_from_memtable = false;
        }
    }
    void refresh_age_markers(seastar::lowres_clock::time_point) noexcept;
    ghost& ghost_slot(uint64_t fingerprint) noexcept { return _ghosts[fingerprint % _ghosts.size()]; }
public:
    using register_metrics = bool_class<class register_metrics_tag>;
    cache_tracker(utils::updateable_value<double> index_cache_fraction, mutation_application_stats&, register_metrics);
    cache_tracker(utils::updateable_value<double> index_cache_fraction, register_metrics);
    cache_tracker();
    ~cache_tracker();
    void clear();
    void touch(rows_entry&);
    void insert(cache_entry&);
    void insert(partition_entry&) noexcept;
    void insert(partition_version&) noexcept;
    void insert(mutation_partition_v2&) noexcept;
    void insert(rows_entry&) noexcept;
    void remove(rows_entry&) noexcept;
    // Inserts e such that it will be evicted right before more_recent in the absence of later touches.
    void insert(rows_entry& more_recent, rows_entry& e) noexcept;
    void clear_continuity(cache_entry& ce) noexcept;
    void on_partition_erase() noexcept;
    void on_partition_merge() noexcept;
    void on_partition_insert() noexcept;
    void on_partition_remove() noexcept;
    void on_partition_hit() noexcept;
    void on_partition_miss() noexcept;
    void on_partition_eviction() noexcept;
    void on_row_eviction() noexcept;
    void on_row_hit() noexcept;
    void on_dummy_row_hit() noexcept;
    void on_row_miss() noexcept;
    void on_miss_already_populated() noexcept;
    void on_mispopulate() noexcept;
    void on_row_processed_from_memtable() noexcept { ++_stats.rows_processed_from_memtable; }
    void on_row_dropped_from_memtable() noexcept { ++_stats.rows_dropped_from_memtable; }
    void on_row_merged_from_memtable() noexcept { ++_stats.rows_merged_from_memtable; }
    void on_row_inserted_into_new_partition_from_memtable() noexcept { ++_stats.rows_inserted_into_new_partitions_from_memtable; }
    void on_range_tombstone_read() noexcept { ++_stats.range_tombstone_reads; }
    void on_row_tombstone_read() noexcept { ++_stats.row_tombstone_reads; }
    void on_row_compacted() noexcept { ++_stats.rows_compacted; }
    void on_row_compacted_away() noexcept { ++_stats.rows_compacted_away; }
    void pinned_dirty_memory_overload(uint64_t bytes) noexcept;
    allocation_strategy& allocator() noexcept;
    logalloc::region& region() noexcept;
    const logalloc::region& region() const noexcept;
    mutation_cleaner& cleaner() noexcept { return _garbage; }
    mutation_cleaner& memtable_cleaner() noexcept { return _memtable_cleaner; }
    uint64_t partitions() const noexcept { return _stats.partitions; }
    const stats& get_stats() const noexcept { return _stats; }
    stats& get_stats() noexcept { return _stats; }
    void set_compaction_scheduling_group(seastar::scheduling_group);
    lru& get_lru() { return _lru; }
    cached_file_stats& get_index_cached_file_stats() { return _index_cached_file_stats; }
    partition_index_cache_stats& get_partition_index_cache_stats() { return _partition_index_cache_stats; }
    sstables::parquet::metadata_cache_stats& get_parquet_metadata_cache_stats() { return _parquet_metadata_cache_stats; }
    seastar::memory::reclaiming_result evict_from_lru_shallow() noexcept;
    void insert_age_marker(seastar::lowres_clock::time_point) noexcept;
    unsigned linked_age_markers() const noexcept { return _age_markers_linked; }
    seastar::lowres_clock::time_point lru_front_timestamp() const noexcept { return _front_ts; }
    const eviction_age_histogram& eviction_age() const noexcept { return _eviction_age; }
    // Remembers up to bytes / sizeof(ghost) recently evicted partitions; 0 disables.
    void set_ghost_list_size(size_t bytes);
    void on_partition_evicted(const cache_entry&) noexcept;
    // Records a miss on a partition evicted under pressure, then forgets it.
    void check_ghost(table_id, dht::token) noexcept;
    const eviction_age_histogram& ghost_hit_age() const noexcept { return _ghost_hit_age; }
    const ghost_bytes_histogram& ghost_hit_evicted_bytes() const noexcept { return _ghost_hit_evicted_bytes; }
    // Row-level counterparts, so re-reads of rows evicted from wide partitions are seen too.
    void on_row_evicted(rows_entry&) noexcept;
    void check_row_ghost(table_id, dht::token, const clustering_key&) noexcept;
    const eviction_age_histogram& row_ghost_hit_age() const noexcept { return _row_ghost_hit_age; }
    const ghost_bytes_histogram& row_ghost_hit_evicted_bytes() const noexcept { return _row_ghost_hit_evicted_bytes; }
};

cache_tracker* get_current_cache_tracker() noexcept;

inline
void cache_tracker::remove(rows_entry& entry) noexcept {
    --_stats.rows;
    ++_stats.row_removals;
    if (entry.is_linked()) {
        _lru.remove(entry);
    }
}

inline
void cache_tracker::insert(rows_entry& entry) noexcept {
    ++_stats.row_insertions;
    ++_stats.rows;
    _lru.add(entry);
}

inline
void cache_tracker::insert(rows_entry& more_recent, rows_entry& entry) noexcept {
    ++_stats.row_insertions;
    ++_stats.rows;
    _lru.add_before(more_recent, entry);
}

inline
void cache_tracker::insert(partition_version& pv) noexcept {
    insert(pv.partition());
}

inline
void cache_tracker::insert(mutation_partition_v2& p) noexcept {
    for (rows_entry& row : p.clustered_rows()) {
        insert(row);
    }
}

inline
void cache_tracker::insert(partition_entry& pe) noexcept {
    for (partition_version& pv : pe.versions_from_oldest()) {
        insert(pv);
    }
}
