/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#pragma once

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <seastar/core/shared_future.hh>
#include <seastar/core/file.hh>
#include <seastar/core/rwlock.hh>
#include <seastar/core/fstream.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/queue.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/util/bool_class.hh>
#include <seastar/util/noncopyable_function.hh>
#include "bytes_fwd.hh"
#include "dht/i_partitioner_fwd.hh"
#include "mutation_writer/token_group_based_splitting_writer.hh"
#include "replica/logstor/column_mapping_registry.hh"
#include "replica/logstor/segment_scanner.hh"
#include "replica/logstor/write_buffer.hh"
#include "replica/logstor/compaction.hh"
#include "replica/logstor/segment_stats.hh"
#include "types.hh"
#include "utils/chunked_vector.hh"
#include "utils/phased_barrier.hh"
#include "utils/updateable_value.hh"

namespace tests::logstor {
class segment_manager_test_access;
}

namespace replica {

namespace logstor {

class compaction_manager;
class segment_set;
class primary_index;
class index_read_guard;
class table_catalog;
class record_stream_source;
class record_stream_sink;

static constexpr uint64_t default_segment_size = 128 * 1024;
static constexpr uint64_t default_file_size = 32 * 1024 * 1024;
static constexpr double default_compaction_min_utilization_threshold = 0.1;

/// Configuration for the segment manager
struct segment_manager_config {
    std::filesystem::path base_dir;
    uint64_t segment_size = default_segment_size;
    uint64_t file_size = default_file_size;
    uint64_t disk_size;
    bool format_on_startup = true;
    // Create files sparse: extend them to their nominal size without
    // preallocating or zero-filling. Saves disk space and I/O, at the cost of
    // fragmentation and of not reserving space up front.
    bool sparse_files = false;
    // After the format of the next file fails, an allocation of the file starts the format again
    // only when this interval has passed.
    std::chrono::milliseconds format_retry_interval = std::chrono::seconds(1);
    bool compaction_enabled = true;
    // The space floor as a fraction of the disk, see compaction_space_floor().
    utils::updateable_value<double> compaction_space_floor{0.03};
    // A segment is a candidate for automatic compaction while its utilization is at most this.
    // A value outside [0, 1] applies as the nearest bound.
    utils::updateable_value<double> compaction_utilization_threshold{0.5};
    // The threshold at the ceiling of the threshold curve and above, see
    // utilization_threshold_curve. At or above compaction_utilization_threshold the threshold is
    // constant above the anchor.
    utils::updateable_value<double> compaction_min_utilization_threshold{default_compaction_min_utilization_threshold};
    seastar::scheduling_group compaction_sg;
    utils::updateable_value<float> compaction_static_shares;
    // The shares of the compaction scheduling group at the space floor, see
    // compaction_rate_controller.
    utils::updateable_value<float> compaction_max_shares{2000};
    seastar::scheduling_group separator_sg;
    seastar::scheduling_group split_compaction_sg;
    // A shard receives at most this many record streams at once. Each stream holds
    // record_stream_sink_buffers write buffers for its life, so a stream above the limit waits for
    // one to end. A lower value does not end the streams that are open.
    utils::updateable_value<unsigned> max_record_stream_sinks{2};
};

// What a recovery found on disk, and what it did with it.
struct recovery_summary {
    uint64_t found_segments{0};
    // The segments that hold a record of an index. Recovery gives them back to their compaction
    // groups.
    uint64_t used_segments{0};
    // The segments that recovery puts on the free list: the found segments below the configured
    // count that hold no record of an index.
    uint64_t free_segments{0};
    // The found segments at or above the configured count that hold no record of an index. Recovery
    // does not use them again.
    uint64_t retired_segments{0};
    // The records of a tablet that is not on this shard, which recovery drops.
    uint64_t dropped_records{0};
    // The records that an erased range covers, which recovery leaves out. The count does not
    // include the records of the full segments that recovery skips because the erased ranges cover
    // all their records.
    uint64_t erased_records{0};
    // The full segments that fit no single compaction group of this shard. start() separates their
    // records one by one.
    uint64_t separated_segments{0};
    // The sequence of the first segment that is allocated after recovery.
    segment_sequence next_segment_seq{0};
};

// What the logstor of one shard is using. Every field is shard wide and covers every table, unlike
// the statistics of the segments a compaction group owns. Kept in one struct, read through a single
// accessor, so that the shard wide usage numbers stay in one place and another one can join them
// without an accessor of its own.
struct segment_manager_usage {
    // Bytes of the files allocated for segments. This is the space logstor holds on disk, which is
    // more than the space its data takes: it also covers the segments that are free, and files are
    // never given back during normal operation, only retired on recovery.
    uint64_t disk_usage{0};
    // Bytes of the segments that hold records, which is the space the data of this shard takes:
    // the segments the compaction groups own, the one being written and the ones a read still
    // refers to. Less than disk_usage by the free segments and by the room in the files holding
    // them, and the logstor part of the load a node reports.
    uint64_t segment_bytes_in_use{0};
    // The space the segments take from the filesystem: disk_usage, or segment_bytes_in_use with
    // sparse files, whose blocks are free until a segment writes them. A freed segment keeps the
    // blocks it wrote, which this does not count.
    uint64_t space_on_disk{0};
    // Memory the segment manager holds: the descriptors of every segment and the buffers of the
    // compaction, separator and record stream pools. The indexes of the tables are not part of it,
    // nor is the write buffer ring of the write path, which logstor holds rather than the segment
    // manager.
    size_t memory_usage{0};
};

class segment_manager_impl;
class log_index;

// Returns the groups of a table that an erase works on, see segment_manager::erase().
using erase_group_lister = noncopyable_function<utils::chunked_vector<logstor_group*>()>;

class segment_manager : public space_accounting_subscriber {
    std::unique_ptr<segment_manager_impl> _impl;
private:
    segment_manager_impl& get_impl() noexcept;
    const segment_manager_impl& get_impl() const noexcept;
public:

    // The catalog must live until stop() returns.
    segment_manager(segment_manager_config config, table_catalog& catalog);
    ~segment_manager();

    segment_manager(const segment_manager&) = delete;
    segment_manager& operator=(const segment_manager&) = delete;

    future<recovery_summary> do_recovery();

    // The index a record found on disk goes into, or nullptr to drop the record.
    using index_resolver = std::function<primary_index*(const record_header&)>;

    // Rebuilds indexes from the records on disk the way that recovery does. The rebuild scans every
    // segment of the allocated files and offers each record to the index that the resolver names,
    // and the index decides by its conflict resolution rules which entry to keep. Nothing may
    // write, separate or compact while the rebuild runs.
    future<> rebuild_index_from_disk(index_resolver);

    future<> start();
    void begin_stop() noexcept;
    future<> stop();

    future<> write(mixed_write_buffer& wb);

    // Reads the record at a location from the index. Keep the guard of the location until the
    // read is complete, so that the segment stays allocated.
    future<log_record> read(const index_read_guard&, record_location location) noexcept;

    // Returns the column mappings of the schema versions in the segments of this shard.
    column_mapping_registry& column_mappings() noexcept;
    const column_mapping_registry& column_mappings() const noexcept;

    // Removes the state that the segment manager keeps for `table` and that is not needed after the
    // table is dropped.
    // The caller must call it after the table stopped and was dropped, when the compaction groups of
    // the table are removed and no write, separator record, stream or read of the table is left.
    void drop_table_state(table_id table) noexcept;

    // Returns the sequence of the latest use of a segment. A segment gets a new sequence each time
    // that it is used, and nothing writes over a segment while it is in use, so a record location
    // together with the sequence of its segment identifies one record.
    segment_sequence segment_seq(log_segment_id) const noexcept;

    void on_add_record(record_location location) noexcept override;
    void on_free_record(record_location location) noexcept override;
    void on_move_record(record_location from, record_location to) noexcept override;

    compaction_manager& get_compaction_manager() noexcept;
    const compaction_manager& get_compaction_manager() const noexcept;

    uint64_t get_segment_size() const noexcept;

    // Returns the bytes that the frames of the live records of this shard take in their chunks,
    // with the padding of each frame to record_alignment, the records that the separator did not
    // move yet included.
    uint64_t live_padded_record_bytes() const noexcept;

    // Returns the bytes that the live records of this shard can take: the configured segments less
    // the segments that the segment pool keeps for compaction and for the separator. The writes
    // cannot take the kept segments, so the records that fill the store fill this capacity.
    // Returns 0 when the disk holds no more segments than the two reserves.
    uint64_t usable_capacity() const noexcept;

    // Returns live_padded_record_bytes() as a fraction of usable_capacity(), or 0 when the usable capacity
    // is 0.
    // After a shrink of the disk size, the segments above the configured count hold records until
    // they are retired, so the fraction can be above 1.
    double space_utilization() const noexcept;

    // The statistics of the segments that the compaction groups of this shard own, with their
    // distribution by utilization. The segment_set of each group adds its changes to them. A group
    // gives a pointer to them to the constructor of its segment_set.
    shard_segment_totals& shard_segment_stats() noexcept;
    const shard_segment_totals& shard_segment_stats() const noexcept;

    // Returns the path of the file holding the given segment (for debug/introspection).
    // The path is computed from the segment id, the segment is not looked up, so the file
    // does not have to hold a live segment. The file names are shard local, so this has to
    // be called on the shard owning the segment.
    sstring get_segment_file_path(log_segment_id) const;

    // Erases all the records of the table of `index` in `range`, so that reads do not find them.
    // `list_groups` returns the groups of the table that hold a record of the range at the time of
    // the call: the registered groups that overlap the range, and the stopped groups that still
    // hold segments. The erase can call it more than one time.
    // The caller must keep each group that `list_groups` returned alive, and must merge no group of
    // the table, until the erase ends.
    // The caller must pass a range that holds a token.
    // The caller must allow no write to the range until the erase ends, and must drain the write
    // path first.
    // The range must cover in full each registered group that has records in its separator buffers.
    future<> erase(primary_index&, dht::token_range, erase_group_lister list_groups);

    segment_manager_usage get_usage() const noexcept;

    future<> await_pending_writes();

    // Makes a source that sends the live records of `group` as a record stream. Returns nullptr
    // if the group has no live record.
    // Compaction of `group` is disabled only while this function lists the segments. The source
    // owns a reference to each listed segment until it has read the segment.
    // An erase of the group can run while the source owns a reference, and the last reference to a
    // segment then frees it.
    future<std::unique_ptr<record_stream_source>> make_record_stream_source(logstor_group& group);

    // Makes a sink that receives a record stream of the table. The sink finds the compaction group
    // of each record in the table catalog.
    // `table_stream` keeps the stream in progress for the table. The sink holds `table_stream`
    // until the sink is closed or aborted.
    // The sink is work in progress of the segment manager until it is closed or aborted, so stop()
    // waits for it.
    // Fails with gate_closed_exception after stop() starts.
    // Waits while max_record_stream_sinks sinks are open.
    future<std::unique_ptr<record_stream_sink>> make_record_stream_sink(table_id, utils::phased_barrier::operation table_stream);

private:
    // The tests reach the functions below through segment_manager_test_access.

    // Returns the ids of the segments that the group owns, in no particular order. Waits for a
    // compaction of the group that runs, and keeps compaction of the group disabled during the walk.
    future<utils::chunked_vector<log_segment_id>> segment_ids(logstor_group&);

    // Returns a reference to the segment. The segment is not freed until the last copy of the
    // reference goes.
    segment_ref make_segment_ref(log_segment_id);

    // Calls `fn` with each chunk of the segment, in order, with all the records of the chunk, the
    // dead records too. The chunk is valid until `fn` returns.
    // Holds a reference to the segment during the read, so that the segment is not freed and used
    // again under the read.
    // Throws std::runtime_error if the segment is free.
    future<> read_chunks(log_segment_id, noncopyable_function<future<>(const scanned_chunk&)> fn);

    friend class segment_manager_impl;
    friend class ::tests::logstor::segment_manager_test_access;
};

}
}