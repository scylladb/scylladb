/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#pragma once

#include <seastar/core/future.hh>
#include <seastar/core/temporary_buffer.hh>
#include <exception>
#include <expected>
#include <limits>
#include <map>
#include <seastar/core/scheduling.hh>
#include "db/cache_tracker.hh"
#include "readers/mutation_reader.hh"
#include "readers/mutation_reader_fwd.hh"
#include "replica/logstor/compaction.hh"
#include "readers/mutation_source.hh"
#include "types.hh"
#include "index.hh"
#include "segment_manager.hh"
#include "write_buffer.hh"
#include "cache.hh"
#include "mutation/mutation.hh"
#include "dht/decorated_key.hh"
#include "utils/serialized_action.hh"
#include "utils/updateable_value.hh"
#include "replica/logstor/logstor_fwd.hh"
#include "replica/logstor/write_admission.hh"

class frozen_mutation;

namespace replica {

namespace logstor {

extern seastar::logger logstor_logger;

struct logstor_config {
    segment_manager_config segment_manager_cfg;
    seastar::scheduling_group flush_sg;
    // The fraction of segment_manager::usable_capacity() that the live records may take. Above it,
    // a write that adds to the live records fails with critical_disk_utilization_exception. The
    // value must be in (0, 1], and 1 disables the check.
    utils::updateable_value<double> critical_disk_utilization_level{1.0};
    // The memory of the shard, which the critical memory utilization level is a fraction of.
    size_t available_memory{0};
    // The fraction of `available_memory` that the logstor memory may take. Above it, a write of a
    // key that the index does not have fails with critical_disk_utilization_exception. The value
    // must be in (0, 1], and 1 disables the check.
    utils::updateable_value<double> critical_memory_utilization_level{1.0};
};

// Thrown when the record found at the indexed location holds a different key than the one that was looked up.
// This can happen if the hashes of the keys collide, or on corruption.
class key_mismatch_error : public std::runtime_error {
public:
    struct cache_location {};
    using location_variant = std::variant<record_location, cache_location>;

    key_mismatch_error(const partition_key& expected, const partition_key& actual, const location_variant& location);
};

class logstor {

    struct stats {
        uint64_t write_failures{0};
        // The writes that found a stored record of their key with their timestamp.
        uint64_t tied_writes{0};
        // The tied writes that stored nothing, because the stored record had their content.
        uint64_t tied_writes_contained{0};
        // The tied writes that stored the merge of their record and the stored record.
        uint64_t tied_writes_merged{0};
    };

    segment_manager _segment_manager;
    write_buffer_ring _write_buffer;
    cache_tracker _cache_tracker;
    write_admission _admission;
    seastar::metrics::metric_groups _metrics;
    stats _stats;
    seastar::gate _async_gate;
    serialized_action _flush_to_separator_action{[this] { return do_flush_to_separator(); }};

public:

    // The catalog must live until stop() returns.
    logstor(logstor_config, ::cache_tracker& shared_cache_tracker, table_catalog& catalog);

    logstor(const logstor&) = delete;
    logstor& operator=(const logstor&) = delete;

    // Call it once, before start().
    future<recovery_summary> do_recovery();

    // Starts the store. Call it once, after do_recovery() succeeded.
    future<> start();
    future<> stop();

    // Returns the memory of the segment manager and the write buffer. It does not include the primary
    // indexes, which the tables own.
    size_t get_memory_usage() const;

    // Sets the total logstor memory of the shard, which the memory level limits.
    // The total is get_memory_usage() and the memory of the primary indexes. Each table owns its
    // index, so the database computes the total over its tables and updates it here.
    void update_total_memory_usage(size_t total) noexcept;

    segment_manager& get_segment_manager() noexcept;
    const segment_manager& get_segment_manager() const noexcept;

    compaction_manager& get_compaction_manager() noexcept;
    const compaction_manager& get_compaction_manager() const noexcept;

    // Makes the primary index of a table.
    // `table_schema` is the current schema of the table. The table changes it later with
    // primary_index::set_table_schema().
    // `with_cache_tracker` is true when the node has the cache. It does not change for the life of
    // the index.
    // `cache_enabled` is the caching option of the table. The table can change it later with
    // primary_index::set_cache_enabled().
    std::unique_ptr<primary_index> make_primary_index(schema_ptr table_schema, bool with_cache_tracker, bool cache_enabled);

    // Waits until each write that was accepted before the call is in the separator buffer of its
    // group. The wait is for the writes of every group of the shard, and calls that run at the same
    // time share it.
    // A failure is not tried again. flush_group() does the same wait with a retry.
    future<> flush_to_separator();

    // Removes the state that the store keeps for `table` and that is not needed after the table is
    // dropped.
    // The caller must call it after the table stopped and was dropped, when the compaction groups of
    // the table are removed and no write, stream or read of the table is left.
    void drop_table_state(table_id table) noexcept;

    // Waits until each write that was accepted before the call is in the separator buffer of its
    // group, and then flushes the separator buffers of `group`.
    // A step that fails is tried again with the policy of the separator flush, also a step that does
    // not start, so the call fails only when the table of the group stopped or logstor stops.
    future<> flush_group(logstor_group& group) noexcept;

    future<> write(const mutation&, write_target target, db::timeout_clock::time_point timeout) noexcept;

    // Writes a frozen mutation without unfreezing it. s must be the schema version that the
    // mutation was frozen with.
    future<> write(const frozen_mutation&, const schema& s, write_target target, db::timeout_clock::time_point timeout) noexcept;

    // Creates a mutation reader for a partition range.
    // The reader fails with key_mismatch_error if the record or the cached partition at the indexed
    // location holds a different key.
    mutation_reader make_reader(schema_ptr schema,
                                const primary_index& index,
                                reader_permit permit,
                                const dht::partition_range& pr,
                                const query::partition_slice& slice,
                                tracing::trace_state_ptr trace_state = nullptr,
                                streamed_mutation::forwarding fwd = streamed_mutation::forwarding::no,
                                mutation_reader::forwarding fwd_mr = mutation_reader::forwarding::no);

    // Debug introspection for SELECT * FROM MUTATION_FRAGMENTS(): returns one
    // mutation source per place the key's data currently lives in - the
    // in-memory logstor cache (if cached) and the log record - keyed by a name
    // identifying the source. Returns an empty map when the key is not in the
    // index. Neither source reads, populates or otherwise perturbs the cache.
    // The cached mutation is snapshotted here and charged to the given permit,
    // since the cache entry may be evicted before the source is read from.
    std::map<sstring, mutation_source> make_mutation_sources_for_dump(schema_ptr, const primary_index&, const dht::decorated_key&, reader_permit);

    // Erases every record of the table of `index` in `range` that is written before the call.
    // `list_groups` returns the groups of the table that hold a record of the range at the time of
    // the call: the registered groups that overlap the range, and the stopped groups that still
    // hold segments. The erase can call it more than one time.
    // The caller must keep each group that `list_groups` returned alive, and must merge no group of
    // the table, until the erase ends.
    // The caller must allow no write to the range until the erase ends.
    // The caller must empty the separator buffers of each group that the range covers only in
    // part, and must allow no write to such a group until the erase ends.
    // Erases nothing when the wait for the writes in flight fails.
    future<> erase(primary_index& index, dht::token_range range, erase_group_lister list_groups);

private:
    future<> do_flush_to_separator();

    future<> do_write(const schema&, dht::decorated_key, api::timestamp_type, record_value,
            write_target target, db::timeout_clock::time_point timeout);

    // Writes `incoming` over `stored`, the index value of a record of its key with the same
    // timestamp. The content of the two records decides what the index keeps:
    // - If the stored record contains `incoming`, the write stores nothing.
    // - If `incoming` contains the stored record, the write stores `incoming`.
    // - If each has content that the other one does not have, the write stores their merge.
    // So the value of a key does not depend on the order in which records with one timestamp
    // arrive.
    // Returns true when the index holds the content of `incoming`. Returns false when the index
    // stopped holding `stored` during the read or the append, and then the caller must look the key
    // up again.
    // Returns the critical_disk_utilization_exception of the write admission as an error, not as a
    // failed future, because write_failures does not count the writes that a critical level rejects.
    // Fails when the merge is larger than the maximum record size.
    // `incoming_mapping` is the column mapping of the schema version of `incoming`, and `key` is the
    // index key of `incoming`.
    // `pending` holds the pending frame of the write. try_write_tied() replaces it with the frame of
    // a merge, and destroys it in the continuation that installs a record.
    future<std::expected<bool, std::exception_ptr>> try_write_tied(const log_record& incoming, const schema_mapping& incoming_mapping,
            const primary_index_key& key, index_entry stored,
            const write_target& target, db::timeout_clock::time_point timeout, std::optional<write_admission::pending_frame>& pending);
};

} // namespace logstor
} // namespace replica
