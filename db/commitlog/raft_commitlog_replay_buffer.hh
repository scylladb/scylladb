/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <algorithm>
#include <deque>
#include <optional>
#include <unordered_map>
#include <seastar/core/future.hh>
#include "utils/chunked_vector.hh"
#include "raft/raft.hh"
#include "dht/token.hh"
#include "db/commitlog/replay_position.hh"
#include "service/strong_consistency/raft_commitlog.hh"
#include "service/strong_consistency/state_machine.hh"

// Test seam, defined by commitlog_raft_replay_test.
class raft_replay_buffer_tester;

namespace cql3 {
class query_processor;
}

namespace db {
class system_keyspace;

namespace raft_buffer_detail {

// One persisted truncation record, tracking the next index in [from, to] to match.
struct truncation_cursor {
    raft::index_t from{0};
    raft::index_t to{0};
    raft::index_t next{0};

    bool exhausted() const {
        return next > to;
    }
};

// Truncation cursors for one segment, in the order the truncations were written.
using segment_cursors = std::deque<truncation_cursor>;

// Drop the copies a truncation superseded and return the surviving entries. Each
// index is claimed by the oldest cursor of this segment waiting for that index.
std::vector<raft::log_entry_ptr> drop_truncated_copies(segment_cursors& cursors,
    const std::vector<raft::log_entry_ptr>& entries);

// One buffered entry. The segment is recorded so a superseded copy stays
// superseded if the same segments are replayed again.
struct buffered_entry {
    raft::log_entry_ptr entry;
    db::segment_id_type segment{0};
};

// How many of the buffered entries `first`, the head of an arriving batch,
// supersedes. Raft truncates the log only where the term differs, so a batch
// that overlaps the buffer at the same term is another copy of those entries
// and supersedes nothing. `commit_idx` decides a batch starting below the
// buffer. At or under commit_idx the batch holds copies of committed entries,
// which are never replaced. Above commit_idx raft reached that index only by
// truncating at it, which leaves every buffered entry superseded.
size_t superseded_by(const std::deque<buffered_entry>& buf, const raft::log_entry_ptr& first,
        raft::index_t commit_idx);

} // namespace raft_buffer_detail

// Per-shard state for replaying the raft log of strongly consistent tablets out of
// the commitlog. Batches arrive through add_batch() in write order and each is
// decided as it is read; finish_replay() persists what is left.
class raft_commitlog_replay_buffer {
    // Lets a test seed the buffer directly, skipping the replay that fills it.
    friend class ::raft_replay_buffer_tester;

public:
    // A raft group this shard hosts, and where its tablet is.
    struct hosted_group {
        locator::global_tablet_id tablet;
        // The last token of the tablet. Commitlog cleanup records are kept per
        // token range of a table, and the tablet's record covers this token.
        dht::token last_token;
        // Set for a child of a resize to its parent, whose tablet and last token the
        // child is hosted with.
        std::optional<raft::group_id> parent;
    };

private:
    struct group_state {
        // Set at the group's first batch, when its row is read.
        bool resolved = false;
        locator::global_tablet_id tablet{table_id{}, locator::tablet_id(0)};
        // See hosted_group::parent.
        std::optional<raft::group_id> parent;

        // The running commit index and the term of the entry at it.
        raft::index_t commit_idx{0};
        // The highest commit index a batch header of a child of a resize declared. For a
        // child, add_batch() raises this one, and commit_idx stays at the floor the row
        // was loaded with.
        raft::index_t pending_commit_idx{0};
        // How far an unbroken run of indexes read in this pass reaches, starting from
        // the floor the row was loaded with. A run that stops below known_commit_idx() means
        // a committed entry was lost, which refuses the boot; see finish_replay().
        raft::index_t contiguous_to{0};
        // Term of the entry at commit_idx.
        raft::term_t commit_term{0};
        // The newest configuration at or below commit_idx, and its entry's index.
        raft::configuration config;
        raft::index_t config_idx{0};

        // The uncommitted tail, ascending. For a child of a resize, also its committed
        // entries above commit_idx.
        std::deque<raft_buffer_detail::buffered_entry> buf;

        // The group's persisted truncation records: grouped by segment in write
        // order, plus the whole list so finish_replay() can persist it unchanged.
        std::unordered_map<db::segment_id_type, raft_buffer_detail::segment_cursors> cursors;
        std::vector<service::strong_consistency::truncation_record> truncations;
        // The last truncate the group applied, as the row recorded it; replay drops the
        // entries at or below its index and applies the truncate_commands above it.
        service::strong_consistency::truncate_record truncate;

        uint64_t applied = 0;
        uint64_t dropped_truncated = 0;
        uint64_t dropped_by_truncate = 0;
        uint64_t superseded = 0;

        // The highest index known to be committed, whether replay applies it or not.
        raft::index_t known_commit_idx() const {
            return std::max(commit_idx, pending_commit_idx);
        }
    };

    std::unordered_map<raft::group_id, group_state> _groups;
    std::unordered_map<raft::group_id, service::strong_consistency::replayed_data_per_group> _per_group_data;
    uint64_t _total_entries = 0;
    // One schema store for the whole replay, so each schema version resolves once
    // across all groups. Created on first use.
    std::optional<service::strong_consistency::schema_store> _schemas;

    // The raft groups this shard hosts, by hosts_raft_group(). Built once, on
    // first use, by walking every tablet in the cluster's metadata; replay
    // changes no tablet.
    std::optional<std::unordered_map<raft::group_id, hosted_group>> _hosted_groups;

    // Read back the group's persisted state. A hosted group that has a batch
    // also has a row: the row is written before the group's first batch, and the
    // batches of an earlier stay of its tablet never get here.
    future<> resolve_group(cql3::query_processor& qp, raft::group_id group_id,
        const hosted_group& hosted, group_state& group);

    // Apply one committed command entry: a write to its table's memtable, a resize marker
    // to the group's row in system.raft_groups, a truncate to the tablet. A write the
    // recorded truncate dropped is skipped.
    future<> apply_committed(replica::database& db, db::system_keyspace& sys_ks,
        raft::group_id group_id, group_state& group, const raft::log_entry_ptr& entry);

    // Consume the buffered entries the floor has reached.
    future<> drain_committed(replica::database& db, db::system_keyspace& sys_ks,
        raft::group_id group_id, group_state& group);

    // Note a committed entry's term and configuration.
    static void note_committed(group_state& group, const raft::log_entry_ptr& entry);

    // Applies the committed entries of every child of a resize whose parent has applied
    // end_resize on this replica. The other children keep theirs buffered.
    future<> apply_released_children(replica::database& db, cql3::query_processor& qp,
        db::system_keyspace& sys_ks);

public:
    // The group `group_id` if this shard hosts it, by the rule that tears a running
    // group down (hosts_raft_group()); nullptr otherwise. A batch of a group that
    // is not hosted must be skipped. Such batches are routine: a group gives up
    // its segment references when its tablet leaves the shard or its table is
    // dropped, and the segments stay on disk until their other users let them go.
    const hosted_group* find_hosted_group(replica::database& db, raft::group_id group_id);

    // Called once per raft batch of a hosted group during replay, in write order.
    // The caller has checked that the batch is not covered by a commitlog cleanup
    // record of the group's tablet, that is, that it does not belong to an earlier
    // stay of the tablet on this shard.
    future<> add_batch(replica::database& db, cql3::query_processor& qp, db::system_keyspace& sys_ks,
        raft::group_id group_id, const hosted_group& hosted, db::segment_id_type segment,
        raft::index_t commit_idx, const std::vector<raft::log_entry_ptr>& entries);

    // Called after commitlog replay completes, but before the old segments are
    // deleted and the memtables flushed. Persists each group's recovered descriptor
    // and rewrites the buffered tail to the new commitlog, split across as many
    // batches as it takes for each batch to fit a commitlog entry. Before that, applies
    // the committed entries of the children of a resize which may apply them.
    future<> finish_replay(replica::database& db, cql3::query_processor& qp, db::system_keyspace& sys_ks);

    // Take a group's replayed data out of the buffer: the caller takes ownership
    // of the references.
    service::strong_consistency::replayed_data_per_group take_replayed_group_entries(const raft::group_id group_id) {
        auto group_it = _per_group_data.find(group_id);
        if (group_it == _per_group_data.end()) {
            return {};
        }
        service::strong_consistency::replayed_data_per_group result = std::move(group_it->second);
        _per_group_data.erase(group_it);
        return result;
    }

    uint64_t total_entries() const {
        return _total_entries;
    }

    // Called for a segment the replay could not read whole: a bad sector, or a header
    // that failed its check and skipped the file. Not for a truncated tail, where
    // writing stopped at the crash.
    //
    // Throws, which refuses the boot, if this shard hosts a strongly consistent group
    // and strongly_consistent_tables_start_on_damaged_commitlog is not set.
    void on_unreadable_segment(replica::database& db, db::segment_id_type segment);

    // Detach the references of anything no group claimed, as ~raft_commitlog does.
    // A rewritten tail nobody took must survive into the next replay: a decrement
    // retires its segments and loses entries already acknowledged to a leader.
    future<> stop();

    // Detaches the unclaimed references, as stop() does, for the one path that skips
    // stop(): an allocation failure in the submit_to of sharded::stop()'s first phase.
    ~raft_commitlog_replay_buffer();
};
} // namespace db
