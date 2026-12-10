/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <optional>
#include <unordered_map>
#include <seastar/core/future.hh>
#include "raft/raft.hh"
#include "dht/token.hh"
#include "db/commitlog/replay_position.hh"
#include "db/commitlog/commitlog_entry.hh"
#include "service/strong_consistency/raft_commitlog.hh"
#include "service/strong_consistency/raft_groups_storage.hh"
#include "service/strong_consistency/state_machine.hh"

// Test seam, defined by commitlog_raft_replay_test.
class raft_replay_buffer_tester;

namespace cql3 {
class query_processor;
}

namespace replica {
class database;
}

namespace db {
class system_keyspace;

// Per-shard state for replaying the raft log of strongly consistent tablets out of
// the commitlog. Batches arrive through add_batch() in write order and each is
// decided as it is read; finish_replay() persists what is left.
//
// How a group's log is rebuilt. Every batch carries the commit index the group had
// reached when the batch was written. Entries are buffered until a later batch's
// commit index covers them, and are then applied. A batch that starts at or below
// the newest buffered index replaces the buffered entries from its first index on:
// raft truncated its log there and wrote new entries at the same indexes. Nothing
// on disk marks the old copies as stale, and nothing needs to: the commitlog
// deletes a shard's segments oldest first, so a stale copy that is still on disk is
// followed by its replacement, and replay reads in write order.
//
// The index in the group's row (snapshot_idx) says where raft's log starts. It
// does not say what may be skipped: a stale copy can sit at or below it, waiting
// for its replacement later in the log, and a command at or below it may have
// reached only a memtable that the crash lost. So the row's index is never the
// starting commit index. Every committed command that is read is applied again, in
// log order. The row's index only bounds where applying may start, and is taken
// into account again at the end.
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
    };

private:
    struct group_state {
        // `row` is the group's row as read at the group's first batch.
        group_state(const hosted_group& hosted,
                const service::strong_consistency::raft_groups_storage::persisted_descriptor& row);

        const locator::global_tablet_id tablet;

        // snapshot_idx of the group's row.
        const raft::index_t row_idx;
        // The latest commit index read from a batch header.
        raft::index_t commit_idx{0};
        // The last index of the latest batch: where the log read so far ends. 0
        // until the first batch is read.
        raft::index_t top{0};

        // The last entry applied in this pass.
        raft::index_t applied_idx{0};
        raft::term_t applied_term{0};
        // The newest configuration applied in this pass, or the row's if there was
        // none above the row's index; and the index it belongs to.
        raft::configuration config;
        raft::index_t config_idx{0};

        // The entries above commit_idx, ascending and without gaps. Applied entries
        // leave at the front, replaced ones at the back.
        raft::log_entries buf;

        // The last truncate the group applied: the row's record, advanced by the
        // truncates applied in this pass.
        service::strong_consistency::truncate_record truncate;

        uint64_t applied = 0;
        uint64_t replaced = 0;
    };

    replica::database& _db;
    cql3::query_processor& _qp;
    std::unordered_map<raft::group_id, group_state> _groups;
    std::unordered_map<raft::group_id, service::strong_consistency::replayed_data_per_group> _per_group_data;
    uint64_t _total_entries = 0;
    // One schema store for the whole replay, so each schema version resolves once
    // across all groups.
    service::strong_consistency::schema_store _schemas;

    // The raft groups this shard hosts, by hosts_raft_group(). Built once, on
    // first use, by walking every tablet in the cluster's metadata; replay
    // changes no tablet.
    std::optional<std::unordered_map<raft::group_id, hosted_group>> _hosted_groups;

    // Apply one committed entry: a write to its table's memtable, a resize marker
    // to the group's row in system.raft_groups, a truncate to the tablet. A
    // configuration is remembered for the row that finish_replay() writes.
    future<> apply_committed(raft::group_id group_id, group_state& group, const raft::log_entry_ptr& entry);

    // Apply and drop the buffered entries at or below `up_to`.
    future<> apply_buffered(raft::group_id group_id, group_state& group, raft::index_t up_to);

    // Give up the references of the rewritten tails no group took, without
    // decrementing: such a tail must survive into the next replay, and a decrement
    // retires its segments and loses entries already acknowledged to a leader.
    // Returns the number of groups this was done for.
    size_t detach_unclaimed();

public:
    raft_commitlog_replay_buffer(replica::database& db, cql3::query_processor& qp, db::system_keyspace& sys_ks);

    // The group `group_id` if this shard hosts it, by the rule that tears a running
    // group down (hosts_raft_group()); nullptr otherwise. A batch of a group that
    // is not hosted must be skipped. Such batches are routine: a group gives up
    // its segment references when its tablet leaves the shard or its table is
    // dropped, and the segments stay on disk until their other users let them go.
    const hosted_group* find_hosted_group(raft::group_id group_id);

    // Called once per raft batch of a hosted group during replay, in write order.
    // The caller has checked that the batch is not covered by a commitlog cleanup
    // record of the group's tablet, that is, that it does not belong to an earlier
    // stay of the tablet on this shard.
    //
    // An internal error if part of the group's log is missing: the batch starts
    // beyond the end of the previous one, or it commits an entry that does not
    // follow what was applied before.
    future<> add_batch(raft_commitlog_batch batch, const hosted_group& hosted);

    // Called after commitlog replay completes, but before the old segments are
    // deleted and the memtables flushed. Writes each group's row if replay moved
    // its index, and rewrites the buffered entries to the new commitlog as one
    // batch. An internal error if a group's log has a hole.
    future<> finish_replay();

    // Take a group's replayed data out of the buffer: the caller takes ownership
    // of the reference.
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
    void on_unreadable_segment(db::segment_id_type segment);

    // See detach_unclaimed().
    future<> stop();

    // Detaches like stop() does, for the one path that skips stop(): an allocation
    // failure in the submit_to of sharded::stop()'s first phase.
    ~raft_commitlog_replay_buffer();
};
} // namespace db
