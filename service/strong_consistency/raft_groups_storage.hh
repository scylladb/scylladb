/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#pragma once

#include "raft/raft.hh"
#include "mutation/timestamp.hh"
#include "mutation/mutation.hh"
#include "utils/UUID.hh"

#include <optional>
#include <vector>
#include <deque>
#include <functional>
#include <unordered_map>

#include <seastar/core/future.hh>

#include "seastarx.hh"
#include "raft_commitlog.hh"

namespace cql3 {

class query_processor;

namespace statements {

class modification_statement;

} // namespace cql3::statements

} // namespace cql3

namespace replica {
class database;
}

namespace service::strong_consistency {

// The write timestamp for a cell or a tombstone of a system.raft_groups row.
//
// A group's row is written by the one shard that hosts the group: by CQL (bootstrap,
// votes, the erase), and by mutations applied straight to the memtable (releases,
// resize markers, the truncate record). Timestamps only order these writes among
// themselves, so all of them take this shard-local counter. It follows the wall
// clock, but never repeats or goes back when the clock does. A value that every
// replica must agree on, like a leader's timestamp, is stored as a cell value
// instead.
api::timestamp_type next_raft_groups_row_timestamp();

// Moves this shard's counter to the highest write timestamp found in the shard's part
// of system.raft_groups, sstables and memtables, so that the next write is above it.
// The counter restarts from the wall clock with the process, and the clock may be
// behind the one an earlier run wrote the rows with. To be called at startup, once
// the commitlog's writes to the table are back in its memtable and before anything
// writes a row.
void seed_raft_groups_row_timestamp(const replica::database& db);

// What the row of a group holds.
struct persisted_group_state {
    raft::term_t vote_term{0};
    raft::server_id vote;
    // The snapshot descriptor.
    raft::index_t idx{0};
    raft::term_t term{0};
    raft::configuration config{};
    // The truncate record: the last truncate the group applied, the defaults if none.
    //
    // The id of the topology request which issued the truncate. A retried request can put a
    // second truncate entry in the log; the id lets the state machine apply it as a no-op.
    utils::UUID last_truncate_request_id;
    // The log index of the truncate entry. It tells the entry itself, applied a second
    // time after a restart, from a retry of its request at another index.
    raft::index_t truncate_index{0};
    // The resize markers the group applied, if any. start_resize is a flag. end_resize holds
    // the timestamp its marker carried.
    bool start_resize = false;
    std::optional<api::timestamp_type> end_resize_timestamp;
};

using persisted_group_states = std::unordered_map<raft::group_id, persisted_group_state>;

// The row of one group in system.raft_groups: what it holds, and the mutations which change it.
// A running group has one, in its raft_groups_storage, and so does every group the commitlog
// replay recovers.
//
// The methods returning a mutation change the state here and return the same change for the row.
// The caller applies the mutation to the memtable only, with a reference to the commitlog
// segment the change comes from; commitlog replay needs no reference, because it flushes all
// memtables before it deletes any segment.
class raft_group_row {
    const raft::group_id _group_id;
    const partition_key _key;
    persisted_group_state _state;

public:
    raft_group_row(raft::group_id gid, shard_id shard, persisted_group_state state);

    raft::group_id group_id() const noexcept {
        return _group_id;
    }
    const persisted_group_state& state() const noexcept {
        return _state;
    }

    // Returns no mutation: the vote is written by CQL, because it has to be on disk before raft
    // acts on it. To be called once it is.
    void set_vote(raft::term_t term, raft::server_id vote);
    // Returns no mutation: commitlog replay moves the descriptor with every entry it applies
    // above it, and writes the row once, at its end. The configuration stays as it is if
    // `config` is null.
    void advance_descriptor(raft::index_t idx, raft::term_t term, const raft::configuration* config);
    // The same, for a caller which writes the row right away.
    [[nodiscard]] mutation set_descriptor(raft::index_t idx, raft::term_t term, const raft::configuration* config);
    [[nodiscard]] mutation set_truncate(raft::index_t idx, const truncate_command& truncate);
    [[nodiscard]] mutation set_resize_marker(const resize_marker& marker);
};

// Raft persistence for strongly consistent tablet groups: the raft log is stored
// in the commitlog, one commitlog entry per batch, and system.raft_groups keeps
// the snapshot details. raft_commitlog owns everything about segments.
class raft_groups_storage : public raft::persistence {
    raft::server_id _server_id;
    uint16_t _shard;
    // Raft loads the vote and the snapshot descriptor from here as it starts: the row itself
    // is read once, before the storage is created.
    raft_group_row _row;
    cql3::query_processor& _qp;
    replica::database& _db;
    // system.raft_groups: the table whose memtable carries the descriptor
    // mutations.
    const db::cf_id_type _raft_groups_table_id;

    // The group's raft log in the commitlog; see raft_commitlog's class comment.
    raft_commitlog _raft_commitlog;

    // Highest index raft has reported committed. In memory only; starts from the
    // row's snapshot_idx.
    raft::index_t _commit_index;
    // Highest index whose command has been handed to a memtable by apply(). Starts
    // from the row's snapshot_idx too.
    raft::index_t _apply_index;

public:
    // `state` is what the group's row holds: as load_persisted_states() read it or, for a
    // group this shard has not hosted before, the result of bootstrap().
    explicit raft_groups_storage(cql3::query_processor& qp, replica::database& db, raft::group_id gid,
        raft::server_id server_id, shard_id shard, db::commitlog& commit_log,
        recovered_raft_log recovered, persisted_group_state state);

    raft_group_row& row() noexcept {
        return _row;
    }

    future<> store_term_and_vote(raft::term_t term, raft::server_id vote) override;
    future<std::pair<raft::term_t, raft::server_id>> load_term_and_vote() override;
    future<> store_commit_idx(raft::index_t) override;
    future<raft::index_t> load_commit_idx() override;
    future<raft::log_entries> load_log() override;
    future<raft::snapshot_descriptor> load_snapshot_descriptor() override;

    // A no-op: the record releases write the descriptor, from the indexes the
    // group has made durable.
    future<> store_snapshot_descriptor(const raft::snapshot_descriptor& snap, size_t preserve_log_entries) override;
    // Also drops what the entries replace: the entries raft truncated right before
    // the call. See account_batch().
    future<> store_log_entries(const std::vector<raft::log_entry_ptr>& entries) override;
    // A no-op. Raft calls it only right before store_log_entries() with entries
    // starting at `idx`, and the truncated entries must stay referenced until those
    // are durable: a crash in between must find the old end of the log on disk.
    future<> truncate_log(raft::index_t idx) override;
    future<> abort() override;

    // Take a reference to the segment of the command at `idx`, accounted to
    // system.raft_groups, for apply_command(). The entry then stays on disk until what
    // the apply wrote is in an sstable, so after a crash either that is durable or the
    // entry is replayed and applied again.
    db::rp_handle pin_for_apply(raft::index_t idx);

    // Tell the storage that the command at `idx` has been handed to a memtable.
    // May release records, so call it after the apply.
    void note_applied(raft::index_t idx);

    // Give up every segment reference this group holds, for a group being destroyed
    // deliberately; see raft_commitlog::release_all().
    void release_all();

    // Report a commitlog flush round naming system.raft_groups. Releasing the
    // newest record needs it.
    void mark_segment_closed(db::replay_position pos) noexcept;

    // Release every record that is now committed, applied and closed. Synchronous,
    // and it does not call into the commitlog except to move references, so it is
    // safe inside a flush round.
    //
    // A release cannot fail: a record that stays at the front after its commands
    // were applied would break the rule that the command being applied is in the
    // front record. It takes no new segment reference, it moves the record's
    // ref. What is left to fail is the allocation of the descriptor
    // mutation and of its cells in the memtable, and a failure there terminates the
    // process.
    void maybe_release() noexcept;

    // The statics below read and write a group's row without a raft_groups_storage:
    // commitlog replay runs before any group exists, and a starting group needs its
    // state to create the storage.

    // Deletes the group's row, which is everything this shard persists about it: term and
    // vote, the snapshot descriptor, the resize markers and the truncate record.
    //
    // Called when a replica leaves the group, so that a tablet migrated back to this shard
    // later rejoins with no history of its previous membership. Without it the replica
    // rejoins claiming a commit index it no longer has data for, and the leader never
    // resends the entries below it.
    //
    // The group's batches in the shared commitlog cannot be deleted. Commitlog replay
    // skips them: while the tablet is away because this shard does not host the group,
    // and after it returns because they are at or below the position of the cleanup
    // record which the tablet's storage cleanup writes (see table::cleanup_tablet()).
    static future<> erase_persisted_state(cql3::query_processor& qp, raft::group_id gid, shard_id shard);

    // Reads the rows of all the groups of `shard`. Meant for the start of the node: it is one
    // scan of the shard's part of the table, instead of a read per group.
    static future<persisted_group_states> load_persisted_states(cql3::query_processor& qp, shard_id shard);
    // Reads the row of one group. Disengaged if there is none: the group was never bootstrapped
    // on `shard`, or was erased since.
    static future<std::optional<persisted_group_state>> load_persisted_state(cql3::query_processor& qp, raft::group_id gid, shard_id shard);
    // Creates the row of a group `shard` has not hosted before, and returns what it holds.
    static future<persisted_group_state> bootstrap(cql3::query_processor& qp, raft::group_id gid, shard_id shard,
        raft::configuration initial_configuration);
    // Persist a descriptor by CQL: the initial one at bootstrap(), and the one commitlog
    // replay recovers, which replay writes only above the row's index.
    static future<> store_descriptor(cql3::query_processor& qp, raft::group_id gid, shard_id shard,
        raft::index_t idx, raft::term_t term, const raft::configuration& config);

private:
    // Write the released record's descriptor into the raft_groups memtable, bypassing
    // the commitlog, with the record's ref moved in. One memtable flush
    // then makes the descriptor durable and lets the segment go, so the two cannot
    // come apart in a crash.
    void write_snapshot_descriptor(segment_record& record) noexcept;
};

} // namespace service::strong_consistency
