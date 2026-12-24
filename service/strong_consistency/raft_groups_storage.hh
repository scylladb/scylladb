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
#include "utils/chunked_vector.hh"
#include "sstables/generation_type.hh"

#include <optional>
#include <span>
#include <unordered_set>
#include <vector>
#include <deque>
#include <functional>

#include <seastar/core/future.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/core/sharded.hh>
#include <seastar/util/noncopyable_function.hh>

#include "seastarx.hh"
#include "raft_commitlog.hh"

namespace cql3 {

class query_processor;
class untyped_result_set_row;

namespace statements {

class modification_statement;

} // namespace cql3::statements

} // namespace cql3

namespace replica {
class database;
}

namespace service::strong_consistency {

// The last truncate a group's state machine applied, as recorded in system.raft_groups.
// A default-constructed record means the group has never been truncated.
struct truncate_record {
    // The write timestamp the leader assigned to the truncate. Every write ordered after the
    // truncate in the group's log is stamped above it.
    api::timestamp_type truncated_at = api::min_timestamp;
    // The id of the topology request which issued the truncate, null if none did. A retried
    // request can put a second truncate entry in the log; the id lets the state machine apply
    // it as a no-op.
    utils::UUID last_truncate_request_id;
    // The log index of the truncate entry. It tells the entry itself, applied a second
    // time after a restart, from a retry of its request at another index.
    raft::index_t truncate_index = raft::index_t(0);

    bool operator==(const truncate_record&) const = default;
};

// The write timestamp for a cell or a tombstone of a system.raft_groups row.
//
// A group's row is written by the one shard that hosts the group: by CQL (bootstrap,
// votes, the erase), and by mutations applied straight to the memtable (releases,
// resize markers, the truncate record, the seals). Timestamps only order these writes among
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

// A point in the raft log of a strongly consistent tablet at which its data is cut.
struct raft_seal {
    raft::index_t idx;
    api::timestamp_type ts;

    bool operator==(const raft_seal&) const = default;
};

// A group's data is sealed once this much was written since its last seal.
static constexpr uint64_t seal_bytes = 32 << 20;

// What the group has applied since its last seal. In memory only: after a restart, the
// writes replay put back count as present, from the start of the group, with no size.
struct unsealed_writes {
    uint64_t bytes = 0;
    // When the first of them was applied, nothing while there is none.
    std::optional<lowres_clock::time_point> first_applied_at;
};

// Builds the mutation which makes `seals`, oldest first, the seals in the
// system.raft_groups row of the group `gid` hosted on `shard`. They are one cell,
// so a row read back never holds a seal without the older ones written with it,
// whatever order its memtables reached the disk in. A seal's own timestamp is only
// a value: the cell is written at next_raft_groups_row_timestamp().
mutation make_seals_mutation(raft::group_id gid, shard_id shard, std::span<const raft_seal> seals);

// Builds the mutation which makes `seal` the promoted seal of the group `gid` hosted
// on `shard`, and leaves of `seals` only the ones newer than it.
mutation make_promote_seal_mutation(raft::group_id gid, shard_id shard, const raft_seal& seal,
        std::span<const raft_seal> seals);

// Builds the mutation which makes `seals`, oldest first, and `promoted` the seals and the
// promoted seal of the system.raft_groups row of the group `gid` hosted on `shard`, in place
// of the ones it holds.
mutation make_replace_seals_mutation(raft::group_id gid, shard_id shard, std::span<const raft_seal> seals,
        const std::optional<raft_seal>& promoted);

// The seals of a group as its system.raft_groups row holds them. Kept by the storage
// of a running group and by commitlog replay, so that both read and write the row the
// same way.
class seal_ledger {
    // Oldest first.
    std::vector<raft_seal> _seals;
    std::optional<raft_seal> _promoted_seal;

public:
    // Replaces the seals and the promoted seal with the row's.
    void seed_seals(const cql3::untyped_result_set_row& row);

    // The mutation which adds `seal` to the seals of the row, or nullopt for a seal which
    // add_seal() would not take: one applied again after a restart.
    std::optional<mutation> seal_mutation(raft::group_id gid, shard_id shard, const raft_seal& seal);
    // The mutation which promotes the pending seal at `idx`, removing it and every older
    // seal, or nullopt when no seal is pending there: the row already holds this
    // promotion or a newer one.
    std::optional<mutation> promote_mutation(raft::group_id gid, shard_id shard, raft::index_t idx);

    // Makes room for one more seal, so that the next add_seal() does not allocate.
    void reserve_seal() {
        _seals.reserve(_seals.size() + 1);
    }
    // Adds the seal if it is newer than the last one and than the promoted one, so that
    // adding the same seal twice keeps one copy and a promoted seal stays out. Only in
    // memory: make_seals_mutation() writes the row.
    void add_seal(raft_seal seal);
    const std::vector<raft_seal>& seals() const noexcept {
        return _seals;
    }
    // Makes the pending seal at `idx` the promoted one and removes it and every older
    // seal; nothing if no seal is pending there. Only in memory:
    // make_promote_seal_mutation() writes the row.
    void promote_seal(raft::index_t idx);
    const std::optional<raft_seal>& promoted_seal() const noexcept {
        return _promoted_seal;
    }
    // The newest seal below `idx`, pending or promoted; 0 when there is none.
    raft::index_t newest_seal_before(raft::index_t idx) const;
    // The timestamp of the newest seal, pending or promoted; api::min_timestamp when there is none.
    api::timestamp_type newest_seal_timestamp() const noexcept {
        return !_seals.empty() ? _seals.back().ts : _promoted_seal ? _promoted_seal->ts : api::min_timestamp;
    }
    // Replaces the seals, oldest first, and the promoted seal. Only in memory:
    // make_replace_seals_mutation() writes the row.
    void replace_seals(std::vector<raft_seal> seals, std::optional<raft_seal> promoted) noexcept;
};

// Builds the mutation which changes, in the system.raft_groups row of the group `gid` hosted
// on `shard`, the set of sstables in the tablet's directory which are not its data and are to
// be deleted. Adds `added` and removes `removed`, at `ts`.
mutation make_sstables_to_delete_mutation(raft::group_id gid, shard_id shard,
        std::span<const sstables::generation_type> added, std::span<const sstables::generation_type> removed,
        api::timestamp_type ts);

// Writes `m` to system.raft_groups without the commitlog: a write of a group must not wait
// for commitlog space which only the group can free. With `flush` the write is durable
// when the future resolves; without it a crash may lose it.
future<> apply_to_raft_groups_without_commitlog(replica::database& db, mutation m, bool flush);

// The sstables which the groups of this node recorded as ones to delete. A starting node
// deletes them before it loads its tables: each is either received data which didn't replace
// a tablet's, or a tablet's data which was replaced.
future<std::unordered_set<sstables::generation_type>> load_sstables_to_delete(sharded<cql3::query_processor>& qp);
// Empties the lists, once the starting node has deleted the sstables.
future<> forget_sstables_to_delete(sharded<cql3::query_processor>& qp, sharded<replica::database>& db);

// Raft persistence for strongly consistent tablet groups: the raft log is stored
// in the commitlog, one commitlog entry per batch, and system.raft_groups keeps
// the snapshot details. raft_commitlog owns everything about segments.
class raft_groups_storage : public raft::persistence {
    raft::group_id _group_id;
    raft::server_id _server_id;
    uint16_t _shard;
    // The key of the group's row in system.raft_groups.
    const partition_key _row_key;
    cql3::query_processor& _qp;
    replica::database& _db;
    // system.raft_groups: the table whose memtable carries the descriptor
    // mutations.
    const db::cf_id_type _raft_groups_table_id;
    // Called when the unsealed writes reach seal_bytes. Must not throw.
    std::function<void()> _request_seal;
    noncopyable_function<future<> (const raft::snapshot_descriptor&)> _on_snapshot_stored;

    // The group's raft log in the commitlog; see raft_commitlog's class comment.
    raft_commitlog _raft_commitlog;

    // Highest index raft has reported committed. In memory only; seeded from
    // the row's snapshot_idx when the descriptor is loaded.
    raft::index_t _commit_index{0};
    // Highest index whose command has been handed to a memtable by apply().
    raft::index_t _apply_index{0};
    // The configuration the last release persisted, so that a record carrying
    // no configuration of its own re-persists it.
    raft::configuration _snapshot_config;
    // Set while update_snapshot_on_disk() writes the row: a release in that time would put the
    // index of its record over the snapshot's.
    bool _updating_snapshot = false;
    seal_ledger _ledger;
    truncate_record _truncate;
    unsealed_writes _unsealed;

public:
    explicit raft_groups_storage(cql3::query_processor& qp, replica::database& db, raft::group_id gid,
        raft::server_id server_id, shard_id shard, db::commitlog& commit_log, table_id target_table_id,
        recovered_raft_log recovered, std::function<void()> request_seal = {});

    future<> store_term_and_vote(raft::term_t term, raft::server_id vote) override;
    future<std::pair<raft::term_t, raft::server_id>> load_term_and_vote() override;
    future<> store_commit_idx(raft::index_t) override;
    future<raft::index_t> load_commit_idx() override;
    future<raft::log_entries> load_log() override;
    future<raft::snapshot_descriptor> load_snapshot_descriptor() override;

    // Writes nothing: the record releases write the descriptor, from the indexes the
    // group has made durable. Raft calls it before it stores any entry above the snapshot,
    // so a received snapshot replaces the tablet's data from here, see set_on_snapshot_stored().
    future<> store_snapshot_descriptor(const raft::snapshot_descriptor& snap, size_t preserve_log_entries) override;
    void set_on_snapshot_stored(noncopyable_function<future<> (const raft::snapshot_descriptor&)> fn) {
        _on_snapshot_stored = std::move(fn);
    }
    // Makes `snap`, which came with the data of another replica, the snapshot of the group.
    // `add_to_row` adds what else changes in the group's row. The log at or below the
    // snapshot is forgotten in the same step in which the write completes.
    future<> update_snapshot_on_disk(raft::snapshot_descriptor snap, noncopyable_function<void (mutation&)> add_to_row);
    // Also drops what the entries replace: the entries raft truncated right before
    // the call. See account_batch().
    future<> store_log_entries(const std::vector<raft::log_entry_ptr>& entries) override;
    // A no-op. Raft calls it only right before store_log_entries() with entries
    // starting at `idx`, and the truncated entries must stay referenced until those
    // are durable: a crash in between must find the old end of the log on disk.
    future<> truncate_log(raft::index_t idx) override;
    future<> abort() override;

    // Persist the initial descriptor of a new raft group. To be called before
    // start for a group this node has not hosted before.
    future<> bootstrap(raft::configuration initial_configuation, bool nontrivial_snapshot);

    // Take a reference for the command at `idx`, for the mutation apply() puts
    // in the target table's memtable: the segment lives until that flush.
    db::rp_handle pin_target_table_for_apply(raft::index_t idx);
    // The same for a resize marker, a truncate, a seal or a promote, whose cells apply() puts in the
    // system.raft_groups memtable. The entry then stays on disk until its cells are
    // in an sstable, so after a crash either the cells are durable or the entry is
    // replayed and writes them again.
    db::rp_handle pin_raft_groups_for_apply(raft::index_t idx);

    // Tell the storage that the command at `idx` has been handed to a memtable.
    // May release records, so call it after the apply.
    void note_applied(raft::index_t idx);
    raft::index_t applied_index() const noexcept {
        return _apply_index;
    }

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

    std::optional<mutation> seal_mutation(const raft_seal& seal);
    std::optional<mutation> promote_mutation(raft::index_t idx);
    void add_seal(raft_seal seal) {
        _unsealed = {};
        _ledger.add_seal(seal);
    }
    void note_write(uint64_t bytes);
    const unsealed_writes& unsealed() const noexcept {
        return _unsealed;
    }
    void reserve_seal() {
        _ledger.reserve_seal();
    }
    const std::vector<raft_seal>& seals() const noexcept {
        return _ledger.seals();
    }
    void promote_seal(raft::index_t idx) {
        _ledger.promote_seal(idx);
    }
    const std::optional<raft_seal>& promoted_seal() const noexcept {
        return _ledger.promoted_seal();
    }
    api::timestamp_type newest_seal_timestamp() const noexcept {
        return _ledger.newest_seal_timestamp();
    }
    // Takes the seals of another replica, which come with its data.
    void replace_seals(std::vector<raft_seal> seals, std::optional<raft_seal> promoted) noexcept {
        _unsealed = {};
        _ledger.replace_seals(std::move(seals), std::move(promoted));
    }
    // The timestamp of the newest seal, pending or promoted, which the group has applied;
    // api::min_timestamp if none.
    api::timestamp_type newest_applied_seal() const noexcept;
    // The last truncate the group applied: a copy of the row's record, so that it can be read
    // without a yield. The caller of apply_truncate_command() updates the copy once the
    // record is in the row.
    const truncate_record& last_truncate() const noexcept {
        return _truncate;
    }
    void set_last_truncate(const truncate_record& record) noexcept {
        _truncate = record;
    }

    // What the row of a bootstrapped group holds, apart from the vote and the resize
    // markers.
    struct persisted_descriptor {
        raft::index_t idx{0};
        raft::term_t term{0};
        raft::configuration config;
        truncate_record truncate;
        seal_ledger ledger;
        std::unordered_set<sstables::generation_type> sstables_to_delete;
        // The tablet's data up to this index came with a snapshot from another replica:
        // replay drops the group's entries at or below it.
        raft::index_t received_snapshot_idx{0};
    };

    // The statics below read and write a group's row without a raft_groups_storage,
    // which commitlog replay needs: it runs before any group exists.

    // Deletes the group's row, which is everything this shard persists about it: term and
    // vote, the snapshot descriptor, the resize markers, the truncate record, the seals and
    // the promoted seal.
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

    // What groups_manager::start() needs of a group `shard` persists a row for: the resize
    // markers the group applied, if any. start_resize is a flag. end_resize holds the
    // timestamp its marker carried.
    struct group_boot_state {
        raft::group_id group_id;
        bool start_resize = false;
        std::optional<api::timestamp_type> end_resize_timestamp;
    };
    // One for every row of `shard`.
    static future<utils::chunked_vector<group_boot_state>> load_group_boot_states(cql3::query_processor& qp, shard_id shard);

    // Disengaged if the group was never bootstrapped on `shard`, or was erased since:
    // the row is missing, or has no snapshot_idx.
    static future<std::optional<persisted_descriptor>> load_descriptor(cql3::query_processor& qp, raft::group_id gid, shard_id shard);
    // Persist a descriptor by CQL: the initial one at bootstrap(), and the one commitlog
    // replay recovers, which replay writes only above the row's index.
    static future<> store_descriptor(cql3::query_processor& qp, raft::group_id gid, shard_id shard,
        raft::index_t idx, raft::term_t term, const raft::configuration& config);
    // The last truncate applied by the group `gid` hosted on `shard`, a default record if none.
    // Static like load_descriptor(), so that the commitlog replay can read it without a
    // raft_groups_storage instance.
    static future<truncate_record> load_truncate_record(cql3::query_processor& qp, raft::group_id gid, shard_id shard);
    // Builds the mutation which records `record` in the system.raft_groups row of the group
    // `gid` hosted on `shard`. The caller applies it to the memtable only, with a reference
    // to the segment of the truncate entry; see pin_raft_groups_for_apply().
    static mutation make_truncate_record_mutation(raft::group_id gid, shard_id shard, const truncate_record& record);

private:
    // Write the released record's descriptor into the raft_groups memtable, bypassing
    // the commitlog, with the record's ref moved in. One memtable flush
    // then makes the descriptor durable and lets the segment go, so the two cannot
    // come apart in a crash.
    void write_snapshot_descriptor(segment_record& record) noexcept;
};

} // namespace service::strong_consistency
