/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#pragma once

#include "raft/raft.hh"
#include "mutation/timestamp.hh"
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

class mutation;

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
    // The log index of the truncate entry. The commitlog replay skips the entries below it.
    raft::index_t truncate_index = raft::index_t(0);
    // At least the write timestamp of the record's cells, and of every other write to the
    // row, including its erase; the next record is stamped above it.
    api::timestamp_type written_at = api::min_timestamp;

    bool operator==(const truncate_record&) const = default;
};

// Builds the mutation which writes `record`, but for its written_at, to the system.raft_groups
// row of the group `gid` hosted on `shard`, at `ts`, which must be above the written_at of the
// record the row holds.
mutation make_truncate_record_mutation(raft::group_id gid, shard_id shard, const truncate_record& record, api::timestamp_type ts);

// A point in the raft log of a strongly consistent tablet at which its data is cut.
struct raft_seal {
    raft::index_t idx;
    api::timestamp_type ts;

    bool operator==(const raft_seal&) const = default;
};

// What the group has applied since its last seal. In memory only: after a restart, the
// writes replay put back count as present, from the start of the group, with no size.
struct unsealed_writes {
    uint64_t bytes = 0;
    // When the first of them was applied, nothing while there is none.
    std::optional<lowres_clock::time_point> first_applied_at;
};

// Builds the mutation which records `seal` in the system.raft_groups row of the
// group `gid` hosted on `shard`. `ts` is the write timestamp, above every earlier
// write to the row (see seal_ledger::_last_row_timestamp). The seal's own
// timestamp is only a value.
mutation make_seal_mutation(raft::group_id gid, shard_id shard, const raft_seal& seal, api::timestamp_type ts);

// Builds the mutation which removes `seals` from the system.raft_groups row of the
// group `gid` hosted on `shard`, written at `ts`.
mutation make_remove_seals_mutation(raft::group_id gid, shard_id shard, std::span<const raft_seal> seals, api::timestamp_type ts);

// Builds the mutation which makes `seal` the promoted seal of the group `gid` hosted
// on `shard`, and removes it and every older one of `seals`, written at `ts`.
mutation make_promote_seal_mutation(raft::group_id gid, shard_id shard, const raft_seal& seal,
        std::span<const raft_seal> seals, api::timestamp_type ts);

// Builds the mutation which makes `seals`, oldest first, and `promoted` the seals and the
// promoted seal of the system.raft_groups row of the group `gid` hosted on `shard`, in place
// of the ones it holds, written at `ts`. Covers what was written to the row below `ts`.
mutation make_replace_seals_mutation(raft::group_id gid, shard_id shard, std::span<const raft_seal> seals,
        const std::optional<raft_seal>& promoted, api::timestamp_type ts);

// The seals of a group as its system.raft_groups row holds them, and the timestamp of
// the row's writes. Kept by the storage of a running group and by commitlog replay,
// so that both read and write the row the same way.
class seal_ledger {
    // Timestamp of the last write to the group's row, kept strictly increasing so two
    // releases in one reactor task cannot tie. Starts from the row's newest write, so
    // that a write after a restart with the clock stepped back still wins.
    api::timestamp_type _last_row_timestamp = api::min_timestamp;
    // Oldest first.
    std::vector<raft_seal> _seals;
    std::optional<raft_seal> _promoted_seal;

public:
    // Starts the row's writes above `ts`, its newest one so far; never moves them back.
    void seed_row_timestamp(api::timestamp_type ts);
    // Replaces the seals and the promoted seal with the row's.
    void seed_seals(const cql3::untyped_result_set_row& row);

    // The timestamp of the next write to the group's row; see _last_row_timestamp.
    api::timestamp_type next_row_timestamp();

    // The mutation which records `seal` in the row, or nullopt for a seal at or below the
    // promoted one: a seal applied again after a restart. The row is written at this
    // node's clock, so the seal must be skipped, not written over its promotion.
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
    // memory: make_seal_mutation() writes the row.
    void add_seal(raft_seal seal);
    // Removes the seal and every older one. Only in memory:
    // make_remove_seals_mutation() writes the row.
    void remove_seals(const raft_seal& seal);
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

// Ask table `id` to flush, in the background. `pos` only decides whether the
// table skips the request.
using flush_request_fn = std::function<void(db::cf_id_type id, db::replay_position pos)>;

// Raft persistence for strongly consistent tablet groups: the raft log is stored
// in the commitlog, one commitlog entry per batch, and system.raft_groups keeps
// the snapshot details. raft_commitlog owns everything about segments.
class raft_groups_storage : public raft::persistence {
    raft::group_id _group_id;
    raft::server_id _server_id;
    uint16_t _shard;
    cql3::query_processor& _qp;
    replica::database& _db;
    // system.raft_groups: the table whose memtable carries the descriptor
    // mutations.
    const db::cf_id_type _raft_groups_table_id;
    // The tablet's own table, which apply() puts this group's commands into.
    const db::cf_id_type _target_table_id;
    // Empty in tests that do not care which flushes a release asks for.
    flush_request_fn _request_flush;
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
    // Per group, so one group's failing descriptor write cannot hide another's.
    logging::logger::rate_limit _descriptor_write_rate_limit{std::chrono::seconds(10)};
    // The truncation history as the row currently holds it, so a release can leave
    // that cell alone when nothing changed.
    std::vector<truncation_record> _persisted_truncations;
    // Set while update_snapshot_on_disk() writes the row: a release in that time would put the
    // index of its record over the snapshot's.
    bool _updating_snapshot = false;
    seal_ledger _ledger;
    truncate_record _truncate;
    unsealed_writes _unsealed;

public:
    explicit raft_groups_storage(cql3::query_processor& qp, replica::database& db, raft::group_id gid,
        raft::server_id server_id, shard_id shard, db::commitlog& commit_log, table_id target_table_id,
        replayed_data_per_group replayed_data, flush_request_fn request_flush = {});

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
    future<> update_snapshot_on_disk(raft::snapshot_descriptor snap,
            noncopyable_function<void (mutation&, api::timestamp_type)> add_to_row);
    future<> store_log_entries(const std::vector<raft::log_entry_ptr>& entries) override;
    future<> truncate_log(raft::index_t idx) override;
    future<> abort() override;

    // Persist the initial descriptor of a new raft group. To be called before
    // start for a group this node has not hosted before.
    future<> bootstrap(raft::configuration initial_configuation, bool nontrivial_snapshot);

    // Take a reference for the command at `idx`, for the mutation apply() puts
    // in the target table's memtable: the segment lives until that flush.
    db::rp_handle pin_target_table_for_apply(raft::index_t idx);
    // The same for a resize marker, whose row apply() puts in the system.raft_groups
    // memtable.
    db::rp_handle pin_raft_groups_for_apply(raft::index_t idx);

    // Tell the storage that the command at `idx` has been handed to a memtable.
    // May release records, so call it after the apply.
    void note_applied(raft::index_t idx);

    // Give up every segment reference this group holds, for a group being destroyed
    // deliberately; see raft_commitlog::release_all().
    void release_all();

    // Report the commitlog's flush position. Releasing the newest record needs it.
    void mark_segment_closed(db::replay_position pos);

    // Release every record that is now committed, applied and closed.
    void maybe_release();

    // The seals and the row timestamp; see seal_ledger.
    api::timestamp_type next_row_timestamp() {
        return _ledger.next_row_timestamp();
    }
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
    void remove_seals(const raft_seal& seal) {
        _ledger.remove_seals(seal);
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
    // without a yield. store_truncate_record() writes the row, and its caller updates the
    // copy once the write is durable.
    const truncate_record& last_truncate() const noexcept {
        return _truncate;
    }
    void set_last_truncate(const truncate_record& record) noexcept {
        _truncate = record;
    }

    // Everything one group's row holds, as commitlog replay needs to read it.
    struct persisted_descriptor {
        bool exists = false;
        raft::index_t idx{0};
        raft::term_t term{0};
        raft::configuration config;
        std::vector<truncation_record> truncations;
        truncate_record truncate;
        seal_ledger ledger;
        std::unordered_set<sstables::generation_type> sstables_to_delete;
        // The tablet's data up to this index came with a snapshot from another replica:
        // replay applies no write at or below it.
        raft::index_t received_snapshot_idx{0};
    };

    // The statics below read and write a group's row without a raft_groups_storage,
    // which commitlog replay needs: it runs before any group exists.
    static future<raft::index_t> load_commit_idx(cql3::query_processor& qp, raft::group_id gid, shard_id shard);

    // The persisted commit index, or nullopt when this shard persists nothing about the
    // group at all. load_commit_idx() reports both as 0, but the two mean very different
    // things: a group that was bootstrapped and hasn't committed anything yet, versus one
    // whose state was never written or has been erased because the replica left. Commitlog
    // replay and group startup both have to reject entries in the second case.
    static future<std::optional<raft::index_t>> load_commit_idx_if_persisted(cql3::query_processor& qp,
        raft::group_id gid, shard_id shard);

    // Deletes the group's row, which is everything this shard persists about it: term and
    // vote, the snapshot descriptor, the truncation history, the seals and the promoted seal.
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
    //
    // The raft_groups row is deleted above this node's clock and the row's own writes, which a
    // counter stamps and so may be ahead of the clock. Every later write to the row on this shard,
    // a bootstrap of the group or anything it applies, starts its counter above the tombstone.
    static future<> erase_persisted_state(cql3::query_processor& qp, raft::group_id gid, shard_id shard);

    // What groups_manager::start() needs of a group `shard` persists a row for: the timestamps of
    // the resize markers the group applied, if any. A marker's cell holds the marker's
    // timestamp.
    struct group_boot_state {
        raft::group_id group_id;
        std::optional<api::timestamp_type> start_resize_timestamp;
        std::optional<api::timestamp_type> end_resize_timestamp;
    };
    // One for every row of `shard`.
    static future<utils::chunked_vector<group_boot_state>> load_group_boot_states(cql3::query_processor& qp, shard_id shard);

    // The whole row, for a replay that has to decide what to keep.
    static future<persisted_descriptor> load_descriptor(cql3::query_processor& qp, raft::group_id gid, shard_id shard);
    // Persist a descriptor by CQL. Only advances the index, so a replay that
    // runs twice cannot move the group backwards.
    static future<> store_descriptor(cql3::query_processor& qp, raft::group_id gid, shard_id shard,
        raft::index_t idx, raft::term_t term, const raft::configuration& config,
        const std::vector<truncation_record>& truncations);
    // The last truncate applied by the group `gid` hosted on `shard`, a default record if none.
    // Static like load_descriptor(), so that the commitlog replay can read it without a
    // raft_groups_storage instance.
    static future<truncate_record> load_truncate_record(cql3::query_processor& qp, raft::group_id gid, shard_id shard);
    // Writes `record` through the commitlog and returns once it is synced to disk. Stamped above
    // `record.written_at`, the previous record's write time, which is updated to the new one.
    static future<> store_truncate_record(replica::database& db, raft::group_id gid, shard_id shard,
            truncate_record& record);

private:
    // Write the released record's descriptor and the group's truncation history into
    // the raft_groups memtable, pruning truncations whose segment is already gone.
    void write_descriptor_and_purge_stale_truncations(segment_record& record);
};

} // namespace service::strong_consistency
