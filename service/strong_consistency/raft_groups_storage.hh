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

#include <optional>
#include <vector>
#include <deque>
#include <functional>
#include <unordered_map>

#include <seastar/core/future.hh>

#include "seastarx.hh"
#include "raft_commitlog.hh"
#include "service/strong_consistency/snapshot_transfer_metadata.hh"

namespace cql3 {

class query_processor;

namespace statements {

class modification_statement;

} // namespace cql3::statements

} // namespace cql3

namespace replica {
class database;
}

class mutation;

namespace service::strong_consistency {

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
    // Timestamp of the last descriptor mutation, kept strictly increasing so two
    // releases in one reactor task cannot tie.
    api::timestamp_type _last_row_timestamp = api::min_timestamp;
    // Per group, so one group's failing descriptor write cannot hide another's.
    logging::logger::rate_limit _descriptor_write_rate_limit{std::chrono::seconds(10)};
    // The truncation history as the row currently holds it, so a release can leave
    // that cell alone when nothing changed.
    std::vector<truncation_record> _persisted_truncations;
    // The index of the descriptor loaded from the row or received from the leader. A
    // release of a record at or below it must not write a lower snapshot_idx.
    raft::index_t _descriptor_index{0};
    // Set while a received snapshot's descriptor is written: a release in that window
    // would write a lower snapshot_idx with a newer timestamp.
    bool _storing_received_descriptor = false;
    // Snapshots the state machine is receiving, with the sender's truncate record if the
    // descriptor is to carry one. An entry is removed when raft stores its snapshot or
    // drops it with drop_snapshot().
    std::unordered_map<raft::snapshot_id, std::optional<truncate_record>> _transferred_snapshots;
    // The truncate record written with the last received descriptor, until
    // on_snapshot_loaded() hands it to the state machine.
    std::optional<truncate_record> _stored_snapshot_truncate;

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

    // A local snapshot is a no-op: the record releases write the descriptor. A snapshot
    // received from the leader is above the commit index; its descriptor is synced here,
    // because raft writes the entries above it next and replay needs the floor under them.
    future<> store_snapshot_descriptor(const raft::snapshot_descriptor& snap, size_t preserve_log_entries) override;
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

    // The highest index raft has reported committed, or a stored snapshot's index. Never
    // above the fsm's commit index, so the fsm also rejects a received snapshot at or below
    // commit_idx().
    raft::index_t commit_idx() const noexcept {
        return _commit_index;
    }

    // Give up every segment reference this group holds, for a group being destroyed
    // deliberately; see raft_commitlog::release_all().
    void release_all();

    // Report the commitlog's flush position. Releasing the newest record needs it.
    void mark_segment_closed(db::replay_position pos);

    // Release every record that is now committed, applied and closed.
    void maybe_release();

    // Announce a snapshot being received from the leader, with the sender's truncate record
    // to store with its descriptor. `truncate->written_at` must be this node's last written_at,
    // as for store_truncate_record().
    void note_transferred_snapshot(raft::snapshot_id id, std::optional<truncate_record> truncate);
    // Raft dropped the snapshot without storing it.
    void forget_transferred_snapshot(raft::snapshot_id id);
    // The state machine loaded the last stored snapshot: everything at or below its index
    // is applied, so the records it covers can go. Returns, once, the truncate record
    // stored with a received descriptor, with written_at set to its new write time.
    std::optional<truncate_record> on_snapshot_loaded();

    // Everything one group's row holds, as commitlog replay needs to read it.
    struct persisted_descriptor {
        bool exists = false;
        raft::index_t idx{0};
        raft::term_t term{0};
        raft::configuration config;
        std::vector<truncation_record> truncations;
        truncate_record truncate;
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
    // vote, the snapshot descriptor and the truncation history.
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
    // The raft_groups row is deleted above both this node's clock and the highest timestamp of the
    // resize markers in that row (`max_marker_timestamp`). The markers are stamped by the leader's
    // clock, which may be ahead of this node's. Passing `max_marker_timestamp` may put the
    // tombstone above this node's clock, so that it also hides the row which a later bootstrap of
    // the group on this shard writes. Only a group that is never bootstrapped here again, such as
    // a resized parent, may pass it.
    static future<> erase_persisted_state(cql3::query_processor& qp, raft::group_id gid, shard_id shard,
            api::timestamp_type max_marker_timestamp = api::min_timestamp);

    // What groups_manager::start() needs of a group `shard` persists a row for: the timestamps of
    // the resize markers the group applied, if any. A marker's cell carries the marker's
    // timestamp as its write time.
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
    // The row's descriptor cells and marker at `timestamp`, and the truncation
    // history if `rewrite_truncations`.
    mutation make_descriptor_mutation(raft::index_t idx, raft::term_t term, const raft::configuration& config,
            api::timestamp_type timestamp, bool rewrite_truncations) const;
    future<> store_received_snapshot_descriptor(const raft::snapshot_descriptor& snap);
};

} // namespace service::strong_consistency
