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

#include <seastar/core/future.hh>

#include "seastarx.hh"
#include "raft_commitlog.hh"
#include "schema/schema.hh"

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
    // The write timestamp of the record's cells, from this node's clock like every other
    // cell of the row; the next record is stamped above it.
    api::timestamp_type written_at = api::min_timestamp;
};

// Ask table `id` to flush, in the background. `pos` only decides whether the
// table skips the request.
using flush_request_fn = std::function<void(db::cf_id_type id, db::replay_position pos)>;

// A raft_command announcing the schema version that the writes after it in the log, up to
// the next schema_changed, are built with. Replicas that do not know the version upgrade
// those writes with `mapping`.
struct schema_changed {
    table_schema_version version;
    column_mapping mapping;
    // The leader's group0 schema version when it announced, no older than the schema
    // change that made `version`. Unlike table schema versions, group0 schema versions are
    // ordered.
    table_schema_version group0_schema_version;
};

// A schema_changed as the group's row lists it; see make_tablet_raft_groups_schema().
struct schema_changed_record {
    schema_changed change;
    // The group's newest segment when the version was last announced. The writes of the
    // version listed before this one are in this segment or older ones.
    db::segment_id_type segment{0};
};

// Make `change`, announced in `segment` or earlier, the version in effect in `records`.
// A no-op for the version already in effect.
void apply_schema_changed(std::vector<schema_changed_record>& records, const schema_changed& change,
        db::segment_id_type segment);

// How many records at the front of `records` have no writes in the segments from
// `oldest_segment` on. The version in effect is never counted.
size_t count_stale_schema_changes(const std::vector<schema_changed_record>& records,
        db::segment_id_type oldest_segment);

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
    // The same for the schema_changes list.
    std::vector<schema_changed_record> _persisted_schema_changes;
    // The applied schema_changed entries, ascending by index, that no release has
    // written to the row yet.
    struct applied_schema_changed {
        raft::index_t idx;
        schema_changed_record record;
    };
    std::deque<applied_schema_changed> _applied_schema_changes;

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

    // A no-op: the record releases write the descriptor, from the indexes the
    // group has made durable.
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

    // Tell the storage that the schema_changed at `idx` has been applied. Call it before
    // note_applied(idx), so that the release of the record holding `idx` adds it to the
    // row's list.
    void note_schema_changed(raft::index_t idx, const schema_changed& change);

    // The last schema_changed of the row's list, which is the one in effect at
    // snapshot_idx, or nullopt if the list is empty. Raft loads the row before it applies.
    std::optional<schema_changed> persisted_schema_changed() const {
        if (_persisted_schema_changes.empty()) {
            return std::nullopt;
        }
        return _persisted_schema_changes.back().change;
    }

    // The group0 schema version of the last applied announcement of `version`, from the
    // entries not yet in the row and the row's list, or nullopt if neither has it.
    std::optional<table_schema_version> listed_group0_schema_version(table_schema_version version) const;

    // Give up every segment reference this group holds, for a group being destroyed
    // deliberately; see raft_commitlog::release_all().
    void release_all();

    // Report the commitlog's flush position. Releasing the newest record needs it.
    void mark_segment_closed(db::replay_position pos);

    // Release every record that is now committed, applied and closed.
    void maybe_release();

    // Everything one group's row holds, as commitlog replay needs to read it.
    struct persisted_descriptor {
        bool exists = false;
        raft::index_t idx{0};
        raft::term_t term{0};
        raft::configuration config;
        std::vector<truncation_record> truncations;
        truncate_record truncate;
        std::vector<schema_changed_record> schema_changes;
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
        const std::vector<truncation_record>& truncations,
        const std::vector<schema_changed_record>& schema_changes = {});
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
