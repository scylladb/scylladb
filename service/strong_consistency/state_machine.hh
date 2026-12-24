/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "service/raft/raft_state_machine.hh"
#include "mutation/frozen_mutation.hh"
#include "mutation/timestamp.hh"
#include <variant>
#include "locator/tablets.hh"
#include "db/commitlog/replay_position.hh"
#include "mutation/mutation.hh"
#include "schema/schema.hh"
#include "utils/estimated_histogram.hh"
#include "utils/UUID.hh"

namespace db {
class system_keyspace;
}

namespace service {
class migration_manager;
}

namespace service::strong_consistency {

class raft_resize_tracker;
class raft_groups_storage;
struct truncate_record;

struct state_machine_stats {
    utils::time_estimated_histogram apply_latency;
    uint64_t schema_barrier_waits = 0;
};

// A write to the table of the tablet this Raft group serves.
struct write_mutation {
    frozen_mutation mutation;
};

// The phase of a tablet resize a resize_marker entry announces.
//
// Terminology, used throughout the strongly consistent resize code. The group being replaced by a
// tablet split or merge is the *parent*, and the groups replacing it are its *children*.
// Committing both markers below is what *sealing* the parent means. A merge gives a child several
// parents, hence the neutral *resize* in the identifiers; merging is not implemented yet.
enum class resize_marker_kind : uint8_t {
    // The parent's writes are from now on served by its children.
    start_resize = 0,
    // The parent's log is final, so its children may start applying their own entries.
    end_resize = 1,
};

// Marks a phase of the resize of the Raft group the entry is appended to. Every replica turns it
// into a mutation to system.raft_groups of its own when it applies the entry, because the row is
// keyed by the shard hosting the group, which differs between replicas.
struct resize_marker {
    resize_marker_kind kind;
    // Taken from the clock of the leader which appended the entry - the clock every write of
    // the group is stamped by - so it is above the timestamp of every write appended ahead of
    // the marker. Carried in the entry, so that every replica reads the same number. For
    // end_resize it is stored as the value of the row's end_resize cell. It is not the write
    // time of any cell: the row's cells are written at the hosting shard's own timestamp, see
    // next_raft_groups_row_timestamp().
    api::timestamp_type timestamp;
};

struct truncate_command {
    api::timestamp_type truncated_at;
    utils::UUID request_id;
};

// Announces the schema version that the writes after it in the log, up to the next
// schema_changed, are built with. A replica whose table is at another version upgrades
// those writes with `mapping`.
struct schema_changed {
    table_schema_version version;
    column_mapping mapping;
    // The leader's group0 schema version when it announced, no older than the schema
    // change that made `version`. Unlike table schema versions, group0 schema versions are
    // ordered.
    table_schema_version group0_schema_version;
};

struct raft_command {
    // Note: needs to be default-constructible to use with ser::deserialize, which is why the
    // marker, and not the write, comes first.
    std::variant<resize_marker, write_mutation, truncate_command, schema_changed> change;
};

// Builds the mutation which records `marker` in the system.raft_groups row of the group `gid`
// hosted on `shard`.
mutation make_resize_marker_mutation(raft::group_id gid, shard_id shard, const resize_marker& marker);

std::unique_ptr<raft_state_machine> make_state_machine(locator::global_tablet_id tablet,
    raft::group_id gid,
    replica::database& db,
    service::migration_manager& mm,
    db::system_keyspace& sys_ks,
    raft_groups_storage& storage,
    raft_resize_tracker& resize_tracker,
    lw_shared_ptr<state_machine_stats> stats);

// Applies the truncate_command `tc`, committed at `idx` in the log of the group `gid`, which
// serves `tablet`, on this shard: drops the tablet's data, then updates `record` and writes it
// to the group's row.
//
// `record` is the last truncate the group applied. It decides between two cases that both
// carry a request id already recorded:
//  - the same index: this very entry is being applied a second time. After a restart raft
//    applies again every entry whose commit was not yet on disk, and the commitlog replay
//    applies again every committed entry it reads. The entry truncates again. Nothing is
//    lost: the commitlog keeps every batch written after a batch it still holds, so every
//    write that followed the truncate is applied again after it.
//  - another index: the coordinator retried the request without knowing that its first
//    attempt was committed. Skipped, or it would delete the writes made in between.
//
// The record is written to the system.raft_groups memtable only, with `entry_ref`, a
// reference to the segment of the truncate entry (empty during commitlog replay, which
// flushes all memtables before it deletes any segment). A retry is then never replayed
// without the record: either the record is in an sstable, or the first attempt's entry is
// still on disk and is applied, and recorded, before the retry.
future<> apply_truncate_command(replica::database& db, locator::global_tablet_id tablet, raft::group_id gid,
        raft::index_t idx, const truncate_command& tc, truncate_record& record, db::rp_handle entry_ref);

// Whether a node at the group0 schema version `local` has every schema change the leader had
// when it appended `announced`. Group0 schema versions are timeuuids, ordered by their time.
bool group0_schema_version_reached(table_schema_version local, const schema_changed& announced);

// Returns the table's schema, and upgrades `m` to it in place with the announced column
// mapping if the table is at another version. `m` must be of the announced version, and
// the table's schema must be no older than that version.
schema_ptr upgrade_to_table_schema(replica::database& db, const schema_changed& announced, frozen_mutation& m);

namespace detail {
// The log entry must contain a raft::command in its data variant.
raft_command deserialize_raft_command(const raft::log_entry_ptr& entry);
} // namespace detail
} // namespace service::strong_consistency

template <>
struct fmt::formatter<service::strong_consistency::resize_marker_kind> : fmt::formatter<string_view> {
    auto format(service::strong_consistency::resize_marker_kind, fmt::format_context& ctx) const -> decltype(ctx.out());
};
