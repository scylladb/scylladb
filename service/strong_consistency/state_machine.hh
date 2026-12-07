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
#include <functional>
#include <unordered_map>
#include <variant>
#include "locator/tablets.hh"
#include "db/commitlog/replay_position.hh"
#include "mutation/mutation.hh"
#include "utils/loading_cache.hh"
#include "utils/estimated_histogram.hh"
#include "utils/UUID.hh"

namespace db {
class system_keyspace;
}

namespace service {
class migration_manager;
}

namespace netw {
class messaging_service;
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

// Cuts the data of the tablet at the entry's index: every replica switches the tablet to new
// memtables when it applies the entry, and records the seal in its system.raft_groups row.
struct seal_command {
    // Taken by the leader which appended the seal: the writes before the seal have
    // timestamps below it. Stored as a value in the row's seals cell, like the timestamp of
    // a resize_marker. It is not the write time of any cell.
    api::timestamp_type timestamp;
};

// Makes the seal at `seal_idx` the promoted one on every replica, and drops it and every
// older seal from the pending ones.
struct promote_command {
    raft::index_t seal_idx;
};

struct raft_command {
    // Note: needs to be default-constructible to use with ser::deserialize, which is why the
    // marker, and not the write, comes first.
    std::variant<resize_marker, write_mutation, truncate_command, seal_command, promote_command> change;
};

// Builds the mutation which records `marker` in the system.raft_groups row of the group `gid`
// hosted on `shard`.
mutation make_resize_marker_mutation(raft::group_id gid, shard_id shard, const resize_marker& marker);

std::unique_ptr<raft_state_machine> make_state_machine(table_id table,
    raft::group_id gid,
    replica::database& db,
    service::migration_manager& mm,
    db::system_keyspace& sys_ks,
    netw::messaging_service& ms,
    raft_groups_storage& storage,
    raft_resize_tracker& resize_tracker,
    lw_shared_ptr<state_machine_stats> stats);

// Records a promoted seal as the repair time of the tablet of its group: everything up to it is
// on every replica, which is what tombstone GC in repair mode asks the repair history for.
void record_promoted_seal(replica::table& table, raft::group_id gid, api::timestamp_type ts);

// Applies the truncate_command `tc`, committed at `idx` in the log of the group `gid` of
// `table`, on this shard: drops the group's data, then updates `record` and writes it to the
// group's row.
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
future<> apply_truncate_command(replica::database& db, table_id table, raft::group_id gid,
        raft::index_t idx, const truncate_command& tc, truncate_record& record, db::rp_handle entry_ref);

// Resolves schemas for frozen mutations and upgrades them to the current schema if needed.
//
// One instance is meant to serve a batch of mutations: schemas resolved for a given
// schema version are remembered, so mutations sharing a version are resolved only once.
class schema_store {
    using column_mappings_cache = utils::loading_cache<table_schema_version, column_mapping>;
    // Schema to apply a mutation with, plus the column mapping needed to upgrade
    // the mutation to that schema. The mapping is null when the mutation was
    // written with exactly that schema and thus needs no upgrade.
    using schema_entry = std::pair<schema_ptr, column_mappings_cache::value_ptr>;

    // Cache of column mappings, shared by all instances on this shard, so that
    // `system.scylla_table_schema_history` isn't queried for the same version repeatedly.
    static thread_local column_mappings_cache _column_mapping_cache;

    replica::database& _db;
    db::system_keyspace& _sys_ks;
    // Called as a last resort when a schema version cannot be resolved locally.
    // During normal operation this triggers a group0 barrier to wait for schema
    // propagation; during commitlog replay it is null, since group0 isn't started yet.
    std::function<future<>()> _barrier_trigger;

    // Resolved schemas, keyed by the schema version found in the mutations.
    std::unordered_map<table_schema_version, schema_entry> _schema_mappings;

    future<schema_entry> get_schema(table_id table, table_schema_version schema_version);

public:
    schema_store(replica::database& db, db::system_keyspace& sys_ks,
        std::function<future<>()> barrier_trigger = nullptr);

    // Returns the schema that `m` should be applied with. If `m` was written with an
    // older schema, it is upgraded in place to the returned schema, using the column
    // mapping fetched from `system.scylla_table_schema_history`.
    future<schema_ptr> resolve_and_upgrade(frozen_mutation& m);
};

namespace detail {
// The log entry must contain a raft::command in its data variant.
raft_command deserialize_raft_command(const raft::log_entry_ptr& entry);
} // namespace detail
} // namespace service::strong_consistency

template <>
struct fmt::formatter<service::strong_consistency::resize_marker_kind> : fmt::formatter<string_view> {
    auto format(service::strong_consistency::resize_marker_kind, fmt::format_context& ctx) const -> decltype(ctx.out());
};
