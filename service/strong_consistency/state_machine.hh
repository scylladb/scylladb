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
#include "service/strong_consistency/raft_groups_storage.hh"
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
    // Taken from the clock of the leader which appended the entry - the clock every write of the
    // group is stamped by - so that the marker sorts after every write appended ahead of it.
    // Carried in the entry rather than taken on apply so that every replica, and every replay,
    // records the same value.
    api::timestamp_type timestamp;
};

struct truncate_command {
    api::timestamp_type truncated_at;
    utils::UUID request_id;
};

// Cuts the data of the tablet at the entry's index: every replica switches the tablet to new
// memtables when it applies the entry, and records the seal in its system.raft_groups row.
struct seal_command {
    // The timestamp of the seal's cell, taken from the leader's clock like the one of a
    // resize_marker.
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
mutation make_resize_marker_mutation(raft::group_id gid, shard_id shard, const resize_marker& marker, api::timestamp_type ts);

// `range` is the token range the group is responsible for. Unlike the tablet id, it stays
// valid when a resize replaces the tablet map.
std::unique_ptr<raft_state_machine> make_state_machine(locator::global_tablet_id tablet,
    dht::token_range range,
    raft::group_id gid,
    replica::database& db,
    service::migration_manager& mm,
    db::system_keyspace& sys_ks,
    netw::messaging_service& ms,
    raft_groups_storage& storage,
    raft_resize_tracker& resize_tracker,
    lw_shared_ptr<state_machine_stats> stats);

// Records a promoted seal as the repair time of the range of its group: everything up to it is
// on every replica, which is what tombstone GC in repair mode asks the repair history for.
void record_promoted_seal(replica::table& table, const dht::token_range& range, api::timestamp_type ts);

// Applies the truncate_command `tc`, committed at `idx` in the log of the group `gid`, which
// serves `tablet`, on this shard. Returns once the record is durable. A no-op when `record`
// already carries tc.request_id.
future<> apply_truncate_command(replica::database& db, locator::global_tablet_id tablet, raft::group_id gid,
        raft::index_t idx, const truncate_command& tc, truncate_record& record);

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
