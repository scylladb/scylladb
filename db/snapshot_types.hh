/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <string_view>

#include <fmt/format.h>

#include "db/commitlog/replay_position.hh"
#include "schema/schema_fwd.hh"
#include "mutation/timestamp.hh"
#include "dht/token.hh"
#include "locator/host_id.hh"
#include "sstables/types.hh"
#include "utils/UUID.hh"

namespace utils {
template <typename, size_t>
class chunked_vector;
}

namespace db {

using is_downloaded = bool_class<class is_downloaded_tag>;

// The id of one run of a cluster backup.
using backup_run_id = utils::tagged_uuid<struct backup_run_id_tag>;

enum class snapshot_state : uint8_t {
    unknown,
    local,
    being_backed_up,
    remote_and_local,
    remote,
};

enum class snapshot_table_type : uint32_t {
    cql_table,
    cql_view,
    alternator_table,
};

struct snapshot_sstable_entry {
    sstables::sstable_id sstable_id;
    dht::token first_token;
    dht::token last_token;
    sstring toc_name;
    sstring prefix;
    is_downloaded downloaded{is_downloaded::no};
    locator::host_id node;
    size_t tablet_id;
    snapshot_state state;
    int64_t repaired_at;
    int64_t data_size;
    int64_t index_size;
};

// One snapshot_sstables row, as read by the collection of a failed
// snapshot attempt's residue.
struct snapshot_sstable_cleanup_entry {
    sstables::sstable_id sstable_id;
    dht::token first_token;
    sstring toc_name;
    locator::host_id node;
    int64_t write_timestamp;
};

struct snapshot_sstables_progress {
    size_t nr_sstables;
    size_t nr_downloaded_sstables;
};

// A single cluster level snapshot
struct snapshot_entry {
    std::string name;

    db_clock::time_point created_at;
    // Note: if non-expiring, this is db_clock::time_point{} (i.e. zero)
    db_clock::time_point expires_at;

    std::string namespace_version;
    std::string manifest_version;

    constexpr bool operator==(const snapshot_entry& o) const noexcept = default;
};

using snapshot_attempt_committed = bool_class<class snapshot_attempt_committed_tag>;

// One attempt of a cluster snapshot. The coordinator writes the row before
// the attempt's RPCs go out and sets `committed` when the attempt seals the
// tag. Uncommitted attempts are residue, collected lazily.
struct snapshot_attempt_entry {
    utils::UUID attempt;
    bool committed;

    constexpr bool operator==(const snapshot_attempt_entry& o) const noexcept = default;
};

// A cluster snapshot attempt keys its catalog rows and bucket references by
// "{tag}/{attempt}", so two attempts of one tag never share a name. The user
// tag is the first path segment, which is why a user tag cannot contain '/'.
constexpr char snapshot_attempt_separator = '/';

inline std::string_view snapshot_user_tag(std::string_view name) {
    return name.substr(0, name.find(snapshot_attempt_separator));
}

inline bool is_valid_user_snapshot_tag(std::string_view tag) {
    return !tag.empty() && tag.find(snapshot_attempt_separator) == std::string_view::npos;
}

inline sstring make_snapshot_attempt_name(std::string_view tag, utils::UUID attempt) {
    return sstring(fmt::format("{}{}{}", tag, snapshot_attempt_separator, attempt));
}

struct snapshot_dc_location {
    std::string endpoint;
    std::string bucket;
    std::string prefix;

    constexpr bool operator==(const snapshot_dc_location& o) const noexcept = default;
};

// Backup location for a snapshot for a given dc
struct snapshot_remote_location_entry {
    std::string snapshot_name;
    std::string datacenter;

    // location.endpoint is a reference to named endpoint in scylla conf.
    // note: need to be consistent across creation
    // and usage of this info.
    snapshot_dc_location location;

    snapshot_state state;

    constexpr bool operator==(const snapshot_remote_location_entry& o) const noexcept = default;
};

// Keyspace as of the time of snapshot
struct snapshot_keyspace_entry {
    std::string snapshot_name;
    std::string keyspace_name;
    std::string keyspace_schema;

    constexpr bool operator==(const snapshot_keyspace_entry& o) const noexcept = default;
};

// Table as of the time of snapshot
struct snapshot_table_entry {
    std::string snapshot_name;
    std::string keyspace_name;
    std::string table_name;

    ::table_id table_id;
    snapshot_table_type type;

    ::table_id base_table_id;

    std::string table_schema;

    std::string tablet_layout;

    constexpr bool operator==(const snapshot_table_entry& o) const noexcept = default;
};

struct snapshot_tablet_cleanup_entry {
    dht::token first_token;
    int64_t write_timestamp;
};

// Tablet as of the time of snapshot
struct snapshot_tablet_entry {
    size_t tablet_id;

    // Token range of tablet, equivalent
    // to tablet_manager::get_first_token/get_last_token
    dht::token first_token;
    dht::token last_token;
    db_clock::time_point repair_time;
    int64_t repaired_at;

    constexpr bool operator==(const snapshot_tablet_entry& o) const noexcept = default;
};

// Node as of the time of snapshot
struct snapshot_node_entry {
    std::string datacenter;
    std::string rack;
    locator::host_id node;

    constexpr bool operator==(const snapshot_node_entry& o) const noexcept = default;
};

struct snapshot_entries {
    utils::chunked_vector<snapshot_sstable_entry> sstables;
    std::vector<snapshot_tablet_entry> tablets;
    // The latest write in the sstables, if there is any.
    std::optional<api::timestamp_type> max_timestamp;
};

// What a node records so that a point-in-time restore can start from its
// snapshot of a table. See db/pitr/base_cut.hh.
struct snapshot_node_cut {
    // For each shard of the node, where in its commitlog are the writes that
    // the snapshot may not have: all of them are after this position.
    std::vector<replay_position> positions;
    // The number of the first archive object that can have such writes. Unset if
    // this isn't known. See db::pitr::commitlog_cut.
    std::optional<uint64_t> first_object;
    // A time after the snapshot's sstables were chosen, by the node's clock.
    // Compaction may have already dropped data that was deleted before it.
    db_clock::time_point cut_time;
    // The latest write in the snapshot, if there is any.
    std::optional<api::timestamp_type> max_timestamp;
    // When the table was last truncated, if it was.
    std::optional<db_clock::time_point> truncated_at;

    bool operator==(const snapshot_node_cut& o) const noexcept = default;
};

struct snapshot_cut {
    // The nodes that were in the cluster. Each has to record its cut, also if
    // it has no replica of the table, because it may have had one before.
    std::unordered_set<locator::host_id> members;
    // The nodes that had already left the cluster, or were excluded from it and
    // can't return. All that they wrote is from before the snapshot.
    std::unordered_set<locator::host_id> left;
    std::unordered_map<locator::host_id, snapshot_node_cut> nodes;
    // The start of the period of continuous backup that the table was in (see
    // db::pitr::backup_period). It was read before the nodes cut their
    // commitlogs, so if this period is still open, the snapshot is from it.
    std::optional<api::timestamp_type> period_start;

    bool is_complete() const {
        return std::ranges::all_of(members, [this] (const locator::host_id& host) { return nodes.contains(host); });
    }
    // Whether a restore can start from the snapshot.
    bool can_be_base() const {
        return !nodes.empty() && is_complete() && std::ranges::all_of(nodes, [] (const auto& node) { return node.second.first_object.has_value(); });
    }
};

} // namespace db

template <>
struct fmt::formatter<db::snapshot_dc_location> : fmt::formatter<string_view> {
    template <typename FormatContext>
    auto format(const db::snapshot_dc_location& l, FormatContext& ctx) const {
        return fmt::format_to(ctx.out(), "{}:{}/{}", l.endpoint, l.bucket, l.prefix);
    }
};
