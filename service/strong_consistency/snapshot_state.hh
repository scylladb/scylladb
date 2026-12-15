/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#pragma once

#include "service/strong_consistency/raft_groups_storage.hh"
#include "locator/host_id.hh"
#include "locator/tablet_types.hh"
#include "schema/schema_fwd.hh"
#include "streaming/stream_blob.hh"

#include <optional>
#include <vector>

namespace service::strong_consistency {

// Asks a replica of a group to stream the group's data as of the snapshot at `idx`, or
// later, and to return the state which goes with that data.
struct snapshot_request {
    locator::global_tablet_id tablet;
    raft::group_id group_id;
    raft::index_t idx;
    // Of the file stream which carries the data.
    streaming::file_stream_id ops_id;
    // Where the files go.
    locator::host_id target_host;
    shard_id target_shard;
};

// The state of the group on the replica which streamed its data, at the moment the list
// of the streamed sstables was taken.
struct snapshot_state {
    // Without written_at, which is the source's own write time of its row.
    truncate_record truncate;
    // Oldest first.
    std::vector<raft_seal> seals;
    std::optional<raft_seal> promoted_seal;
    // Of the table, when the sstables were listed: none of them is written with a newer one.
    table_schema_version schema_version;
};

} // namespace service::strong_consistency
