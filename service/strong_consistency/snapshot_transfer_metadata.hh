/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "mutation/timestamp.hh"
#include "raft/raft_fwd.hh"
#include "schema/schema_fwd.hh"
#include "utils/UUID.hh"

// The types of the prepare_snapshot_transfer verb. Kept out of raft_groups_storage.hh, so
// that the messaging code does not include the commitlog.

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

// One start of a raft group on its node. A restart of the group gets a new one.
using raft_group_incarnation_id = utils::tagged_uuid<struct raft_group_incarnation_id_tag>;

// What the sender of a snapshot reports about its replica of the group.
struct snapshot_transfer_metadata {
    // Changes when the sender's group restarts.
    raft_group_incarnation_id incarnation;
    // The sender's applied index, at or above the requested snapshot index.
    raft::index_t applied_idx;
    // The last truncate the sender applied. Its written_at is the sender's clock, never used.
    truncate_record truncate;
    // The sender's version of the tablet's table schema.
    table_schema_version schema_version;
    // How many times the sender's state machine started to drop or copy its tablet, see
    // snapshot_transfer_source::tablet_rewrite.
    uint64_t tablet_rewrites_started = 0;
};

} // namespace service::strong_consistency
