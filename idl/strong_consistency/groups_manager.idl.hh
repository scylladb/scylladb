/*
 * Copyright 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "idl/raft_storage.idl.hh"
#include "idl/storage_service.idl.hh"
#include "idl/uuid.idl.hh"
#include "mutation/timestamp.hh"

namespace service {
namespace strong_consistency {

class raft_group_incarnation_id final {
    utils::UUID uuid();
};

struct truncate_record {
    api::timestamp_type truncated_at;
    utils::UUID last_truncate_request_id;
    raft::index_t truncate_index;
    api::timestamp_type written_at;
};

struct snapshot_transfer_metadata {
    service::strong_consistency::raft_group_incarnation_id incarnation;
    raft::index_t applied_idx;
    service::strong_consistency::truncate_record truncate;
    table_schema_version schema_version;
    uint64_t tablet_rewrites_started;
};

} // namespace strong_consistency
} // namespace service

verb [[with_timeout]] wait_for_raft_groups_to_start(raft::server_id dst_id, table_id table);
verb [[with_timeout, cancellable]] wait_for_snapshot_transfer(raft::server_id dst_id, locator::global_tablet_id tablet, raft::group_id group_id, unsigned shard, service::session_id session, sstring stage);
verb [[with_timeout, cancellable]] sync_raft_group_config(raft::server_id dst_id, locator::global_tablet_id tablet, raft::group_id group_id, unsigned shard, service::session_id session, sstring stage);
verb [[cancellable]] truncate_strongly_consistent_tablet(raft::server_id dst_id, locator::global_tablet_id tablet, raft::group_id group_id, utils::UUID request_id, service::frozen_topology_guard guard) -> bool;
verb [[with_timeout, cancellable]] prepare_snapshot_transfer(raft::server_id dst_id, locator::global_tablet_id tablet, raft::group_id group_id, raft::index_t snapshot_idx) -> service::strong_consistency::snapshot_transfer_metadata;
