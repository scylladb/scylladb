/*
 * Copyright 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "idl/raft_storage.idl.hh"
#include "idl/storage_service.idl.hh"
#include "idl/uuid.idl.hh"

verb [[with_timeout]] wait_for_raft_groups_to_start(raft::server_id dst_id, table_id table);
verb [[with_timeout, cancellable]] wait_for_snapshot_transfer(raft::server_id dst_id, locator::global_tablet_id tablet, raft::group_id group_id, unsigned shard, service::session_id session, sstring stage);
verb [[with_timeout, cancellable]] sync_raft_group_config(raft::server_id dst_id, locator::global_tablet_id tablet, raft::group_id group_id, unsigned shard, service::session_id session, sstring stage);
verb [[cancellable]] truncate_strongly_consistent_tablet(raft::server_id dst_id, locator::global_tablet_id tablet, raft::group_id group_id, utils::UUID request_id, service::frozen_topology_guard guard) -> bool;

// Carries a split of the tablet `tablet` of a strongly consistent table out on the target replica.
// The children recorded in the tablet map replace the raft group `parent_gid` of the tablet. Runs
// under the topology session of the resize finalization (`guard`).
//
// Without `wait_only`, a target which leads the parent waits a bounded time for the leadership of each
// child to move to its node, and commits start_resize and end_resize to the parent.
// With `wait_only`, the target waits until it has applied end_resize, and flushes the tablet.
// Returns false if the call has to be retried.
verb [[with_timeout, cancellable]] process_raft_resize(raft::server_id dst_id, locator::global_tablet_id tablet, raft::group_id parent_gid, bool wait_only, service::frozen_topology_guard guard) -> bool;
