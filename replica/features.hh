/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "gms/feature_definition.hh"

// The cluster features of the replica component.
// See gms::feature_definition.
namespace replica::features {

// Whether to allow fragmented commitlog entries. While this is a node-local feature as such, hide
// behind a feature to ensure an upgrading cluster appears to be at least functional before using,
// to avoid data loss if rolling back in a dirty state, but also because it changes which/how mutations
// can be applied to a given node - i.e. with it on, a node can accept larger, say, schema mutations,
// whereas without it, it will fail the insert - i.e. for things like raft etc _all_ nodes should
// have it or none, otherwise we can get partial failures on writes.
inline constinit gms::feature_definition fragmented_commitlog_entries{"FRAGMENTED_COMMITLOG_ENTRIES"};
inline constinit gms::feature_definition sstable_reference_sharing{"SSTABLE_REFERENCE_SHARING"};
inline constinit gms::feature_definition tablet_incremental_repair{"TABLET_INCREMENTAL_REPAIR"};
inline constinit gms::feature_definition tablet_migration_virtual_task{"TABLET_MIGRATION_VIRTUAL_TASK"};
inline constinit gms::feature_definition tablet_pending_repair_request{"TABLET_PENDING_REPAIR_REQUEST"};
inline constinit gms::feature_definition tablet_resize_virtual_task{"TABLET_RESIZE_VIRTUAL_TASK"};
inline constinit gms::feature_definition tablet_transition_cancel{"TABLET_TRANSITION_CANCEL"};
// Nodes report the unrepaired size of each tablet replica in their load stats, and the
// load balancer may trigger auto repair on it.
inline constinit gms::feature_definition tablet_unrepaired_load_stats{"TABLET_UNREPAIRED_LOAD_STATS"};

// All the features above, for the list of all the cluster features:
// all_cluster_features() in init.cc collects the lists of all the components.
// (Needed only until our compiler supports C++26 reflection - see init.cc.)
inline constexpr gms::feature_definition* all[] = {
    &fragmented_commitlog_entries,
    &sstable_reference_sharing,
    &tablet_incremental_repair,
    &tablet_migration_virtual_task,
    &tablet_pending_repair_request,
    &tablet_resize_virtual_task,
    &tablet_transition_cancel,
    &tablet_unrepaired_load_stats,
};

}
