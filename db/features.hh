/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "gms/feature_definition.hh"

// The cluster features of the db component.
// See gms::feature_definition.
namespace db::features {

inline constinit gms::feature_definition aggregate_storage_options{"AGGREGATE_STORAGE_OPTIONS"};
inline constinit gms::feature_definition arbitrary_tablet_boundaries{"ARBITRARY_TABLET_BOUNDARIES"};
inline constinit gms::feature_definition batchlog_v2{"BATCHLOG_V2"};
// Gates the clear_snapshot_directory RPC verb of the cluster clearsnapshot.
inline constinit gms::feature_definition cluster_clear_snapshot{"CLUSTER_CLEAR_SNAPSHOT"};
inline constinit gms::feature_definition cluster_config{"CLUSTER_CONFIG"};
inline constinit gms::feature_definition compaction_history_upgrade{"COMPACTION_HISTORY_UPGRADE"};
inline constinit gms::feature_definition large_collection_detection{"LARGE_COLLECTION_DETECTION"};
inline constinit gms::feature_definition large_data_virtual_tables{"LARGE_DATA_VIRTUAL_TABLES"};
inline constinit gms::feature_definition range_tombstone_and_dead_rows_detection{"RANGE_TOMBSTONE_AND_DEAD_ROWS_DETECTION"};
inline constinit gms::feature_definition table_digest_insensitive_to_expiry{"TABLE_DIGEST_INSENSITIVE_TO_EXPIRY"};
inline constinit gms::feature_definition tombstone_gc_options{"TOMBSTONE_GC_OPTIONS"};
inline constinit gms::feature_definition view_building_tasks_min_task_id{"VIEW_BUILDING_TASKS_MIN_TASK_ID"};
inline constinit gms::feature_definition views_with_tablets{"VIEWS_WITH_TABLETS"};

// All the features above, for the list of all the cluster features:
// all_cluster_features() in init.cc collects the lists of all the components.
// (Needed only until our compiler supports C++26 reflection - see init.cc.)
inline constexpr gms::feature_definition* all[] = {
    &aggregate_storage_options,
    &arbitrary_tablet_boundaries,
    &batchlog_v2,
    &cluster_clear_snapshot,
    &cluster_config,
    &compaction_history_upgrade,
    &large_collection_detection,
    &large_data_virtual_tables,
    &range_tombstone_and_dead_rows_detection,
    &table_digest_insensitive_to_expiry,
    &tombstone_gc_options,
    &view_building_tasks_min_task_id,
    &views_with_tablets,
};

}
