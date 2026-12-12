/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "gms/feature_definition.hh"

// The cluster features of the repair component.
// See gms::feature_definition.
namespace repair::features {

inline constinit gms::feature_definition repair_msg_split{"REPAIR_MSG_SPLIT"};
// Gates the repair_get_table_size RPC verb used to auto-detect small user
// tables for the RBNO small table optimization. The coordinator only probes
// table sizes when the whole cluster supports this feature, avoiding doomed
// RPCs (and their warnings) to nodes that do not register the verb during a
// rolling upgrade.
inline constinit gms::feature_definition small_table_optimization_size_probe{"SMALL_TABLE_OPTIMIZATION_SIZE_PROBE"};
inline constinit gms::feature_definition tablet_rebuild_incremental_repair{"TABLET_REBUILD_INCREMENTAL_REPAIR"};
inline constinit gms::feature_definition tablet_repair_tasks_table{"TABLET_REPAIR_TASKS_TABLE"};

// All the features above, for the list of all the cluster features:
// all_cluster_features() in init.cc collects the lists of all the components.
// (Needed only until our compiler supports C++26 reflection - see init.cc.)
inline constexpr gms::feature_definition* all[] = {
    &repair_msg_split,
    &small_table_optimization_size_probe,
    &tablet_rebuild_incremental_repair,
    &tablet_repair_tasks_table,
};

}
