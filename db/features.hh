/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

namespace gms {
class feature_definition;
}

// The cluster features of the db component.
// Each is defined in the source file that uses it, and listed in
// gms/feature_service.cc - see gms::feature_definition.
namespace db::features {

extern gms::feature_definition arbitrary_tablet_boundaries;
extern gms::feature_definition batchlog_v2;
extern gms::feature_definition cluster_clear_snapshot;
extern gms::feature_definition cluster_config;
extern gms::feature_definition compaction_history_upgrade;
extern gms::feature_definition large_collection_detection;
extern gms::feature_definition large_data_virtual_tables;
extern gms::feature_definition range_tombstone_and_dead_rows_detection;
extern gms::feature_definition tombstone_gc_options;
extern gms::feature_definition view_building_tasks_min_task_id;
extern gms::feature_definition views_with_tablets;

}
