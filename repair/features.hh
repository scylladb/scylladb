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

// The cluster features of the repair component.
// Each is defined in the source file that uses it, and listed in
// gms/feature_service.cc - see gms::feature_definition.
namespace repair::features {

extern gms::feature_definition repair_msg_split;
extern gms::feature_definition small_table_optimization_size_probe;
extern gms::feature_definition tablet_rebuild_incremental_repair;
extern gms::feature_definition tablet_repair_tasks_table;

}
