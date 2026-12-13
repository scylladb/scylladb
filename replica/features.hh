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

// The cluster features of the replica component.
// Each is defined in the source file that uses it, and listed in
// gms/feature_service.cc - see gms::feature_definition.
namespace replica::features {

extern gms::feature_definition fragmented_commitlog_entries;
extern gms::feature_definition sstable_reference_sharing;
extern gms::feature_definition tablet_incremental_repair;
extern gms::feature_definition tablet_migration_virtual_task;
extern gms::feature_definition tablet_pending_repair_request;
extern gms::feature_definition tablet_resize_virtual_task;
extern gms::feature_definition tablet_transition_cancel;

}
