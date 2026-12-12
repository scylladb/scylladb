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

// The cluster features of the sstables component.
// Each is defined in the source file that uses it, and listed in
// gms/feature_service.cc - see gms::feature_definition.
namespace sstables::features {

extern gms::feature_definition keyspace_storage_options;
extern gms::feature_definition ms_sstable;
extern gms::feature_definition mt_sstable;
extern gms::feature_definition mu_sstable;
extern gms::feature_definition sstable_compression_dicts;
extern gms::feature_definition tablet_aware_restore;

}
