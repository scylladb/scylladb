/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "gms/feature_definition.hh"

// The cluster features of the sstables component.
// See gms::feature_definition.
namespace sstables::features {

inline constinit gms::feature_definition keyspace_storage_options{"KEYSPACE_STORAGE_OPTIONS"};
inline constinit gms::feature_definition ms_sstable{"MS_SSTABLE_FORMAT"};
inline constinit gms::feature_definition mt_sstable{"MT_SSTABLE_FORMAT"};
inline constinit gms::feature_definition mu_sstable{"MU_SSTABLE_FORMAT"};
inline constinit gms::feature_definition sstable_compression_dicts{"SSTABLE_COMPRESSION_DICTS"};
// Restore persists tablet transitions and a topology request that older nodes fail to parse.
inline constinit gms::feature_definition tablet_aware_restore{"TABLET_AWARE_RESTORE"};

// All the features above, for the list of all the cluster features:
// all_cluster_features() in init.cc collects the lists of all the components.
// (Needed only until our compiler supports C++26 reflection - see init.cc.)
inline constexpr gms::feature_definition* all[] = {
    &keyspace_storage_options,
    &ms_sstable,
    &mt_sstable,
    &mu_sstable,
    &sstable_compression_dicts,
    &tablet_aware_restore,
};

}
