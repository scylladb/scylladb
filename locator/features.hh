/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "gms/feature_definition.hh"

// The cluster features of the locator component.
// See gms::feature_definition.
namespace locator::features {

inline constinit gms::feature_definition repair_based_tablet_rebuild{"REPAIR_BASED_TABLET_REBUILD"};
inline constinit gms::feature_definition tablets{"TABLETS"};

// All the features above, for the list of all the cluster features:
// all_cluster_features() in init.cc collects the lists of all the components.
// (Needed only until our compiler supports C++26 reflection - see init.cc.)
inline constexpr gms::feature_definition* all[] = {
    &repair_based_tablet_rebuild,
    &tablets,
};

}
