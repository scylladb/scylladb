/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "gms/feature_definition.hh"

// The cluster features of the alternator component.
// See gms::feature_definition.
namespace alternator::features {

inline constinit gms::feature_definition alternator_composite_gsi_keys{"ALTERNATOR_COMPOSITE_GSI_KEYS"};
inline constinit gms::feature_definition alternator_ttl{"ALTERNATOR_TTL"};
inline constinit gms::feature_definition cdc_block_tablet_merges_for_alternator_streams{"CDC_BLOCK_TABLET_MERGES_FOR_ALTERNATOR_STREAMS"};

// All the features above, for the list of all the cluster features:
// all_cluster_features() in init.cc collects the lists of all the components.
// (Needed only until our compiler supports C++26 reflection - see init.cc.)
inline constexpr gms::feature_definition* all[] = {
    &alternator_composite_gsi_keys,
    &alternator_ttl,
    &cdc_block_tablet_merges_for_alternator_streams,
};

}
