/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "gms/feature_definition.hh"

// The cluster features that no other component uses: mostly old features
// that no code checks any more, but nodes still advertise.
// See gms::feature_definition.
namespace gms::features {

inline constinit gms::feature_definition alternator_streams{"ALTERNATOR_STREAMS"};
inline constinit gms::feature_definition supports_raft_cluster_mgmt{"SUPPORTS_RAFT_CLUSTER_MANAGEMENT"};
inline constinit gms::feature_definition supports_consistent_topology_changes{"SUPPORTS_CONSISTENT_TOPOLOGY_CHANGES"};
inline constinit gms::feature_definition tablet_rack_aware_view_pairing{"TABLET_RACK_AWARE_VIEW_PAIRING"};
// A feature just for use in tests. It must not be advertised unless
// the "features_enable_test_feature" injection is enabled.
// This feature MUST NOT be advertised in release mode!
inline constinit gms::feature_definition test_only_feature{"TEST_ONLY_FEATURE"};
inline constinit gms::feature_definition in_memory_tables{"IN_MEMORY_TABLES"};

// All the features above, for the list of all the cluster features:
// all_cluster_features() in init.cc collects the lists of all the components.
// (Needed only until our compiler supports C++26 reflection - see init.cc.)
inline constexpr gms::feature_definition* all[] = {
    &alternator_streams,
    &supports_raft_cluster_mgmt,
    &supports_consistent_topology_changes,
    &tablet_rack_aware_view_pairing,
    &test_only_feature,
    &in_memory_tables,
};

}
