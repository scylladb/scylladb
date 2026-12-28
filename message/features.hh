/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "gms/feature_definition.hh"

// The cluster features of the netw component.
// See gms::feature_definition.
namespace netw::features {

inline constinit gms::feature_definition load_and_stream_abort_rpc_message{"LOAD_AND_STREAM_ABORT_RPC_MESSAGE"};
inline constinit gms::feature_definition maintenance_tenant{"MAINTENANCE_TENANT"};

// All the features above, for the list of all the cluster features:
// all_cluster_features() in init.cc collects the lists of all the components.
// (Needed only until our compiler supports C++26 reflection - see init.cc.)
inline constexpr gms::feature_definition* all[] = {
    &load_and_stream_abort_rpc_message,
    &maintenance_tenant,
};

}
