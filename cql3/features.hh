/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "gms/feature_definition.hh"

// The cluster features of the cql3 component.
// See gms::feature_definition.
namespace cql3::features {

inline constinit gms::feature_definition collection_indexing{"COLLECTION_INDEXING"};
inline constinit gms::feature_definition counters_with_tablets{"COUNTERS_WITH_TABLETS"};
inline constinit gms::feature_definition cql_row_ttl{"CQL_ROW_TTL"};
inline constinit gms::feature_definition large_data_guardrails{"LARGE_DATA_GUARDRAILS"};
inline constinit gms::feature_definition logstor{"LOGSTOR"};
inline constinit gms::feature_definition parallelized_aggregation{"PARALLELIZED_AGGREGATION"};
inline constinit gms::feature_definition rack_list_rf{"RACK_LIST_RF"};
inline constinit gms::feature_definition secondary_indexes_on_static_columns{"SECONDARY_INDEXES_ON_STATIC_COLUMNS"};
inline constinit gms::feature_definition tablet_options{"TABLET_OPTIONS"};
inline constinit gms::feature_definition uda_native_parallelized_aggregation{"UDA_NATIVE_PARALLELIZED_AGGREGATION"};
inline constinit gms::feature_definition user_defined_aggregates{"UDA"};
inline constinit gms::feature_definition user_defined_functions{"UDF"};
inline constinit gms::feature_definition workload_prioritization{"WORKLOAD_PRIORITIZATION"};
inline constinit gms::feature_definition writetime_ttl_individual_element{"WRITETIME_TTL_INDIVIDUAL_ELEMENT"};

// All the features above, for the list of all the cluster features:
// all_cluster_features() in init.cc collects the lists of all the components.
// (Needed only until our compiler supports C++26 reflection - see init.cc.)
inline constexpr gms::feature_definition* all[] = {
    &collection_indexing,
    &counters_with_tablets,
    &cql_row_ttl,
    &large_data_guardrails,
    &logstor,
    &parallelized_aggregation,
    &rack_list_rf,
    &secondary_indexes_on_static_columns,
    &tablet_options,
    &uda_native_parallelized_aggregation,
    &user_defined_aggregates,
    &user_defined_functions,
    &workload_prioritization,
    &writetime_ttl_individual_element,
};

}
