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

// The cluster features of the cql3 component.
// Each is defined in the source file that uses it, and listed in
// gms/feature_service.cc - see gms::feature_definition.
namespace cql3::features {

extern gms::feature_definition collection_indexing;
extern gms::feature_definition counters_with_tablets;
extern gms::feature_definition cql_row_ttl;
extern gms::feature_definition large_data_guardrails;
extern gms::feature_definition logstor;
extern gms::feature_definition parallelized_aggregation;
extern gms::feature_definition rack_list_rf;
extern gms::feature_definition secondary_indexes_on_static_columns;
extern gms::feature_definition tablet_options;
extern gms::feature_definition uda_native_parallelized_aggregation;
extern gms::feature_definition user_defined_aggregates;
extern gms::feature_definition user_defined_functions;
extern gms::feature_definition workload_prioritization;
extern gms::feature_definition writetime_ttl_individual_element;

}
