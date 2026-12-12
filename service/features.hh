/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "gms/feature_definition.hh"

// The cluster features of the service component.
// See gms::feature_definition.
namespace service::features {

inline constinit gms::feature_definition address_nodes_by_host_ids{"ADDRESS_NODES_BY_HOST_IDS"};
inline constinit gms::feature_definition client_routes{"CLIENT_ROUTES"};
inline constinit gms::feature_definition colocated_tablets{"COLOCATED_TABLETS"};
inline constinit gms::feature_definition compression_dicts{"COMPRESSION_DICTS"};
inline constinit gms::feature_definition driver_service_level{"DRIVER_SERVICE_LEVEL"};
inline constinit gms::feature_definition empty_replica_mutation_pages{"EMPTY_REPLICA_MUTATION_PAGES"};
// Replica is allowed to send back empty pages to coordinator on queries.
inline constinit gms::feature_definition empty_replica_pages{"EMPTY_REPLICA_PAGES"};
inline constinit gms::feature_definition enforced_raft_rpc_scheduling_group{"ENFORCED_RAFT_RPC_SCHEDULING_GROUP"};
inline constinit gms::feature_definition fetch_column_mappings_on_tablet_migration{"FETCH_COLUMN_MAPPINGS_ON_TABLET_MIGRATION"};
inline constinit gms::feature_definition file_stream{"FILE_STREAM"};
inline constinit gms::feature_definition group0_limited_voters{"GROUP0_LIMITED_VOTERS"};
inline constinit gms::feature_definition keyspace_multi_rf_change{"KEYSPACE_MULTI_RF_CHANGE"};
inline constinit gms::feature_definition lwt_with_tablets{"LWT_WITH_TABLETS"};
inline constinit gms::feature_definition native_reverse_queries{"NATIVE_REVERSE_QUERIES"};
inline constinit gms::feature_definition parallel_tablet_draining{"PARALLEL_TABLET_DRAINING"};
inline constinit gms::feature_definition prepare_migration_as_topology_operation{"PREPARE_MIGRATION_AS_TOPOLOGY_OPERATION"};
inline constinit gms::feature_definition quiesce_topology_enhanced{"QUIESCE_TOPOLOGY_ENHANCED"};
inline constinit gms::feature_definition range_scan_data_variant{"RANGE_SCAN_DATA_VARIANT"};
inline constinit gms::feature_definition removenode_with_left_token_ring{"REMOVENODE_WITH_LEFT_TOKEN_RING"};
// Historically max_result_size contained only two fields: soft_limit and
// hard_limit. It was somehow obscure because for normal paged queries both
// fields were equal and meant page size. For unpaged queries and reversed
// queries soft_limit was used to warn when the size of the result exceeded
// the soft_limit and hard_limit was used to throw when the result was
// bigger than this hard_limit. To clean things up, we introduced the third
// field into max_result_size. It's name is page_size. Now page_size always
// means the size of the page while soft and hard limits are just what their
// names suggest. They are no longer interpreted as page size. This is not
// a backwards compatible change so this new cluster feature is used to make
// sure the whole cluster supports the new page_size field and we can safely
// send it to replicas.
inline constinit gms::feature_definition separate_page_size_and_safety_limit{"SEPARATE_PAGE_SIZE_AND_SAFETY_LIMIT"};
inline constinit gms::feature_definition size_based_load_balancing{"SIZE_BASED_LOAD_BALANCING"};
inline constinit gms::feature_definition snapshot_as_topology_operation{"SNAPSHOT_AS_TOPOLOGY_OPERATION"};
inline constinit gms::feature_definition strongly_consistent_tables{"STRONGLY_CONSISTENT_TABLES"};
inline constinit gms::feature_definition tablet_load_stats_v2{"TABLET_LOAD_STATS_V2"};
inline constinit gms::feature_definition tablet_merge{"TABLET_MERGE"};
inline constinit gms::feature_definition tablet_pow2_convergence{"TABLET_POW2_CONVERGENCE"};
inline constinit gms::feature_definition tablet_repair_scheduler{"TABLET_REPAIR_SCHEDULER"};
// Gates the `tablet_resize_enabled` column of system.topology.
inline constinit gms::feature_definition tablet_resize_disabling{"TABLET_RESIZE_DISABLING"};
// Gates repairing each tablet after a tablet-aware restore: the restore_repair transition stage and
// the restore_repair column of system.topology_requests, which nodes without this feature cannot parse.
inline constinit gms::feature_definition tablet_restore_repair{"TABLET_RESTORE_REPAIR"};
inline constinit gms::feature_definition tablets_intermediate_fallback_cleanup{"TABLETS_INTERMEDIATE_FALLBACK_CLEANUP"};
// Gates the `current_storage_mode` column of system.topology.
inline constinit gms::feature_definition topology_current_storage_mode{"TOPOLOGY_CURRENT_STORAGE_MODE"};
inline constinit gms::feature_definition topology_global_request_queue{"TOPOLOGY_GLOBAL_REQUEST_QUEUE"};
inline constinit gms::feature_definition topology_noop_request{"TOPOLOGY_NOOP_REQUEST"};
inline constinit gms::feature_definition topology_requests_target_host_column{"TOPOLOGY_REQUESTS_TARGET_HOST_COLUMN"};
inline constinit gms::feature_definition topology_requests_type_column{"TOPOLOGY_REQUESTS_TYPE_COLUMN"};
inline constinit gms::feature_definition truncate_as_topology_operation{"TRUNCATE_AS_TOPOLOGY_OPERATION"};
inline constinit gms::feature_definition typed_errors_in_read_rpc{"TYPED_ERRORS_IN_READ_RPC"};
inline constinit gms::feature_definition view_building_coordinator{"VIEW_BUILDING_COORDINATOR"};
inline constinit gms::feature_definition vnodes_to_tablets_migrations{"VNODES_TO_TABLETS_MIGRATIONS"};
inline constinit gms::feature_definition zero_token_nodes{"ZERO_TOKEN_NODES"};

// All the features above, for the list of all the cluster features:
// all_cluster_features() in init.cc collects the lists of all the components.
// (Needed only until our compiler supports C++26 reflection - see init.cc.)
inline constexpr gms::feature_definition* all[] = {
    &address_nodes_by_host_ids,
    &client_routes,
    &colocated_tablets,
    &compression_dicts,
    &driver_service_level,
    &empty_replica_mutation_pages,
    &empty_replica_pages,
    &enforced_raft_rpc_scheduling_group,
    &fetch_column_mappings_on_tablet_migration,
    &file_stream,
    &group0_limited_voters,
    &keyspace_multi_rf_change,
    &lwt_with_tablets,
    &native_reverse_queries,
    &parallel_tablet_draining,
    &prepare_migration_as_topology_operation,
    &quiesce_topology_enhanced,
    &range_scan_data_variant,
    &removenode_with_left_token_ring,
    &separate_page_size_and_safety_limit,
    &size_based_load_balancing,
    &snapshot_as_topology_operation,
    &strongly_consistent_tables,
    &tablet_load_stats_v2,
    &tablet_merge,
    &tablet_pow2_convergence,
    &tablet_repair_scheduler,
    &tablet_resize_disabling,
    &tablet_restore_repair,
    &tablets_intermediate_fallback_cleanup,
    &topology_current_storage_mode,
    &topology_global_request_queue,
    &topology_noop_request,
    &topology_requests_target_host_column,
    &topology_requests_type_column,
    &truncate_as_topology_operation,
    &typed_errors_in_read_rpc,
    &view_building_coordinator,
    &vnodes_to_tablets_migrations,
    &zero_token_nodes,
};

}
