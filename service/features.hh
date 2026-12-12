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

// The cluster features of the service component.
// Each is defined in the source file that uses it, and listed in
// gms/feature_service.cc - see gms::feature_definition.
namespace service::features {

extern gms::feature_definition address_nodes_by_host_ids;
extern gms::feature_definition client_routes;
extern gms::feature_definition colocated_tablets;
extern gms::feature_definition compression_dicts;
extern gms::feature_definition driver_service_level;
extern gms::feature_definition empty_replica_mutation_pages;
extern gms::feature_definition empty_replica_pages;
extern gms::feature_definition enforced_raft_rpc_scheduling_group;
extern gms::feature_definition fetch_column_mappings_on_tablet_migration;
extern gms::feature_definition file_stream;
extern gms::feature_definition group0_limited_voters;
extern gms::feature_definition keyspace_multi_rf_change;
extern gms::feature_definition lwt_with_tablets;
extern gms::feature_definition native_reverse_queries;
extern gms::feature_definition parallel_tablet_draining;
extern gms::feature_definition prepare_migration_as_topology_operation;
extern gms::feature_definition quiesce_topology_enhanced;
extern gms::feature_definition range_scan_data_variant;
extern gms::feature_definition removenode_with_left_token_ring;
extern gms::feature_definition separate_page_size_and_safety_limit;
extern gms::feature_definition size_based_load_balancing;
extern gms::feature_definition snapshot_as_topology_operation;
extern gms::feature_definition strongly_consistent_tables;
extern gms::feature_definition tablet_load_stats_v2;
extern gms::feature_definition tablet_merge;
extern gms::feature_definition tablet_pow2_convergence;
extern gms::feature_definition tablet_repair_scheduler;
extern gms::feature_definition tablet_resize_disabling;
extern gms::feature_definition tablet_restore_repair;
extern gms::feature_definition tablets_intermediate_fallback_cleanup;
extern gms::feature_definition topology_current_storage_mode;
extern gms::feature_definition topology_global_request_queue;
extern gms::feature_definition topology_noop_request;
extern gms::feature_definition topology_requests_target_host_column;
extern gms::feature_definition topology_requests_type_column;
extern gms::feature_definition truncate_as_topology_operation;
extern gms::feature_definition typed_errors_in_read_rpc;
extern gms::feature_definition view_building_coordinator;
extern gms::feature_definition vnodes_to_tablets_migrations;
extern gms::feature_definition zero_token_nodes;

}
