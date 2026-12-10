/*
 * Copyright (C) 2018-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <seastar/core/sstring.hh>
#include <seastar/core/future.hh>
#include <seastar/core/sharded.hh>
#include <map>
#include <unordered_map>
#include <functional>
#include <set>
#include <unordered_set>
#include "seastarx.hh"
#include "db/schema_features.hh"
#include "gms/feature.hh"

namespace db {
class system_keyspace;
}
namespace service { class storage_service; }

namespace gms {

class gossiper;
class feature_service;
class i_endpoint_state_change_subscriber;

struct feature_config {
    std::set<sstring> disabled_features;
};

class unsupported_feature_exception : public std::runtime_error {
public:
    unsupported_feature_exception(std::string what)
            : runtime_error(std::move(what))
    {}
};

bool is_test_only_feature_enabled();

using namespace std::literals;

/**
 * A gossip feature tracks whether all the nodes the current one is
 * aware of support the specified feature.
 *
 * A pointer to `cql3::query_processor` can be optionally supplied
 * if the instance needs to persist enabled features in a system table.
 */
class feature_service final : public peering_sharded_service<feature_service> {
    void register_feature(feature& f);
    void unregister_feature(feature& f);
    friend class feature;
    std::unordered_map<sstring, std::reference_wrapper<feature>> _registered_features;
    std::unordered_set<sstring> _suppressed_features;

    feature_config _config;

    future<> enable_features_on_startup(db::system_keyspace&);
#ifdef SCYLLA_ENABLE_ERROR_INJECTION
    void initialize_suppressed_features_set();
#endif
public:
    explicit feature_service(feature_config cfg);
    ~feature_service() = default;
    future<> stop();
    future<> enable(std::set<std::string_view> list);
    db::schema_features cluster_schema_features() const;
    std::set<std::string_view> supported_feature_set() const;

    // Key in the 'system.scylla_local' table, that is used to
    // persist enabled features
    static constexpr const char* ENABLED_FEATURES_KEY = "enabled_features";

public:
    gms::feature user_defined_functions { *this, "UDF"sv };
    gms::feature alternator_streams { *this, "ALTERNATOR_STREAMS"sv };
    gms::feature alternator_ttl { *this, "ALTERNATOR_TTL"sv };
    gms::feature cql_row_ttl { *this, "CQL_ROW_TTL"sv };
    gms::feature range_scan_data_variant { *this, "RANGE_SCAN_DATA_VARIANT"sv };
    gms::feature user_defined_aggregates { *this, "UDA"sv };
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
    gms::feature separate_page_size_and_safety_limit { *this, "SEPARATE_PAGE_SIZE_AND_SAFETY_LIMIT"sv };
    // Replica is allowed to send back empty pages to coordinator on queries.
    gms::feature empty_replica_pages { *this, "EMPTY_REPLICA_PAGES"sv };
    gms::feature empty_replica_mutation_pages { *this, "EMPTY_REPLICA_MUTATION_PAGES"sv };
    gms::feature supports_raft_cluster_mgmt { *this, "SUPPORTS_RAFT_CLUSTER_MANAGEMENT"sv };
    gms::feature tombstone_gc_options { *this, "TOMBSTONE_GC_OPTIONS"sv };
    gms::feature parallelized_aggregation { *this, "PARALLELIZED_AGGREGATION"sv };
    gms::feature keyspace_storage_options { *this, "KEYSPACE_STORAGE_OPTIONS"sv };
    gms::feature typed_errors_in_read_rpc { *this, "TYPED_ERRORS_IN_READ_RPC"sv };
    gms::feature uda_native_parallelized_aggregation { *this, "UDA_NATIVE_PARALLELIZED_AGGREGATION"sv };
    gms::feature aggregate_storage_options { *this, "AGGREGATE_STORAGE_OPTIONS"sv };
    gms::feature collection_indexing { *this, "COLLECTION_INDEXING"sv };
    gms::feature large_collection_detection { *this, "LARGE_COLLECTION_DETECTION"sv };
    gms::feature range_tombstone_and_dead_rows_detection { *this, "RANGE_TOMBSTONE_AND_DEAD_ROWS_DETECTION"sv };
    gms::feature truncate_as_topology_operation { *this, "TRUNCATE_AS_TOPOLOGY_OPERATION"sv };
    gms::feature snapshot_as_topology_operation { *this, "SNAPSHOT_AS_TOPOLOGY_OPERATION"sv };
    gms::feature secondary_indexes_on_static_columns { *this, "SECONDARY_INDEXES_ON_STATIC_COLUMNS"sv };
    gms::feature tablets { *this, "TABLETS"sv };
    gms::feature table_digest_insensitive_to_expiry { *this, "TABLE_DIGEST_INSENSITIVE_TO_EXPIRY"sv };
    gms::feature supports_consistent_topology_changes { *this, "SUPPORTS_CONSISTENT_TOPOLOGY_CHANGES"sv };
    gms::feature topology_requests_type_column { *this, "TOPOLOGY_REQUESTS_TYPE_COLUMN"sv };
    gms::feature topology_requests_target_host_column { *this, "TOPOLOGY_REQUESTS_TARGET_HOST_COLUMN"sv };
    gms::feature native_reverse_queries { *this, "NATIVE_REVERSE_QUERIES"sv };
    gms::feature zero_token_nodes { *this, "ZERO_TOKEN_NODES"sv };
    gms::feature views_with_tablets { *this, "VIEWS_WITH_TABLETS"sv };
    gms::feature group0_limited_voters { *this, "GROUP0_LIMITED_VOTERS"sv };
    gms::feature compaction_history_upgrade { *this, "COMPACTION_HISTORY_UPGRADE"};

    // Whether to allow fragmented commitlog entries. While this is a node-local feature as such, hide
    // behind a feature to ensure an upgrading cluster appears to be at least functional before using,
    // to avoid data loss if rolling back in a dirty state, but also because it changes which/how mutations
    // can be applied to a given node - i.e. with it on, a node can accept larger, say, schema mutations,
    // whereas without it, it will fail the insert - i.e. for things like raft etc _all_ nodes should
    // have it or none, otherwise we can get partial failures on writes.
    gms::feature fragmented_commitlog_entries { *this, "FRAGMENTED_COMMITLOG_ENTRIES"sv };
    gms::feature maintenance_tenant { *this, "MAINTENANCE_TENANT"sv };

    gms::feature tablet_incremental_repair { *this, "TABLET_INCREMENTAL_REPAIR"sv };
    gms::feature tablet_rebuild_incremental_repair { *this, "TABLET_REBUILD_INCREMENTAL_REPAIR"sv };
    gms::feature tablet_repair_scheduler { *this, "TABLET_REPAIR_SCHEDULER"sv };
    gms::feature tablet_repair_tasks_table { *this, "TABLET_REPAIR_TASKS_TABLE"sv };
    gms::feature tablet_pending_repair_request { *this, "TABLET_PENDING_REPAIR_REQUEST"sv };
    gms::feature tablet_merge { *this, "TABLET_MERGE"sv };
    gms::feature tablet_rack_aware_view_pairing { *this, "TABLET_RACK_AWARE_VIEW_PAIRING"sv };

    gms::feature tablet_migration_virtual_task { *this, "TABLET_MIGRATION_VIRTUAL_TASK"sv };
    gms::feature tablet_transition_cancel { *this, "TABLET_TRANSITION_CANCEL"sv };
    gms::feature tablet_resize_virtual_task { *this, "TABLET_RESIZE_VIRTUAL_TASK"sv };

    // A feature just for use in tests. It must not be advertised unless
    // the "features_enable_test_feature" injection is enabled.
    // This feature MUST NOT be advertised in release mode!
    gms::feature test_only_feature { *this, "TEST_ONLY_FEATURE"sv };
    gms::feature address_nodes_by_host_ids { *this, "ADDRESS_NODES_BY_HOST_IDS"sv };

    gms::feature in_memory_tables { *this, "IN_MEMORY_TABLES"sv };
    gms::feature workload_prioritization { *this, "WORKLOAD_PRIORITIZATION"sv };
    gms::feature colocated_tablets { *this, "COLOCATED_TABLETS"sv };
    gms::feature cdc_with_tablets { *this, "CDC_WITH_TABLETS"sv };
    gms::feature cdc_block_tablet_merges_for_alternator_streams { *this, "CDC_BLOCK_TABLET_MERGES_FOR_ALTERNATOR_STREAMS"sv };
    gms::feature counters_with_tablets { *this, "COUNTERS_WITH_TABLETS"sv };
    gms::feature file_stream { *this, "FILE_STREAM"sv };
    gms::feature sstable_reference_sharing { *this, "SSTABLE_REFERENCE_SHARING"sv };
    gms::feature compression_dicts { *this, "COMPRESSION_DICTS"sv };
    gms::feature tablet_options { *this, "TABLET_OPTIONS"sv };
    gms::feature tablet_load_stats_v2 { *this, "TABLET_LOAD_STATS_V2"sv };
    gms::feature sstable_compression_dicts { *this, "SSTABLE_COMPRESSION_DICTS"sv };
    gms::feature repair_based_tablet_rebuild { *this, "REPAIR_BASED_TABLET_REBUILD"sv };
    gms::feature enforced_raft_rpc_scheduling_group { *this, "ENFORCED_RAFT_RPC_SCHEDULING_GROUP"sv };
    gms::feature load_and_stream_abort_rpc_message { *this, "LOAD_AND_STREAM_ABORT_RPC_MESSAGE"sv };
    gms::feature topology_global_request_queue { *this, "TOPOLOGY_GLOBAL_REQUEST_QUEUE"sv };
    gms::feature lwt_with_tablets { *this, "LWT_WITH_TABLETS"sv };
    gms::feature repair_msg_split { *this, "REPAIR_MSG_SPLIT"sv };
    gms::feature parallel_tablet_draining { *this, "PARALLEL_TABLET_DRAINING"sv };
    gms::feature view_building_coordinator { *this, "VIEW_BUILDING_COORDINATOR"sv };
    gms::feature ms_sstable { *this, "MS_SSTABLE_FORMAT"sv };
    gms::feature mt_sstable { *this, "MT_SSTABLE_FORMAT"sv };
    gms::feature mu_sstable { *this, "MU_SSTABLE_FORMAT"sv };
    gms::feature rack_list_rf { *this, "RACK_LIST_RF"sv };
    gms::feature driver_service_level { *this, "DRIVER_SERVICE_LEVEL"sv };
    gms::feature strongly_consistent_tables { *this, "STRONGLY_CONSISTENT_TABLES"sv };
    gms::feature logstor { *this, "LOGSTOR"sv };
    gms::feature client_routes { *this, "CLIENT_ROUTES"sv };
    gms::feature removenode_with_left_token_ring { *this, "REMOVENODE_WITH_LEFT_TOKEN_RING"sv };
    gms::feature size_based_load_balancing { *this, "SIZE_BASED_LOAD_BALANCING"sv };
    gms::feature topology_noop_request { *this, "TOPOLOGY_NOOP_REQUEST"sv };
    gms::feature tablets_intermediate_fallback_cleanup { *this, "TABLETS_INTERMEDIATE_FALLBACK_CLEANUP"sv };
    gms::feature batchlog_v2 { *this, "BATCHLOG_V2"sv };
    gms::feature vnodes_to_tablets_migrations { *this, "VNODES_TO_TABLETS_MIGRATIONS"sv };
    // Gates the `current_storage_mode` column of system.topology.
    gms::feature topology_current_storage_mode { *this, "TOPOLOGY_CURRENT_STORAGE_MODE"sv };
    // Gates the `tablet_resize_enabled` column of system.topology.
    gms::feature tablet_resize_disabling { *this, "TABLET_RESIZE_DISABLING"sv };
    gms::feature prepare_migration_as_topology_operation { *this, "PREPARE_MIGRATION_AS_TOPOLOGY_OPERATION"sv };
    gms::feature writetime_ttl_individual_element { *this, "WRITETIME_TTL_INDIVIDUAL_ELEMENT"sv };
    gms::feature arbitrary_tablet_boundaries { *this, "ARBITRARY_TABLET_BOUNDARIES"sv };
    gms::feature large_data_virtual_tables { *this, "LARGE_DATA_VIRTUAL_TABLES"sv };
    gms::feature large_data_guardrails { *this, "LARGE_DATA_GUARDRAILS"sv };
    gms::feature keyspace_multi_rf_change { *this, "KEYSPACE_MULTI_RF_CHANGE"sv };
    gms::feature view_building_tasks_min_task_id { *this, "VIEW_BUILDING_TASKS_MIN_TASK_ID"sv };
    gms::feature quiesce_topology_enhanced { *this, "QUIESCE_TOPOLOGY_ENHANCED"sv };
    gms::feature tablet_pow2_convergence { *this, "TABLET_POW2_CONVERGENCE"sv };
    gms::feature fetch_column_mappings_on_tablet_migration { *this, "FETCH_COLUMN_MAPPINGS_ON_TABLET_MIGRATION"sv };
    // Gates the repair_get_table_size RPC verb used to auto-detect small user
    // tables for the RBNO small table optimization. The coordinator only probes
    // table sizes when the whole cluster supports this feature, avoiding doomed
    // RPCs (and their warnings) to nodes that do not register the verb during a
    // rolling upgrade.
    gms::feature small_table_optimization_size_probe { *this, "SMALL_TABLE_OPTIMIZATION_SIZE_PROBE"sv };
    gms::feature object_storage_permissions { *this, "OBJECT_STORAGE_PERMISSIONS"sv };
    gms::feature alternator_composite_gsi_keys { *this, "ALTERNATOR_COMPOSITE_GSI_KEYS"sv };
    gms::feature cluster_config { *this, "CLUSTER_CONFIG"sv };
    // Restore persists tablet transitions and a topology request that older nodes fail to parse.
    gms::feature tablet_aware_restore { *this, "TABLET_AWARE_RESTORE"sv };
    gms::feature local_fulltext_index { *this, "LOCAL_FULLTEXT_INDEX"sv };
    // Gates repairing each tablet after a tablet-aware restore: the restore_repair transition stage and
    // the restore_repair column of system.topology_requests, which nodes without this feature cannot parse.
    gms::feature tablet_restore_repair { *this, "TABLET_RESTORE_REPAIR"sv };
    // Gates the clear_snapshot_directory RPC verb of the cluster clearsnapshot.
    gms::feature cluster_clear_snapshot { *this, "CLUSTER_CLEAR_SNAPSHOT"sv };
    // Nodes report the unrepaired size of each tablet replica in their load stats, and the
    // load balancer may trigger auto repair on it.
    gms::feature tablet_unrepaired_load_stats { *this, "TABLET_UNREPAIRED_LOAD_STATS"sv };
    // A snapshot_tables topology request of one datacenter (db::snapshot_options::dc) has a
    // column in system.topology_requests that older nodes do not know.
    gms::feature snapshot_of_one_dc { *this, "SNAPSHOT_OF_ONE_DC"sv };
    // The export of an Alternator table to S3: its group0 tables and its verbs, which older nodes
    // do not know.
    gms::feature alternator_export { *this, "ALTERNATOR_EXPORT"sv };
    // The check of the free disk space before a cluster snapshot
    // (db::snapshot_options::check_disk_space) has a column in system.topology_requests and a
    // verb that older nodes do not know.
    gms::feature snapshot_disk_space_check { *this, "SNAPSHOT_DISK_SPACE_CHECK"sv };

    // Features created at run time rather than declared above: one per cluster config
    // option, from the registry at construction, plus any a test adds. Node-based, so a
    // listener's reference stays valid when another entry is added.
    std::map<sstring, feature> _dynamic_features;
    // The feature of each cluster config option, by option name. The name is a view of
    // the registry entry's, which has static storage.
    std::unordered_map<std::string_view, std::reference_wrapper<feature>> _cluster_config_option_features;
public:
    // Creates the feature of the cluster config option called `option_name` (a view with
    // static storage) and returns it, or returns the one created earlier. Called at
    // construction for every registered option, and by the test hook that injects one.
    feature& add_cluster_config_option_feature(std::string_view option_name);
    // The feature of the cluster config option called `option_name`, or nullptr when no
    // such option was added.
    const feature* cluster_config_option_feature(std::string_view option_name) const;
    // The feature called `name`, created if no feature of that name exists yet. A created
    // feature is advertised and enabled like a declared one. When `name` is already
    // registered, declared or created, that feature is returned as is.
    // Call it only at construction or from tests: a feature added after the node has
    // advertised its feature set to the cluster is not seen by the other nodes.
    feature& add_feature(const sstring& name);

    const std::unordered_map<sstring, std::reference_wrapper<feature>>& registered_features() const;

    static std::set<sstring> to_feature_set(sstring features_string);
    future<> on_system_tables_loaded(db::system_keyspace& sys_ks);

    // Performs the feature check.
    // Throws an unsupported_feature_exception if there is a feature either
    // in `enabled_features` or `unsafe_to_disable_features` that is not being
    // currently supported by this node.
    void check_features(const std::set<sstring>& enabled_features, const std::set<sstring>& unsafe_to_disable_features);
};

} // namespace gms
