/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 *
 * Copyright (C) 2020-present ScyllaDB
 */

#include <seastar/core/sstring.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/smp.hh>
#include "db/schema_features.hh"
#include "utils/log.hh"
#include "gms/feature.hh"
#include "gms/feature_service.hh"
#include "db/cluster_config_registry.hh"
#include "db/system_keyspace.hh"
#include <boost/algorithm/string/classification.hpp>
#include <boost/algorithm/string/split.hpp>
#include "gms/gossiper.hh"
#include "gms/i_endpoint_state_change_subscriber.hh"
#include "utils/assert.hh"
#include "utils/error_injection.hh"
#include "service/storage_service.hh"
#include "alternator/features.hh"
#include "auth/features.hh"
#include "cdc/features.hh"
#include "cql3/features.hh"
#include "db/features.hh"
#include "index/features.hh"
#include "locator/features.hh"
#include "message/features.hh"
#include "repair/features.hh"
#include "replica/features.hh"
#include "service/features.hh"
#include "sstables/features.hh"

namespace gms {

static logging::logger logger("features");

// The cluster features that no other component uses.
namespace features {
constinit gms::feature_definition alternator_streams{"ALTERNATOR_STREAMS"};
constinit gms::feature_definition supports_raft_cluster_mgmt{"SUPPORTS_RAFT_CLUSTER_MANAGEMENT"};
constinit gms::feature_definition aggregate_storage_options{"AGGREGATE_STORAGE_OPTIONS"};
constinit gms::feature_definition table_digest_insensitive_to_expiry{"TABLE_DIGEST_INSENSITIVE_TO_EXPIRY"};
constinit gms::feature_definition supports_consistent_topology_changes{"SUPPORTS_CONSISTENT_TOPOLOGY_CHANGES"};
constinit gms::feature_definition tablet_rack_aware_view_pairing{"TABLET_RACK_AWARE_VIEW_PAIRING"};
// A feature just for use in tests. It must not be advertised unless
// the "features_enable_test_feature" injection is enabled.
// This feature MUST NOT be advertised in release mode!
constinit gms::feature_definition test_only_feature{"TEST_ONLY_FEATURE"};
constinit gms::feature_definition in_memory_tables{"IN_MEMORY_TABLES"};
}

// All the cluster features. A feature's index is its position in this list.
// A feature defined elsewhere but missing here is an internal error when used.
static feature_definition* const all_feature_definitions[] = {
    &cql3::features::user_defined_functions,
    &features::alternator_streams,
    &alternator::features::alternator_ttl,
    &cql3::features::cql_row_ttl,
    &service::features::range_scan_data_variant,
    &cql3::features::user_defined_aggregates,
    &service::features::separate_page_size_and_safety_limit,
    &service::features::empty_replica_pages,
    &service::features::empty_replica_mutation_pages,
    &features::supports_raft_cluster_mgmt,
    &db::features::tombstone_gc_options,
    &cql3::features::parallelized_aggregation,
    &sstables::features::keyspace_storage_options,
    &service::features::typed_errors_in_read_rpc,
    &cql3::features::uda_native_parallelized_aggregation,
    &features::aggregate_storage_options,
    &cql3::features::collection_indexing,
    &db::features::large_collection_detection,
    &db::features::range_tombstone_and_dead_rows_detection,
    &service::features::truncate_as_topology_operation,
    &service::features::snapshot_as_topology_operation,
    &cql3::features::secondary_indexes_on_static_columns,
    &locator::features::tablets,
    &features::table_digest_insensitive_to_expiry,
    &features::supports_consistent_topology_changes,
    &service::features::topology_requests_type_column,
    &service::features::topology_requests_target_host_column,
    &service::features::native_reverse_queries,
    &service::features::zero_token_nodes,
    &db::features::views_with_tablets,
    &service::features::group0_limited_voters,
    &db::features::compaction_history_upgrade,
    &replica::features::fragmented_commitlog_entries,
    &netw::features::maintenance_tenant,
    &replica::features::tablet_incremental_repair,
    &repair::features::tablet_rebuild_incremental_repair,
    &service::features::tablet_repair_scheduler,
    &repair::features::tablet_repair_tasks_table,
    &replica::features::tablet_pending_repair_request,
    &service::features::tablet_merge,
    &features::tablet_rack_aware_view_pairing,
    &replica::features::tablet_migration_virtual_task,
    &replica::features::tablet_transition_cancel,
    &replica::features::tablet_resize_virtual_task,
    &features::test_only_feature,
    &service::features::address_nodes_by_host_ids,
    &features::in_memory_tables,
    &cql3::features::workload_prioritization,
    &service::features::colocated_tablets,
    &cdc::features::cdc_with_tablets,
    &alternator::features::cdc_block_tablet_merges_for_alternator_streams,
    &cql3::features::counters_with_tablets,
    &service::features::file_stream,
    &replica::features::sstable_reference_sharing,
    &service::features::compression_dicts,
    &cql3::features::tablet_options,
    &service::features::tablet_load_stats_v2,
    &sstables::features::sstable_compression_dicts,
    &locator::features::repair_based_tablet_rebuild,
    &service::features::enforced_raft_rpc_scheduling_group,
    &netw::features::load_and_stream_abort_rpc_message,
    &service::features::topology_global_request_queue,
    &service::features::lwt_with_tablets,
    &repair::features::repair_msg_split,
    &service::features::parallel_tablet_draining,
    &service::features::view_building_coordinator,
    &sstables::features::ms_sstable,
    &sstables::features::mt_sstable,
    &sstables::features::mu_sstable,
    &cql3::features::rack_list_rf,
    &service::features::driver_service_level,
    &service::features::strongly_consistent_tables,
    &cql3::features::logstor,
    &service::features::client_routes,
    &service::features::removenode_with_left_token_ring,
    &service::features::size_based_load_balancing,
    &service::features::topology_noop_request,
    &service::features::tablets_intermediate_fallback_cleanup,
    &db::features::batchlog_v2,
    &service::features::vnodes_to_tablets_migrations,
    &service::features::topology_current_storage_mode,
    &service::features::tablet_resize_disabling,
    &service::features::prepare_migration_as_topology_operation,
    &cql3::features::writetime_ttl_individual_element,
    &db::features::arbitrary_tablet_boundaries,
    &db::features::large_data_virtual_tables,
    &cql3::features::large_data_guardrails,
    &service::features::keyspace_multi_rf_change,
    &db::features::view_building_tasks_min_task_id,
    &service::features::quiesce_topology_enhanced,
    &service::features::tablet_pow2_convergence,
    &service::features::fetch_column_mappings_on_tablet_migration,
    &repair::features::small_table_optimization_size_probe,
    &auth::features::object_storage_permissions,
    &alternator::features::alternator_composite_gsi_keys,
    &db::features::cluster_config,
    &sstables::features::tablet_aware_restore,
    &secondary_index::features::local_fulltext_index,
    &service::features::tablet_restore_repair,
    &db::features::cluster_clear_snapshot,
};

static const char* enable_test_feature_error_injection_name = "features_enable_test_feature";
static const char* enable_test_feature_as_deprecated_error_injection_name = "features_enable_test_feature_as_deprecated";

static bool is_test_only_feature_deprecated() {
    return utils::get_local_injector().enter(enable_test_feature_as_deprecated_error_injection_name);
}

bool is_test_only_feature_enabled() {
    return utils::get_local_injector().enter(enable_test_feature_error_injection_name)
            || is_test_only_feature_deprecated();
}

bool feature_service::assign_definition_indexes() {
    for (size_t i = 0; i < std::size(all_feature_definitions); ++i) {
        SCYLLA_ASSERT(all_feature_definitions[i]->_index == feature_definition::unassigned_index);
        all_feature_definitions[i]->_index = i;
    }
    return true;
}

void feature_service::on_unlisted_feature(const feature_definition& f) {
    on_internal_error(logger, fmt::format("cluster feature {} is not listed in gms/feature_service.cc", f.name()));
}

feature_service::feature_service(feature_config cfg) : _config(cfg) {
    // Once per process, before the first feature_service (on any shard) can be used.
    [[maybe_unused]] static const bool indexes_assigned = assign_definition_indexes();
    const auto n = std::size(all_feature_definitions);
    _defined_features.reserve(n);
    _defined_feature_enabled.resize(n);
    _defined_feature_listeners.reserve(n);
    for (const feature_definition* f : all_feature_definitions) {
        auto& feat = _defined_features.emplace_back(f->name());
        register_feature(feat);
        _defined_feature_listeners.push_back(feat.when_enabled([this, i = f->index()] {
            _defined_feature_enabled[i] = true;
        }));
    }

#ifdef SCYLLA_ENABLE_ERROR_INJECTION
    initialize_suppressed_features_set();
#endif

    if (is_test_only_feature_deprecated()) {
        // Assume it's enabled
        auto& f = _defined_features[checked_index(features::test_only_feature)];
        f.enable();
        unregister_feature(f);
    }

    for (const auto& opt : db::cluster_config_registry::options()) {
        add_cluster_config_option_feature(opt.name);
    }
    // A retired name must not be reused by a live option or a declared feature, or the
    // feature would stand for two different things.
    for (const std::string_view name : db::cluster_config_registry::retired_feature_names()) {
        SCYLLA_ASSERT(!_registered_features.contains(sstring(name)));
    }
}

feature& feature_service::add_cluster_config_option_feature(std::string_view option_name) {
    if (const auto it = _cluster_config_option_features.find(option_name); it != _cluster_config_option_features.end()) {
        return it->second.get();
    }
    const auto name = db::cluster_config_registry::feature_name(option_name);
    // A clash with a declared feature would alias two unrelated things.
    SCYLLA_ASSERT(!_registered_features.contains(name));
    auto& f = add_feature(name);
    _cluster_config_option_features.emplace(option_name, f);
    return f;
}

const feature* feature_service::cluster_config_option_feature(std::string_view option_name) const {
    const auto it = _cluster_config_option_features.find(option_name);
    return it == _cluster_config_option_features.end() ? nullptr : &it->second.get();
}

feature& feature_service::add_feature(const sstring& name) {
    if (const auto it = _registered_features.find(name); it != _registered_features.end()) {
        return it->second.get();
    }
    const auto [it, inserted] = _dynamic_features.try_emplace(name, std::string_view(name));
    register_feature(it->second);
    return it->second;
}

future<> feature_service::stop() {
    return make_ready_future<>();
}

#ifdef SCYLLA_ENABLE_ERROR_INJECTION
void feature_service::initialize_suppressed_features_set() {
    if (const auto features_list = utils::get_local_injector().inject_parameter<std::string_view>("suppress_features"); features_list) {
        boost::split(_suppressed_features, *features_list, boost::is_any_of(";"));
    }
}
#endif

void feature_service::register_feature(feature& f) {
    auto i = _registered_features.emplace(f.name(), f);
    SCYLLA_ASSERT(i.second);
}

void feature_service::unregister_feature(feature& f) {
    _registered_features.erase(f.name());
}


std::set<std::string_view> feature_service::supported_feature_set() const {
    std::set<std::string_view> features = {
        // Deprecated features - sent to other nodes via gossip, but assumed true in the code
        "RANGE_TOMBSTONES"sv,
        "LARGE_PARTITIONS"sv,
        "COUNTERS"sv,
        "DIGEST_MULTIPARTITION_READ"sv,
        "CORRECT_COUNTER_ORDER"sv,
        "SCHEMA_TABLES_V3"sv,
        "CORRECT_NON_COMPOUND_RANGE_TOMBSTONES"sv,
        "WRITE_FAILURE_REPLY"sv,
        "XXHASH"sv,
        "ROLES"sv,
        "LA_SSTABLE_FORMAT"sv,
        "STREAM_WITH_RPC_STREAM"sv,
        "MATERIALIZED_VIEWS"sv,
        "INDEXES"sv,
        "ROW_LEVEL_REPAIR"sv,
        "TRUNCATION_TABLE"sv,
        "CORRECT_STATIC_COMPACT_IN_MC"sv,
        "UNBOUNDED_RANGE_TOMBSTONES"sv,
        "MC_SSTABLE_FORMAT"sv,
        "COMPUTED_COLUMNS"sv,
        "SCHEMA_COMMITLOG"sv,
        "MD_SSTABLE_FORMAT"sv,
        "ME_SSTABLE_FORMAT"sv,
        "VIEW_VIRTUAL_COLUMNS"sv,
        "DIGEST_INSENSITIVE_TO_EXPIRY"sv,
        "CDC"sv,
        "NONFROZEN_UDTS"sv,
        "HINTED_HANDOFF_SEPARATE_CONNECTION"sv,
        "LWT"sv,
        "PER_TABLE_PARTITIONERS"sv,
        "PER_TABLE_CACHING"sv,
        "DIGEST_FOR_NULL_VALUES"sv,
        "CORRECT_IDX_TOKEN_IN_SECONDARY_INDEX"sv,
        "UUID_SSTABLE_IDENTIFIERS"sv,
        "GROUP0_SCHEMA_VERSIONING"sv,
        "VIEW_BUILD_STATUS_ON_GROUP0"sv,
        "CDC_GENERATIONS_V2"sv,
        "HOST_ID_BASED_HINTED_HANDOFF"sv,
    };

    // Deprecated in the same sense: the features of cluster config options that were
    // removed, still advertised so that a cluster which enabled them stays joinable.
    for (const std::string_view name : db::cluster_config_registry::retired_feature_names()) {
        features.insert(name);
    }

    if (is_test_only_feature_deprecated()) {
        features.insert(features::test_only_feature.name());
    }

    for (auto& [name, f_ref] : _registered_features) {
        features.insert(name);
    }

    for (const sstring& s : _config.disabled_features) {
        features.erase(s);
    }

#ifdef SCYLLA_ENABLE_ERROR_INJECTION
    for (auto& sf: _suppressed_features) {
        features.erase(sf);
    }
#endif

    return features;
}

const std::unordered_map<sstring, std::reference_wrapper<feature>>& feature_service::registered_features() const {
    return _registered_features;
}

feature::feature(std::string_view name, bool enabled)
        : _name(name)
        , _enabled(enabled) {
}

void feature::enable() {
    if (!_enabled) {
        if (this_shard_id() == 0) {
            logger.info("Feature {} is enabled", name());
        }
        _enabled = true;
        _s();
    }
}

db::schema_features feature_service::cluster_schema_features() const {
    db::schema_features f;
    f.set<db::schema_feature::DIGEST_INSENSITIVE_TO_EXPIRY>();
    f.set<db::schema_feature::COMPUTED_COLUMNS>();
    f.set_if<db::schema_feature::SCYLLA_KEYSPACES>((*this)[sstables::features::keyspace_storage_options]);
    f.set_if<db::schema_feature::SCYLLA_KEYSPACES>((*this)[locator::features::tablets]);
    f.set_if<db::schema_feature::SCYLLA_AGGREGATES>((*this)[features::aggregate_storage_options]);
    f.set_if<db::schema_feature::TABLE_DIGEST_INSENSITIVE_TO_EXPIRY>((*this)[features::table_digest_insensitive_to_expiry]);
    f.set<db::schema_feature::GROUP0_SCHEMA_VERSIONING>();
    f.set<db::schema_feature::IN_MEMORY_TABLES>();
    f.set_if<db::schema_feature::TABLET_OPTIONS>(bool((*this)[cql3::features::tablet_options]));
    f.set_if<db::schema_feature::KEYSPACE_MULTI_RF_CHANGE>(bool((*this)[service::features::keyspace_multi_rf_change]));
    f.set_if<db::schema_feature::CLUSTER_CONFIG_TABLES>(bool((*this)[db::features::cluster_config]));
    return f;
}

std::set<sstring> feature_service::to_feature_set(sstring features_string) {
    std::set<sstring> features;
    boost::split(features, features_string, boost::is_any_of(","));
    features.erase("");
    return features;
}

future<> feature_service::on_system_tables_loaded(db::system_keyspace& sys_ks) {
    return enable_features_on_startup(sys_ks);
}

future<> feature_service::enable_features_on_startup(db::system_keyspace& sys_ks) {
    std::set<sstring> features_to_enable;
    std::set<sstring> persisted_features;
    std::set<sstring> persisted_unsafe_to_disable_features;

    auto topo_features = co_await sys_ks.load_topology_features_state();
    if (topo_features) {
        persisted_unsafe_to_disable_features = topo_features->calculate_not_yet_enabled_features();
        persisted_features = std::move(topo_features->enabled_features);
    } else {
        persisted_features = co_await sys_ks.load_local_enabled_features();
    }

    check_features(persisted_features, persisted_unsafe_to_disable_features);

    for (auto&& f : persisted_features) {
        logger.debug("Enabling persisted feature '{}'", f);
        if (_registered_features.contains(sstring(f))) {
            features_to_enable.insert(std::move(f));
        }
    }

    co_await container().invoke_on_all([&features_to_enable] (auto& srv) -> future<> {
        auto feat = features_to_enable | std::ranges::to<std::set<std::string_view>>();
        co_await srv.enable(std::move(feat));
    });
}

void feature_service::check_features(const std::set<sstring>& enabled_features,
            const std::set<sstring>& unsafe_to_disable_features) {

    if (enabled_features.empty() && unsafe_to_disable_features.empty()) {
        return;
    }

    const auto known_features = supported_feature_set();
    for (auto&& f : enabled_features) {
        const bool is_registered_feat = _registered_features.contains(sstring(f));
        if (!known_features.contains(f)) {
            if (is_registered_feat) {
                throw unsupported_feature_exception(format(
                    "Feature '{}' was previously enabled in the cluster but its support is disabled by this node. "
                    "Set the corresponding configuration option to enable the support for the feature.", f));
            } else {
                throw unsupported_feature_exception(format("Unknown feature '{}' was previously enabled in the cluster. "
                    " That means this node is performing a prohibited downgrade procedure"
                    " and should not be allowed to boot.", f));
            }
        }
        // If a feature is not in `registered_features` but still in `known_features` list
        // that means the feature name is used for backward compatibility and should be implicitly
        // enabled in the code by default, so just skip it.
    }

    // With raft cluster features, it is also unsafe to disable support for features
    // that are supported by everybody but not enabled yet. There is a possibility
    // that the feature became enabled and this node didn't notice it.
    for (auto&& f : unsafe_to_disable_features) {
        const bool is_registered_feat = _registered_features.contains(sstring(f));
        if (!known_features.contains(f)) {
            if (is_registered_feat) {
                throw unsupported_feature_exception(format(
                    "Feature '{}' was previously supported by all nodes in the cluster. It is unknown whether "
                    "the feature became enabled or not, therefore it is not safe for this node to boot. "
                    "Set the corresponding configuration option to enable the support for the feature.", f));
            } else {
                throw unsupported_feature_exception(format(
                    "Unknown feature '{}' was previously supported by all nodes in the cluster. "
                    "That means this node is performing a prohibited downgrade procedure "
                    "and should not be allowed to boot.", f));
            }
        }
    }
}

future<> feature_service::enable(std::set<std::string_view> list) {
    // `gms::feature::enable` should be run within a seastar thread context
    return seastar::async([this, list = std::move(list)] {
        for (gms::feature& f : _registered_features | std::views::values) {
            if (list.contains(f.name())) {
                f.enable();
            }
        }
    });
}

} // namespace gms
