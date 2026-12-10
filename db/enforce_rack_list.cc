/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/enforce_rack_list.hh"

#include <algorithm>

#include <seastar/core/coroutine.hh>

#include "cql3/query_processor.hh"
#include "cql3/statements/cluster_config_read.hh"
#include "db/cluster_config_manager.hh"
#include "db/cluster_config_registry.hh"
#include "db/config.hh"
#include "db/schema_tables.hh"
#include "locator/abstract_replication_strategy.hh"
#include "locator/tablets.hh"
#include "replica/database.hh"
#include "service/client_state.hh"
#include "service/query_state.hh"
#include "service/storage_proxy.hh"
#include "service_permit.hh"

namespace db::enforce_rack_list {

std::vector<sstring> keyspaces_without_rack_lists(const replica::database& db) {
    const auto& tablets = db.get_token_metadata().tablets();
    std::vector<sstring> result;
    for (const auto& [name, ks] : db.get_keyspaces()) {
        const bool numeric_tablet_keyspace = ks->uses_tablets()
                && !locator::uses_rack_list_exclusively(ks->get_replication_strategy().get_config_options());
        if (numeric_tablet_keyspace || locator::is_keyspace_undergoing_tablets_migration(tablets, *ks->metadata())) {
            result.push_back(name);
        }
    }
    std::ranges::sort(result);
    return result;
}

static const cluster_config_registry::option& registry_option() {
    return *cluster_config_registry::find(cluster_config_registry::option_name::enforce_rack_list);
}

future<std::optional<bool>> stored_value(cql3::query_processor& qp) {
    const auto configs = co_await cql3::statements::read_configs_column(qp,
            format("SELECT configs FROM system_schema.{} WHERE cluster_name = ?", schema_tables::SCYLLA_CLUSTERS),
            {sstring(schema_tables::CLUSTER_CONFIG_SINGLETON_KEY)});
    const auto it = configs.find(sstring(registry_option().name));
    if (it == configs.end()) {
        co_return std::nullopt;
    }
    co_return cluster_config_registry::to_boolean(registry_option(), it->second);
}

future<bool> committed_value(cql3::query_processor& qp) {
    // Nothing can be stored before every node knows the option.
    if (!cluster_config_registry::is_supported(registry_option(), qp.proxy().features())) {
        co_return qp.db().get_config().enforce_rack_list();
    }
    // An existing cluster gets a value together with the option's feature, so a cluster with
    // the feature and no value is a new one, which the topology coordinator has not stored
    // true for yet.
    co_return (co_await stored_value(qp)).value_or(true);
}

bool applied_value(const replica::database& db, const cluster_config_manager& manager) {
    if (!cluster_config_registry::is_supported(registry_option(), db.features())) {
        return db.get_config().enforce_rack_list();
    }
    const auto value = manager.resolve_config(registry_option().name, {});
    return value ? cluster_config_registry::to_boolean(registry_option(), value) : true;
}

future<utils::chunked_vector<mutation>> make_store_mutations(cql3::query_processor& qp, bool value, api::timestamp_type ts) {
    service::query_state query_state(service::client_state::for_internal_calls(), empty_service_permit());
    co_return co_await qp.get_mutations_internal(
            format("UPDATE system_schema.{} SET configs[?] = ? WHERE cluster_name = '{}'",
                    schema_tables::SCYLLA_CLUSTERS, schema_tables::CLUSTER_CONFIG_SINGLETON_KEY),
            query_state, ts,
            {data_value(sstring(registry_option().name)),
             data_value(cluster_config_registry::canonicalize_value(registry_option(), value ? "true" : "false"))});
}

}
