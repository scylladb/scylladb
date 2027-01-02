/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "cql3/statements/alter_cluster_config_statement.hh"

#include <algorithm>
#include <ranges>

#include <seastar/core/coroutine.hh>

#include "cql3/statements/prepared_statement.hh"
#include "cql3/statements/cf_prop_defs.hh"
#include "cql3/query_processor.hh"
#include "cql3/untyped_result_set.hh"
#include "db/cluster_config_registry.hh"
#include "db/config.hh"
#include "db/object_storage_endpoint_param.hh"
#include "db/pitr/backup_period.hh"
#include "db/pitr/local_keys.hh"
#include "db/pitr/pitr.hh"
#include "db/schema_tables.hh"
#include "data_dictionary/data_dictionary.hh"
#include "data_dictionary/keyspace_metadata.hh"
#include "exceptions/exceptions.hh"
#include "locator/topology.hh"
#include "schema/schema_builder.hh"
#include "service/migration_manager.hh"
#include "service/client_state.hh"
#include "service/query_state.hh"
#include "service/storage_proxy.hh"
#include "utils/on_internal_error.hh"
#include "auth/service.hh"

namespace cql3 {

namespace statements {

namespace {

db::cluster_config_registry::scope registry_scope(alter_cluster_config_statement::scope scope) {
    switch (scope) {
    case alter_cluster_config_statement::scope::cluster:
        return db::cluster_config_registry::scope::cluster;
    case alter_cluster_config_statement::scope::datacenter:
        return db::cluster_config_registry::scope::datacenter;
    case alter_cluster_config_statement::scope::rack:
        return db::cluster_config_registry::scope::rack;
    case alter_cluster_config_statement::scope::node:
        return db::cluster_config_registry::scope::node;
    }
    __builtin_unreachable();
}

future<> ensure_superuser(const service::client_state& state) {
    if (auto* auth_service = state.get_auth_service(); auth_service && !auth_service->underlying_authenticator().require_authentication()) {
        co_return;
    }
    // Must be co_awaited, not blocked on with future::get(): has_superuser() reads the role
    // cache and returns a non-ready future on a cache miss. check_access() runs as a plain
    // coroutine (not a seastar::thread), so a blocking get() there would abort the node.
    if (!co_await state.has_superuser()) {
        throw exceptions::unauthorized_exception("Only superusers can alter cluster configuration.");
    }
}

// The list replaces the scylla.yaml list of every node, so a keyspace whose endpoint is not in it
// has no client on any node, and no node can load that keyspace when it restarts.
void validate_object_storage_endpoints_in_use(query_processor& qp, const std::optional<sstring>& value) {
    const auto endpoints = value ? db::object_storage_endpoint_param::parse_list(*value) : std::vector<db::object_storage_endpoint_param>();
    for (const auto& ks : qp.db().get_keyspaces()) {
        const auto metadata = ks.metadata();
        const auto* storage = std::get_if<data_dictionary::storage_options::object_storage>(&metadata->get_storage_options().value);
        if (!storage) {
            continue;
        }
        if (!value) {
            // Each node returns to its scylla.yaml list, which cannot be checked from here.
            throw exceptions::invalid_request_exception(format(
                    "Keyspace '{}' uses the object storage endpoint '{}': set a list that has it instead of removing the option",
                    metadata->name(), storage->endpoint));
        }
        const auto type = storage->type | std::views::transform(&tolower) | std::ranges::to<std::string>();
        const auto defined = std::ranges::any_of(endpoints, [&] (const db::object_storage_endpoint_param& ep) {
            return ep.key() == storage->endpoint && ep.is_storage_of_type(type);
        });
        if (!defined) {
            throw exceptions::invalid_request_exception(format(
                    "Keyspace '{}' uses the object storage endpoint '{}' of type '{}', which is not in the new list",
                    metadata->name(), storage->endpoint, storage->type));
        }
    }
}

// The coordinator checks against its own list, which before the first override is its scylla.yaml
// list.
void validate_object_storage_endpoints_update(query_processor& qp, const sstring& value) {
    try {
        db::object_storage_endpoint_param::check_update(qp.db().get_config().object_storage_endpoints(),
                db::object_storage_endpoint_param::parse_list(value));
    } catch (const std::invalid_argument& e) {
        throw exceptions::invalid_request_exception(fmt::format("Invalid value for cluster config 'object_storage_endpoints': {}", e.what()));
    }
}

// Returns the resolved registry option so callers can canonicalize the value before persisting it.
const db::cluster_config_registry::option& validate_cluster_option(query_processor& qp, alter_cluster_config_statement::scope scope, std::string_view config_name, const std::optional<sstring>& value) {
    const auto* option = db::cluster_config_registry::find(config_name);
    // Known to this node but not yet to every node: cluster config is not enabled, or the
    // option's feature is not yet enabled cluster-wide.
    if (option && !db::cluster_config_registry::is_supported(*option, qp.proxy().features())) {
        throw exceptions::invalid_request_exception(format(
                "Cluster config option '{}' is not yet supported by this cluster. Upgrade all nodes to use it.", config_name));
    }
    const auto& validated = alter_cluster_config_statement::validate_option(scope, config_name, value);
    if (config_name == "object_storage_endpoints") {
        validate_object_storage_endpoints_in_use(qp, value);
    }
    return validated;
}

void validate_scope_target_exists(query_processor& qp,
        alter_cluster_config_statement::scope scope,
        const std::optional<sstring>& dc_name,
        const std::optional<sstring>& rack_name,
        const std::optional<utils::UUID>& node_uuid) {
    const auto& topology = qp.proxy().get_token_metadata_ptr()->get_topology();

    switch (scope) {
    case alter_cluster_config_statement::scope::cluster:
        return;
    case alter_cluster_config_statement::scope::datacenter:
        if (!topology.get_datacenters().contains(*dc_name)) {
            throw exceptions::invalid_request_exception(format("Datacenter '{}' does not exist", *dc_name));
        }
        return;
    case alter_cluster_config_statement::scope::rack: {
        auto dc_it = topology.get_datacenter_racks().find(*dc_name);
        if (dc_it == topology.get_datacenter_racks().end() || !dc_it->second.contains(*rack_name)) {
            throw exceptions::invalid_request_exception(format("Rack '{}.{}' does not exist", *dc_name, *rack_name));
        }
        return;
    }
    case alter_cluster_config_statement::scope::node:
        if (!topology.has_node(locator::host_id(*node_uuid))) {
            throw exceptions::invalid_request_exception(format("Node '{}' does not exist", *node_uuid));
        }
        return;
    }
    __builtin_unreachable();
}

}

alter_cluster_config_statement::alter_cluster_config_statement(scope statement_scope, std::optional<sstring> dc_name, std::optional<sstring> rack_name, std::optional<utils::UUID> node_uuid, sstring config_name, std::optional<sstring> value)
    : schema_altering_statement()
    , _scope(statement_scope)
    , _dc_name(std::move(dc_name))
    , _rack_name(std::move(rack_name))
    , _node_uuid(std::move(node_uuid))
    , _config_name(std::move(config_name))
    , _value(std::move(value)) {
}

std::unique_ptr<alter_cluster_config_statement> alter_cluster_config_statement::for_cluster(sstring config_name, std::optional<sstring> value) {
    return std::make_unique<alter_cluster_config_statement>(scope::cluster, std::nullopt, std::nullopt, std::nullopt, std::move(config_name), std::move(value));
}

std::unique_ptr<alter_cluster_config_statement> alter_cluster_config_statement::for_datacenter(sstring dc_name, sstring config_name, std::optional<sstring> value) {
    return std::make_unique<alter_cluster_config_statement>(scope::datacenter, std::move(dc_name), std::nullopt, std::nullopt, std::move(config_name), std::move(value));
}

std::unique_ptr<alter_cluster_config_statement> alter_cluster_config_statement::for_rack(sstring dc_name, sstring rack_name, sstring config_name, std::optional<sstring> value) {
    return std::make_unique<alter_cluster_config_statement>(scope::rack, std::move(dc_name), std::move(rack_name), std::nullopt, std::move(config_name), std::move(value));
}

std::unique_ptr<alter_cluster_config_statement> alter_cluster_config_statement::for_node(const sstring& node_uuid, sstring config_name, std::optional<sstring> value) {
    return std::make_unique<alter_cluster_config_statement>(scope::node, std::nullopt, std::nullopt, utils::UUID(node_uuid), std::move(config_name), std::move(value));
}

future<> alter_cluster_config_statement::check_access(query_processor&, const service::client_state& state) const {
    return ensure_superuser(state);
}

void alter_cluster_config_statement::validate(query_processor& qp, const service::client_state& state) const {
    // Authorization (superuser) is enforced asynchronously in check_access(); do not repeat it
    // here, because validate() is called synchronously from a coroutine (not a seastar::thread)
    // and the superuser check may block on a non-ready future.
    validate_cluster_option(qp, _scope, _config_name, _value);
    validate_scope_target_exists(qp, _scope, _dc_name, _rack_name, _node_uuid);
}

bool alter_cluster_config_statement::needs_guard(query_processor&, service::query_state&) const {
    // For this option, execute() first does something long, and then takes the
    // guard itself.
    return _config_name != db::cluster_config_registry::option_name::continuous_backup_location;
}

future<::shared_ptr<messages::result_message>> alter_cluster_config_statement::execute(query_processor& qp, service::query_state& state,
        const query_options& options, std::optional<service::group0_guard> guard) const {
    if (guard || needs_guard(qp, state)) {
        co_return co_await schema_altering_statement::execute(qp, state, options, std::move(guard));
    }
    if (this_shard_id() != 0) {
        // Only shard 0 can take the guard, so go there before the upload.
        co_return qp.bounce_to_shard(0, std::move(const_cast<query_options&>(options).take_cached_pk_function_calls()), false);
    }
    const auto warning = co_await db::pitr::upload_to_old_location(qp, _value);
    auto statement = ::make_shared<alter_cluster_config_statement>(*this);
    auto result = co_await qp.execute_with_guard([&qp, statement] (service::query_state& state, ::shared_ptr<cql_statement>, const query_options& options,
            std::optional<service::group0_guard> guard) {
        return statement->schema_altering_statement::execute(qp, state, options, std::move(guard));
    }, statement, state, options);
    if (warning) {
        result->add_warning(*warning);
    }
    co_return result;
}

future<std::tuple<::shared_ptr<schema_altering_statement::event_t>, cql3::cql_warnings_vec>>
alter_cluster_config_statement::prepare_schema_mutations(query_processor& qp, service::query_state& state, const query_options&, service::group0_batch& mc) const {
    const auto& option = validate_cluster_option(qp, _scope, _config_name, _value);
    validate_scope_target_exists(qp, _scope, _dc_name, _rack_name, _node_uuid);
    if (_config_name == "object_storage_endpoints" && _value) {
        // A committed change reaches db::config in a refresh pass that runs after the group0
        // apply, so neither validate() nor the read barrier alone sees the last committed list.
        co_await qp.refresh_cluster_config();
        validate_object_storage_endpoints_update(qp, *_value);
    }

    cql3::cql_warnings_vec warnings;
    if (option.name == db::cluster_config_registry::option_name::continuous_backup_enabled
            && _value && db::cluster_config_registry::canonicalize_value(option, *_value) == "true") {
        co_await db::pitr::check_location_for_enabling(qp);
        if (auto warning = db::pitr::skipped_tables_warning(qp.db())) {
            warnings.push_back(std::move(*warning));
        }
        if (auto warning = co_await db::pitr::local_keys_warning(qp)) {
            warnings.push_back(std::move(*warning));
        }
    } else if (option.name == db::cluster_config_registry::option_name::continuous_backup_location) {
        co_await db::pitr::check_new_location(qp, _value);
    } else if (option.name == "object_storage_endpoints") {
        co_await db::pitr::check_new_endpoints(qp, _value);
    }

    auto mutations = co_await make_mutations(qp, state, mc.write_timestamp());
    if (option.name == db::cluster_config_registry::option_name::continuous_backup_location && _value) {
        co_await db::pitr::create_directory(qp, mutations, mc.write_timestamp());
    }
    if (option.name == db::cluster_config_registry::option_name::continuous_backup_enabled) {
        const auto value = _value.transform([&] (const sstring& v) { return db::cluster_config_registry::canonicalize_value(option, v) == "true"; });
        co_await db::pitr::record_alter_cluster(qp, value, mutations, mc.write_timestamp());
    }
    mc.add_mutations(std::move(mutations));

    co_return std::make_tuple(::shared_ptr<event_t>(nullptr), std::move(warnings));
}

const db::cluster_config_registry::option&
alter_cluster_config_statement::validate_option(scope s, std::string_view config_name, const std::optional<sstring>& value) {
    const auto* option = db::cluster_config_registry::find(config_name);
    if (!option || option->internal) {
        throw exceptions::invalid_request_exception(format("Unknown cluster config option '{}'", config_name));
    }
    if (!db::cluster_config_registry::supports_scope(*option, registry_scope(s))) {
        throw exceptions::invalid_request_exception(format("Cluster config '{}' does not support this scope", config_name));
    }
    if (value) {
        if (auto error = db::cluster_config_registry::validate_value(*option, *value)) {
            throw exceptions::invalid_request_exception(fmt::format("Invalid value for cluster config '{}': {}", config_name, *error));
        }
    }
    return *option;
}

future<utils::chunked_vector<mutation>>
alter_cluster_config_statement::make_mutations(query_processor& qp, service::query_state& state, api::timestamp_type timestamp) const {
    const auto* option = db::cluster_config_registry::find(_config_name);
    if (!option) {
        utils::on_internal_error(format("Cluster config option '{}' is not registered", _config_name));
    }

    sstring query;
    std::vector<data_value_or_unset> values;
    values.reserve(_value ? 4 : 3);

    // The config option name is the map key and is always the first bind marker.
    values.emplace_back(_config_name);
    if (_value) {
        values.emplace_back(db::cluster_config_registry::canonicalize_value(*option, *_value));
    }

    switch (_scope) {
    case scope::cluster:
        if (_value) {
            query = format("UPDATE system_schema.{} SET configs[?] = ? WHERE cluster_name = '{}'",
                    db::schema_tables::SCYLLA_CLUSTERS, db::schema_tables::CLUSTER_CONFIG_SINGLETON_KEY);
        } else {
            query = format("DELETE configs[?] FROM system_schema.{} WHERE cluster_name = '{}'",
                    db::schema_tables::SCYLLA_CLUSTERS, db::schema_tables::CLUSTER_CONFIG_SINGLETON_KEY);
        }
        break;
    case scope::datacenter:
        if (_value) {
            query = format("UPDATE system_schema.{} SET configs[?] = ? WHERE dc_name = ?", db::schema_tables::SCYLLA_DATACENTERS);
        } else {
            query = format("DELETE configs[?] FROM system_schema.{} WHERE dc_name = ?", db::schema_tables::SCYLLA_DATACENTERS);
        }
        values.emplace_back(*_dc_name);
        break;
    case scope::rack:
        if (_value) {
            query = format("UPDATE system_schema.{} SET configs[?] = ? WHERE dc_name = ? AND rack_name = ?", db::schema_tables::SCYLLA_RACKS);
        } else {
            query = format("DELETE configs[?] FROM system_schema.{} WHERE dc_name = ? AND rack_name = ?", db::schema_tables::SCYLLA_RACKS);
        }
        values.emplace_back(*_dc_name);
        values.emplace_back(*_rack_name);
        break;
    case scope::node:
        if (_value) {
            query = format("UPDATE system_schema.{} SET configs[?] = ? WHERE host_id = ?", db::schema_tables::SCYLLA_NODES);
        } else {
            query = format("DELETE configs[?] FROM system_schema.{} WHERE host_id = ?", db::schema_tables::SCYLLA_NODES);
        }
        values.emplace_back(data_value(*_node_uuid));
        break;
    }

    co_return co_await qp.get_mutations_internal(query, state, timestamp, std::move(values));
}

std::unique_ptr<prepared_statement> alter_cluster_config_statement::prepare(data_dictionary::database, cql_stats&, const cql_config&) {
    return std::make_unique<prepared_statement>(audit_info(), ::make_shared<alter_cluster_config_statement>(*this));
}

}

}
