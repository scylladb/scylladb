/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/pitr/pitr.hh"

#include <algorithm>
#include <cctype>
#include <chrono>
#include <stdexcept>

#include <fmt/chrono.h>
#include <fmt/format.h>
#include <fmt/ranges.h>
#include <seastar/core/abort_on_expiry.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/coroutine/parallel_for_each.hh>

#include "auth/permission.hh"
#include "auth/resource.hh"
#include "cql3/statements/cluster_config_read.hh"
#include "cql3/statements/property_definitions.hh"
#include "cql3/query_processor.hh"
#include "cdc/log.hh"
#include "data_dictionary/consistency_config_options.hh"
#include "data_dictionary/data_dictionary.hh"
#include "data_dictionary/keyspace_metadata.hh"
#include "db/config.hh"
#include "db/cluster_config_registry.hh"
#include "db/object_storage_endpoint_param.hh"
#include "db/pitr/replay.hh"
#include "db/schema_tables.hh"
#include "db/system_keyspace.hh"
#include "exceptions/exceptions.hh"
#include "gms/gossiper.hh"
#include "idl/pitr_replay.dist.hh"
#include "locator/token_metadata.hh"
#include "schema/schema.hh"
#include "service/client_state.hh"
#include "service/paxos/paxos_state.hh"
#include "service/query_state.hh"
#include "service/storage_service.hh"
#include "utils/UUID_gen.hh"
#include "utils/rjson.hh"

// Defined in replica/distributed_loader.cc.
bool is_internal_keyspace(std::string_view name);

namespace db::pitr {

location parse_location(std::string_view json) {
    rjson::value doc;
    try {
        doc = rjson::parse(json);
    } catch (...) {
        throw std::invalid_argument(fmt::format("the value is not JSON: {}", std::current_exception()));
    }
    if (!doc.IsObject()) {
        throw std::invalid_argument("the value is not a JSON object");
    }
    location loc;
    bool seen_endpoint = false;
    bool seen_bucket = false;
    bool seen_prefix = false;
    for (auto it = doc.MemberBegin(); it != doc.MemberEnd(); ++it) {
        const auto key = rjson::to_string_view(it->name);
        bool* seen;
        std::string* member;
        if (key == "endpoint") {
            seen = &seen_endpoint;
            member = &loc.endpoint;
        } else if (key == "bucket") {
            seen = &seen_bucket;
            member = &loc.bucket;
        } else if (key == "prefix") {
            seen = &seen_prefix;
            member = &loc.prefix;
        } else {
            throw std::invalid_argument(fmt::format("unknown key {}", key));
        }
        if (*seen) {
            throw std::invalid_argument(fmt::format("the key {} is given twice", key));
        }
        *seen = true;
        if (!it->value.IsString()) {
            throw std::invalid_argument(fmt::format("the value of {} is not a string", key));
        }
        *member = std::string(rjson::to_string_view(it->value));
    }
    if (loc.endpoint.empty()) {
        throw std::invalid_argument("endpoint is missing or empty");
    }
    if (loc.bucket.empty()) {
        throw std::invalid_argument("bucket is missing or empty");
    }
    return loc;
}

static std::string to_json(const location& loc) {
    rjson::value doc = rjson::empty_object();
    rjson::add(doc, "endpoint", rjson::from_string(loc.endpoint));
    rjson::add(doc, "bucket", rjson::from_string(loc.bucket));
    if (!loc.prefix.empty()) {
        rjson::add(doc, "prefix", rjson::from_string(loc.prefix));
    }
    return std::string(rjson::print(doc));
}

std::string canonical_location_json(std::string_view json) {
    return to_json(parse_location(json));
}

location in_directory(location loc, std::string_view directory) {
    loc.prefix = loc.prefix.empty() ? std::string(directory) : fmt::format("{}/{}", loc.prefix, directory);
    return loc;
}

std::optional<sstring> keyspace_unsupported_reason(const data_dictionary::keyspace_metadata& ks) {
    if (is_internal_keyspace(ks.name())) {
        return "it is an internal keyspace";
    }
    if (!ks.uses_tablets()) {
        return "it does not use tablets";
    }
    if (!ks.durable_writes()) {
        return "it has durable_writes = false, so its writes are not in the commitlog";
    }
    if (data_dictionary::is_strongly_consistent(ks.consistency_option())) {
        return "it is strongly consistent";
    }
    if (ks.get_storage_options().is_object_storage_type()) {
        return "its sstables are in object storage, so they can only be backed up in place";
    }
    return std::nullopt;
}

std::optional<sstring> unsupported_reason(const data_dictionary::keyspace_metadata& ks, const schema& s) {
    if (auto reason = keyspace_unsupported_reason(ks)) {
        return fmt::format("its keyspace {}: {}", ks.name(), *reason);
    }
    if (s.is_view()) {
        return "it is a materialized view or an index, which a restore rebuilds";
    }
    if (cdc::is_log_schema(s)) {
        return "it is a CDC log table";
    }
    if (service::paxos::paxos_store::try_get_base_table(s.cf_name())) {
        return "it holds the state of another table's lightweight transactions";
    }
    if (s.is_counter()) {
        return "it is a counter table";
    }
    if (s.storage_engine() == storage_engine_type::logstor) {
        return "it uses the logstor storage engine";
    }
    return std::nullopt;
}

static bool has_endpoint(const std::vector<db::object_storage_endpoint_param>& endpoints, std::string_view name) {
    return std::ranges::any_of(endpoints, [&] (const db::object_storage_endpoint_param& ep) { return ep.key() == name; });
}

void check_location_for_enabling(const std::vector<db::object_storage_endpoint_param>& endpoints, const std::optional<sstring>& location_value) {
    if (!location_value) {
        throw exceptions::configuration_exception(
                "Continuous backup cannot be enabled: no continuous_backup_location is configured. "
                "Set it first, e.g. ALTER CLUSTER WITH continuous_backup_location = "
                "'{\"endpoint\": \"<endpoint name>\", \"bucket\": \"<bucket>\"}'");
    }
    location loc;
    try {
        loc = parse_location(*location_value);
    } catch (const std::invalid_argument& e) {
        // Only a corrupt or out-of-band write gets here: ALTER CLUSTER
        // validates the value.
        throw exceptions::configuration_exception(fmt::format(
                "Continuous backup cannot be enabled: continuous_backup_location is invalid: {}", e.what()));
    }
    if (!has_endpoint(endpoints, loc.endpoint)) {
        throw exceptions::configuration_exception(fmt::format(
                "Continuous backup cannot be enabled: continuous_backup_location names the endpoint '{}', "
                "which is not in object_storage_endpoints", loc.endpoint));
    }
}

// Whether Scylla created the table to serve another table: a view or an index,
// a CDC log, or the state of lightweight transactions.
static bool is_auxiliary_table(const schema& s) {
    return s.is_view() || cdc::is_log_schema(s) || service::paxos::paxos_store::try_get_base_table(s.cf_name());
}

static void add_skipped_tables(std::vector<sstring>& skipped, const data_dictionary::keyspace_metadata& ks,
        const std::unordered_map<sstring, schema_ptr>& tables) {
    for (const auto& [name, s] : tables) {
        // Auxiliary tables are never backed up, so listing them would only be
        // noise.
        if (is_auxiliary_table(*s)) {
            continue;
        }
        if (auto reason = unsupported_reason(ks, *s)) {
            skipped.push_back(fmt::format("{}.{} ({})", s->ks_name(), s->cf_name(), *reason));
        }
    }
}

static std::optional<sstring> format_skipped_tables(std::vector<sstring> skipped) {
    // Enough to show what is skipped without flooding the client.
    constexpr size_t max_listed = 10;
    if (skipped.empty()) {
        return std::nullopt;
    }
    // Sorted, so that the same tables are listed every time.
    std::ranges::sort(skipped);
    const auto count = skipped.size();
    skipped.resize(std::min(count, max_listed));
    return fmt::format("Continuous backup does not apply to {} table(s) that don't support it{}: {}",
            count, count > max_listed ? fmt::format(", the first {} of which are", max_listed) : "",
            fmt::join(skipped, ", "));
}

std::optional<sstring> skipped_tables_warning(const data_dictionary::database& dd) {
    std::vector<sstring> skipped;
    for (const auto& ks : dd.get_keyspaces()) {
        const auto metadata = ks.metadata();
        if (!is_internal_keyspace(metadata->name())) {
            add_skipped_tables(skipped, *metadata, metadata->cf_meta_data());
        }
    }
    return format_skipped_tables(std::move(skipped));
}

std::optional<sstring> skipped_tables_warning(const data_dictionary::keyspace_metadata& ks, const std::unordered_map<sstring, schema_ptr>& tables) {
    if (auto reason = keyspace_unsupported_reason(ks)) {
        return fmt::format("Continuous backup does not apply to the tables of keyspace {}: {}", ks.name(), *reason);
    }
    std::vector<sstring> skipped;
    add_skipped_tables(skipped, ks, tables);
    return format_skipped_tables(std::move(skipped));
}

static future<std::map<sstring, sstring>> read_cluster_configs(cql3::query_processor& qp) {
    return cql3::statements::read_configs_column(qp,
            fmt::format("SELECT configs FROM system_schema.{} WHERE cluster_name = ?", db::schema_tables::SCYLLA_CLUSTERS),
            {sstring(db::schema_tables::CLUSTER_CONFIG_SINGLETON_KEY)});
}

static std::optional<sstring> stored_location(const std::map<sstring, sstring>& cluster_configs) {
    auto it = cluster_configs.find(sstring(db::cluster_config_registry::option_name::continuous_backup_location));
    return it != cluster_configs.end() ? std::make_optional(it->second) : std::nullopt;
}

static std::vector<db::object_storage_endpoint_param> current_endpoints(cql3::query_processor& qp, const std::map<sstring, sstring>& cluster_configs) {
    if (auto it = cluster_configs.find("object_storage_endpoints"); it != cluster_configs.end()) {
        return db::object_storage_endpoint_param::parse_list(it->second);
    }
    // Unset at cluster scope, the list comes from this node's scylla.yaml.
    return qp.db().get_config().object_storage_endpoints();
}

future<> check_location_for_enabling(cql3::query_processor& qp) {
    const auto configs = co_await read_cluster_configs(qp);
    check_location_for_enabling(current_endpoints(qp, configs), stored_location(configs));
}

static bool is_enabled_in(const auto& configs) {
    auto it = configs.find(sstring(db::cluster_config_registry::option_name::continuous_backup_enabled));
    return it != configs.end() && it->second == "true";
}

// Where continuous_backup_enabled is true, at any scope, or nullopt if nowhere.
static future<std::optional<sstring>> find_enabled(cql3::query_processor& qp, const std::map<sstring, sstring>& cluster_configs) {
    if (is_enabled_in(cluster_configs)) {
        co_return "the cluster";
    }
    for (const auto& ks : qp.db().get_keyspaces()) {
        const auto metadata = ks.metadata();
        if (is_enabled_in(metadata->config_options())) {
            co_return fmt::format("keyspace {}", metadata->name());
        }
    }
    std::optional<sstring> table;
    co_await qp.query_internal(fmt::format("SELECT keyspace_name, table_name, configs FROM system_schema.{}", db::schema_tables::SCYLLA_TABLES),
            [&] (const cql3::untyped_result_set_row& row) {
        if (row.has("configs") && is_enabled_in(row.get_map<sstring, sstring>("configs"))) {
            table = fmt::format("table {}.{}", row.get_as<sstring>("keyspace_name"), row.get_as<sstring>("table_name"));
        }
        return make_ready_future<stop_iteration>(stop_iteration(table.has_value()));
    });
    co_return table;
}

static std::optional<sstring> stored_directory(const std::map<sstring, sstring>& cluster_configs) {
    auto it = cluster_configs.find(sstring(db::cluster_config_registry::option_name::continuous_backup_directory));
    return it != cluster_configs.end() ? std::make_optional(it->second) : std::nullopt;
}

future<std::optional<location>> read_location(cql3::query_processor& qp) {
    const auto configs = co_await read_cluster_configs(qp);
    const auto value = stored_location(configs);
    const auto directory = stored_directory(configs);
    co_return value && directory ? std::optional(in_directory(parse_location(*value), *directory)) : std::nullopt;
}

future<std::optional<sstring>> read_location_text(cql3::query_processor& qp) {
    co_return (co_await read_location(qp)).transform([] (const location& loc) { return sstring(to_json(loc)); });
}

sstring location_option_of(std::string_view location_text) {
    auto loc = parse_location(location_text);
    const auto end = loc.prefix.rfind('/');
    loc.prefix.resize(end == loc.prefix.npos ? 0 : end);
    return to_json(loc);
}

future<std::optional<location>> read_location_option(cql3::query_processor& qp) {
    co_return stored_location(co_await read_cluster_configs(qp)).transform([] (const sstring& value) { return parse_location(value); });
}

// For example, mycluster-2027-01-02T0412Z-7f3a9c12. The name of the cluster and
// the time are there for an administrator who needs to find the backup of a lost
// cluster. The random part is there because clusters that were created together
// by one script may have the same name. The name of the cluster can be any
// string, so replace what isn't usual in names of objects.
static sstring new_directory(std::string_view cluster_name) {
    std::string name(cluster_name.substr(0, 64));
    std::ranges::replace_if(name, [] (unsigned char c) { return !std::isalnum(c) && c != '-' && c != '_'; }, '_');
    const auto now = std::chrono::floor<std::chrono::minutes>(std::chrono::system_clock::now());
    return fmt::format("{}-{:%Y-%m-%dT%H%M}Z-{:08x}", name, now, uint32_t(utils::make_random_uuid().get_least_significant_bits()));
}

future<> create_directory(cql3::query_processor& qp, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) {
    if (stored_directory(co_await read_cluster_configs(qp))) {
        co_return;
    }
    static thread_local service::client_state cs(service::client_state::internal_tag{});
    service::query_state state(cs, empty_service_permit());
    auto muts = co_await qp.get_mutations_internal(
            fmt::format("UPDATE system_schema.{} SET configs[?] = ? WHERE cluster_name = ?", db::schema_tables::SCYLLA_CLUSTERS), state, timestamp, {
                sstring(db::cluster_config_registry::option_name::continuous_backup_directory), new_directory(qp.db().get_config().cluster_name()),
                sstring(db::schema_tables::CLUSTER_CONFIG_SINGLETON_KEY),
            });
    std::ranges::move(muts, std::back_inserter(mutations));
}

future<> check_new_location(cql3::query_processor& qp, const std::optional<sstring>& location_value) {
    const auto configs = co_await read_cluster_configs(qp);
    if (location_value) {
        const auto loc = parse_location(*location_value);
        if (!has_endpoint(current_endpoints(qp, configs), loc.endpoint)) {
            throw exceptions::invalid_request_exception(fmt::format(
                    "continuous_backup_location names the endpoint '{}', which is not in object_storage_endpoints", loc.endpoint));
        }
    }
    const auto old_value = stored_location(configs);
    const auto new_value = location_value ? std::make_optional<sstring>(canonical_location_json(*location_value)) : std::nullopt;
    if (!old_value || old_value == new_value) {
        co_return;
    }
    if (auto where = co_await find_enabled(qp, configs)) {
        throw exceptions::invalid_request_exception(fmt::format(
                "continuous_backup_location cannot be {} while continuous_backup_enabled is true for {}: disable continuous backup first",
                location_value ? "changed" : "removed", *where));
    }
    std::optional<sstring> restoring;
    co_await qp.query_internal(fmt::format("SELECT keyspace_name, table_name, status FROM system.{}", db::system_keyspace::TABLE_RESTORES),
            [&] (const cql3::untyped_result_set_row& row) {
        if (row.get_as<sstring>("status") == "RESTORING") {
            restoring = fmt::format("{}.{}", row.get_as<sstring>("keyspace_name"), row.get_as<sstring>("table_name"));
        }
        return make_ready_future<stop_iteration>(stop_iteration(restoring.has_value()));
    });
    if (restoring) {
        throw exceptions::invalid_request_exception(fmt::format(
                "continuous_backup_location cannot be {} while the table {} is being restored from it",
                location_value ? "changed" : "removed", *restoring));
    }
}

// The statement waits for this, and usually the clients give up after 10 seconds.
static constexpr std::chrono::seconds last_upload_timeout{8};

future<std::optional<sstring>> upload_to_old_location(cql3::query_processor& qp, const std::optional<sstring>& location_value) {
    const auto configs = co_await read_cluster_configs(qp);
    const auto old_value = stored_location(configs);
    if (!old_value || (location_value && *old_value == canonical_location_json(*location_value)) || co_await find_enabled(qp, configs)) {
        // Nothing changes, or the statement is going to be refused.
        co_return std::nullopt;
    }
    auto& ss = qp.storage_service();
    std::vector<locator::host_id> hosts;
    std::vector<std::string> failed;
    sstring error = "it is down";
    // Don't keep the token metadata while waiting: a change of the topology waits
    // until nobody uses the old version.
    ss.get_token_metadata_ptr()->get_topology().for_each_node([&] (const locator::node& node) {
        if (node.is_member() && !node.is_excluded()) {
            if (ss.gossiper().is_alive(node.host_id())) {
                hosts.push_back(node.host_id());
            } else {
                failed.push_back(fmt::to_string(node.host_id()));
            }
        }
    });
    abort_on_expiry<lowres_clock> timeout(lowres_clock::now() + last_upload_timeout);
    co_await coroutine::parallel_for_each(hosts, [&] (locator::host_id host) -> future<> {
        try {
            co_await ser::pitr_replay_rpc_verbs::send_pitr_archive_commitlog(&ss.messaging(), host, timeout.abort_source());
        } catch (...) {
            failed.push_back(fmt::to_string(host));
            error = timeout.abort_source().abort_requested() ? "it took too long" : printable_error(std::current_exception());
        }
    });
    if (failed.empty()) {
        co_return std::nullopt;
    }
    std::ranges::sort(failed);
    constexpr size_t max_listed = 3;
    const auto count = failed.size();
    failed.resize(std::min(count, max_listed));
    co_return fmt::format("Node(s) {}{} did not upload to the old continuous_backup_location the last writes of tables whose continuous backup "
            "ended, so a restore of these tables from there may miss the writes of the last minutes. The reason for the last of these nodes: {}",
            fmt::join(failed, ", "), count > max_listed ? fmt::format(" and {} more", count - max_listed) : "", error);
}

future<> check_new_endpoints(cql3::query_processor& qp, const std::optional<sstring>& endpoints_value) {
    const auto location_value = stored_location(co_await read_cluster_configs(qp));
    if (!location_value) {
        co_return;
    }
    location loc;
    try {
        loc = parse_location(*location_value);
    } catch (const std::invalid_argument&) {
        // A corrupt or out-of-band write. It names no endpoint to keep.
        co_return;
    }
    if (!endpoints_value) {
        // Each node returns to its scylla.yaml list, which cannot be checked
        // from here.
        throw exceptions::invalid_request_exception(fmt::format(
                "continuous_backup_location uses the object storage endpoint '{}': set a list that has it instead of removing the option",
                loc.endpoint));
    }
    if (!has_endpoint(db::object_storage_endpoint_param::parse_list(*endpoints_value), loc.endpoint)) {
        throw exceptions::invalid_request_exception(fmt::format(
                "continuous_backup_location uses the object storage endpoint '{}', which is not in the new list", loc.endpoint));
    }
}

future<> check_allowed_on(cql3::query_processor& qp, const data_dictionary::keyspace_metadata& ks, const schema& s) {
    if (auto reason = unsupported_reason(ks, s)) {
        throw exceptions::configuration_exception(fmt::format(
                "Continuous backup cannot be enabled for table {}.{}: {}", s.ks_name(), s.cf_name(), *reason));
    }
    co_await check_location_for_enabling(qp);
}

static bool needs_object_storage_permission(const cql3::statements::property_definitions& props) {
    namespace reg = db::cluster_config_registry;
    for (const auto& [name, value] : props.properties()) {
        const auto* option = reg::find(name);
        if (!option || props.is_null_keyword(name)) {
            continue;
        }
        if (option->name == reg::option_name::continuous_backup_retention_seconds) {
            return true;
        }
        if (option->name == reg::option_name::continuous_backup_enabled) {
            // The permissions are checked before the values, so this value may
            // be invalid.
            const auto text = cql3::statements::property_definitions::value_as_string(name, value);
            if (reg::validate_value(*option, text) || reg::canonicalize_value(*option, text) == "true") {
                return true;
            }
        }
    }
    return false;
}

future<> check_permission(const service::client_state& state, const cql3::statements::property_definitions& props) {
    if (needs_object_storage_permission(props)) {
        co_await state.ensure_has_permission(auth::command_desc(auth::permission::MODIFY, auth::root_object_storage_resource()));
    }
}

static int64_t cluster_retention(const std::map<sstring, sstring>& cluster_configs) {
    namespace reg = db::cluster_config_registry;
    const auto& option = *reg::find(reg::option_name::continuous_backup_retention_seconds);
    const auto it = cluster_configs.find(sstring(option.name));
    return reg::to_integer(option, it == cluster_configs.end() ? std::nullopt : std::make_optional(it->second));
}

future<std::optional<sstring>> long_retention_warning(cql3::query_processor& qp, const std::map<sstring, std::optional<sstring>>& updates) {
    namespace reg = db::cluster_config_registry;
    const auto& option = *reg::find(reg::option_name::continuous_backup_retention_seconds);
    const auto it = updates.find(sstring(option.name));
    if (it == updates.end() || !it->second) {
        co_return std::nullopt;
    }
    const auto max = cluster_retention(co_await read_cluster_configs(qp));
    if (reg::to_integer(option, it->second) <= max) {
        co_return std::nullopt;
    }
    co_return fmt::format("{} is {} for the whole cluster, and a higher value for one keyspace or table has no effect, because all the tables "
            "share the same archived commitlog", option.name, max);
}

// read_table_settings(), where `config_options` are the options of the
// keyspace.
static future<table_settings> resolve_table_settings(cql3::query_processor& qp, const data_dictionary::keyspace_metadata& ks,
        const std::map<sstring, sstring>& config_options, const schema& s) {
    const auto table_configs = co_await cql3::statements::read_configs_column(qp,
            fmt::format("SELECT configs FROM system_schema.{} WHERE keyspace_name = ? AND table_name = ?", db::schema_tables::SCYLLA_TABLES),
            {sstring(s.ks_name()), sstring(s.cf_name())});
    const auto cluster_configs = co_await read_cluster_configs(qp);
    auto resolve = [&] (std::string_view name) -> std::optional<sstring> {
        for (const auto* configs : {&table_configs, &config_options, &cluster_configs}) {
            if (auto it = configs->find(sstring(name)); it != configs->end()) {
                return it->second;
            }
        }
        return std::nullopt;
    };
    namespace reg = db::cluster_config_registry;
    const auto& enabled_option = *reg::find(reg::option_name::continuous_backup_enabled);
    const auto& retention_option = *reg::find(reg::option_name::continuous_backup_retention_seconds);
    co_return table_settings{
        .enabled = reg::to_boolean(enabled_option, resolve(enabled_option.name)) && !unsupported_reason(ks, s),
        .retention_seconds = std::min(reg::to_integer(retention_option, resolve(retention_option.name)), cluster_retention(cluster_configs)),
    };
}

future<table_settings> read_table_settings(cql3::query_processor& qp, const data_dictionary::keyspace_metadata& ks, const schema& s) {
    // The keyspace's configs are in its metadata, updated with the rest of the
    // schema.
    return resolve_table_settings(qp, ks, ks.config_options(), s);
}

static exceptions::invalid_request_exception loses_support(const schema& s, std::string_view reason) {
    return exceptions::invalid_request_exception(fmt::format(
            "Table {}.{} has continuous backup, which it could not have after this change: {}. Disable continuous backup first",
            s.ks_name(), s.cf_name(), reason));
}

future<> check_new_keyspace(cql3::query_processor& qp, const data_dictionary::keyspace_metadata& old_ks, const data_dictionary::keyspace_metadata& new_ks) {
    const auto reason = keyspace_unsupported_reason(new_ks);
    if (!reason || keyspace_unsupported_reason(old_ks)) {
        co_return;
    }
    for (const auto& [name, s] : old_ks.cf_meta_data()) {
        // The same statement may also disable, or enable, continuous backup.
        if ((co_await read_table_settings(qp, old_ks, *s)).enabled
                && (co_await resolve_table_settings(qp, old_ks, new_ks.config_options(), *s)).enabled) {
            throw loses_support(*s, fmt::format("its keyspace: {}", *reason));
        }
    }
}

}
