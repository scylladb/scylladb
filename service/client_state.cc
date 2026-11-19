/*
 * Copyright (C) 2016-present ScyllaDB
 *
 * Modified by ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 */

#include "client_state.hh"
#include "auth/authenticator.hh"
#include "auth/common.hh"
#include "auth/resource.hh"
#include "auth/service.hh"
#include "exceptions/exceptions.hh"
#include "db/system_keyspace.hh"
#include "db/schema_tables.hh"
#include "tracing/trace_keyspace_helper.hh"
#include "db/system_distributed_keyspace.hh"
#include "replica/database.hh"
#include "utils/overloaded_functor.hh"
#include <seastar/core/coroutine.hh>
#include "service/paxos/paxos_state.hh"
#include "service/qos/service_level_controller.hh"

thread_local api::timestamp_type service::client_state::_last_timestamp_micros = 0;

void service::client_state::set_login(auth::authenticated_user user) {
    _user = std::move(user);
}

future<> service::client_state::check_user_can_login() {
    if (auth::is_anonymous(*_user)) {
        co_return;
    }

    auto& role_manager = _auth_service->underlying_role_manager();

    const bool exists = co_await role_manager.exists(*_user->name);

    if (!exists) {
        throw exceptions::authentication_exception(
                format("User {} doesn't exist - create it with CREATE USER query first", *_user->name));
    }

    bool can_login = co_await role_manager.can_login(*_user->name);
    if (!can_login) {
        throw exceptions::authentication_exception(format("{} is not permitted to log in", *_user->name));
    }
}

void service::client_state::validate_login() const {
    if (!_user) {
        throw exceptions::unauthorized_exception("You have not logged in");
    }
}

void service::client_state::ensure_not_anonymous() const {
    if (_bypass_auth_checks) {
        return;
    }
    validate_login();
    if (auth::is_anonymous(*_user)) {
        throw exceptions::unauthorized_exception("You have to be logged in and not anonymous to perform this request");
    }
}

future<bool> service::client_state::has_superuser() const {
    if (_bypass_auth_checks) {
        co_return true;
    }
    if (!_user) {
        co_return false;
    }
    co_return co_await auth::has_superuser(*_auth_service, *_user);
}

future<> service::client_state::has_all_keyspaces_access(
                auth::permission p) const {
    if (_bypass_auth_checks) {
        co_return;
    }
    validate_login();

    auth::resource r{auth::resource_kind::data};
    co_return co_await ensure_has_permission({p, r});
}

future<> service::client_state::has_keyspace_access(const sstring& ks, auth::permission p) const {
    auth::resource r = auth::make_data_resource(ks);
    co_return co_await has_access(ks, p, r);
}

future<> service::client_state::has_functions_access(auth::permission p) const {
    auth::resource r = auth::make_functions_resource();
    co_return co_await ensure_has_permission({p, r});
}

future<> service::client_state::has_functions_access(const sstring& ks, auth::permission p) const {
    auth::resource r = auth::make_functions_resource(ks);
    co_return co_await has_access(ks, p, r);
}

future<> service::client_state::has_function_access(const sstring& ks, const sstring& function_signature, auth::permission p) const {
    auth::resource r = auth::make_functions_resource(ks, function_signature);
    co_return co_await has_access(ks, p, r);
}

future<> service::client_state::has_column_family_access(const sstring& ks,
                const sstring& cf, auth::permission p, auth::command_desc::type t, auth::permission_set additional_permissions) const {
    auto r = auth::make_data_resource(ks, cf);
    co_return co_await has_access(ks, p, r, t, additional_permissions);
}

future<> service::client_state::check_internal_table_permissions(std::string_view ks, std::string_view table_name,
                    auth::permission permission, const auth::resource& resource) const {
    // 1. CDC and $paxos tables are managed internally by Scylla. Users are prohibited
    //    from running ALTER or DROP commands on them.
    // 2. Non-superusers are not allowed to access $paxos tables, even if explicit
    //    permissions have been granted.
    // Note: This function is on a hot path; coroutines are avoided to reduce allocations.

    static constexpr auto forbidden_permissions = auth::permission_set::of<
                    auth::permission::ALTER, auth::permission::DROP>();

    if (forbidden_permissions.contains(permission)) {
        if (ks == db::system_distributed_keyspace::NAME
                && (table_name == db::system_distributed_keyspace::CDC_DESC_V2
                || table_name == db::system_distributed_keyspace::CDC_TIMESTAMPS)) {
            return make_exception_future(exceptions::unauthorized_exception(
                    format("Cannot {} {}", auth::permissions::to_string(permission), resource)));
        }
    }

    if (service::paxos::paxos_store::try_get_base_table(table_name)) {
        if (forbidden_permissions.contains(permission)) {
            return make_exception_future(exceptions::unauthorized_exception(
                    format("Cannot {} {}", auth::permissions::to_string(permission), resource)));
        }

        return _auth_service->underlying_role_manager().is_superuser(*_user->name)
            .then([permission, &resource](bool is_superuser) {
                return is_superuser
                    ? make_ready_future<>()
                    : make_exception_future(exceptions::unauthorized_exception(
                        format("Only superusers are allowed to {} {}",
                            auth::permissions::to_string(permission), resource)));
            });
    }

    return make_ready_future<>();
}

static const auto alteration_permissions = auth::permission_set::of<
        auth::permission::CREATE, auth::permission::ALTER, auth::permission::DROP>();

future<> service::client_state::check_access_rules(const sstring& ks, auth::permission permission,
                const auth::resource& resource, auth::command_desc::type type, auth::permission_set additional_permissions, bool rules_only) const {
    const bool alter_system_with_allowed_opts = (type == auth::command_desc::type::ALTER_SYSTEM_WITH_ALLOWED_OPTS);

    // we only care about schema modification.
    if (alteration_permissions.contains(permission)) {
        // prevent system keyspace modification
        auto name = ks;
        std::transform(name.begin(), name.end(), name.begin(), ::tolower);
        if (is_system_keyspace(name) && !alter_system_with_allowed_opts) {
            throw exceptions::unauthorized_exception(ks + " keyspace is not user-modifiable.");
        }

        //
        // we want to disallow dropping any contents of TRACING_KS and disallow dropping the `auth::meta::legacy::AUTH_KS`
        // keyspace.
        //

        const bool dropping_anything_in_tracing = (name == tracing::trace_keyspace_helper::KEYSPACE_NAME)
                && (permission == auth::permission::DROP);

        const bool dropping_auth_keyspace = (resource == auth::make_data_resource(auth::meta::legacy::AUTH_KS))
                && (permission == auth::permission::DROP);

        if (dropping_anything_in_tracing || dropping_auth_keyspace) {
            throw exceptions::unauthorized_exception(
                    format("Cannot {} {}", auth::permissions::to_string(permission), resource));
        }
    }

    static thread_local std::unordered_set<auth::resource> readable_system_resources = [] {
        std::unordered_set<auth::resource> tmp;
        for (auto cf : { db::system_keyspace::LOCAL, db::system_keyspace::PEERS, db::system_keyspace::ONE_ROW }) {
            tmp.insert(auth::make_data_resource(db::system_keyspace::NAME, cf));
        }
        for (const auto& cf : db::schema_tables::all_table_infos(db::schema_features::full())) {
            tmp.insert(auth::make_data_resource(db::schema_tables::NAME, cf.name));
        }
        return tmp;
    }();

    if (permission == auth::permission::SELECT && readable_system_resources.contains(resource)) {
        co_return;
    }
    if (alteration_permissions.contains(permission)) {
        if (auth::is_protected(*_auth_service, auth::command_desc{permission, resource, type})) {
            throw exceptions::unauthorized_exception(format("{} is protected", resource));
        }
    }

    if (resource.kind() == auth::resource_kind::data) {
        const auto resource_view = auth::data_resource_view(resource);
        if (resource_view.table()) {
            co_await check_internal_table_permissions(ks, *resource_view.table(), permission, resource);
        }
    }

    if (resource.kind() == auth::resource_kind::data
            && !(permission == auth::permission::SELECT || permission == auth::permission::DESCRIBE)
            && is_system_keyspace(ks)
            && _user
            && !auth::is_anonymous(*_user)
            && !co_await _auth_service->underlying_role_manager().is_superuser(*_user->name)) [[unlikely]] {
        throw exceptions::unauthorized_exception(
                ks + " can be granted only SELECT or DESCRIBE permissions to a non-superuser.");
    }

    if (rules_only) {
        co_return;
    }

    if (additional_permissions.mask() == 0) {
        co_return co_await ensure_has_permission(auth::command_desc{permission, resource, type});
    }
    additional_permissions.set(permission);
    co_return co_await ensure_has_permission<auth::command_desc_with_permission_set>({additional_permissions, resource});
}

future<> service::client_state::has_access(const sstring& ks, auth::permission permission, const auth::resource& resource,
                auth::command_desc::type type, auth::permission_set additional_permissions) const {
    if (ks.empty()) {
        throw exceptions::invalid_request_exception("You have not set a keyspace for this session");
    }
    if (_bypass_auth_checks) {
        co_return;
    }

    validate_login();

    // `additional_permissions` only ever widens a SELECT check with other read-authorizing
    // permissions (e.g. VECTOR_SEARCH_INDEXING/TEXT_SEARCH_INDEXING), never anything else.
    SCYLLA_ASSERT(additional_permissions.mask() == 0 || permission == auth::permission::SELECT);

    // System tables read by an external Vector Store engine.
    // A user holding VECTOR_SEARCH_INDEXING, TEXT_SEARCH_INDEXING or PATTERN_SEARCH_INDEXING may SELECT
    // from them without holding full SELECT, so those permissions also authorize the read.
    static const std::unordered_set<auth::resource> external_index_system_resources = {
        auth::make_data_resource(db::system_keyspace::NAME, db::system_keyspace::GROUP0_HISTORY),
        auth::make_data_resource(db::system_keyspace::NAME, db::system_keyspace::VERSIONS),
        auth::make_data_resource(db::system_keyspace::NAME, db::system_keyspace::CDC_STREAMS),
        auth::make_data_resource(db::system_keyspace::NAME, db::system_keyspace::CDC_TIMESTAMPS),
        auth::make_data_resource(db::system_keyspace::NAME, db::system_keyspace::TABLETS),
    };
    if (permission == auth::permission::SELECT && external_index_system_resources.contains(resource)) {
        additional_permissions.set(auth::permission::VECTOR_SEARCH_INDEXING);
        additional_permissions.set(auth::permission::TEXT_SEARCH_INDEXING);
        additional_permissions.set(auth::permission::PATTERN_SEARCH_INDEXING);
    }

    co_return co_await check_access_rules(ks, permission, resource, type, additional_permissions);
}

static bool intersects_permissions(const auth::permission_set& permissions, const auth::command_desc_with_permission_set& cmd) {
    return permissions.intersects(cmd.permission);
}

static bool intersects_permissions(const auth::permission_set& permissions, const auth::command_desc& cmd) {
    return permissions.contains(cmd.permission);
}

sstring service::client_state::generate_authorization_error_msg(const auth::command_desc& cmd) const {
    return format("User {} has no {} permission on {} or any of its parents",
            *_user,
            auth::permissions::to_string(cmd.permission),
            cmd.resource);
}

sstring service::client_state::generate_authorization_error_msg(const auth::command_desc_with_permission_set& cmd) const {
    auto permission = cmd.permission.begin();
    if (std::next(permission) == cmd.permission.end()) {
        return generate_authorization_error_msg(auth::command_desc{*permission, cmd.resource});
    }
    auto names = auth::permissions::to_strings(cmd.permission);
    std::vector<sstring> sorted_names(names.begin(), names.end());
    std::sort(sorted_names.begin(), sorted_names.end());
    sstring perm_names = fmt::format("{}", fmt::join(sorted_names, ", "));
    return format("User {} has none of the permissions ({}) on {} or any of its parents",
            *_user,
            perm_names,
            cmd.resource);
}

template <typename Cmd>
future<bool> service::client_state::check_has_permission(Cmd cmd) const {
    if (_bypass_auth_checks) {
        co_return true;
    }

    std::optional<auth::resource> parent_r = cmd.resource.parent();

    auth::permission_set set = co_await auth::get_permissions(*_auth_service, *_user, cmd.resource);
    if (intersects_permissions(set, cmd)) {
        co_return true;
    }
    if (parent_r) {
        co_return co_await check_has_permission<Cmd>({cmd.permission, *parent_r});
    }
    co_return false;
}
template future<bool> service::client_state::check_has_permission(auth::command_desc) const;
template future<bool> service::client_state::check_has_permission<auth::command_desc_with_permission_set>(auth::command_desc_with_permission_set) const;

template <typename Cmd>
future<> service::client_state::ensure_has_permission(Cmd cmd) const {
    return check_has_permission(cmd).then([this, cmd](bool ok) {
        if (!ok) {
            return make_exception_future<>(exceptions::unauthorized_exception(
                generate_authorization_error_msg(cmd)));
        }
        return make_ready_future<>();
    });
}
template future<> service::client_state::ensure_has_permission(auth::command_desc) const;
template future<> service::client_state::ensure_has_permission<auth::command_desc_with_permission_set>(auth::command_desc_with_permission_set) const;

future<> service::client_state::check_alter_rules(const sstring& ks, const auth::resource& resource, auth::command_desc::type type) const {
    if (ks.empty()) {
        throw exceptions::invalid_request_exception("You have not set a keyspace for this session");
    }
    if (_bypass_auth_checks) {
        co_return;
    }
    validate_login();
    co_await check_access_rules(ks, auth::permission::ALTER, resource, type, {}, true);
}

future<bool> service::client_state::check_has_config_permission(auth::permission p, const auth::resource& target, std::optional<std::string_view> option) const {
    if (_bypass_auth_checks) {
        co_return true;
    }
    validate_login();

    // Without authentication there are no roles to tell apart: every client may configure
    // the cluster and its topology.
    if (target.kind() == auth::resource_kind::cluster && !_auth_service->underlying_authenticator().require_authentication()) {
        co_return true;
    }

    for (std::optional<auth::resource> r = target.without_config_option(); r; r = auth::config_scope_parent(*r)) {
        if ((co_await auth::get_permissions(*_auth_service, *_user, *r)).contains(p)) {
            co_return true;
        }
        if (option && (co_await auth::get_permissions(*_auth_service, *_user, r->with_config_option(*option))).contains(p)) {
            co_return true;
        }
    }
    co_return false;
}

future<> service::client_state::ensure_has_config_permission(auth::permission p, const auth::resource& target, std::optional<std::string_view> option) const {
    if (co_await check_has_config_permission(p, target, option)) {
        co_return;
    }
    const auto unqualified = target.without_config_option();
    if (option) {
        throw exceptions::unauthorized_exception(seastar::format("User {} has no {} permission for cluster config option {} on {} or any broader scope",
                *_user, auth::permissions::to_string(p), *option, unqualified));
    }
    throw exceptions::unauthorized_exception(seastar::format("User {} has no {} permission on {} or any broader scope",
            *_user, auth::permissions::to_string(p), unqualified));
}

void service::client_state::set_keyspace(replica::database& db, std::string_view keyspace) {
    // Skip keyspace validation for non-authenticated users. Apparently, some client libraries
    // call set_keyspace() before calling login(), and we have to handle that.
    if (_user && !db.has_keyspace(keyspace)) {
        throw exceptions::keyspace_not_defined_exception(keyspace);
    }
    _keyspace = sstring(keyspace);
}

future<> service::client_state::ensure_exists(const auth::resource& r) const {
    return _auth_service->exists(r).then([&r](bool exists) {
        if (!exists) {
            return make_exception_future<>(exceptions::invalid_request_exception(format("{} doesn't exist.", r)));
        }

        return make_ready_future<>();
    });
}

void service::client_state::maybe_update_per_service_level_params() {
    if (_sl_controller && _user && _user->name) {
        auto slo_opt = _sl_controller->find_cached_effective_service_level(_user->name.value());
        if (!slo_opt) {
            return;
        }
        update_per_service_level_params(*slo_opt);
    }
}

void service::client_state::update_per_service_level_params(qos::service_level_options& slo) {
    auto slo_timeout_or = [&] (const lowres_clock::duration& default_timeout) {
        return std::visit(overloaded_functor{
            [&] (const qos::service_level_options::unset_marker&) -> lowres_clock::duration {
                return default_timeout;
            },
            [&] (const qos::service_level_options::delete_marker&) -> lowres_clock::duration {
                return default_timeout;
            },
            [&] (const lowres_clock::duration& d) -> lowres_clock::duration {
                return d;
            },
        }, slo.timeout);
    };

    _timeout_config.read_timeout = slo_timeout_or(_default_timeout_config.read_timeout);
    _timeout_config.write_timeout = slo_timeout_or(_default_timeout_config.write_timeout);
    _timeout_config.range_read_timeout = slo_timeout_or(_default_timeout_config.range_read_timeout);
    _timeout_config.counter_write_timeout = slo_timeout_or(_default_timeout_config.counter_write_timeout);
    _timeout_config.truncate_timeout = slo_timeout_or(_default_timeout_config.truncate_timeout);
    _timeout_config.cas_timeout = slo_timeout_or(_default_timeout_config.cas_timeout);
    _timeout_config.other_timeout = slo_timeout_or(_default_timeout_config.other_timeout);

    _workload_type = slo.workload;
}

future<> service::client_state::set_client_options(
        client_options_cache_type& keys_and_values_cache,
        const std::unordered_map<sstring, sstring>& client_options) {
    for (const auto& [key, value] : client_options) {
        auto cached_key = co_await keys_and_values_cache.get_or_load(key, [] (const client_options_cache_key_type&) {
            return make_ready_future<options_cache_value_type>(options_cache_value_type{});
        });
        auto cached_value = co_await keys_and_values_cache.get_or_load(value, [] (const client_options_cache_key_type&) {
            return make_ready_future<options_cache_value_type>(options_cache_value_type{});
        });
        _client_options.emplace_back(std::move(cached_key), std::move(cached_value));
    }
}

service::forwarded_client_state::forwarded_client_state(
    sstring keyspace,
    std::optional<sstring> username,
    ::timeout_config timeout_config,
    uint64_t protocol_extensions_mask,
    gms::inet_address remote_address,
    uint16_t remote_port)
    : keyspace(std::move(keyspace))
    , username(std::move(username))
    , timeout_config(std::move(timeout_config))
    , protocol_extensions_mask(protocol_extensions_mask)
    , remote_address(std::move(remote_address))
    , remote_port(remote_port)
{ }

service::forwarded_client_state::forwarded_client_state(const client_state& cs)
    : keyspace(cs.get_raw_keyspace())
    , username(cs.user() ? std::optional<sstring>{cs.user()->name} : std::nullopt)
    , timeout_config(cs.get_timeout_config())
    , protocol_extensions_mask(static_cast<uint64_t>(cs.get_protocol_extensions().mask()))
    , remote_address(cs.get_client_address())
    , remote_port(cs.get_client_port())
{ }

service::client_state::client_state(const client_state* cs,
        seastar::sharded<auth::service>* auth_service,
        seastar::sharded<qos::service_level_controller>* sl_controller,
        abort_source* as)
        : _keyspace(cs->_keyspace)
        , _user(cs->_user)
        , _auth_state(cs->_auth_state)
        , _user_connection(cs->_user_connection)
        , _is_internal(cs->_is_internal)
        , _bypass_auth_checks(cs->_bypass_auth_checks)
        , _remote_address(cs->_remote_address)
        , _auth_service(auth_service ? &auth_service->local() : nullptr)
        , _sl_controller(sl_controller ? &sl_controller->local() : nullptr)
        , _default_timeout_config(cs->_default_timeout_config)
        , _timeout_config(cs->_timeout_config)
        , _as(as)
        , _enabled_protocol_extensions(cs->_enabled_protocol_extensions)
        , _original_shard(cs->_original_shard)
{}

service::client_state::client_state(service::client_state::external_tag,
        auth::service& auth_service,
        qos::service_level_controller* sl_controller,
        timeout_config timeout_config,
        const socket_address& remote_address,
        bool bypass_auth_checks,
        abort_source* as)
        : _is_internal(false)
        , _bypass_auth_checks(bypass_auth_checks)
        , _remote_address(remote_address)
        , _auth_service(&auth_service)
        , _sl_controller(sl_controller)
        , _default_timeout_config(timeout_config)
        , _timeout_config(timeout_config)
        , _as(as) {
    if (!auth_service.underlying_authenticator().require_authentication()) {
        _user = auth::authenticated_user();
    }
}

service::client_state::client_state_for_another_shard service::client_state::move_to_other_shard() const {
    return client_state_for_another_shard(this,
        _auth_service ? &_auth_service->container() : nullptr,
        _sl_controller ? &_sl_controller->container() : nullptr);
}
