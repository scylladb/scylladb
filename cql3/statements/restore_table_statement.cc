/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "cql3/statements/restore_table_statement.hh"

#include <charconv>
#include <ranges>

#include <fmt/format.h>
#include <seastar/core/coroutine.hh>

#include "auth/resource.hh"
#include "auth/service.hh"
#include "cql3/query_processor.hh"
#include "cql3/statements/create_table_statement.hh"
#include "cql3/statements/prepared_statement.hh"
#include "db/pitr/restore.hh"
#include "exceptions/exceptions.hh"
#include "service/client_state.hh"
#include "service/raft/raft_group0_client.hh"
#include "transport/event.hh"
#include "types/types.hh"

namespace cql3 {

namespace statements {

void restore_table_properties::validate() const {
    property_definitions::validate({KW_RESTORE_TIMESTAMP, KW_VIEWS, KW_INDEXES, KW_TYPES});
}

std::optional<api::timestamp_type> restore_table_properties::restore_timestamp() const {
    const auto value = get(KW_RESTORE_TIMESTAMP);
    if (!value) {
        return std::nullopt;
    }
    if (is_null_keyword(KW_RESTORE_TIMESTAMP)) {
        throw exceptions::invalid_request_exception(fmt::format(
                "{} can't be null. Without it, the table is restored to the latest possible time", KW_RESTORE_TIMESTAMP));
    }
    const auto text = property_definitions::value_as_string(KW_RESTORE_TIMESTAMP, *value);
    if (text.empty()) {
        throw exceptions::invalid_request_exception(fmt::format("Invalid {}: it is empty", KW_RESTORE_TIMESTAMP));
    }
    // CQL would take the number as milliseconds, but write timestamps are in
    // microseconds. Avoid the confusion.
    const auto digits = std::string_view(text).substr(text.starts_with('-') ? 1 : 0);
    if (!digits.empty() && digits.find_first_not_of("0123456789") == std::string_view::npos) {
        throw exceptions::invalid_request_exception(fmt::format("Invalid {}: it can't be a number. Use a string with a date and a time, "
                "or USING TIMESTAMP with a write timestamp in microseconds", KW_RESTORE_TIMESTAMP));
    }
    try {
        const auto time = value_cast<db_clock::time_point>(timestamp_type->deserialize(timestamp_type->from_string(text)));
        return std::chrono::duration_cast<std::chrono::microseconds>(time.time_since_epoch()).count();
    } catch (const marshal_exception& e) {
        throw exceptions::invalid_request_exception(fmt::format("Invalid {}: {}", KW_RESTORE_TIMESTAMP, e.what()));
    }
}

db::pitr::restored_names restore_table_properties::names() const {
    const auto get_names = [&] (const char* property) {
        db::pitr::restored_names::map ret;
        if (is_null_keyword(property)) {
            ret.emplace("*", std::nullopt);
            return ret;
        }
        for (auto& [name, new_name] : get_map(property).value_or(map_type())) {
            // The parser gives us the same text for null and for 'null'. This
            // is not a problem: null is a reserved word, so nobody is likely
            // to want this name.
            ret.emplace(name, new_name == "null" ? std::nullopt : std::optional(new_name));
        }
        return ret;
    };
    return {.types = get_names(KW_TYPES), .indexes = get_names(KW_INDEXES), .views = get_names(KW_VIEWS)};
}

restore_table_statement::restore_table_statement(cf_name name, cf_name source, std::optional<sstring> timestamp,
        std::unique_ptr<restore_table_properties> properties)
    : schema_altering_statement(std::move(name))
    , _source(std::move(source))
    , _timestamp(std::move(timestamp))
    , _properties(::make_shared<restore_table_properties>(std::move(*properties)))
{
}

std::optional<api::timestamp_type> restore_table_statement::restore_timestamp() const {
    const auto property = _properties->restore_timestamp();
    if (!_timestamp) {
        return property;
    }
    if (property) {
        throw exceptions::invalid_request_exception(fmt::format("RESTORE TABLE can't have both USING TIMESTAMP and {}",
                restore_table_properties::KW_RESTORE_TIMESTAMP));
    }
    api::timestamp_type timestamp;
    const auto end = _timestamp->data() + _timestamp->size();
    if (const auto [ptr, ec] = std::from_chars(_timestamp->data(), end, timestamp); ec != std::errc() || ptr != end) {
        throw exceptions::invalid_request_exception(fmt::format("Invalid USING TIMESTAMP: {}", *_timestamp));
    }
    return timestamp;
}

void restore_table_statement::prepare_keyspace(const service::client_state& state) {
    schema_altering_statement::prepare_keyspace(state);
    if (!_source.has_keyspace()) {
        _source.set_keyspace(state.get_keyspace(), true);
    }
}

std::unique_ptr<prepared_statement> restore_table_statement::prepare(data_dictionary::database db, cql_stats& stats, const cql_config& cfg) {
    validate_new_table_name(column_family());
    _properties->validate();
    // Check that they are valid.
    restore_timestamp();
    _properties->names();
    return std::make_unique<prepared_statement>(audit_info(), ::make_shared<restore_table_statement>(*this));
}

future<> restore_table_statement::check_access(query_processor& qp, const service::client_state& state) const {
    co_await state.has_keyspace_access(keyspace(), auth::permission::CREATE);
    // There is no check of the permissions on the source table: whoever may
    // read the object storage may read all the backups in it.
    co_await state.ensure_has_permission(auth::command_desc(auth::permission::SELECT, auth::root_object_storage_resource()));
}

future<> restore_table_statement::grant_permissions_to_creator(const service::client_state& state, service::group0_batch& mc) const {
    try {
        co_await auth::grant_applicable_permissions(*state.get_auth_service(), *state.user(),
                auth::make_data_resource(keyspace(), column_family()), mc);
    } catch (const auth::unsupported_authorization_operation&) {
        // Nothing.
    }
}

bool restore_table_statement::needs_guard(query_processor&, service::query_state&) const {
    return false;
}

future<::shared_ptr<messages::result_message>> restore_table_statement::execute(query_processor& qp, service::query_state& state,
        const query_options& options, std::optional<service::group0_guard>) const {
    abort_source never;
    auto* as = state.get_client_state().get_abort_source_ptr();
    auto statement = ::make_shared<restore_table_statement>(*this);
    for (int attempt = 1; ; ++attempt) {
        try {
            // This also moves us to shard 0.
            co_return co_await qp.execute_with_guard([&qp, statement] (service::query_state& state, ::shared_ptr<cql_statement>, const query_options& options,
                    std::optional<service::group0_guard> guard) {
                return statement->schema_altering_statement::execute(qp, state, options, std::move(guard));
            }, statement, state, options);
        } catch (const db::pitr::restore_plan_needed&) {
            if (attempt == 10) {
                throw;
            }
        }
        statement->_plan = co_await db::pitr::plan_restore(qp, _source.get_keyspace(), _source.get_column_family(), restore_timestamp(), as ? *as : never);
    }
}

future<std::tuple<::shared_ptr<schema_altering_statement::event_t>, cql3::cql_warnings_vec>> restore_table_statement::prepare_schema_mutations(
        query_processor& qp, service::query_state&, const query_options&, service::group0_batch& mc) const {
    const auto restore = co_await db::pitr::start_restore(qp, _source.get_keyspace(), _source.get_column_family(),
            keyspace(), column_family(), _plan, mc, nullptr, _properties->names());
    co_return std::make_tuple(
            ::make_shared<event_t>(event_t::change_type::CREATED, event_t::target_type::TABLE, keyspace(), column_family()),
            restore.warnings.empty() ? cql3::cql_warnings_vec() : cql3::cql_warnings_vec(std::from_range, std::views::split(restore.warnings, '\n')
                    | std::views::transform([] (auto&& line) { return sstring(line.begin(), line.end()); })));
}

}

}
