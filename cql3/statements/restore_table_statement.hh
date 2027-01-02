/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <memory>
#include <optional>

#include "cql3/cf_name.hh"
#include "cql3/statements/property_definitions.hh"
#include "cql3/statements/schema_altering_statement.hh"
#include "db/pitr/restore.hh"
#include "mutation/timestamp.hh"

namespace cql3 {

class query_processor;

namespace statements {

class restore_table_properties final : public property_definitions {
public:
    static constexpr auto KW_RESTORE_TIMESTAMP = "restore_timestamp";
    static constexpr auto KW_VIEWS = "views";
    static constexpr auto KW_INDEXES = "indexes";
    static constexpr auto KW_TYPES = "types";

    void validate() const;
    // nullopt if it isn't given.
    std::optional<api::timestamp_type> restore_timestamp() const;
    db::pitr::restored_names names() const;
};

/// RESTORE TABLE <new table> FROM TABLE <table>
///     [USING TIMESTAMP <microseconds>] [WITH <option> = <value> [AND ...]]
///
/// The options are:
///
/// * restore_timestamp = '<date>', instead of USING TIMESTAMP.
/// * views, indexes, types = {'<old name>': '<new name>', ...}: other names for
///   the materialized views, indexes and user-defined types that are restored
///   with the table, or null to not restore them. See db::pitr::restored_names.
///   Without a map, null is for all of them.
///
/// Creates the new table and starts to restore the data of the other table, at
/// the given time, into it. Doesn't wait for the restore to end.
class restore_table_statement final : public schema_altering_statement {
public:
    restore_table_statement(cf_name name, cf_name source, std::optional<sstring> timestamp, std::unique_ptr<restore_table_properties> properties);

    std::unique_ptr<prepared_statement> prepare(data_dictionary::database db, cql_stats& stats, const cql_config& cfg) override;
    future<> check_access(query_processor& qp, const service::client_state& state) const override;
    future<std::tuple<::shared_ptr<event_t>, cql3::cql_warnings_vec>> prepare_schema_mutations(query_processor& qp, service::query_state& state,
            const query_options& options, service::group0_batch& mc) const override;
    future<> grant_permissions_to_creator(const service::client_state& state, service::group0_batch& mc) const override;

protected:
    // execute() takes the guard, and may release it to plan the restore, which
    // reads the object storage, and then take it again.
    bool needs_guard(query_processor& qp, service::query_state& state) const override;
    future<::shared_ptr<messages::result_message>> execute(query_processor& qp, service::query_state& state, const query_options& options,
            std::optional<service::group0_guard> guard) const override;
    void prepare_keyspace(const service::client_state& state) override;

private:
    // nullopt if the statement has no time.
    std::optional<api::timestamp_type> restore_timestamp() const;

    cf_name _source;
    // The number in USING TIMESTAMP.
    std::optional<sstring> _timestamp;
    ::shared_ptr<const restore_table_properties> _properties;
    // Set only in a copy of the statement that execute() makes.
    std::optional<db::pitr::restore_plan> _plan;
};

}

}
