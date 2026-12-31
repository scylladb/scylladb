/*
 * Copyright (C) 2027-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <optional>
#include <vector>

#include <seastar/core/future.hh>

#include "locator/abstract_replication_strategy_fwd.hh"
#include "mutation/mutation.hh"
#include "mutation/timestamp.hh"
#include "schema/schema.hh"
#include "seastarx.hh"
#include "utils/chunked_vector.hh"

namespace cql3 {
class query_processor;
}

namespace data_dictionary {
class user_types_metadata;
}

/// The history of the schemas of the tables with continuous backup: the group0
/// table system.continuous_backup_schemas.
///
/// A restore creates a table with the schema that the source had at the
/// requested time. The columns may have changed since then, and the source may
/// have been dropped. So each group0 command that changes the schema of such a
/// table, or drops the table, also saves here the schema from before it. The
/// current schema of an existing table isn't here.
namespace db::pitr {

/// What a table was at some time.
struct table_definition {
    schema_ptr schema;
    // Its materialized views, also those of its indexes. They are only
    // descriptions: such a view can't be read or written.
    std::vector<view_ptr> views;
    // The replication of its keyspace.
    locator::replication_strategy_config_options replication;
};

/// Adds to the mutations of a group0 command, with this timestamp, one that
/// saves the current definition of the table, which the command is changing. It
/// is kept for `ttl` seconds.
future<> save_table_definition(cql3::query_processor& qp, const schema& s, int32_t ttl, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp);

/// The definition of the table with this name and ID at the time `t`. Returns
/// nullopt if it didn't change since then.
///
/// The user-defined types that the table uses are looked up by their names in
/// `types`. Throws exceptions::invalid_request_exception if there is no such
/// type.
future<std::optional<table_definition>> read_table_definition(cql3::query_processor& qp, const sstring& keyspace_name, const sstring& table_name,
        table_id table, api::timestamp_type t, const data_dictionary::user_types_metadata& types);

}
