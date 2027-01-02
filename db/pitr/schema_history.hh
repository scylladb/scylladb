/*
 * Copyright (C) 2027-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <optional>
#include <utility>
#include <vector>

#include <seastar/core/future.hh>

#include "bytes.hh"
#include "locator/abstract_replication_strategy_fwd.hh"
#include "mutation/mutation.hh"
#include "mutation/timestamp.hh"
#include "schema/schema.hh"
#include "seastarx.hh"
#include "types/user.hh"
#include "utils/chunked_vector.hh"

namespace cql3 {
class query_processor;
}

namespace data_dictionary {
class database;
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

/// The definition of a user-defined type. Each field has a name and a type, as in
/// CQL. The type can be of another user-defined type.
struct type_definition {
    sstring name;
    std::vector<std::pair<sstring, sstring>> fields;
};

type_definition describe_type(const user_type_impl& type);

/// What a table was at some time, as it is saved. A table with the same
/// definition can be created in another keyspace, where its user-defined types
/// are others, so its schema doesn't have them yet.
struct saved_table_definition {
    bytes schema;
    std::vector<bytes> views;
    // The types that the table used, also those that other types used. They
    // may have got more fields after the last change of the table.
    std::vector<type_definition> types;
    locator::replication_strategy_config_options replication;
    // When it was changed. Unset for the current definition of a table.
    api::timestamp_type until = api::max_timestamp;
};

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

/// Whether the command already has this mutation. A command can change several
/// things that are in the definition, such as a table and the view of its index.
bool is_table_definition_saved(const schema& s, const utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp);

/// The current definition of the table, which must exist.
future<saved_table_definition> current_table_definition(data_dictionary::database db, const schema& s);

/// The definition of the table with this name and ID at the time `t`. Returns
/// nullopt if it didn't change since then.
future<std::optional<saved_table_definition>> read_table_definition(cql3::query_processor& qp, const sstring& keyspace_name, const sstring& table_name,
        table_id table, api::timestamp_type t);

/// Makes the schemas of a saved definition. They still have the keyspace, name
/// and ID of the table that was saved. But they use the user-defined types that
/// have the same names in `types`, which must have all of them.
future<table_definition> load_table_definition(data_dictionary::database db, const saved_table_definition& saved, const data_dictionary::user_types_metadata& types);

/// The types with these definitions, in a keyspace with this name, each after
/// those that it uses.
future<std::vector<user_type>> build_types(const sstring& keyspace_name, const std::vector<type_definition>& types);

/// The schema that a dropped table had when it was dropped, or null if it isn't
/// known.
future<schema_ptr> read_dropped_schema(cql3::query_processor& qp, table_id table);

/// All the schemas that this table has, or had while it had continuous backup,
/// as far as they are known.
future<std::vector<schema_ptr>> read_all_schemas(cql3::query_processor& qp, table_id table);

/// Saves views, and loads them again, in the same way.
future<std::vector<bytes>> serialize_views(std::vector<view_ptr> views);
future<std::vector<view_ptr>> load_views(data_dictionary::database db, const std::vector<bytes>& serialized, const data_dictionary::user_types_metadata& types);

}
