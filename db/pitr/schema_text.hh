/*
 * Copyright (C) 2027-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <map>
#include <optional>
#include <vector>

#include <seastar/core/sstring.hh>

#include "db/pitr/schema_history.hh"
#include "seastarx.hh"
#include "utils/rjson.hh"

/// The definition of a table as text. This is how it is saved in the object
/// storage, so that the backup can be restored by another cluster, which may run
/// another version, and can also be read by people and by other tools. Like other
/// backups of Scylla, this has CQL statements. But CQL can't create the indexes
/// of an Alternator table, so they are described as in the DynamoDB API.
namespace db::pitr {

struct definition_statements {
    // CREATE TYPE, for the user-defined types that the table uses, each after
    // those that it uses itself.
    std::vector<sstring> types;
    // CREATE TABLE, with the table's ID, and ALTER TABLE for dropped columns. An
    // Alternator table may have a name that CQL refuses, so this tells which
    // columns and properties it has, but CQL can't always execute it.
    sstring table;
    // CREATE INDEX.
    std::vector<sstring> indexes;
    // CREATE MATERIALIZED VIEW.
    std::vector<sstring> views;
    // The indexes of an Alternator table, as alternator::describe_indexes()
    // returns them. They aren't in `indexes` and `views`. Unset for other tables.
    std::optional<rjson::value> alternator_indexes;
    // The tags of the table, which Alternator needs. They aren't in `table`,
    // because a restore copies only some of them. What CQL sets in them, such as
    // a TTL column, is there too.
    std::map<sstring, sstring> tags;
};

/// `types` are all the types that the table uses, each after those that it uses
/// itself, as build_types() returns them.
definition_statements to_statements(const table_definition& definition, const std::vector<user_type>& types);

}
