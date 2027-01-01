/*
 * Copyright (C) 2027-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <optional>
#include <span>
#include <string>
#include <string_view>

#include "db/pitr/backup_period.hh"
#include "db/pitr/pitr.hh"
#include "db/pitr/schema_text.hh"
#include "db_clock.hh"
#include "mutation/timestamp.hh"
#include "schema/schema_fwd.hh"
#include "seastarx.hh"

/// The history of the tables with continuous backup, as it is saved in the
/// object storage, next to their data: what each table was, and when it was
/// backed up. Without it, a cluster that is lost takes this knowledge with it,
/// and the data in the object storage can't be restored.
///
/// These are the objects, all of them small and in JSON, and their names after
/// the prefix of continuous_backup_location:
///
/// * keyspaces/{keyspace}_{hash}: how to create the keyspace, as it is now.
/// * schemas/{keyspace}/{table}/{table ID}/{since}: the definition that the table
///   had from this time until the next one.
/// * tables/{keyspace}/{table}/{table ID}_{version}: the periods in which the
///   table was backed up.
///
/// Until when all this is complete is in the object of the node that wrote it: see
/// archiver::set_history_until().
///
/// This file has the names and the contents of the objects, and
/// history_uploader.hh is about writing them.
namespace db::pitr {

/// What the keys of the definitions of all the keyspaces begin with.
std::string keyspace_object_prefix(const location& loc);
/// The key has a hash of the statement that creates the keyspace, so listing the
/// names is enough to know if it changed.
struct keyspace_object_name {
    sstring keyspace_name;
    sstring hash;

    static keyspace_object_name of(const sstring& keyspace_name, std::string_view create_statement);
    /// For what is after keyspace_object_prefix(). Returns nullopt if this isn't
    /// such a name.
    static std::optional<keyspace_object_name> parse(std::string_view name);
};
std::string keyspace_object_key(const location& loc, const keyspace_object_name& name);

/// The key of the definition that the table had since this time. Such an object is
/// written once, and never changes.
std::string definition_object_key(const location& loc, const table_key& table, api::timestamp_type since);

/// What the keys of the objects with the periods of all the tables begin with.
std::string periods_object_prefix(const location& loc);
/// The key of the periods of the table. `version` is the time of the last change.
/// Each change writes a new object, and the one with the latest version counts. So
/// if a node that was the group0 leader is slow, what it writes doesn't replace
/// what the new leader already wrote.
std::string periods_object_key(const location& loc, const table_key& table, api::timestamp_type version);
/// Such a version, from the end of the key. Returns nullopt if it isn't one.
std::optional<api::timestamp_type> parse_time(std::string_view s);

/// The contents of these objects. `now` is for choosing the last definition of a
/// keyspace, if an older one wasn't deleted.
std::string keyspace_object(std::string_view create_statement, db_clock::time_point now);
std::string definition_object(const table_key& table, api::timestamp_type since, const definition_statements& definition);
/// `now` is for the periods that are to be forgotten after some time.
std::string periods_object(const table_key& table, std::span<const backup_period> periods, db_clock::time_point now);

}
