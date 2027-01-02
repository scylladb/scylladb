/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

// Point-in-time recovery (PITR), also called continuous backup: what a table
// needs to have it, and where its backups go. See
// docs/dev/point-in-time-recovery.md.

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <seastar/core/future.hh>
#include <seastar/core/sstring.hh>

#include "mutation/mutation.hh"
#include "mutation/timestamp.hh"
#include "schema/schema_fwd.hh"
#include "seastarx.hh"
#include "utils/chunked_vector.hh"

namespace data_dictionary {
class database;
class keyspace_metadata;
}

namespace db {
class object_storage_endpoint_param;
}

namespace cql3 {
class query_processor;
namespace statements {
class property_definitions;
}
}

namespace service {
class client_state;
}

namespace db::pitr {

// Where continuous backups are stored: the cluster config option
// continuous_backup_location, a JSON object such as {"endpoint": "s3_main",
// "bucket": "backups", "prefix": "cluster1"}. `endpoint` is the name of an
// entry of object_storage_endpoints; `prefix` may be empty.
//
// Several clusters may have the same location, for example a new cluster that
// replaces one that was lost. So each has a directory of its own there, with
// the name of the cluster, the time when its location was first set, and a
// random number. It never changes: the cluster config option
// continuous_backup_directory. Everything is written only inside it. The
// functions that read where the backup is add it to `prefix`.
struct location {
    std::string endpoint;
    std::string bucket;
    std::string prefix;

    bool operator==(const location&) const = default;
};

// Parses the value of continuous_backup_location. Throws std::invalid_argument
// for anything but a JSON object with the string members endpoint and bucket
// (both non-empty) and, optionally, prefix, each given once.
location parse_location(std::string_view json);
// The stored form of a value parse_location() accepts: compact JSON with the
// members in a fixed order and an empty prefix left out.
std::string canonical_location_json(std::string_view json);

// Why no table of the keyspace `ks` can have PITR, or nullopt if its tables can.
std::optional<sstring> keyspace_unsupported_reason(const data_dictionary::keyspace_metadata& ks);

// Why a table cannot have PITR, or nullopt if it can. `ks` is the table's
// keyspace and `s` its schema; a table that is being created doesn't have to
// exist yet.
std::optional<sstring> unsupported_reason(const data_dictionary::keyspace_metadata& ks, const schema& s);

// A warning for a statement that sets continuous_backup_enabled = true at
// CLUSTER scope: which tables don't support PITR and so are skipped. Tables of
// internal keyspaces, and tables that serve another table (views, indexes, CDC
// logs and the state of lightweight transactions), are not mentioned. nullopt
// if there are none.
std::optional<sstring> skipped_tables_warning(const data_dictionary::database& db);
// The same, at KEYSPACE scope. `ks` is the keyspace as the statement leaves it,
// because the statement may also change what its tables support, and `tables`
// are its existing tables.
std::optional<sstring> skipped_tables_warning(const data_dictionary::keyspace_metadata& ks, const std::unordered_map<sstring, schema_ptr>& tables);

// Throws exceptions::configuration_exception if PITR cannot be enabled because
// continuous_backup_location is unset (`location_value` is its stored value, if
// any) or names an endpoint that is not in `endpoints`.
void check_location_for_enabling(const std::vector<db::object_storage_endpoint_param>& endpoints, const std::optional<sstring>& location_value);
// The same, for the values of continuous_backup_location and
// object_storage_endpoints that are stored now. A statement that enables PITR
// calls this, so it reads the schema tables rather than the cluster config
// cache, which a refresh updates only later.
future<> check_location_for_enabling(cql3::query_processor& qp);

// The place with this directory in `loc`.
location in_directory(location loc, std::string_view directory);

// Where the backup of this cluster is written now: its directory in
// continuous_backup_location, as both are stored now. nullopt if it isn't set.
future<std::optional<location>> read_location(cql3::query_processor& qp);
// The same, as JSON text, which is always the same for the same place.
future<std::optional<sstring>> read_location_text(cql3::query_processor& qp);
// What continuous_backup_location was when read_location_text() returned this.
sstring location_option_of(std::string_view location_text);
// The value of continuous_backup_location itself.
future<std::optional<location>> read_location_option(cql3::query_processor& qp);

// Adds to the mutations of a group0 command, which sets
// continuous_backup_location, one that sets continuous_backup_directory, unless
// it was already set.
future<> create_directory(cql3::query_processor& qp, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp);

// Throws exceptions::invalid_request_exception if continuous_backup_location
// cannot be set to `location_value`, which must be valid for parse_location(),
// or removed if it is nullopt. The reason may be that the location names an
// endpoint that is not in object_storage_endpoints as stored now, or that the
// location changes while continuous_backup_enabled is true anywhere: a backup
// that is split between two places can't be restored.
future<> check_new_location(cql3::query_processor& qp, const std::optional<sstring>& location_value);
// Should be called before a statement sets continuous_backup_location to
// `location_value`, or removes it, and before it takes the group0 guard, because
// it may take seconds. If the location changes, asks all the nodes to upload to
// the old one what they didn't upload yet: later they would upload it to the new
// one, where a restore from the old one doesn't look. Returns a warning if some of
// them didn't, for example because the old location doesn't work.
future<std::optional<sstring>> upload_to_old_location(cql3::query_processor& qp, const std::optional<sstring>& location_value);
// Throws exceptions::invalid_request_exception if object_storage_endpoints
// cannot be set to `endpoints_value`, or removed if it is nullopt, because
// continuous_backup_location is set and the new list doesn't have its endpoint.
future<> check_new_endpoints(cql3::query_processor& qp, const std::optional<sstring>& endpoints_value);

// Throws exceptions::configuration_exception if
// continuous_backup_enabled = true cannot be set at TABLE scope for the table
// `s` of the keyspace `ks`: the table is not supported (see
// unsupported_reason()) or the location check above fails. A KEYSPACE or
// CLUSTER scope value only gets the location check, and applies to the tables
// that support PITR.
future<> check_allowed_on(cql3::query_processor& qp, const data_dictionary::keyspace_metadata& ks, const schema& s);

// Throws exceptions::invalid_request_exception if ALTER KEYSPACE cannot change
// the keyspace `old_ks` to `new_ks`, because one of its tables has PITR, and
// can't have it after the change.
future<> check_new_keyspace(cql3::query_processor& qp, const data_dictionary::keyspace_metadata& old_ks, const data_dictionary::keyspace_metadata& new_ks);

// Throws exceptions::unauthorized_exception if the properties of a CREATE or
// ALTER statement of a table or a keyspace enable PITR or set its retention,
// and the user doesn't have the MODIFY permission on ALL OBJECT STORAGE. This
// is in addition to the permission that the statement itself needs, so that a
// user can be allowed to change a table but not to back it up. Disabling PITR,
// or removing an option, needs no additional permission.
future<> check_permission(const service::client_state& state, const cql3::statements::property_definitions& props);

// A warning if config updates, as cluster_config_props::config_updates() returns
// them, set for a keyspace or a table a longer retention than the cluster has.
// All the tables share the same archived commitlog, which is kept only for the
// cluster's retention. nullopt if they don't.
future<std::optional<sstring>> long_retention_warning(cql3::query_processor& qp, const std::map<sstring, std::optional<sstring>>& updates);

// A table's PITR settings, resolved from the TABLE, KEYSPACE and CLUSTER scopes
// (the narrowest scope that sets an option wins). But the retention is not more
// than that of the cluster, which may have been made shorter later.
struct table_settings {
    // continuous_backup_enabled is true and the table supports PITR (see
    // unsupported_reason()).
    bool enabled;
    int64_t retention_seconds;
};

// The settings of the table `s` of the keyspace `ks`, as stored now: like
// check_location_for_enabling(qp), this reads the schema tables, so it sees a
// change that this node has applied even before the cluster config cache is
// refreshed.
future<table_settings> read_table_settings(cql3::query_processor& qp, const data_dictionary::keyspace_metadata& ks, const schema& s);

// The value that config updates, as cluster_config_props::config_updates()
// returns them, set continuous_backup_enabled to. nullopt if they don't set it,
// or remove it.
template <typename Updates>
std::optional<bool> new_enabled_value(const Updates& updates) {
    for (const auto& [name, value] : updates) {
        if (name == "continuous_backup_enabled" && value) {
            return *value == "true";
        }
    }
    return std::nullopt;
}

template <typename Updates>
bool enables_continuous_backup(const Updates& updates) {
    return new_enabled_value(updates).value_or(false);
}

}
