/*
 * Copyright (C) 2021-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
#include <string_view>
#include <vector>
#include <seastar/core/shared_ptr.hh>
#include "seastarx.hh"
#include "schema/schema_fwd.hh"

namespace replica {
class database; // For transition; remove
}

class schema;
using schema_ptr = lw_shared_ptr<const schema>;
class view_ptr;

namespace db {
class config;
class extensions;
namespace functions {
class function_name;
class function;
}
}

namespace secondary_index {
class secondary_index_manager;
}

namespace gms {
class feature_service;
}

namespace locator {
class abstract_replication_strategy;
}

// Classes representing the overall schema, but without access to data.
// Useful on the coordinator side (where access to data is via storage_proxy).
//
// Everything here is type-erased to reduce dependencies. No references are
// kept, so lower-level objects like keyspaces and tables must not be held
// across continuations.
namespace data_dictionary {

// Used to forward all operations to the underlying backing store.
class impl;

class user_types_metadata;
class keyspace_metadata;
class keyspace;
class snapshot;

class no_such_keyspace : public std::runtime_error {
public:
    no_such_keyspace(std::string_view ks_name);
};

class no_such_column_family : public std::runtime_error {
public:
    no_such_column_family(const table_id& uuid);
    no_such_column_family(std::string_view ks_name, std::string_view cf_name);
    no_such_column_family(std::string_view ks_name, const table_id& uuid);
};

// Thrown by a snapshot when something it is asked about changed after the
// snapshot was taken. The operation using the snapshot can start over with a
// new one.
class schema_changed_since_snapshot : public std::runtime_error {
public:
    // what: the object that changed, e.g. "table ks.t".
    explicit schema_changed_since_snapshot(std::string_view what);
};

class table {
    const impl* _ops;
    const void* _table;
private:
    friend class impl;
    table(const impl* ops, const void* table);
public:
    schema_ptr schema() const;
    // The keyspace this table belongs to, through a link rather than a lookup by name.
    // Empty once the table is dropped: it stays reachable through its schema for a while,
    // its keyspace may not.
    std::optional<class keyspace> keyspace() const;
    // Whether this table keeps its data in tablets. Answered from the table's own
    // replication, which while its keyspace migrates from vnodes to tablets can
    // differ from what the keyspace says.
    bool uses_tablets() const;
    const std::vector<view_ptr>& views() const;
    const secondary_index::secondary_index_manager& get_index_manager() const;
    db_clock::time_point get_truncation_time() const;
};

class keyspace {
    const impl* _ops;
    const void* _keyspace;
private:
    friend class impl;
    keyspace(const impl* ops, const void* keyspace);
public:
    bool is_internal() const;
    bool uses_tablets() const;
    lw_shared_ptr<keyspace_metadata> metadata() const;
    const user_types_metadata& user_types() const;
    const locator::abstract_replication_strategy& get_replication_strategy() const;
};

class database {
    const impl* _ops;
    const void* _database;
private:
    friend class impl;
    database(const impl* ops, const void* database);
public:
    const table_schema_version& get_version() const;
    keyspace find_keyspace(std::string_view name) const;
    std::optional<keyspace> try_find_keyspace(std::string_view name) const;
    bool has_keyspace(std::string_view name) const;  // throws no_keyspace
    std::vector<keyspace> get_keyspaces() const;
    std::vector<sstring> get_user_keyspaces() const;
    std::vector<sstring> get_all_keyspaces() const;
    std::vector<table> get_tables() const;
    table find_table(std::string_view ks, std::string_view table) const;  // throws no_such_column_family
    table find_column_family(table_id uuid) const;  // throws no_such_column_family
    schema_ptr find_schema(std::string_view ks, std::string_view table) const;  // throws no_such_column_family
    schema_ptr find_schema(table_id uuid) const;  // throws no_such_column_family
    table find_column_family(schema_ptr s) const;
    bool has_schema(std::string_view ks_name, std::string_view cf_name) const;
    std::optional<table> try_find_table(std::string_view ks, std::string_view table) const;
    std::optional<table> try_find_table(table_id id) const;
    const db::config& get_config() const;
    std::set<sstring> existing_index_names(std::string_view ks_name, std::string_view cf_to_exclude = sstring()) const;
    schema_ptr find_indexed_table(std::string_view ks_name, std::string_view index_name) const;
    sstring get_available_index_name(std::string_view ks_name, std::string_view table_name,
                                               std::optional<sstring> index_name_root) const;
    schema_ptr get_cdc_base_table(std::string_view ks_name, std::string_view table_name) const;
    schema_ptr get_cdc_base_table(const schema&) const;
    const db::extensions& extensions() const;
    const gms::feature_service& features() const;
    replica::database& real_database() const; // For transition; remove
    replica::database* real_database_ptr() const;
    // See class snapshot.
    snapshot take_snapshot() const;
    // All overloads of the functions and aggregates (native or user-defined)
    // with this name.
    std::vector<seastar::shared_ptr<db::functions::function>> find_functions(const db::functions::function_name& name) const;
};

// The schema as it was when the snapshot was taken, for operations that yield
// while reading it (e.g. preparing a large batch). Nothing is copied: the
// snapshot reads the live schema and throws schema_changed_since_snapshot when
// the keyspace or table it reads changed after the snapshot was taken (or, for
// a lookup that finds nothing, when the set it searched changed). Changes to
// other keyspaces and tables don't affect it. The same holds for user
// functions and aggregates, tracked by name.
//
// As with the live database, handles obtained from the snapshot must not be
// held across a yield; look them up again. Data that belongs to the node rather
// than to the schema (config, features, truncation times, real_database()) is
// not checked.
//
// Backends that don't support change tracking return the live database.
class snapshot {
    std::unique_ptr<impl> _impl;
    database _database;
public:
    snapshot(std::unique_ptr<impl> impl, database live_database);
    snapshot(snapshot&&) noexcept;
    snapshot& operator=(snapshot&&) noexcept;
    ~snapshot();
    // Valid as long as the snapshot is.
    database get() const noexcept {
        return _database;
    }
    // Throws schema_changed_since_snapshot if anything read through the
    // snapshot so far changed after it was taken. Call it right before
    // publishing a result derived from the snapshot.
    void validate() const;
};

}
