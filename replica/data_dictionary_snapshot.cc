/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <unordered_set>

#include "replica/data_dictionary_impl.hh"
#include "cql3/functions/functions.hh"

namespace replica {

namespace {

// A data_dictionary::snapshot over a replica::database. Reads go to the live
// database; each one first checks that what it reads (a keyspace, a table, or
// for a failed lookup the set it searched) hasn't changed since the snapshot
// was taken, comparing its schema change generation with the snapshot's.
//
// An object created after the snapshot carries a later generation, so it
// counts as changed; one dropped after the snapshot is no longer found, and
// its removal advanced the generation of the set it was in.
class data_dictionary_snapshot_impl final : public data_dictionary_impl {
    const database& _db;
    const schema_change_generation _generation;
    // What was read so far, rechecked by validate_snapshot().
    mutable std::unordered_set<table_id> _tables;
    mutable std::unordered_set<sstring> _keyspaces;
    mutable std::unordered_set<sstring> _keyspace_user_type_sets;
    mutable std::unordered_set<sstring> _keyspace_table_sets;
    mutable std::unordered_set<db::functions::function_name> _function_names;
    mutable bool _depends_on_keyspace_set = false;
    mutable bool _depends_on_table_set = false;
    mutable bool _depends_on_everything = false;
public:
    explicit data_dictionary_snapshot_impl(const database& db)
            : _db(db)
            , _generation(current_schema_change_generation()) {
    }
private:
    // describe() is called only on failure, to name the object that changed.
    template <typename Describe>
    void check_unchanged(schema_change_generation generation, Describe describe) const {
        if (generation > _generation) [[unlikely]] {
            throw data_dictionary::schema_changed_since_snapshot(describe());
        }
    }
    void check_table(const table& t) const {
        check_unchanged(t.get_schema_change_generation(), [&] {
            return fmt::format("table {}.{}", t.schema()->ks_name(), t.schema()->cf_name());
        });
    }
    void check_keyspace(const keyspace& ks) const {
        check_unchanged(ks.get_schema_change_generation(), [&] {
            return fmt::format("keyspace {}", ks.metadata()->name());
        });
    }
    void check_keyspace_user_types(const keyspace& ks) const {
        check_unchanged(ks.get_user_types_change_generation(), [&] {
            return fmt::format("user types of keyspace {}", ks.metadata()->name());
        });
    }
    void check_keyspace_tables(const keyspace& ks) const {
        check_unchanged(ks.get_tables_change_generation(), [&] {
            return fmt::format("tables of keyspace {}", ks.metadata()->name());
        });
    }
    void check_keyspace_set() const {
        check_unchanged(_db.get_keyspaces_change_generation(), [] {
            return sstring("the set of keyspaces");
        });
    }
    void check_table_set() const {
        check_unchanged(_db.get_tables_metadata().get_tables_change_generation(), [] {
            return sstring("the set of tables");
        });
    }
    void check_function_name(const db::functions::function_name& name) const {
        check_unchanged(cql3::functions::instance().get_change_generation(name), [&] {
            return fmt::format("functions named {}", name);
        });
    }
    void check_everything() const {
        // Coarse: also advances when objects for a pending change are built.
        if (current_schema_change_generation() != _generation) {
            throw data_dictionary::schema_changed_since_snapshot("the database");
        }
    }
    const keyspace* find_keyspace(std::string_view name) const {
        auto& keyspaces = _db.get_keyspaces();
        auto it = keyspaces.find(name);
        return it != keyspaces.end() ? it->second.get() : nullptr;
    }

    void note_table(const table& t) const {
        check_table(t);
        _tables.insert(t.schema()->id());
    }
    void note_keyspace(const keyspace& ks) const {
        check_keyspace(ks);
        _keyspaces.insert(ks.metadata()->name());
    }
    void note_keyspace_user_types(const keyspace& ks) const {
        check_keyspace_user_types(ks);
        _keyspace_user_type_sets.insert(ks.metadata()->name());
    }
    void note_keyspace_tables(const keyspace& ks) const {
        check_keyspace_tables(ks);
        _keyspace_table_sets.insert(ks.metadata()->name());
    }
    void note_keyspace_set() const {
        check_keyspace_set();
        _depends_on_keyspace_set = true;
    }
    void note_table_set() const {
        check_table_set();
        _depends_on_table_set = true;
    }
    void note_everything() const {
        check_everything();
        _depends_on_everything = true;
    }
    // For reads that look at all tables of a keyspace by name.
    void note_keyspace_tables(std::string_view ks_name) const {
        if (auto* ks = find_keyspace(ks_name)) {
            note_keyspace_tables(*ks);
        } else {
            note_keyspace_set();
        }
    }
public:
    virtual const table_schema_version& get_version(data_dictionary::database db) const override {
        note_everything();
        return data_dictionary_impl::get_version(db);
    }
    virtual std::optional<data_dictionary::keyspace> try_find_keyspace(data_dictionary::database db, std::string_view name) const override {
        if (auto* ks = find_keyspace(name)) {
            note_keyspace(*ks);
            return wrap(*ks);
        }
        note_keyspace_set();
        return std::nullopt;
    }
    virtual std::vector<data_dictionary::keyspace> get_keyspaces(data_dictionary::database db) const override {
        note_keyspace_set();
        return data_dictionary_impl::get_keyspaces(db);
    }
    virtual std::vector<sstring> get_user_keyspaces(data_dictionary::database db) const override {
        note_keyspace_set();
        return data_dictionary_impl::get_user_keyspaces(db);
    }
    virtual std::vector<sstring> get_all_keyspaces(data_dictionary::database db) const override {
        note_keyspace_set();
        return data_dictionary_impl::get_all_keyspaces(db);
    }
    virtual std::vector<data_dictionary::table> get_tables(data_dictionary::database db) const override {
        note_table_set();
        return data_dictionary_impl::get_tables(db);
    }
    virtual std::optional<data_dictionary::table> try_find_table(data_dictionary::database db, std::string_view ks_name, std::string_view table_name) const override {
        auto& tables = _db.get_tables_metadata();
        if (auto id = tables.get_table_id_if_exists({ks_name, table_name})) {
            auto& t = tables.get_table(id);
            note_table(t);
            return wrap(t);
        }
        note_keyspace_tables(ks_name);
        return std::nullopt;
    }
    virtual std::optional<data_dictionary::table> try_find_table(data_dictionary::database db, table_id id) const override {
        if (auto t = _db.get_tables_metadata().get_table_if_exists(id)) {
            note_table(*t);
            return wrap(*t);
        }
        note_table_set();
        return std::nullopt;
    }
    virtual const secondary_index::secondary_index_manager& get_index_manager(data_dictionary::table t) const override {
        note_table(unwrap(t));
        return data_dictionary_impl::get_index_manager(t);
    }
    virtual schema_ptr get_table_schema(data_dictionary::table t) const override {
        note_table(unwrap(t));
        return data_dictionary_impl::get_table_schema(t);
    }
    virtual std::optional<data_dictionary::keyspace> get_table_keyspace(data_dictionary::table t) const override {
        note_table(unwrap(t));
        return data_dictionary_impl::get_table_keyspace(t);
    }
    virtual bool get_table_uses_tablets(data_dictionary::table t) const override {
        note_table(unwrap(t));
        return data_dictionary_impl::get_table_uses_tablets(t);
    }
    virtual const std::vector<view_ptr>& get_table_views(data_dictionary::table t) const override {
        note_table(unwrap(t));
        return data_dictionary_impl::get_table_views(t);
    }
    virtual lw_shared_ptr<keyspace_metadata> get_keyspace_metadata(data_dictionary::keyspace ks) const override {
        // The metadata lists the keyspace's user types and tables too.
        note_keyspace(unwrap(ks));
        note_keyspace_user_types(unwrap(ks));
        note_keyspace_tables(unwrap(ks));
        return data_dictionary_impl::get_keyspace_metadata(ks);
    }
    virtual const user_types_metadata& get_keyspace_user_types(data_dictionary::keyspace ks) const override {
        note_keyspace(unwrap(ks));
        note_keyspace_user_types(unwrap(ks));
        return unwrap(ks).metadata()->user_types();
    }
    virtual bool get_keyspace_uses_tablets(data_dictionary::keyspace ks) const override {
        note_keyspace(unwrap(ks));
        return unwrap(ks).metadata()->uses_tablets();
    }
    virtual const locator::abstract_replication_strategy& get_replication_strategy(data_dictionary::keyspace ks) const override {
        note_keyspace(unwrap(ks));
        return data_dictionary_impl::get_replication_strategy(ks);
    }
    virtual sstring get_available_index_name(data_dictionary::database db, std::string_view ks_name, std::string_view table_name,
            std::optional<sstring> index_name_root) const override {
        note_keyspace_tables(ks_name);
        return data_dictionary_impl::get_available_index_name(db, ks_name, table_name, std::move(index_name_root));
    }
    virtual std::set<sstring> existing_index_names(data_dictionary::database db, std::string_view ks_name, std::string_view cf_to_exclude) const override {
        note_keyspace_tables(ks_name);
        return data_dictionary_impl::existing_index_names(db, ks_name, cf_to_exclude);
    }
    virtual schema_ptr find_indexed_table(data_dictionary::database db, std::string_view ks_name, std::string_view index_name) const override {
        note_keyspace_tables(ks_name);
        return data_dictionary_impl::find_indexed_table(db, ks_name, index_name);
    }
    virtual schema_ptr get_cdc_base_table(data_dictionary::database db, const schema& s) const override {
        // The base table is looked up by name in the log table's keyspace.
        note_keyspace_tables(s.ks_name());
        return data_dictionary_impl::get_cdc_base_table(db, s);
    }
    virtual std::vector<seastar::shared_ptr<db::functions::function>> find_functions(data_dictionary::database db, const db::functions::function_name& name) const override {
        // Found or not, the result depends on the functions with this name.
        check_function_name(name);
        _function_names.insert(name);
        return data_dictionary_impl::find_functions(db, name);
    }
    virtual void validate_snapshot() const override {
        if (_depends_on_everything) {
            check_everything();
        }
        if (_depends_on_keyspace_set) {
            check_keyspace_set();
        }
        if (_depends_on_table_set) {
            check_table_set();
        }
        for (const auto& id : _tables) {
            auto t = _db.get_tables_metadata().get_table_if_exists(id);
            if (!t) {
                throw data_dictionary::schema_changed_since_snapshot(fmt::format("dropped table {}", id));
            }
            check_table(*t);
        }
        for (const auto& name : _keyspaces) {
            auto* ks = find_keyspace(name);
            if (!ks) {
                throw data_dictionary::schema_changed_since_snapshot(fmt::format("dropped keyspace {}", name));
            }
            check_keyspace(*ks);
        }
        for (const auto& name : _function_names) {
            check_function_name(name);
        }
        for (const auto& name : _keyspace_user_type_sets) {
            auto* ks = find_keyspace(name);
            if (!ks) {
                throw data_dictionary::schema_changed_since_snapshot(fmt::format("dropped keyspace {}", name));
            }
            check_keyspace_user_types(*ks);
        }
        for (const auto& name : _keyspace_table_sets) {
            auto* ks = find_keyspace(name);
            if (!ks) {
                throw data_dictionary::schema_changed_since_snapshot(fmt::format("dropped keyspace {}", name));
            }
            check_keyspace_tables(*ks);
        }
    }
};

}

std::unique_ptr<data_dictionary::impl>
data_dictionary_impl::make_snapshot(data_dictionary::database db) const {
    return std::make_unique<data_dictionary_snapshot_impl>(unwrap(db));
}

}
