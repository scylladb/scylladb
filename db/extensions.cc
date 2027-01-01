/*
 * Copyright (C) 2015-present ScyllaDB
 *
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "extensions.hh"
#include "sstables/sstables.hh"
#include "commitlog/commitlog_extensions.hh"
#include "schema/schema.hh"
#include "schema/schema_builder.hh"

db::extensions::extensions()
{}
db::extensions::~extensions()
{}

std::vector<sstables::file_io_extension*>
db::extensions::sstable_file_io_extensions() const {
    using etype = sstables::file_io_extension;
    return _sstable_file_io_extensions
            | std::views::values
            | std::views::transform(std::mem_fn(&std::unique_ptr<etype>::get))
            | std::ranges::to<std::vector>();
}

std::vector<db::commitlog_file_extension*>
db::extensions::commitlog_file_extensions() const {
    using etype = db::commitlog_file_extension;
    return _commitlog_file_extensions
            | std::views::values
            | std::views::transform(std::mem_fn(&std::unique_ptr<etype>::get))
            | std::ranges::to<std::vector>();
}

std::set<sstring>
db::extensions::schema_extension_keywords() const {
    return _schema_extensions | std::views::keys | std::ranges::to<std::set>();
}

void db::extensions::add_sstable_file_io_extension(sstring n, sstable_file_io_extension f) {
    _sstable_file_io_extensions[n] = std::move(f);
}

void db::extensions::add_commitlog_file_extension(sstring n, commitlog_file_extension_ptr f) {
    _commitlog_file_extensions[n] = std::move(f);
}

void db::extensions::add_extension_to_schema(schema_ptr s, const sstring& name, shared_ptr<schema_extension> ext) {
    if (ext) {
        const_cast<schema *>(s.get())->extensions()[name] = std::move(ext);
    } else {
        const_cast<schema *>(s.get())->extensions().erase(name);
    }
}

void db::extensions::add_extension_internal_keyspace(std::string ks) {
    _extension_internal_keyspaces.emplace(std::move(ks));
}

bool db::extensions::is_extension_internal_keyspace(const std::string& ks) const {
    if (_extension_internal_keyspaces.count(ks)) {
        return true;
    }
    return false;
}

bool db::inherit_encryption_options(schema_builder& derived, const schema& base, const schema* old_base) {
    static const sstring name = "scylla_encryption_options";
    auto find = [] (const schema::extensions_map& exts) {
        auto it = exts.find(name);
        return it != exts.end() ? it->second : nullptr;
    };
    auto equal = [] (const shared_ptr<schema_extension>& a, const shared_ptr<schema_extension>& b) {
        return a && b ? a->serialize() == b->serialize() : a == b;
    };
    const auto own = find(derived.get_extensions());
    const auto inherited = find(base.extensions());
    const bool has_own_options = own && !(old_base && equal(own, find(old_base->extensions())));
    if (has_own_options || equal(own, inherited)) {
        return false;
    }
    auto exts = derived.get_extensions();
    exts.erase(name);
    if (inherited) {
        exts.emplace(name, inherited);
    }
    derived.set_extensions(std::move(exts));
    return true;
}
