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
#include "data_key_provider.hh"
#include "schema/schema.hh"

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

void db::extensions::set_data_key_provider(std::unique_ptr<db::data_key_provider> p) {
    _data_key_provider = std::move(p);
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
