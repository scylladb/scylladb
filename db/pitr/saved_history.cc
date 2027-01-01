/*
 * Copyright (C) 2027-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/pitr/saved_history.hh"

#include <array>
#include <charconv>
#include <ranges>

#include <fmt/format.h>

#include "db/pitr/archive_storage.hh"
#include "marshal_exception.hh"
#include "utils/rjson.hh"
#include "utils/xx_hasher.hh"

namespace db::pitr {

std::string keyspace_object_prefix(const location& loc) {
    return archive_key(loc, "keyspaces/");
}

keyspace_object_name keyspace_object_name::of(const sstring& keyspace_name, std::string_view create_statement) {
    xx_hasher hasher;
    hasher.update(create_statement.data(), create_statement.size());
    return {keyspace_name, fmt::format("{:016x}", hasher.finalize_uint64())};
}

std::optional<keyspace_object_name> keyspace_object_name::parse(std::string_view name) {
    const auto separator = name.rfind('_');
    if (separator == name.npos) {
        return std::nullopt;
    }
    return keyspace_object_name{sstring(name.substr(0, separator)), sstring(name.substr(separator + 1))};
}

std::string keyspace_object_key(const location& loc, const keyspace_object_name& name) {
    return fmt::format("{}{}_{}", keyspace_object_prefix(loc), name.keyspace_name, name.hash);
}

std::string definition_object_key(const location& loc, const table_key& table, api::timestamp_type since) {
    return archive_key(loc, fmt::format("schemas/{}/{}/{}/{:020}", table.keyspace_name, table.table_name, table.table, since));
}

std::optional<api::timestamp_type> parse_time(std::string_view s) {
    api::timestamp_type ret;
    const auto* end = s.data() + s.size();
    const auto r = std::from_chars(s.data(), end, ret);
    return r.ec == std::errc() && r.ptr == end ? std::make_optional(ret) : std::nullopt;
}

std::string periods_object_prefix(const location& loc) {
    return archive_key(loc, "tables/");
}

std::string periods_object_key(const location& loc, const table_key& table, api::timestamp_type version) {
    return fmt::format("{}{}/{}/{}_{:020}", periods_object_prefix(loc), table.keyspace_name, table.table_name, table.table, version);
}

static rjson::value strings(const std::vector<sstring>& v) {
    auto ret = rjson::empty_array();
    for (const auto& s : v) {
        rjson::push_back(ret, rjson::from_string(s));
    }
    return ret;
}

static rjson::value new_object() {
    auto ret = rjson::empty_object();
    rjson::add(ret, "version", rjson::value(json_format_version));
    return ret;
}

static rjson::value describe(const table_key& table) {
    auto ret = new_object();
    rjson::add(ret, "keyspace_name", rjson::from_string(table.keyspace_name));
    rjson::add(ret, "table_name", rjson::from_string(table.table_name));
    rjson::add(ret, "table_id", rjson::from_string(fmt::to_string(table.table)));
    return ret;
}

static rjson::value milliseconds(db_clock::time_point t) {
    return rjson::value(int64_t(t.time_since_epoch().count()));
}

std::string keyspace_object(std::string_view create_statement, db_clock::time_point now) {
    auto doc = new_object();
    rjson::add(doc, "saved_at_ms", milliseconds(now));
    rjson::add(doc, "keyspace", rjson::from_string(create_statement));
    return rjson::print(doc);
}

std::string definition_object(const table_key& table, api::timestamp_type since, const definition_statements& definition) {
    auto doc = describe(table);
    rjson::add(doc, "since_writetime", rjson::value(since));
    rjson::add(doc, "types", strings(definition.types));
    rjson::add(doc, "table", rjson::from_string(definition.table));
    rjson::add(doc, "indexes", strings(definition.indexes));
    rjson::add(doc, "views", strings(definition.views));
    if (definition.alternator_indexes) {
        rjson::add(doc, "alternator_indexes", rjson::copy(*definition.alternator_indexes));
    }
    rjson::add(doc, "tags", rjson::from_string_map(definition.tags));
    return rjson::print(doc);
}

std::string periods_object(const table_key& table, std::span<const backup_period> periods, db_clock::time_point now) {
    auto doc = describe(table);
    auto array = rjson::empty_array();
    for (const auto& p : periods) {
        // The names are those of the columns of system.continuous_backup_periods.
        auto v = rjson::empty_object();
        const auto add_time = [&] (std::string_view name, std::optional<api::timestamp_type> t) {
            if (t) {
                rjson::add_with_string_name(v, name, rjson::value(*t));
            }
        };
        rjson::add(v, "start_writetime", rjson::value(p.start));
        add_time("end_writetime", p.end);
        rjson::add(v, "starts_empty", rjson::value(p.starts_empty));
        add_time("older_writes_until", p.older_writes_until);
        add_time("first_base_writetime", p.first_base);
        rjson::add(v, "loading", rjson::value(p.loading));
        add_time("drop_writetime", p.dropped);
        add_time("real_start_writetime", p.real_start);
        if (p.ttl) {
            rjson::add(v, "forget_after_ms", milliseconds(now + std::chrono::seconds(*p.ttl)));
        }
        rjson::push_back(array, std::move(v));
    }
    rjson::add(doc, "periods", std::move(array));
    return rjson::print(doc);
}

}
