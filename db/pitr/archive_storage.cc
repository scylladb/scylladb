/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/pitr/archive_storage.hh"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <limits>
#include <stdexcept>

#include <fmt/format.h>

#include "db/cluster_config_manager.hh"
#include "db/cluster_config_registry.hh"
#include "sstables/object_storage_client.hh"
#include "sstables/sstables_manager.hh"

namespace db::pitr {

std::optional<location> current_location(const cluster_config_manager& ccm) {
    namespace reg = db::cluster_config_registry;
    static const auto& opt = *reg::find(reg::option_name::continuous_backup_location);
    static const auto& directory_opt = *reg::find(reg::option_name::continuous_backup_directory);
    const auto value = ccm.resolve_text_config(opt, {});
    // They are set together, but perhaps this node didn't see the other one yet.
    const auto directory = ccm.resolve_text_config(directory_opt, {});
    if (value.empty() || directory.empty()) {
        return std::nullopt;
    }
    return in_directory(parse_location(value), directory);
}

archive_storage current_archive_storage(const cluster_config_manager& ccm, sstables::storage_manager& sstm) {
    auto loc = current_location(ccm);
    if (!loc) {
        throw std::runtime_error("continuous_backup_location is not set");
    }
    auto client = sstm.get_endpoint_client(loc->endpoint);
    return {.loc = std::move(*loc), .client = std::move(client)};
}

std::string archive_key(const location& loc, std::string_view name) {
    return loc.prefix.empty() ? std::string(name) : fmt::format("{}/{}", loc.prefix, name);
}

std::string archive_prefix(const location& loc) {
    return archive_key(loc, "commitlog/");
}

std::string archive_prefix(const location& loc, locator::host_id host, bool late) {
    return fmt::format("{}{}/{}", archive_prefix(loc), host, late ? "late/" : "");
}

// A write is usually archived less than this time after its timestamp. In
// microseconds, and must never change.
static constexpr api::timestamp_type max_usual_delay = std::chrono::microseconds(std::chrono::minutes(10)).count();

static api::timestamp_type number_to_timestamp(uint64_t number) {
    constexpr uint64_t max = std::numeric_limits<api::timestamp_type>::max() / 1000;
    return std::min(number, max) * 1000;
}

bool archive_object_name::late() const {
    return min_timestamp < number_to_timestamp(number) - max_usual_delay;
}

bool archive_object_name::may_have_writes_until(api::timestamp_type until) const {
    return until >= number_to_timestamp(number) - max_usual_delay;
}

static constexpr size_t number_size = 20;

std::string archive_objects_from(uint64_t number) {
    return fmt::format("{:0{}}", number, number_size);
}

std::string archive_object_name::to_string() const {
    return fmt::format("{}_{}_{}", archive_objects_from(number), min_timestamp, size);
}

template <typename T>
static bool parse_number(std::string_view s, T& value) {
    const auto* end = s.data() + s.size();
    const auto r = std::from_chars(s.data(), end, value);
    return r.ec == std::errc() && r.ptr == end;
}

std::optional<archive_object_name> archive_object_name::parse(std::string_view name) {
    std::array<std::string_view, 3> parts;
    size_t n = 0;
    for (const auto part : name | std::views::split('_')) {
        if (n == parts.size()) {
            return std::nullopt;
        }
        parts[n++] = std::string_view(part);
    }
    archive_object_name ret;
    if (n != parts.size() || parts[0].size() != number_size || !parse_number(parts[0], ret.number)
            || !parse_number(parts[1], ret.min_timestamp) || !parse_number(parts[2], ret.size)) {
        return std::nullopt;
    }
    return ret;
}

}
