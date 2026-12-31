/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/pitr/base.hh"

#include <algorithm>
#include <cctype>
#include <random>
#include <string>

#include <fmt/chrono.h>
#include <fmt/format.h>

namespace db::pitr {

// The names of the bases are this, the time, and 8 random digits. They are
// names of snapshots, and we delete every snapshot with such a name, so it has
// to be a name that users don't choose.
static constexpr std::string_view NAME_PREFIX = "continuous_backup-";
static constexpr std::string_view NAME_SUFFIX_FORMAT = "00000000T000000.000Z-xxxxxxxx";

static std::string name_time(db_clock::time_point t) {
    const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(t.time_since_epoch()).count() % 1000;
    return fmt::format("{}{:%Y%m%dT%H%M%S}.{:03}Z", NAME_PREFIX, fmt::gmtime(db_clock::to_time_t(t)), ms);
}

// The random part is needed because a name must never be used again: the new
// base would replace the old one in the object storage. The time isn't enough,
// because the next leader's clock may be a little behind.
sstring make_base_name(db_clock::time_point now) {
    static thread_local std::random_device random;
    return fmt::format("{}-{:08x}", name_time(now), uint32_t(random()));
}

bool is_base_name(std::string_view name) {
    if (!name.starts_with(NAME_PREFIX)) {
        return false;
    }
    name.remove_prefix(NAME_PREFIX.size());
    return std::ranges::equal(name, NAME_SUFFIX_FORMAT, [] (unsigned char c, char f) {
        return f == '0' ? std::isdigit(c) != 0 : f == 'x' ? std::isxdigit(c) != 0 : c == f;
    });
}

}
