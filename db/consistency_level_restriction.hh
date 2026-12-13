/*
 * Copyright (C) 2026-present ScyllaDB
 *
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

import seastarx;
#include "db/consistency_level_type.hh"
import std.compat;

namespace db {

struct consistency_level_restriction_t {
    static std::unordered_map<sstring, db::consistency_level> map(); // for enum_option<>
};

} // namespace db
