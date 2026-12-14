/*
 * Copyright (C) 2015-present ScyllaDB
 *
 * Modified by ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 */

export module db.enums:write_type;

import fmt;
import std.compat;

// Defined outside the module (formatters, parsers, members).
export extern "C++" {

namespace db {

enum class write_type : uint8_t {
    SIMPLE,
    BATCH,
    UNLOGGED_BATCH,
    COUNTER,
    BATCH_LOG,
    CAS,
    VIEW,
};

}

template <>
struct fmt::formatter<db::write_type> {
    constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }
    auto format(db::write_type, fmt::format_context& ctx) const -> decltype(ctx.out());
};

} // export
