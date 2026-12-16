/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

// The out-of-line definitions for the module db.enums.

module scylla:db.enums_impl;
import :enum_set;
import :db.consistency_level_type;
import :db.write_type;
import :db.operation_type;
import :db.per_partition_rate_limit_info;
import :db.per_partition_rate_limit_options;

import fmt;
import std.compat;

using namespace db;

auto fmt::formatter<db::write_type>::format(db::write_type t,
                                            fmt::format_context& ctx) const
        -> decltype(ctx.out()) {
    std::string_view name;
    switch (t) {
    using enum db::write_type;
    case SIMPLE:
        name = "SIMPLE";
        break;
    case BATCH:
        name = "BATCH";
        break;
    case UNLOGGED_BATCH:
        name = "UNLOGGED_BATCH";
        break;
    case COUNTER:
        name = "COUNTER";
        break;
    case BATCH_LOG:
        name = "BATCH_LOG";
        break;
    case CAS:
        name = "CAS";
        break;
    case VIEW:
        name = "VIEW";
        break;
    }
    return fmt::format_to(ctx.out(), "{}", name);
}

auto fmt::formatter<db::operation_type>::format(db::operation_type op_type, fmt::format_context& ctx) const -> decltype(ctx.out()) {
    switch (op_type) {
    case operation_type::read: return fmt::format_to(ctx.out(), "read");
    case operation_type::write: return fmt::format_to(ctx.out(), "write");
    }
    abort();
}

static std::string_view consistency_level_to_string(db::consistency_level cl) {
    switch (cl) {
    using enum db::consistency_level;
    case ANY:
        return "ANY";
    case ONE:
        return "ONE";
    case TWO:
        return "TWO";
    case THREE:
        return "THREE";
    case QUORUM:
        return "QUORUM";
    case ALL:
        return "ALL";
    case LOCAL_QUORUM:
        return "LOCAL_QUORUM";
    case EACH_QUORUM:
        return "EACH_QUORUM";
    case SERIAL:
        return "SERIAL";
    case LOCAL_SERIAL:
        return "LOCAL_SERIAL";
    case LOCAL_ONE:
        return "LOCAL_ONE";
    default:
        abort();
    }
}

std::string_view fmt::formatter<db::consistency_level>::to_string(db::consistency_level cl) {
    return consistency_level_to_string(cl);
}

db::consistency_level db::consistency_level_from_string(std::string_view sv) {
    static const auto string_to_cl = [] {
        std::unordered_map<std::string_view, db::consistency_level> ret;
        for (int i = static_cast<int>(db::consistency_level::MIN_VALUE);
                i <= static_cast<int>(db::consistency_level::MAX_VALUE);
                i++) {
            auto cl = static_cast<db::consistency_level>(i);
            ret.emplace(consistency_level_to_string(cl), cl);
        }
        return ret;
    } ();
    if (auto it = string_to_cl.find(sv); it != string_to_cl.end()) {
        return it->second;
    }
    throw std::out_of_range(std::format("Expected a valid consistency level spelled in ALL CAPS, got \"{}\"", sv));
}

