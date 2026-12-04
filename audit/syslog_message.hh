/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <concepts>
#include <optional>
#include <string>
#include <string_view>
#include <syslog.h>

#include <fmt/format.h>
#include <seastar/net/socket_defs.hh>

#include "db/consistency_level_type.hh"

namespace audit {

// Returns the local time in the format of an RFC 3164 time stamp.
std::string_view syslog_local_time();

// Passes an RFC 3164 audit message to `put` in pieces. The values of the keyspace, query, table and username go
// to `put_field`, which passes them on to `put`. The header has no host name when `host` is empty.
template <std::invocable<std::string_view> Put, std::invocable<std::string_view> PutField>
void put_syslog_message(Put&& put, PutField&& put_field,
                        std::string_view host,
                        seastar::socket_address node_ip,
                        std::string_view category,
                        std::optional<db::consistency_level> cl,
                        bool error,
                        std::string_view keyspace,
                        std::string_view query,
                        seastar::socket_address client_ip,
                        std::string_view table,
                        std::string_view username) {
    fmt::memory_buffer fields;
    fmt::format_to(fmt::appender(fields), "<{}>{} ", LOG_NOTICE | LOG_USER, syslog_local_time());
    if (!host.empty()) {
        fields.append(host);
        fields.push_back(' ');
    }
    fmt::format_to(fmt::appender(fields), R"(scylla-audit: node="{}", category="{}", cl="{}", error="{}", keyspace=")",
                   node_ip, category, cl ? fmt::format("{}", *cl) : std::string(), (error ? "true" : "false"));
    put(std::string_view(fields.data(), fields.size()));
    put_field(keyspace);
    put(R"(", query=")");
    put_field(query);
    fields.clear();
    fmt::format_to(fmt::appender(fields), R"(", client_ip="{}", table=")", client_ip);
    put(std::string_view(fields.data(), fields.size()));
    put_field(table);
    put(R"(", username=")");
    put_field(username);
    put("\"");
}

}
