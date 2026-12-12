/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "audit/syslog_message.hh"

#include <string>

#include <fmt/format.h>

namespace audit {

void put_audit_fields(bytes_ostream& out, void (*put_value)(bytes_ostream& out, std::string_view value),
                      seastar::socket_address node_ip,
                      std::string_view category,
                      std::optional<db::consistency_level> cl,
                      bool error,
                      std::string_view keyspace,
                      std::string_view query,
                      seastar::socket_address client_ip,
                      std::string_view table,
                      std::string_view username) {
    auto put = [&out] (std::string_view piece) { out.write(piece.data(), piece.size()); };
    fmt::memory_buffer formatted;
    fmt::format_to(std::back_inserter(formatted), R"(node="{}", category="{}", cl="{}", error="{}", keyspace=")",
                   node_ip, category, cl ? fmt::format("{}", *cl) : std::string(), (error ? "true" : "false"));
    put(std::string_view(formatted.data(), formatted.size()));
    put_value(out, keyspace);
    put(R"(", query=")");
    put_value(out, query);
    formatted.clear();
    fmt::format_to(std::back_inserter(formatted), R"(", client_ip="{}", table=")", client_ip);
    put(std::string_view(formatted.data(), formatted.size()));
    put_value(out, table);
    put(R"(", username=")");
    put_value(out, username);
    put("\"");
}

}
