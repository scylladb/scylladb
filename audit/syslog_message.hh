/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <optional>
#include <string_view>

#include <seastar/net/socket_defs.hh>

#include "bytes_ostream.hh"
#include "db/consistency_level_type.hh"

namespace audit {

// Appends the fields of an audit message to `out`. The values of the keyspace, query, table and username
// are appended by `put_value`, which can escape them.
void put_audit_fields(bytes_ostream& out, void (*put_value)(bytes_ostream& out, std::string_view value),
                      seastar::socket_address node_ip,
                      std::string_view category,
                      std::optional<db::consistency_level> cl,
                      bool error,
                      std::string_view keyspace,
                      std::string_view query,
                      seastar::socket_address client_ip,
                      std::string_view table,
                      std::string_view username);

}
