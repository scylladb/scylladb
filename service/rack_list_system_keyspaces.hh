/*
 * Copyright (C) 2026-present ScyllaDB
 *
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <array>
#include <span>
#include <string_view>

namespace service {

inline constexpr std::string_view audit_keyspace_name = "audit";
// The replication factor per DC where the keyspace is created on vnodes.
inline constexpr unsigned audit_vnode_rf = 3;

inline constexpr std::string_view system_traces_keyspace_name = "system_traces";
// The replication factor where the keyspace is created on vnodes.
inline constexpr unsigned system_traces_vnode_rf = 2;

// The system keyspaces which, where they are created on tablets, start with a single replica
// and are expected to be extended to every rack by the operator, with ALTER KEYSPACE.
inline std::span<const std::string_view> rack_list_system_keyspaces() {
    static constexpr auto keyspaces = std::to_array<std::string_view>({
        audit_keyspace_name,
        system_traces_keyspace_name,
    });
    return keyspaces;
}

}
