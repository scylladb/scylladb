/*
 * Copyright (C) 2026-present ScyllaDB
 *
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <array>
#include <optional>
#include <span>
#include <string_view>

#include <seastar/core/sstring.hh>

namespace data_dictionary {
class database;
class keyspace_metadata;
}

namespace locator {
class token_metadata;
}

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

// The problem, if any, with CREATE or ALTER KEYSPACE giving keyspace `ksm` its replication,
// for the system keyspaces above which use tablets:
// - a user keyspace on tablets would start replicating to a rack which one of them does not
//   replicate to: any of its racks for CREATE, the racks which the statement adds for ALTER;
//   a rack list counts the racks it names, and a numeric replication factor every
//   token-owning rack of its DC in `tm`, as it can place replicas in each of them;
// - one of them would stop replicating to a rack which a user keyspace on tablets replicates to.
// Returns nothing for user keyspaces on vnodes, for the other system keyspaces, and where none
// of the above uses tablets.
std::optional<seastar::sstring> check_system_keyspace_racks(const data_dictionary::database& db, const locator::token_metadata& tm,
        const data_dictionary::keyspace_metadata& ksm);

}
