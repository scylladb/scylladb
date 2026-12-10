/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <optional>
#include <vector>

#include <seastar/core/future.hh>
#include <seastar/core/sstring.hh>

#include "mutation/timestamp.hh"
#include "seastarx.hh"
#include "utils/chunked_vector.hh"

class mutation;

namespace cql3 {
class query_processor;
}

namespace replica {
class database;
}

namespace db {
class cluster_config_manager;
}

// Helpers for the enforce_rack_list cluster config option, which requires every tablet
// keyspace to use rack lists.
namespace db::enforce_rack_list {

// The keyspaces that keep the option from being turned on: tablet keyspaces with a numeric
// replication factor, and keyspaces moving from vnodes to tablets, which keep their numeric
// replication factor when the move finishes. Sorted by name.
std::vector<sstring> keyspaces_without_rack_lists(const replica::database& db);

// The value stored with ALTER CLUSTER, if any, as this node's group0 state has it.
future<std::optional<bool>> stored_value(cql3::query_processor& qp);

// The value that decides how a keyspace's replication is built: the node's scylla.yaml value
// until every node knows the option, then the stored value (true in a new cluster before the
// topology coordinator stores it). Code that writes a keyspace's replication reads this under
// its group0 guard, which sees every committed change.
future<bool> committed_value(cql3::query_processor& qp);

// The same value as this node's cluster config manager has it, for code that holds no group0
// guard. The manager applies a stored value in the background, so this can lag behind
// committed_value().
bool applied_value(const replica::database& db, const cluster_config_manager& manager);

// The mutations that store `value`, as ALTER CLUSTER does.
future<utils::chunked_vector<mutation>> make_store_mutations(cql3::query_processor& qp, bool value, api::timestamp_type ts);

}
