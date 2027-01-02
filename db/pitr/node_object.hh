/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <optional>
#include <string>
#include <vector>

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/core/sstring.hh>

#include "db/pitr/archive_storage.hh"
#include "db_clock.hh"
#include "locator/host_id.hh"
#include "mutation/timestamp.hh"
#include "seastarx.hh"

/// The small object that each node writes about itself to the object storage,
/// after each time that it archived its commitlog.
namespace db::pitr {

struct node_object {
    // Until when all the writes that this node received were archived.
    db_clock::time_point archived_until;
    sstring dc;
    sstring rack;
    // The node left the cluster after it archived all its writes.
    bool complete = false;
    // All the group0 commands until this timestamp are in the saved history: see
    // history_uploader.hh. Only in the object of a node that saved it, which is
    // the group0 leader.
    std::optional<api::timestamp_type> history_until;
};

/// The key of the object of this node.
std::string node_object_key(const location& loc, locator::host_id host);
/// The contents of the object. `shards` is only for the administrator.
std::string to_json(const node_object& object, unsigned shards);

/// Everything is empty if there is no such object, or if it can't be read.
future<node_object> read_node_object(const archive_storage& storage, locator::host_id host, abort_source& as);
/// The nodes that have such an object: all those that ever archived anything.
future<std::vector<locator::host_id>> list_nodes(const archive_storage& storage, abort_source& as);

}
