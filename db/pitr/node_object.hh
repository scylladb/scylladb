/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <optional>
#include <string>

#include <seastar/core/sstring.hh>

#include "db/pitr/archive_storage.hh"
#include "db_clock.hh"
#include "locator/host_id.hh"
#include "seastarx.hh"

/// The small object that each node writes about itself to the object storage,
/// after each time that it archived its commitlog.
namespace db::pitr {

struct node_object {
    // Until when all the writes that this node received were archived.
    db_clock::time_point archived_until;
    sstring dc;
    sstring rack;
};

/// The key of the object of this node.
std::string node_object_key(const location& loc, locator::host_id host);
/// The contents of the object. `shards` is only for the administrator.
std::string to_json(const node_object& object, unsigned shards);


}
