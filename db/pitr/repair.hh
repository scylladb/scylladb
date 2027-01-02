/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <optional>
#include <set>

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/util/noncopyable_function.hh>

#include "locator/host_id.hh"
#include "schema/schema_fwd.hh"
#include "seastarx.hh"
#include "tombstone_gc_options.hh"
#include "utils/UUID.hh"

namespace service {
class storage_service;
}

namespace db::pitr {

/// A repair of a restored table that was requested, and may already be done.
struct restore_repair_request {
    // Its tablet_task_id.
    utils::UUID id;
    // The replicas that were down then, so they are not repaired.
    std::set<locator::host_id> left_out;
};

/// Repairs a table whose data was restored, with each write sent to only one of
/// the replicas. When this returns, all the live replicas have all the data, and
/// they are a quorum in every datacenter.
///
/// A replica that is down is left out, and then gets the data only from a later
/// repair, which isn't started here. This isn't always possible: the node must
/// have none of the restored data, as `has_no_data` says, and it depends on
/// `gc_mode`, the tombstone_gc mode that the table will have.
///
/// Fails if this isn't possible now, or if a node went down in the middle. Then
/// the caller should try again, after checking that no data was lost. Must be
/// called on shard 0.
///
/// `request` is a repair that this function requested earlier, possibly in
/// another node, if nothing was written to the table since then. If it is still
/// good, this only waits for it. When this function requests a repair, it puts it
/// in `request` and calls `save`.
future<> repair_restored_table(service::storage_service& ss, table_id table, tombstone_gc_mode gc_mode,
        noncopyable_function<bool(locator::host_id)> has_no_data, std::optional<restore_repair_request>& request,
        noncopyable_function<future<>()> save, abort_source& as);

}
