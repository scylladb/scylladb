/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/util/noncopyable_function.hh>

#include "locator/host_id.hh"
#include "schema/schema_fwd.hh"
#include "seastarx.hh"
#include "tombstone_gc_options.hh"

namespace service {
class storage_service;
}

namespace db::pitr {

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
future<> repair_restored_table(service::storage_service& ss, table_id table, tombstone_gc_mode gc_mode,
        noncopyable_function<bool(locator::host_id)> has_no_data, abort_source& as);

}
