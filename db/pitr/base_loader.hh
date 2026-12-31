/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>

#include "db/pitr/archive_storage.hh"
#include "db/pitr/base.hh"
#include "schema/schema_fwd.hh"
#include "seastarx.hh"

namespace cql3 {
class query_processor;
}

namespace service {
class storage_service;
}

namespace db::pitr {

/// Loads the sstables of a base into a new table.
///
/// The sstables are not written again row by row. The new table has the same
/// tablets as the base (see base_summary::max_tablets), so each sstable belongs
/// to one tablet, and the nodes that have replicas of this tablet now download
/// it as it is. This is the tablet-aware restore of cluster backups
/// (storage_service::restore_tablets()), which can't be mixed with migrations,
/// splits and merges of these tablets. This function only tells it which
/// sstables each node should download.
///
/// Each replica gets what a replica in its rack had. If the base has sstables
/// from a rack that now has no replica of the tablet, because the replication
/// or the racks are different, one of the other replicas gets them too. So when
/// this returns, everything in the base is in at least one replica, but a
/// repair is needed for every replica to have it.
///
/// All the replicas must be up, except those of nodes that were marked as
/// permanently down. Fails if they aren't, and then the caller should try
/// again, on this node or another. What was already downloaded isn't downloaded
/// again, unless a replica of the table moved to another node.
///
/// Until the table is repaired, one node may have the only copy of some data. So
/// if any node was lost before that, the caller must load the base again. Must
/// be called on shard 0.
future<> load_base(service::storage_service& ss, cql3::query_processor& qp, const archive_storage& storage, const base& b,
        schema_ptr table, abort_source& as);

}
