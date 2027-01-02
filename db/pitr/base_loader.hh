/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <map>
#include <unordered_set>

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

/// The sstables of a base that were already loaded into a table, in case that
/// the restore continues with another base that also has some of them.
struct loaded_sstables {
    // Different if any replica of the table is in another node.
    sstring replicas_hash;
    // By the datacenter and rack of the replicas.
    std::map<std::pair<sstring, sstring>, std::unordered_set<sstables::sstable_id>> by_rack;
};

/// Loads the sstables of a base into a new table, except those in `loaded`.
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
        schema_ptr table, const loaded_sstables& loaded, abort_source& as);

/// After load_base() failed, looks for the reason in the object storage: returns
/// those of the base's sstables that were not loaded yet, and some of whose
/// files don't exist. Fails if the reason may be another one, which isn't
/// permanent: a node is down, or the object storage can't be reached.
///
/// With `also_damaged`, also tries to load each of the other sstables alone, and
/// returns those that none of the replicas could load. This takes longer, and
/// can't tell a damaged sstable from, for example, a key server that is down, so
/// it should be used only if load_base() fails for a long time. If it finds no
/// bad sstables, then now all of them are loaded.
///
/// Adds to `loaded` what was loaded.
future<std::unordered_set<sstables::sstable_id>> find_bad_sstables(service::storage_service& ss, cql3::query_processor& qp, const archive_storage& storage,
        const base& b, schema_ptr table, bool also_damaged, loaded_sstables& loaded, abort_source& as);

/// Throws if it seems that the reason that these sstables of the base can't be
/// loaded is that the server with their encryption keys can't be reached now.
future<> check_key_server(sharded<replica::database>& db, const archive_storage& storage, const base& b, table_id table,
        const std::unordered_set<sstables::sstable_id>& sstables);

}
