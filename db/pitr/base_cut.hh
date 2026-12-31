/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <cstdint>
#include <optional>
#include <unordered_set>
#include <vector>

#include <seastar/core/future.hh>
#include <seastar/core/sharded.hh>

#include "db/commitlog/replay_position.hh"
#include "schema/schema_fwd.hh"
#include "seastarx.hh"
#include "utils/chunked_vector.hh"

namespace replica {
class database;
}

namespace db {
class cluster_config_manager;
}

/// A cluster snapshot of a table can be the base of a point-in-time restore: the
/// restore takes the snapshot's data, and then writes again what the archived
/// commitlog has after it. For this, the snapshot has to record where "after it"
/// begins, in the commitlog of every shard of every node. This is the cut.
namespace db::pitr {

/// Of these tables, those whose snapshots should have a cut: the tables with
/// continuous backup. A table that is still being restored has only a part of
/// its data, so it isn't one of them.
utils::chunked_vector<table_id> tables_to_cut(const replica::database& db, const cluster_config_manager& ccm,
        const std::unordered_set<table_id>& tables);

/// Where a node's commitlogs were cut.
struct commitlog_cut {
    // A position in the commitlog of each shard, by the shard's number.
    std::vector<replay_position> positions;
    // All that this node writes after the cut is archived in the object with
    // this number and in later ones: see archive_object_id. Unset if this wasn't
    // known, and then the snapshot can't be a base.
    std::optional<uint64_t> first_object;

    /// Whether an entry with this position is from before the cut. The node may
    /// have now more or fewer shards than it had then.
    bool has(replay_position position) const;
};

/// Cuts the commitlogs of this node for the table. When the future resolves,
/// each write of the table with a position up to the cut is in a memtable or an
/// sstable, so a flush and a snapshot that begin then have it. Every write that
/// begins later has a position after the cut.
///
/// A write that is after the cut may also be in the snapshot. This is harmless,
/// because it is written again with the same timestamp. A write that failed on
/// this replica after it was added to the commitlog may be up to the cut, but
/// not in the snapshot. This is allowed: it is as if it never reached the node.
future<commitlog_cut> cut_commitlog(sharded<replica::database>& db, table_id table);

}
