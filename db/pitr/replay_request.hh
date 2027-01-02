/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <cstdint>
#include <unordered_set>
#include <vector>

#include <seastar/core/sstring.hh>

#include "db/pitr/base_cut.hh"
#include "locator/host_id.hh"
#include "mutation/timestamp.hh"
#include "schema/schema_fwd.hh"
#include "seastarx.hh"

namespace db::pitr {

/// A request to restore a part of a table: to write to it what one node wrote to
/// the source table, by a part of the archive of that node's commitlog.
struct replay_request {
    table_id table;
    table_id source_table;
    // Only what was written with a timestamp after this one. It is
    // api::missing_timestamp if there is no such limit.
    api::timestamp_type after;
    // Only what was written with this timestamp or an earlier one.
    api::timestamp_type until;
    // Whose archive to read. This node may no longer exist.
    locator::host_id writer_host;
    // The objects of the archive are divided to this number of parts, to read
    // them in parallel, and the request is for one of these parts: those whose
    // number modulo `parts` is `part`.
    uint32_t part;
    uint32_t parts;
    // Only the late objects, or only the others: see archive_object_name. If the
    // requested time is long ago, there are many objects that were written after
    // it, and of these only the names of the late ones have to be read.
    bool late;
    // Where this node is or was. Empty if this isn't known.
    sstring writer_dc;
    sstring writer_rack;
    // The table already has the data of a base, which has every write from before
    // this cut. So those are not written again. The leader sets this only when
    // it sends the request.
    commitlog_cut in_base;
    // The archive objects with lower numbers are not read: they were already
    // replayed, or the base has all that they have.
    uint64_t from;
    // The shard that should do this in the node that receives the request.
    uint32_t shard;
    // The nodes that may be written to. The leader notices if one of these loses
    // what was written to it.
    std::unordered_set<locator::host_id> targets;
    // The request returns when this time has passed, after the objects that it
    // is working on, even if there is more to do.
    uint32_t max_seconds;
    // The request stops before writes that are encrypted with a key that the
    // node can't get. But if this is true and the first object has such writes,
    // they are added to `unreadable` like a damaged object.
    bool skip_unusable_key = false;
};

struct replay_result {
    // For the next request's `from`.
    uint64_t done_until;
    bool done;
    // How many writes were restored by this request.
    uint64_t writes;
    // Parts of the archive that can't be read, so what they had is missing from
    // the restored table.
    std::vector<sstring> unreadable;
    // If not empty, nothing was done because the node can't get the key of the
    // first writes.
    sstring key_problem;
};

}
