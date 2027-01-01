/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <cstdint>
#include <map>
#include <optional>
#include <unordered_map>
#include <unordered_set>

#include "db_clock.hh"
#include "locator/host_id.hh"
#include "schema/schema_fwd.hh"
#include "utils/UUID.hh"

/// What the group0 leader that runs a restore saves in system.table_restores,
/// so that if the leader changes, the new one continues from there. See
/// replayer::progress, which is what the leader has in memory.
///
/// This is serialized by idl/pitr_saved_progress.idl.hh.
namespace db::pitr {

struct saved_progress {
    struct writer {
        // See replay_request::from.
        uint64_t from;
        // Its archive was replayed until the end.
        bool done;
    };
    struct repair_request {
        utils::UUID id;
        std::unordered_set<locator::host_id> left_out;
    };

    // The restored table. This is how we know that this isn't of an older
    // restore into a table with the same name.
    table_id table;
    // See replay_request::parts. 0 if it wasn't decided yet.
    uint32_t parts;
    // All the nodes flushed what was replayed until here, by the node that wrote
    // it and the part of its archive: see replayer::writer.
    std::unordered_map<locator::host_id, std::map<uint32_t, writer>> writers;
    // The rest are like in replayer::progress.
    bool base_loaded;
    std::unordered_set<locator::host_id> base_nodes;
    std::unordered_set<locator::host_id> archived;
    std::unordered_map<locator::host_id, int32_t> up;
    std::unordered_set<locator::host_id> down;
    db_clock::time_point began;
    uint64_t writes;
    std::optional<repair_request> repair;
};

}
