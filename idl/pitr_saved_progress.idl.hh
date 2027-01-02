/*
 * Copyright 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/pitr/saved_progress.hh"

#include "idl/uuid.idl.hh"

namespace db {
namespace pitr {

// Saved in a system table, so a later version may read what an older one wrote,
// and during a rolling upgrade also the other way around. New fields can only be
// added at the end, with a [[version]].
struct saved_progress {
    struct writer {
        uint64_t from;
        bool done;
    };
    struct repair_request {
        utils::UUID id;
        std::unordered_set<locator::host_id> left_out;
    };

    table_id table;
    uint32_t parts;
    std::unordered_map<locator::host_id, std::map<uint32_t, db::pitr::saved_progress::writer>> writers;
    bool base_loaded;
    std::unordered_set<locator::host_id> base_nodes;
    std::unordered_set<locator::host_id> archived;
    std::unordered_map<locator::host_id, int32_t> up;
    std::unordered_set<locator::host_id> down;
    db_clock::time_point began;
    uint64_t writes;
    std::optional<db::pitr::saved_progress::repair_request> repair;
};

}
}
