/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <cstdint>
#include <optional>

#include <seastar/core/sstring.hh>

#include "db_clock.hh"
#include "seastarx.hh"

namespace db::pitr {

/// The state of the archiving of one node's commitlog, on all its shards.
struct archive_status {
    // Whether any table may have continuous backup.
    bool active = false;
    // The least of all the shards. Every write before it was archived. Unset if
    // no archiving was done since the node started.
    std::optional<db_clock::time_point> archived_until;
    // How much of the commitlog isn't archived yet.
    uint64_t pending_bytes = 0;
    // The last failure to archive since the node started, also if a later
    // attempt succeeded. The time is unset if there was none.
    sstring last_error;
    std::optional<db_clock::time_point> last_error_time;
};

}
