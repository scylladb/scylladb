/*
 * Copyright 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "alternator/export_types.hh"
#include "idl/uuid.idl.hh"

namespace alternator {

class export_id final {
    utils::UUID uuid();
};

struct export_key {
    sstring table_name;
    alternator::export_id export_id;
};

struct export_failure_info {
    sstring code;
    sstring message;
};

enum class export_step : uint8_t {
    backup,
    finalization,
    cleanup,
    partial_cleanup,
    check_locations,
};

struct export_step_result {
    std::optional<alternator::export_failure_info> failure;
    int32_t tablet_count;
    bool tablets_missing;
    int64_t item_count;
    int64_t billed_size_bytes;
    sstring manifest_key;
    bool cleanup_failed;
};

}

// The verbs of the coordinator of the exports. `term` is the Raft term of the coordinator: the receiver
// refuses a verb of an older term. The abort of a verb ends only the wait of the coordinator. The work on
// the receiver continues.

// Converts the tablet `tablet_id` of the snapshot `snapshot_name` (an attempt name, "{tag}/{attempt}")
// of the export `key` to one data file, on the given shard of the receiver. `racks` are the racks of the
// request DC with rows in the snapshot catalog. Returns the failure of the export if the conversion failed
// with an error that a retry cannot correct.
verb [[cancellable]] alternator_export_convert_tablet (raft::term_t term, alternator::export_key key, uint32_t shard, sstring snapshot_name, int64_t tablet_id, int64_t first_token, int64_t last_token, std::vector<sstring> racks) -> std::optional<alternator::export_failure_info>;
// Runs a step of the export `key` on the receiver. If the step already runs there, waits for it.
verb [[cancellable]] alternator_export_run_step (raft::term_t term, alternator::export_key key, alternator::export_step step) -> alternator::export_step_result;
// Stops the conversions of the export on the receiver, and with `steps` also its steps, but not its cleanup.
// Waits until they end.
verb [[cancellable]] alternator_export_stop_work (raft::term_t term, alternator::export_id export_id, bool steps);
