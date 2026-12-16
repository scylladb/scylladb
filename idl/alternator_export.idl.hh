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

struct export_failure_info {
    sstring code;
    sstring message;
};

}

// Converts the tablet `tablet_id` of the snapshot `snapshot_name` (an attempt name, "{tag}/{attempt}")
// of an Alternator export to S3 to one data file, on the given shard of the receiver. `racks` are the
// racks of the request DC with rows in the snapshot catalog. Returns the failure of the export if the
// conversion failed with an error that a retry cannot correct.
verb [[]] alternator_export_convert_tablet (alternator::export_id export_id, int32_t generation, uint32_t shard, sstring snapshot_name, int64_t tablet_id, int64_t first_token, int64_t last_token, std::vector<sstring> racks) -> std::optional<alternator::export_failure_info>;
// Stops the conversions of the export with this or an older generation on the receiver, and waits
// until they end.
verb [[]] alternator_export_stop_conversions (alternator::export_id export_id, int32_t generation);
