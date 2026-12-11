/*
 * Copyright 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "alternator/export_types.hh"
#include "idl/uuid.idl.hh"

namespace alternator {

struct export_data_file {
    sstring data_file_key;
    sstring etag;
    sstring md5;
    int64_t item_count;
    int64_t size_bytes;
};

struct export_conversion_result {
    std::optional<alternator::export_data_file> file;
    std::optional<sstring> failure_code;
    std::optional<sstring> failure_message;
};

}

// Converts the tablet `tablet_id` of the snapshot `snapshot_name` (an attempt name, "{tag}/{attempt}")
// of an Alternator export to S3 to one data file, on the given shard of the receiver. `racks` are the
// racks of the request DC with rows in the snapshot catalog.
verb [[]] alternator_export_convert_tablet (utils::UUID export_id, int32_t generation, uint32_t shard, sstring snapshot_name, int64_t tablet_id, int64_t first_token, int64_t last_token, std::vector<sstring> racks) -> alternator::export_conversion_result;
// Stops the conversions of the export with this or an older generation on the receiver, and waits
// until they end.
verb [[]] alternator_export_stop_conversions (utils::UUID export_id, int32_t generation);
// Deletes the local snapshot `tag` in the keyspace `keyspace` on the receiver.
verb [[]] alternator_export_clear_snapshot (sstring keyspace, sstring tag);
