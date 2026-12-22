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

#include "seastarx.hh"
#include "utils/UUID.hh"

namespace alternator {

// The id of an export to S3: a time UUID of the time when a node accepted the request. The task of the
// export in the task manager has the same id.
using export_id = utils::tagged_uuid<struct export_id_tag>;

// A data file of an export to S3, which a conversion of a tablet uploaded.
struct export_data_file {
    // The S3 key of the data file, without the bucket.
    sstring data_file_key;
    // The ETag of the data file, without quotes.
    sstring etag;
    // The MD5 of the data file, in base64.
    sstring md5;
    int64_t item_count;
    int64_t size_bytes;
};

// The key of the row of an export in system.alternator_exports.
struct export_key {
    sstring table_name;
    alternator::export_id export_id;
};

// The failure code and the failure message of an export that fails, as DescribeExport returns them.
struct export_failure_info {
    sstring code;
    sstring message;
};

// The steps of an export that a node of the request DC runs for the coordinator.
enum class export_step : uint8_t {
    // Uploads the snapshot of the table to the backup location, and deletes the snapshot.
    backup,
    // Selects one data file of each tablet, deletes the others, and writes the manifests.
    finalization,
    // Deletes what an export that ended or that aborts leaves behind.
    cleanup,
    // As `cleanup`, but keeps the rows of the snapshot catalog: an object of the backup can still appear, and
    // the next cleanup finds the backup references through these rows.
    partial_cleanup,
    // Checks that the nodes can write to the export directory and to the backup location.
    check_locations,
};

struct export_step_result {
    // Set if the step found an error that a retry cannot correct.
    std::optional<export_failure_info> failure;
    // The backup sets it: the number of tablets of the snapshot.
    int32_t tablet_count = 0;
    // The finalization sets it if a tablet has no data file. The other fields are then not set.
    bool tablets_missing = false;
    // The finalization sets them.
    int64_t item_count = 0;
    int64_t billed_size_bytes = 0;
    sstring manifest_key;
    // The cleanup sets it if a deletion failed: the cleanup must run again.
    bool cleanup_failed = false;
};

} // namespace alternator
