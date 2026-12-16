/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <cstdint>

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

// The failure code and the failure message of an export that fails, as DescribeExport returns them.
struct export_failure_info {
    sstring code;
    sstring message;
};

} // namespace alternator
