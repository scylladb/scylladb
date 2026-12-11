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

namespace alternator {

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

// The outcome of a conversion of a tablet. A conversion that fails with an error that a retry can
// correct throws instead.
struct export_conversion_result {
    // The data file of the tablet, if the conversion succeeded.
    std::optional<export_data_file> file;
    // If the conversion failed with an error that a retry cannot correct: the failure code and
    // the failure message of the export.
    std::optional<sstring> failure_code;
    std::optional<sstring> failure_message;
};

} // namespace alternator
