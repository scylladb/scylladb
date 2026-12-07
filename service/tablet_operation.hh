// Copyright (C) 2024-present ScyllaDB
// SPDX-License-Identifier: AGPL-3.0-or-later

#pragma once

#include <cstdint>
#include <optional>
#include <variant>
#include "gc_clock.hh"
#include "seastarx.hh"
#include <seastar/core/sstring.hh>

namespace service {

struct tablet_operation_empty_result {
};

struct tablet_operation_repair_result {
    gc_clock::time_point repair_time;
};

// How a tablet repair deals with the hints and batchlog flush that
// precedes a repair of tables with repair mode tombstone GC.
enum class tablet_repair_flush_mode : uint8_t {
    flush,      // the repair flushes on all nodes itself
    skip,       // no flush is needed
    flushed,    // the caller has already flushed on all nodes
};

struct tablet_repair_flush_info {
    tablet_repair_flush_mode mode;
    // Mode flushed only. nullopt means the caller's flush failed, which the
    // repair reports the same way as a failure of its own flush.
    std::optional<gc_clock::time_point> time;
};

// The outcome of exporting one tablet of an Alternator table to S3. A failure that a retry
// cannot fix (for example, no access to the bucket) is reported in failure_code and
// failure_message, and fails the whole export. Other failures are exceptions, and the
// topology coordinator retries the tablet.
struct tablet_operation_alternator_export_result {
    sstring data_file_key;
    sstring etag;
    // Base64 md5 of the data file.
    sstring md5;
    int64_t item_count = 0;
    int64_t size_bytes = 0;
    sstring failure_code;
    sstring failure_message;
};

// The outcome of writing the manifests of an Alternator export to S3, after all of its tablets
// were exported. Failures are reported like in tablet_operation_alternator_export_result.
struct alternator_export_finalize_result {
    sstring manifest_key;
    sstring failure_code;
    sstring failure_message;
};

using tablet_operation_result = std::variant<tablet_operation_empty_result, tablet_operation_repair_result,
        tablet_operation_alternator_export_result>;

}

