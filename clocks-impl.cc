/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
module scylla:clocks_impl_impl;
import :clocks_impl;
import :gc_clock;
import :db_clock;
import :db.timeout_clock;
import :mutation.timestamp;
import :mutation.tombstone;

import fmt;
std::atomic<int64_t> clocks_offset;

std::string format_timestamp(api::timestamp_type ts) {
    std::chrono::system_clock::time_point when{api::timestamp_clock::duration(ts)};
    return fmt::format("{:%Y/%m/%d %T}", when);
}
