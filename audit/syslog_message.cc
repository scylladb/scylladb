/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "audit/syslog_message.hh"

#include <array>
#include <chrono>
#include <ctime>

#include <fmt/chrono.h>

namespace audit {

std::string_view syslog_local_time() {
    // Formatted at most once a second on each shard, since localtime_r() takes a process-wide lock.
    static thread_local std::time_t formatted_at = -1;
    static thread_local std::array<char, 32> formatted;
    static thread_local size_t size = 0;
    auto now = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
    if (now != formatted_at) {
        tm time;
        localtime_r(&now, &time);
        size = fmt::format_to_n(formatted.data(), formatted.size(), "{:%h %e %T}", time).out - formatted.data();
        formatted_at = now;
    }
    return std::string_view(formatted.data(), size);
}

}
