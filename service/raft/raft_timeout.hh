// Copyright (C) 2024-present ScyllaDB
// SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

#pragma once

#include "seastarx.hh"
#include <source_location>

#include <optional>

namespace service {

struct raft_timeout {
    std::source_location loc = std::source_location::current();
    std::optional<lowres_clock::time_point> value;
};

}
