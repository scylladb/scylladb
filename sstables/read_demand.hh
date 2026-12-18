/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <cstdint>

namespace sstables {

// Shared between a parser and the data source under it: the bytes the parser still
// needs to finish the value it is reading, so the source can return them in one buffer.
struct read_demand {
    uint64_t bytes = 0;
};

} // namespace sstables
