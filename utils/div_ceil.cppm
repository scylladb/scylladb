/*
 * Copyright (C) 2017-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

export module utils.div_ceil;

import std.compat;

// Attached to the global module: ordinary translation units define or
// forward-declare what this declares.
export extern "C++" {

inline auto
div_ceil(std::integral auto dividend, std::integral auto divisor) {
    return (dividend + divisor - 1) / divisor;
}

} // export
