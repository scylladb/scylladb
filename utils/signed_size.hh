/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <cstddef>
#include <type_traits>

namespace utils {

/// The signed counterpart of size_t: a size, count or index that can go
/// negative, or the difference between two sizes.
///
/// Use ptrdiff_t for the distance between two pointers or iterators, and
/// ssize_t only when interfacing with POSIX.
using signed_size_t = std::make_signed_t<std::size_t>;

}
