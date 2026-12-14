/*
 * Copyright (C) 2022-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "utils/exceptions.hh"

// Where the optimized implementation is not available, this tests the
// fallback implementation again.
static constexpr bool test_optimized_exception_handling = utils::internal::optimized_exception_handling_available;

#include "exceptions_test.inc.cc"
