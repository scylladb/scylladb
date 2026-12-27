/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/core/semaphore.hh>

// Helpers shared by the object storage clients.
namespace utils {

// The wait can be aborted if there is an abort source.
inline seastar::future<seastar::semaphore_units<>> claim_unit(seastar::semaphore& sem, seastar::abort_source* as) {
    return as ? seastar::get_units(sem, 1, *as) : seastar::get_units(sem, 1);
}

} // namespace utils
