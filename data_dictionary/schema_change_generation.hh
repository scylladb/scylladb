/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <cstdint>

namespace data_dictionary {

// Counts changes to the in-memory schema on this shard. Schema objects (keyspaces,
// tables, user functions, and the sets holding them) stamp themselves with the
// count at their last change, so a snapshot taken at count S can tell whether
// anything it reads changed after it was taken (its stamp is greater than S).
enum class schema_change_generation : uint64_t {};
schema_change_generation current_schema_change_generation() noexcept;
schema_change_generation next_schema_change_generation() noexcept;

}
