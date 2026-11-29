/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "sstables/sstables.hh"
#include "sstables/sstable_set.hh"
#include <optional>
#include <seastar/core/shared_ptr.hh>
#include <seastar/util/log-level.hh>
#include "sstables/shared_sstable.hh"

struct incremental_repair_meta {
    lw_shared_ptr<sstables::sstable_set> sst_set;
    int64_t sstables_repaired_at = 0;
};

namespace repair {

// Each sstable looked at is logged at `level`. A caller that walks every sstable of every
// tablet periodically passes nullopt, or it would bury the repair logs under its own lines.
bool is_repaired(int64_t sstables_repaired_at, const sstables::shared_sstable& sst,
        std::optional<seastar::log_level> level = seastar::log_level::debug);
bool is_repaired(int64_t sstables_repaired_at, int64_t sstable_stats_repaired_at);

}
