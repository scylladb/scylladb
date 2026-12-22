/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <seastar/core/future.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include "dht/i_partitioner_fwd.hh"
#include "dht/token.hh"
#include "sstables/generation_type.hh"
#include "sstables/shared_sstable.hh"
#include "sstables/types.hh"
#include "sstables/version.hh"
#include "utils/log.hh"

#include <vector>

namespace replica {
class table;
class database;
} // namespace replica

struct minimal_sst_info {
    sstables::generation_type generation;
    sstables::sstable_version_types version;
    sstables::sstable_format_types format;
    // The sstable_id of the restored sstable. Set only for a table on object storage.
    // There the sstable_id is the prefix of the object names, so attach_sstable()
    // needs it to open the sstable. For a table on filesystem, the sstable_id comes
    // from the streamed Scylla.db.
    optimized_optional<sstables::sstable_id> sid;
    // The sstable_id of the backup sstable. It is the key of the rows in
    // system_distributed.snapshot_sstables, which a retried restore reads to skip the
    // sstables which are already restored.
    sstables::sstable_id source_sid;
};

// Downloads the backup sstables into `table` and returns the new sstables' info,
// grouped by the shard which owns each of them. `backup_id` names the backup
// which holds them, empty if there is none. The new sstables are left unsealed, the
// caller seals them when attaching them. `reset_repaired_at`: see clone_from_cfg.
future<std::vector<std::vector<minimal_sst_info>>> download_sstables(replica::table& table,
        const std::vector<sstables::shared_sstable>& sstables, std::string_view backup_id, logging::logger& logger,
        bool reset_repaired_at);

// Makes a downloaded sstable part of `table` and seals it. Must run on the shard
// the sstable was downloaded for.
future<sstables::shared_sstable> attach_downloaded_sstable(replica::table& table, const minimal_sst_info& min_info, logging::logger& logger);

template <std::ranges::input_range Range, typename T = std::ranges::range_value_t<Range>>
seastar::future<std::tuple<std::vector<T>, std::vector<T>>>
get_sstables_for_tablet(Range&& ranges, const dht::token_range& token_range, auto&& get_first, auto&& get_last) {
    std::vector<T> fully_contained;
    std::vector<T> partially_contained;
    for (const auto& range : ranges) {
        auto first_token = get_first(range);
        auto last_token = get_last(range);

        // Range entirely after token range -> no further ranges (larger keys) can overlap
        if (token_range.after(first_token, dht::token_comparator{})) {
            break;
        }
        // Range entirely before token range -> skip and continue scanning later (larger keys)
        if (token_range.before(last_token, dht::token_comparator{})) {
            continue;
        }

        if (token_range.contains(dht::token_range{first_token, last_token}, dht::token_comparator{})) {
            fully_contained.push_back(range);
        } else {
            partially_contained.push_back(range);
        }
        co_await coroutine::maybe_yield();
    }
    co_return std::make_tuple(std::move(fully_contained), std::move(partially_contained));
}
