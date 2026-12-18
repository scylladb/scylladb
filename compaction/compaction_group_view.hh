/*
 * Copyright (C) 2021-present ScyllaDB
 *
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <algorithm>
#include <chrono>
#include <functional>
#include <optional>

#include <seastar/core/condition-variable.hh>
#include <seastar/core/loop.hh>

#include "schema/schema_fwd.hh"
#include "sstables/open_info.hh"
#include "compaction_descriptor.hh"

class reader_permit;

namespace sstables {
class sstable_set;
class sstables_manager;
struct sstable_writer_config;
}

namespace compaction {
class compaction_strategy;
class compaction_strategy_state;
class compaction_backlog_tracker;

// The number of runs a tier needs for regular compaction to compact it: min_threshold
// if it's enforced, otherwise as few as two.
inline unsigned effective_min_threshold(unsigned min_threshold, bool enforce_min_threshold) noexcept {
    return enforce_min_threshold ? min_threshold : std::min(min_threshold, 2u);
}

class compaction_group_view {
public:
    virtual ~compaction_group_view() {}
    virtual dht::token_range token_range() const noexcept = 0;
    virtual const schema_ptr& schema() const noexcept = 0;
    // min threshold as defined by table.
    virtual unsigned min_compaction_threshold() const noexcept = 0;
    virtual std::optional<std::chrono::seconds> scrub_period() const noexcept = 0;
    // The number of runs a tier needs for regular compaction to compact it.
    virtual unsigned effective_compaction_min_threshold() const noexcept = 0;
    virtual future<lw_shared_ptr<const sstables::sstable_set>> main_sstable_set() const = 0;
    virtual future<lw_shared_ptr<const sstables::sstable_set>> maintenance_sstable_set() const = 0;
    // Calls `func` for each sstable of this view (main or maintenance) until it returns stop_iteration::yes,
    // and returns whether it did; need not materialize the view's sets. Whether an sstable belongs to the view
    // may be decided as it is visited, so one whose classification changes during the scan may be missed. The
    // default body captures the two sets separately, so an sstable that moves between them in between may be
    // visited twice.
    virtual future<stop_iteration> for_each_sstable_until(std::function<stop_iteration(const sstables::shared_sstable&)> func) const;
    // True iff any sstable of this view (main or maintenance) satisfies `pred`; need not materialize the view's sets.
    virtual future<bool> has_sstable(std::function<bool(const sstables::shared_sstable&)> pred) const;
    // All the sstables of this view, of both the main and the maintenance sets. An sstable which
    // is moved from one set to the other meanwhile must be returned exactly once.
    virtual future<std::vector<sstables::shared_sstable>> all_sstables() const;
    // Calls `func` for every sstable of this view (main or maintenance), as for_each_sstable_until() does.
    future<> for_each_sstable(std::function<void(const sstables::shared_sstable&)> func) const;
    // The sstable set tombstone gc consults, and whether it has to consult the memtables at
    // all: not when it considers only the repaired sstable set, whose data is always newer
    // than any GC-eligible tombstone. Both depend on the tombstone_gc mode, hence the schema
    // parameter: a compaction decides them from the schema it runs with, not from the table's
    // current one, which can change while it runs.
    virtual lw_shared_ptr<const sstables::sstable_set> sstable_set_for_tombstone_gc(const ::schema& s) const = 0;
    virtual bool skip_memtable_for_tombstone_gc(const ::schema& s) const noexcept = 0;
    virtual std::unordered_set<sstables::shared_sstable> fully_expired_sstables(const std::vector<sstables::shared_sstable>& sstables, gc_clock::time_point compaction_time) const = 0;
    virtual const std::vector<sstables::shared_sstable>& compacted_undeleted_sstables() const noexcept = 0;
    virtual compaction_strategy& get_compaction_strategy() const noexcept = 0;
    virtual compaction_strategy_state& get_compaction_strategy_state() noexcept = 0;
    virtual reader_permit make_compaction_reader_permit() const = 0;
    virtual sstables::sstables_manager& get_sstables_manager() noexcept = 0;
    virtual sstables::shared_sstable make_sstable(sstables::sstable_state) const = 0;
    virtual sstables::shared_sstable make_sstable(sstables::sstable_state, sstables::sstable_version_types) const = 0;
    virtual sstables::sstable_writer_config configure_writer(sstring origin) const = 0;
    virtual api::timestamp_type min_memtable_timestamp() const = 0;
    virtual api::timestamp_type min_memtable_live_timestamp() const = 0;
    virtual api::timestamp_type min_memtable_live_row_marker_timestamp() const = 0;
    virtual bool memtable_has_key(const dht::decorated_key& key) const = 0;
    virtual future<> on_compaction_completion(compaction_completion_desc desc, sstables::offstrategy offstrategy) = 0;
    // Gives the sstables, which have to be in the main set, the run identifier, in memory only.
    // The main set is replaced by one which indexes them by it. The run identifier has to be a
    // new one, which no sstable of the main set has, and the sstables must not overlap one
    // another. If this fails, nothing is changed.
    virtual future<> set_run_identifier(std::vector<sstables::shared_sstable> sstables, sstables::run_id run_identifier) = 0;
    // Counts bytes regular compaction compacted in the group, for the compaction controller.
    virtual void add_compacted_bytes(uint64_t bytes) noexcept = 0;
    virtual bool is_auto_compaction_disabled_by_user() const noexcept = 0;
    virtual bool tombstone_gc_enabled() const noexcept = 0;
    virtual tombstone_gc_state get_tombstone_gc_state() const noexcept = 0;
    virtual compaction_backlog_tracker& get_backlog_tracker() = 0;
    virtual const std::string get_group_id() const noexcept = 0;
    virtual seastar::condition_variable& get_staging_done_condition() noexcept = 0;
    virtual dht::token_range get_token_range_after_split(const dht::token& t) const noexcept = 0;
    virtual int64_t get_sstables_repaired_at() const noexcept = 0;
};

} // namespace compaction

namespace fmt {

template <>
struct formatter<compaction::compaction_group_view> : formatter<string_view> {
    template <typename FormatContext>
    auto format(const compaction::compaction_group_view& t, FormatContext& ctx) const {
        auto s = t.schema();
        return fmt::format_to(ctx.out(), "{}.{} compaction_group={}", s->ks_name(), s->cf_name(), t.get_group_id());
    }
};

} // namespace fmt
