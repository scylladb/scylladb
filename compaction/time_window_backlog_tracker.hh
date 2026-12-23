/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <map>
#include <optional>
#include <unordered_map>
#include <vector>

#include <seastar/core/lowres_clock.hh>

#include "compaction_backlog_manager.hh"
#include "incremental_backlog_tracker.hh"
#include "time_window_compaction_strategy.hh"
#include "sstables/sstable_set.hh"
#include "utils/moving_average_rate.hh"

namespace compaction {

// The ICS backlog of a subset of the sstables of a compaction group, e.g. a time window or
// level 0, for the strategies which compact such a subset with ICS. It is computed by an
// incremental_backlog_tracker, from a compaction_backlog_source handing out the sstables of
// the subset alone.
class sstable_subset_backlog final : public compaction_backlog_source {
    schema_ptr _schema;
    lw_shared_ptr<sstables::sstable_set> _sstables;
    incremental_backlog_tracker _tracker;
    // The bytes flushed into the subset, the inflow of its tiers.
    utils::rate<utils::units::bytes> _flushed;
public:
    sstable_subset_backlog(schema_ptr schema, incremental_compaction_strategy_options options);

    void insert(const sstables::shared_sstable& sst);

    double backlog(const compaction_backlog_tracker::ongoing_writes& ow, const compaction_backlog_tracker::ongoing_compactions& oc) const;

    // The ICS target of the subset's tiers, given the bytes flushed into the subset.
    utils::rate<utils::units::bytes> target(utils::rate<utils::units::bytes> flushed);

    virtual const schema_ptr& schema() const noexcept override;

    virtual lw_shared_ptr<const sstables::sstable_set> sstables_for_backlog() const override;

    // Only the flushed rate is used, for the target.
    virtual rate_stats rates() const override;

    // The subset doesn't average flushes: its flushed rate is given.
    virtual flushed_bytes_window_params flushed_bytes_params() const noexcept override;

    // Keeps the subset's backlog at the schema's min_threshold. The strategies compacting
    // a subset with ICS choose the threshold of each subset themselves.
    virtual unsigned effective_compaction_min_threshold() const noexcept override;
};

// The backlog for TWCS is just the sum of the individual backlogs in each time window. Each window
// is compacted with ICS, so its backlog is the ICS backlog of the runs in it.
//
// The sstables are grouped into their windows on the first backlog() after they change. Each
// window takes the compacted parts of the compactions in progress off the runs of its own it
// reads from, which are matched by run identifier. Sstables written by an older compaction
// spanning multiple windows may share it across windows, so each window is only given the
// compactions in progress of its own sstables. As with ICS, the writes in progress aren't
// accounted for.
//
// The target is the sum of the ICS targets of the windows, each with the bytes flushed into
// it as the inflow of its tiers. Flushes are split by window, so they land mostly in the
// active window, and in the previous one for a while after it closes. The flushes into each
// window are averaged as the group averages its flushed bytes, so the rates of the windows
// add up to the group's: once a window closes, its rate decays over the rate window while the
// active one's grows. So a window that just closed keeps asking for its tiers while TWCS
// finishes compacting it, until its last flush leaves the rate window.
class time_window_backlog_tracker final : public compaction_backlog_tracker::impl {
    using flushed_rate = utils::moving_average_rate<utils::units::bytes, uint64_t, seastar::lowres_clock>;

    time_window_compaction_strategy_options _twcs_options;
    incremental_compaction_strategy_options _ics_options;

    // Window lower bound -> the backlog of the window. Empty until the first backlog() after
    // the sstables changed.
    mutable std::optional<std::unordered_map<api::timestamp_type, sstable_subset_backlog>> _windows;

    // Window lower bound -> the bytes flushed into the window. Kept for the newest window
    // flushed into, which is the active one, and for older ones while anything was flushed
    // into them within the rate window.
    mutable std::map<api::timestamp_type, flushed_rate> _flushed;

    api::timestamp_type lower_bound_of(api::timestamp_type timestamp) const;

    std::unordered_map<api::timestamp_type, sstable_subset_backlog>& windows(const compaction_backlog_source& src) const;

    // Drops the rates of the older windows nothing was flushed into within the rate window.
    void drop_idle_windows(seastar::lowres_clock::time_point now) const;
public:
    time_window_backlog_tracker(time_window_compaction_strategy_options twcs_options, incremental_compaction_strategy_options ics_options);

    virtual compaction_rates rates(const compaction_backlog_source& src) const override;

    virtual double backlog(const compaction_backlog_source& src, const compaction_backlog_tracker::ongoing_writes& ow, const compaction_backlog_tracker::ongoing_compactions& oc) const override;

    // The replaced sstables are already reflected in the group's sstable set, so this
    // only invalidates the windows.
    virtual void replace_sstables(const std::vector<sstables::shared_sstable>& old_ssts, const std::vector<sstables::shared_sstable>& new_ssts) override;

    virtual void memtable_flushed(const compaction_backlog_source& src, const std::vector<sstables::shared_sstable>& ssts) override;

    // rates() and memtable_flushed() at the given time, which tests choose.
    compaction_rates rates_at(const compaction_backlog_source& src, seastar::lowres_clock::time_point now) const;
    // A window whose rate was dropped is averaged again from the group's start, so the
    // time it wasn't averaged counts as idle, and its rate rises from zero.
    void memtable_flushed_at(const compaction_backlog_source& src, const std::vector<sstables::shared_sstable>& ssts,
            seastar::lowres_clock::time_point now);
};

}
