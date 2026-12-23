/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <optional>
#include <unordered_map>
#include <vector>

#include "compaction_backlog_manager.hh"
#include "incremental_backlog_tracker.hh"
#include "time_window_compaction_strategy.hh"
#include "sstables/sstable_set.hh"

namespace compaction {

// The ICS backlog of a subset of the sstables of a compaction group, e.g. a time window or
// level 0, for the strategies which compact such a subset with ICS. It is computed by an
// incremental_backlog_tracker, from a compaction_backlog_source handing out the sstables of
// the subset alone.
class sstable_subset_backlog final : public compaction_backlog_source {
    schema_ptr _schema;
    lw_shared_ptr<sstables::sstable_set> _sstables;
    incremental_backlog_tracker _tracker;
public:
    sstable_subset_backlog(schema_ptr schema, incremental_compaction_strategy_options options);

    void insert(const sstables::shared_sstable& sst);

    double backlog(const compaction_backlog_tracker::ongoing_writes& ow, const compaction_backlog_tracker::ongoing_compactions& oc) const;

    virtual const schema_ptr& schema() const noexcept override;

    virtual lw_shared_ptr<const sstables::sstable_set> sstables_for_backlog() const override;

    // The subset only computes a backlog, which doesn't depend on the group's rates.
    virtual rate_stats rates() const override;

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
class time_window_backlog_tracker final : public compaction_backlog_tracker::impl {
    time_window_compaction_strategy_options _twcs_options;
    incremental_compaction_strategy_options _ics_options;

    // Window lower bound -> the backlog of the window. Empty until the first backlog() after
    // the sstables changed.
    mutable std::optional<std::unordered_map<api::timestamp_type, sstable_subset_backlog>> _windows;

    api::timestamp_type lower_bound_of(api::timestamp_type timestamp) const;
public:
    time_window_backlog_tracker(time_window_compaction_strategy_options twcs_options, incremental_compaction_strategy_options ics_options);

    // FIXME: compute the target from the strategy's model.
    virtual compaction_rates rates(const compaction_backlog_source& src) const override;

    virtual double backlog(const compaction_backlog_source& src, const compaction_backlog_tracker::ongoing_writes& ow, const compaction_backlog_tracker::ongoing_compactions& oc) const override;

    // The replaced sstables are already reflected in the group's sstable set, so this
    // only invalidates the windows.
    virtual void replace_sstables(const std::vector<sstables::shared_sstable>& old_ssts, const std::vector<sstables::shared_sstable>& new_ssts) override;
};

}
