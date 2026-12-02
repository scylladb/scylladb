/*
 * Copyright (C) 2019-present ScyllaDB
 *
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <cmath>

#include "compaction_backlog_manager.hh"
#include "incremental_compaction_strategy.hh"

namespace compaction {

// Backlog for one SSTable run under ICS:
//
//   (1) Bi = Ei * log4 (T / Si),
//
// where Ei is the effective size of the run, Si is the Size of this run, and T is
// the total size of the Table.
//
// To calculate the backlog, we can use the logarithm in any base, but we choose
// 4 as that is the historical minimum for the number of runs being compacted
// together. Although now that minimum could be lifted, this is still a good number
// of runs to aim for in a compaction execution.
//
// T, the total table size, is defined as
//
//   (2) T = Sum(i = 0...N) { Si }.
//
// Ei, the effective size, is defined as
//
//   (3) Ei = Si - Ci,
//
// where Ci is the total amount of bytes already compacted for this run.
// For runs that are not under compaction, Ci = 0 and Si = Ei.
//
// Using the fact that log(a / b) = log(a) - log(b), we rewrite (1) as:
//
//   Bi = Ei log4(T) - Ei log4(Si)
//
// For the entire Table, the Aggregate Backlog (A) is
//
//   A = Sum(i = 0...N) { Ei * log4(T) - Ei * log4(Si) },
//
// which can be expressed as a sum of a table component and a run component:
//
//   A = Sum(i = 0...N) { Ei } * log4(T) - Sum(i = 0...N) { Ei * log4(Si) },
//
// and if we define C = Sum(i = 0...N) { Ci }, then we can write
//
//   A = (T - C) * log4(T) - Sum(i = 0...N) { (Si - Ci)* log4(Si) }.
//
// Because the number of runs can be quite big, we'd like to keep iterations to a minimum.
// We can do that if we rewrite the expression above one more time, yielding:
//
//   (4) A = T * log4(T) - C * log4(T) - (Sum(i = 0...N) { Si * log4(Si) } - Sum(i = 0...N) { Ci * log4(Si) }
//
// When runs are added or removed, we update the static parts of the equation, and
// every time we need to compute the backlog we use the most up-to-date estimate of Ci to
// calculate the compacted parts, having to iterate only over the runs that are compacting,
// instead of all of them. Only runs in a size tier holding at least min_threshold runs
// contribute to the backlog, and the writes in progress are not accounted for.
//
// The runs are taken directly from the sstable set of the compaction group the
// backlog is computed for, rather than being maintained by the tracker on every
// sstable replacement.
class incremental_backlog_tracker final : public compaction_backlog_tracker::impl {
    incremental_compaction_strategy_options _options;

    // Whether the sstables changed since _last_result was calculated. Marked mutable, as
    // the cache is updated on the first backlog() or rates() call after a change.
    mutable bool _backlog_dirty = true;
    // A tier with enough runs to compact: the runs its next compaction reads, their average
    // size, and the number of tiers below it, down to the flush tier.
    struct pending_tier {
        size_t runs;
        double run_size;
        size_t tiers_below;
    };

    // How urgent compaction is, for the log: the runs the eligible tiers hold divided by
    // the runs they would hold at the threshold. 1 when every eligible tier has just reached
    // the threshold, more the further past the threshold the tiers are, and 1 when no tier
    // is eligible.
    double urgency_factor(double threshold) const;
    // The smallest average run size of the flush tier: bucket_low times the average flush
    // size, as ICS groups runs into tiers.
    static double flush_tier_size(double mean_flush_size, const incremental_compaction_strategy_options& options) {
        return mean_flush_size * options.bucket_low;
    }

    // A tier with more runs than the threshold is behind. Each time it fills up again,
    // it asks to compact the runs it is behind by, divided by repayment_refills, on top
    // of the usual ones, so it catches up a little at a time. Catching up all at once
    // asks for too much: a tier of 16 runs at threshold 4 would ask for 4 times the rate
    // its data arrives at. A larger value asks for less each time, but catches up slower.
    static constexpr double repayment_refills = 2;

    // While the data is only being ingested, the target is discounted, so regular compaction
    // falls a little behind: a tier compacts more runs at once, and the data is rewritten
    // fewer times. A tier with r runs asks for (1 + (r - threshold) / (repayment_refills *
    // threshold)) times the rate its data arrives at, times what the discount leaves of
    // the target, and stops growing once that is 1. Under the full discount, a tier grows
    // to at most max_tier_growth times the threshold, so compaction can still catch up
    // once the ingestion ends.
    static constexpr double max_tier_growth = 2;
    // The discount factor, what the discount leaves of the target, under the full discount.
    static constexpr double full_discount_factor = repayment_refills / (repayment_refills + max_tier_growth - 1);

    // The signals telling whether the data is only being ingested. Each allows no discount
    // at one end of a range, the full discount at the other end, and part of it in between.
    // The weakest signal decides, so a single signal ruling out the discount is enough.
    struct signal_range {
        // At this value or beyond it, away from `full`, no discount.
        double none;
        // At this value or beyond it, away from `none`, the full discount.
        double full;
    };
    // The survival ratio of compaction: the part of the data a compaction reads that it
    // writes back out. 1 when all the data is unique; lower when data is overwritten or
    // deleted, which isn't only ingested.
    static constexpr signal_range survival_ratio_range{.none = 0.95, .full = 1};
    // The reads of the table per write: ingested data is hardly read.
    static constexpr signal_range reads_per_write_range{.none = 0.01, .full = 0};
    // The sstables a point read touches: a few reads touching many sstables still pay.
    static constexpr signal_range sstables_per_read_range{.none = 1.1, .full = 1};
    // The used part of the disk, from which no discount applies, whatever the others are.
    static constexpr double max_disk_utilization = 0.8;

    struct ingestion_signals {
        // The survival ratio of compaction, or -1 until a regular compaction ended.
        double survival_ratio = -1;
        double reads_per_write = 0;
        double sstables_per_read = 0;
        double disk_utilization = -1;
        // Between 0, for no discount, and 1, for the full discount.
        double score = 0;
    };
    static ingestion_signals ingestion(const compaction_group_stats& stats);

    // Added to the refill period of every tier, so that a tier refilled within a fraction
    // of a second, e.g. one of tiny runs while tiny sstables are being flushed, asks for no
    // more than the bytes it holds per refill_tax.
    static constexpr std::chrono::seconds refill_tax{1};

    struct inflight_component {
        int64_t total_bytes = 0;
        double contribution = 0;
    };

    inflight_component compacted_backlog(const compaction_backlog_tracker::ongoing_compactions& ongoing_compactions) const;

    struct backlog_calculation_result {
        int64_t total_bytes = 0;
        int64_t total_backlog_bytes = 0;
        float sstables_backlog_contribution = 0.0f;
        std::unordered_set<sstables::run_id> sstable_runs_contributing_backlog;
        // The effective threshold the tiers were found eligible by. It can change while the
        // sstables don't, e.g. with compaction_enforce_min_threshold or once bootstrap ends,
        // so the result is recalculated then too.
        unsigned threshold = 0;
        // The runs eligible for compaction and the tiers they fall into, for the log.
        size_t runs = 0;
        size_t tiers = 0;
        size_t max_runs_in_tier = 0;
        // The tiers with enough runs to compact and the runs their next compactions read:
        // what the target is made of.
        size_t eligible_tiers = 0;
        size_t eligible_runs = 0;
        std::vector<pending_tier> pending_tiers;
        // The average flush size the tiers were placed by, so rates() uses the same flush tier.
        double mean_flush_size = 0;
    };
    // The last calculated backlog contribution of the sstables and the tiers they fall
    // into, recalculated when _backlog_dirty is set.
    mutable backlog_calculation_result _last_result;

    // Recalculates _last_result if the sstables, or the effective threshold, changed since the last time.
    void refresh(const compaction_backlog_source& src) const;

public:
    static double log4(double x) {
        static const double inv_log_4 = 1.0f / std::log(4);
        return log(x) * inv_log_4;
    }

    static backlog_calculation_result calculate_sstables_backlog_contribution(const compaction_backlog_source& src, const incremental_compaction_strategy_options& options);

    incremental_backlog_tracker(incremental_compaction_strategy_options options);

    virtual double backlog(const compaction_backlog_source& src, const compaction_backlog_tracker::ongoing_writes& ow, const compaction_backlog_tracker::ongoing_compactions& oc) const override;
    // The target is the sum, over the tiers with at least min_threshold runs, of what each
    // needs so its compaction ends by the time the tier has min_threshold new runs. See the
    // comment in rates() for how it is computed.
    virtual compaction_rates rates(const compaction_backlog_source& src) const override;

    // The replaced sstables are already reflected in the group's sstable set, so this
    // only invalidates the cached backlog contribution.
    virtual void replace_sstables(const std::vector<sstables::shared_sstable>& old_ssts, const std::vector<sstables::shared_sstable>& new_ssts) override;
};

}
