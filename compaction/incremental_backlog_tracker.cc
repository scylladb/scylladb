/*
 * Copyright (C) 2019-present ScyllaDB
 *
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <algorithm>
#include <limits>
#include <iterator>

#include "incremental_backlog_tracker.hh"
#include "compaction.hh"
#include "sstables/sstables.hh"
#include "sstables/sstable_set.hh"
#include "utils/log.hh"

namespace compaction {

incremental_backlog_tracker::inflight_component incremental_backlog_tracker::compacted_backlog(const compaction_backlog_tracker::ongoing_compactions& ongoing_compactions) const {
    inflight_component in;
    for (auto& crp : ongoing_compactions) {
        if (!_last_result.sstable_runs_contributing_backlog.contains(crp.first->run_identifier())) {
            continue;
        }
        // Ci is left untaxed on purpose: the fixed cost belongs to the sstable existing,
        // not to the compaction reading it, so it's only retired once the sstable leaves
        // the set. Taxing Ci would cancel the tax added to Si for every sstable being
        // compacted, and prorating it would only decay it earlier.
        auto compacted = crp.second->compacted();
        in.total_bytes += compacted;
        in.contribution += compacted * log4((crp.first->data_size()));
    }
    return in;
}

incremental_backlog_tracker::backlog_calculation_result
incremental_backlog_tracker::calculate_sstables_backlog_contribution(const compaction_backlog_source& src, const incremental_compaction_strategy_options& options) {
    size_t threshold = src.effective_compaction_min_threshold();
    size_t max_threshold = src.schema()->max_compaction_threshold();
    int64_t total_bytes = 0;
    int64_t total_backlog_bytes = 0;
    float sstables_backlog_contribution = 0.0f;
    std::unordered_set<sstables::run_id> sstable_runs_contributing_backlog = {};

    // Only runs eligible for compaction are accounted for, e.g. the ones still waiting
    // for view building are left out.
    std::vector<sstables::frozen_sstable_run> all;
    for (auto& run : src.sstables_for_backlog()->all_sstable_runs()) {
        if (is_eligible_for_compaction(run)) {
            total_bytes += run->data_size();
            all.push_back(run);
        }
    }

    size_t tiers = 0;
    size_t max_runs_in_tier = 0;
    size_t eligible_tiers = 0;
    size_t eligible_runs = 0;
    std::vector<pending_tier> pending_tiers;
    const double mean_flush_size = src.stats().rates.mean_flush_size;
    if (!all.empty()) {
      auto buckets = incremental_compaction_strategy::get_buckets(all, options);
      tiers = buckets.size();
      // The average run size of each bucket, in ascending order, as buckets are sorted by size.
      std::vector<double> run_sizes;
      for (const auto& [bucket, bucket_size] : buckets) {
          run_sizes.push_back(double(bucket_size) / bucket.size());
      }
      // The flush tier: the first tier whose runs are at least the size of the flushed
      // sstables. Every flushed byte passes through it. Each tier above it is one more
      // compaction the data went through.
      size_t flush_tier = std::ranges::lower_bound(run_sizes, flush_tier_size(mean_flush_size, options)) - run_sizes.begin();
      for (size_t i = 0; i < buckets.size(); i++) {
        auto& bucket = buckets[i].first;
        max_runs_in_tier = std::max(max_runs_in_tier, bucket.size());
        if (!incremental_compaction_strategy::is_bucket_interesting(bucket, threshold)) {
            continue;
        }
        eligible_tiers++;
        // The runs the tier's next compaction reads, at most what one compaction takes.
        // Runs being compacted are still in the set and count: the tier has work until
        // the compaction ends.
        auto runs = std::min(bucket.size(), max_threshold);
        eligible_runs += runs;
        pending_tiers.push_back(pending_tier{
            .runs = runs,
            .run_size = run_sizes[i],
            .tiers_below = i > flush_tier ? i - flush_tier : 0,
        });
        for (const sstables::frozen_sstable_run& run_ptr : bucket) {
            auto& run = *run_ptr;
            auto data_size = run.data_size();
            if (data_size > 0) {
                // Si is taxed with the fixed cost of every sstable in the run, where it
                // weighs the work, but not inside the log. See sstable_backlog_fixed_cost.
                auto size = effective_backlog_size(data_size, run.all().size());
                total_backlog_bytes += size;
                sstables_backlog_contribution += size * log4(data_size);
                sstable_runs_contributing_backlog.insert((*run.all().begin())->run_identifier());
            }
        }
      }
    }
    return backlog_calculation_result{
        .total_bytes = total_bytes,
        .total_backlog_bytes = total_backlog_bytes,
        .sstables_backlog_contribution = sstables_backlog_contribution,
        .sstable_runs_contributing_backlog = std::move(sstable_runs_contributing_backlog),
        .threshold = unsigned(threshold),
        .runs = all.size(),
        .tiers = tiers,
        .max_runs_in_tier = max_runs_in_tier,
        .eligible_tiers = eligible_tiers,
        .eligible_runs = eligible_runs,
        .pending_tiers = std::move(pending_tiers),
        .mean_flush_size = mean_flush_size,
    };
}

void incremental_backlog_tracker::refresh(const compaction_backlog_source& src) const {
    if (!_backlog_dirty && _last_result.threshold == src.effective_compaction_min_threshold()) {
        return;
    }
    _last_result = calculate_sstables_backlog_contribution(src, _options);
    _backlog_dirty = false;
}

double incremental_backlog_tracker::urgency_factor(double threshold) const {
    return _last_result.eligible_tiers > 0 ? _last_result.eligible_runs / (_last_result.eligible_tiers * threshold) : 1;
}

incremental_backlog_tracker::ingestion_signals incremental_backlog_tracker::ingestion(const compaction_group_stats& stats) {
    ingestion_signals signals;
    const auto& input = stats.rates.completed_input_bytes;
    if (input.amount() > 0) {
        signals.survival_ratio = stats.rates.completed_output_bytes.amount() / input.amount();
    }
    const auto reads = stats.table_operations.reads.amount();
    const auto writes = stats.table_operations.writes.amount();
    signals.reads_per_write = writes > 0 ? reads / writes : (reads > 0 ? std::numeric_limits<double>::infinity() : 0);
    signals.sstables_per_read = stats.read_amplification.mean_sstables_read();
    signals.disk_utilization = stats.disk_utilization;
    // Unknown signals rule out the discount: the survival ratio before a compaction ended,
    // and the disk utilization without a disk space monitor.
    if (signals.survival_ratio < 0 || signals.disk_utilization < 0 || signals.disk_utilization >= max_disk_utilization) {
        return signals;
    }
    // Where a signal lies in its range, from `none`, scored 0, to `full`, scored 1.
    auto signal_score = [] (double value, signal_range range) {
        return std::clamp((value - range.none) / (range.full - range.none), 0.0, 1.0);
    };
    signals.score = std::min({
        signal_score(signals.survival_ratio, survival_ratio_range),
        signal_score(signals.reads_per_write, reads_per_write_range),
        signal_score(signals.sstables_per_read, sstables_per_read_range),
    });
    return signals;
}

compaction_rates incremental_backlog_tracker::rates(const compaction_backlog_source& src) const {
    refresh(src);
    auto stats = src.stats();
    // The threshold the tiers were found eligible by.
    double threshold = _last_result.threshold;

    // A tier with r runs of size S holds r * S bytes to compact. It is due again once
    // threshold more runs arrive, threshold * S / inflow seconds later. To finish by then,
    // compaction has to read
    //
    //     r * S / (threshold * S / inflow + refill_tax)
    //
    // S cancels, apart from the tax: a bigger tier takes longer to compact, but also longer
    // to refill. A tier at the threshold needs its inflow. A tier below the threshold has
    // nothing to compact and needs nothing. A tier with more than threshold runs also asks
    // for a repayment_refills'th of the excess, so it shrinks every refill:
    //
    //     (threshold + (r - threshold) / repayment_refills) * S / (threshold * S / inflow + refill_tax)
    //
    // The flush tier, whose runs are the size of the flushed sstables, receives every
    // flushed byte, so its inflow is the flush rate. A tier above it receives what survived
    // the compactions below: the flush rate times the survival ratio of regular compaction
    // over the last two hours, once per tier below. This uses one ratio for all tiers, though
    // higher tiers usually have a lower one. A tier of runs smaller than the flushed sstables,
    // e.g. of tiny flushes, is charged the whole flush rate, at most what it receives.
    // When nothing was flushed within the window, no tier has inflow, and the target is 0.
    //
    // While the data is only being ingested, the need of every tier is discounted, see
    // max_tier_growth. While data is flushed and a tier is pending, the target never drops
    // below the flush rate, which the refill tax or the discount could otherwise take it under.
    auto signals = ingestion(stats);
    // What the discount leaves of the target: 1 without discount, full_discount_factor with
    // the full discount.
    auto discount_factor = 1 - signals.score * (1 - full_discount_factor);
    auto urgency = urgency_factor(threshold);
    const auto& flushed = stats.rates.flushed_bytes;
    const bool flushing = flushed.amount() > 0;
    // The part of what a compaction reads that it writes back out; all of it until a regular
    // compaction ended.
    const auto& compacted_input = stats.rates.completed_input_bytes;
    const double survival_ratio = compacted_input.amount() > 0 ? std::clamp(stats.rates.completed_output_bytes.amount() / compacted_input.amount(), 0.0, 1.0) : 1.0;
    utils::rate<utils::units::bytes> needed;
    // Each pending tier's runs, average run size, tiers below it, inflow and need, for the log.
    const bool log_tiers = compaction_rates_logger.is_enabled(seastar::log_level::debug);
    std::string tiers_log;
    for (const auto& tier : _last_result.pending_tiers) {
        // tiers_below is 0 for the flush tier and the tiers of smaller runs.
        auto inflow = flushed * std::pow(survival_ratio, tier.tiers_below);
        double per_second = 0;
        if (inflow.per_second() > 0) {
            auto refill = threshold * tier.run_size / inflow.per_second() + std::chrono::duration<double>(refill_tax).count();
            auto runs_for_next_refill = threshold + (tier.runs - threshold) / repayment_refills;
            per_second = runs_for_next_refill * tier.run_size / refill * discount_factor;
            needed = needed + utils::rate<utils::units::bytes>(per_second * inflow.interval().count(), inflow.interval());
        }
        if (log_tiers) {
            fmt::format_to(std::back_inserter(tiers_log), "{}{} runs of {:.0f} B, {} tiers below, inflow {:.0f} B/s, needed {:.0f} B/s",
                    tiers_log.empty() ? "" : "; ", tier.runs, tier.run_size, tier.tiers_below, inflow.per_second(), per_second);
        }
    }
    auto target = needed;
    if (flushing) {
        target = _last_result.eligible_tiers == 0 ? flushed * 0.0 : (needed.per_second() > flushed.per_second() ? needed : flushed);
    }

    compaction_rates_logger.debug("{}.{}: flushed {:.0f} B/s over {}s, {} runs in {} pending tiers of {} tiers ({} runs, {} at most in a tier), threshold {}, "
            "point reads {:.1f}/s touching {:.2f} sstables over {}s, reads per write {:.4f}, disk utilization {:.2f}, "
            "ingestion score {:.2f}, discount factor {:.2f}, urgency {:.2f}, "
            "needed by the pending tiers {:.0f} B/s over {}s, target {:.0f} B/s, achieved {:.0f} B/s over {}s and {:.0f} B/s over {}s, "
            "survival ratio {:.2f} of {:.0f} bytes compacted over {}s, pending tiers [{}]",
            src.schema()->ks_name(), src.schema()->cf_name(), stats.rates.flushed_bytes.per_second(), stats.rates.flushed_bytes.interval().count(),
            _last_result.eligible_runs, _last_result.eligible_tiers, _last_result.tiers, _last_result.runs, _last_result.max_runs_in_tier, threshold,
            stats.read_amplification.point_reads.per_second(), signals.sstables_per_read, stats.read_amplification.point_reads.interval().count(),
            signals.reads_per_write, signals.disk_utilization, signals.score, discount_factor, urgency,
            needed.per_second(), needed.interval().count(), target.per_second(),
            stats.rates.compacted_bytes.per_second(), stats.rates.compacted_bytes.interval().count(),
            stats.rates.compacted_bytes_long.per_second(), stats.rates.compacted_bytes_long.interval().count(),
            survival_ratio, compacted_input.amount(), compacted_input.interval().count(), tiers_log);
    return compaction_rates{
        .target = target,
        .achieved = stats.rates.compacted_bytes,
        .achieved_long = stats.rates.compacted_bytes_long,
    };
}

incremental_backlog_tracker::incremental_backlog_tracker(incremental_compaction_strategy_options options) : _options(std::move(options)) {}

double incremental_backlog_tracker::backlog(const compaction_backlog_source& src, const compaction_backlog_tracker::ongoing_writes& ow, const compaction_backlog_tracker::ongoing_compactions& oc) const {
    refresh(src);

    inflight_component compacted = compacted_backlog(oc);

    // Bail out if effective backlog is zero
    if (_last_result.total_backlog_bytes <= compacted.total_bytes) {
        return 0;
    }

    // Formula for each SSTable is (Si - Ci) * log(T / Si)
    // Which can be rewritten as: ((Si - Ci) * log(T)) - ((Si - Ci) * log(Si))
    //
    // For the meaning of each variable, please refer to the doc in incremental_backlog_tracker.hh

    // Sum of (Si - Ci) for all SSTables contributing backlog
    auto effective_backlog_bytes = _last_result.total_backlog_bytes - compacted.total_bytes;

    // Sum of (Si - Ci) * log (Si) for all SSTables contributing backlog
    auto sstables_contribution = _last_result.sstables_backlog_contribution - compacted.contribution;
    // This is subtracting ((Si - Ci) * log (Si)) from ((Si - Ci) * log(T)), yielding the final backlog
    auto b = (effective_backlog_bytes * log4(_last_result.total_bytes)) - sstables_contribution;
    return b > 0 ? b : 0;
}

void incremental_backlog_tracker::replace_sstables(const std::vector<sstables::shared_sstable>& old_ssts, const std::vector<sstables::shared_sstable>& new_ssts) {
    // Defer backlog contribution recalculation to the next backlog() call,
    // avoiding O(N^2) cost when many sstables are added in a batch (e.g. boot).
    _backlog_dirty = true;
}

}
