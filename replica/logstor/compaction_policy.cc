/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#include "replica/logstor/compaction_policy.hh"
#include "replica/logstor/compaction.hh"
#include "replica/logstor/ondisk.hh"
#include <algorithm>
#include <cmath>
#include <new>
#include <optional>
#include <span>

#include <seastar/core/align.hh>

namespace replica::logstor {

uint64_t compaction_space_floor(uint64_t segment_count, double fraction) noexcept {
    // The fraction is a config value with no range check at the config layer. Anything that is not
    // a fraction leaves only the minimum.
    fraction = std::isfinite(fraction) ? std::clamp(fraction, 0.0, max_space_floor_fraction) : 0.0;
    // The floor is at least two batches, so that make_compaction_limits() lets two jobs of the
    // smallest batch run in parallel. The minimum has its own limit, so that the space floor is not
    // most of a small disk.
    const auto minimum = std::min<uint64_t>(2 * min_segments_per_compaction, std::max<uint64_t>(1, segment_count / 8));
    return std::max(static_cast<uint64_t>(fraction * double(segment_count)), minimum);
}

compaction_limits make_compaction_limits(uint64_t space_floor) noexcept {
    // Below one batch the relation cannot hold, so the limits are one job of the smallest batch
    // that can reclaim.
    const auto budget = std::max<uint64_t>(space_floor, min_segments_per_compaction);
    // Spend the budget on concurrency first, up to the number of jobs the buffer pool can carry,
    // then give what is left to the batch. Both directions of the clamp matter: a batch below
    // min_segments_per_compaction cannot reclaim, and one above max_segments_per_compaction makes a
    // single job hold its group for too long.
    const auto parallelism = std::clamp<uint64_t>(budget / min_segments_per_compaction, 1, max_auto_compaction_parallelism);
    const auto batch_cap = std::clamp<uint64_t>(budget / parallelism, min_segments_per_compaction, max_segments_per_compaction);

    return {
        .auto_parallelism = static_cast<size_t>(parallelism),
        .batch_cap = static_cast<size_t>(batch_cap)
    };
}

utilization_threshold_curve make_utilization_threshold_curve(uint64_t segment_count, uint64_t space_floor,
        double threshold, double anchor_fraction, double ceiling_fraction, double min_threshold) noexcept {
    // Returns the fraction of the disk in whole segments. A value that is not a usable fraction
    // means "not configured".
    auto segments_of = [segment_count] (double fraction) -> std::optional<uint64_t> {
        if (!std::isfinite(fraction) || fraction <= 0) {
            return std::nullopt;
        }
        return static_cast<uint64_t>(std::llround(std::min(fraction, 1.0) * double(segment_count)));
    };
    // The free level cannot reach an anchor above half of the disk once the disk holds data, so the
    // space pressure never falls to 0. The pressure band and the decrease of the threshold must
    // have a width. A configuration without one gets the smallest width, and not a division by
    // zero.
    const auto anchor = std::max<uint64_t>(std::min(segments_of(anchor_fraction).value_or(2 * space_floor), segment_count / 2),
            space_floor + 1);
    const auto ceiling = std::max<uint64_t>(segments_of(ceiling_fraction).value_or(0), anchor + 1);
    // The thresholds are config values with no range check at the config layer. A negative
    // threshold or NaN applies as 0, and a threshold above 1 applies as 1.
    const auto bounded_threshold = !(threshold >= 0) ? 0.0 : std::min(threshold, 1.0);
    return utilization_threshold_curve{
        .space_floor = space_floor,
        .anchor = anchor,
        .ceiling = ceiling,
        .threshold = bounded_threshold,
        .min_threshold = std::isfinite(min_threshold) ? std::clamp(min_threshold, 0.0, bounded_threshold) : 0.0,
    };
}

double compaction_space_pressure(uint64_t available_segments, const utilization_threshold_curve& curve) noexcept {
    if (curve.anchor <= curve.space_floor) {
        return available_segments <= curve.space_floor ? 1 : 0;
    }
    if (available_segments >= curve.anchor) {
        return 0;
    }
    if (available_segments <= curve.space_floor) {
        return 1;
    }
    return double(curve.anchor - available_segments) / double(curve.anchor - curve.space_floor);
}

double effective_utilization_threshold(uint64_t available_segments, const utilization_threshold_curve& curve) noexcept {
    if (available_segments < curve.anchor) {
        return curve.threshold + (1 - curve.threshold) * compaction_space_pressure(available_segments, curve);
    }
    if (available_segments >= curve.ceiling) {
        return curve.min_threshold;
    }
    const auto rise = double(available_segments - curve.anchor) / double(curve.ceiling - curve.anchor);
    return curve.min_threshold + (curve.threshold - curve.min_threshold) * (1 - rise);
}

size_t effective_min_batch(double pressure) noexcept {
    const auto scaled = std::llround(double(min_segments_per_compaction) * (1 - std::clamp(pressure, 0.0, 1.0)));
    return std::max<size_t>(1, static_cast<size_t>(scaled));
}

bool compaction_candidate_score::operator<(const compaction_candidate_score& other) const noexcept {
    if (live_bytes == 0 || other.live_bytes == 0) {
        // A batch that copies nothing has infinite efficiency.
        if ((live_bytes == 0) != (other.live_bytes == 0)) {
            return live_bytes != 0;
        }
    } else {
        // efficiency() < other.efficiency(), with the common segment_size factor cancelled out.
        const auto lhs = reclaimed() * other.live_bytes;
        const auto rhs = other.reclaimed() * live_bytes;
        if (lhs != rhs) {
            return lhs < rhs;
        }
    }

    return reclaimed() < other.reclaimed();
}

// Decides how many segments to compact, where `prefix_scores[i]` scores the batch made of the first
// i+1 candidate segments in ascending utilization order. Returns 0 if no prefix reclaims a segment.
// The most efficient prefix is extended to the longest prefix that stays within
// `extension_tolerance` of it, trading a little efficiency for fewer and larger jobs.
static size_t select_compaction_prefix(std::span<const compaction_candidate_score> prefix_scores, double extension_tolerance) noexcept {
    size_t best = 0;
    for (size_t i = 0; i < prefix_scores.size(); ++i) {
        if (prefix_scores[i].reclaimed() == 0) {
            continue;
        }
        // Strictly better, so that the shortest of equally efficient prefixes wins: extending is
        // only worth it when the tolerance below says so.
        if (best == 0 || prefix_scores[best - 1] < prefix_scores[i]) {
            best = i + 1;
        }
    }

    if (best == 0) {
        return 0;
    }

    // Efficiency along the prefix is a sawtooth - it jumps whenever one more segment is reclaimed
    // and decays as live bytes accumulate without reclaiming - so the longest prefix within the
    // tolerance is not necessarily the one just before the first prefix that falls outside it.
    for (size_t i = prefix_scores.size(); i > best; --i) {
        if (prefix_scores[i - 1].efficiency_at_least(prefix_scores[best - 1], extension_tolerance)) {
            return i;
        }
    }
    return best;
}

// Returns the free space that a segment must have to be under `utilization_threshold`, or 0 when
// every segment is a candidate. The lowest bucket of the histogram holds every segment with less
// than `min_size` free, in no order, so a threshold inside it would check each nearly full segment
// of the group. Such a threshold applies only near the space floor, where the curve is about to
// reach 1, so it applies as 1.
static uint64_t min_free_space_of(double utilization_threshold, uint64_t segment_size) noexcept {
    const auto max_record_bytes = static_cast<uint64_t>(std::floor(std::clamp(utilization_threshold, 0.0, 1.0) * double(segment_size)));
    const auto min_free_space = segment_size - max_record_bytes;
    return min_free_space < segment_descriptor_hist_options.min_size ? 0 : min_free_space;
}

// Returns a batch of the dead segments in `candidates`, or nothing when no candidate is dead.
static std::optional<compaction_batch> dead_segment_batch(std::vector<const segment_descriptor*> candidates,
        uint64_t segment_size) {
    std::erase_if(candidates, [segment_size] (const segment_descriptor* desc) {
        return desc->record_bytes(segment_size) != 0;
    });
    if (candidates.empty()) {
        return std::nullopt;
    }
    const auto score = compaction_candidate_score{.n_in = candidates.size(), .n_out = 0, .live_bytes = 0};
    return compaction_batch{
        .segments = std::move(candidates),
        .score = score,
    };
}

size_t estimate_required_segments(size_t record_bytes, size_t record_count, size_t segment_size, size_t schema_table_size) {
    if (record_count == 0 || record_bytes == 0) {
        return 0;
    }

    const size_t fixed_overhead = ondisk::chunk_header_size(segment_kind::full) + align_up(schema_table_size, ondisk::record_alignment);

    if (segment_size <= fixed_overhead) {
        return 1;
    }

    const auto usable_bytes = segment_size - fixed_overhead;
    auto records_per_segment = (usable_bytes * record_count) / record_bytes;
    if (records_per_segment == 0) {
        records_per_segment = 1;
    }
    return (record_count + records_per_segment - 1) / records_per_segment;
}

std::optional<compaction_batch> select_compaction_batch(const segment_set& segments, uint64_t segment_size,
        const compaction_batch_limits& limits, size_t schema_table_size) {
    std::vector<const segment_descriptor*> candidates;
    // prefix_scores[i] scores the batch made of candidates[0..i].
    std::vector<compaction_candidate_score> prefix_scores;
    candidates.reserve(limits.batch_cap);
    prefix_scores.reserve(limits.batch_cap);

    // A segment is a candidate when its utilization is at most the threshold, that is when it has
    // at least `min_free_space` free. The histogram is ordered only by bucket, so a segment over
    // the threshold stops the selection only after the buckets pass the threshold. In the bucket
    // that the threshold cuts, each segment is checked, and the scan skips at most `batch_cap`
    // segments over the threshold there.
    //
    // So a scan reads at most twice `batch_cap` segments, however many segments the bucket holds.
    // A candidate behind more skipped segments waits until more of its records die and it moves
    // to a lower bucket, or until the threshold increases.
    const auto min_free_space = min_free_space_of(limits.utilization_threshold, segment_size);
    const auto threshold_bucket = min_free_space > 0 ? segment_descriptor_hist_options.bucket_of(min_free_space) : 0;

    uint64_t accum_record_bytes = 0;
    uint64_t accum_record_count = 0;
    size_t skipped = 0;
    for (const auto& desc : segments.by_free_space()) {
        if (candidates.size() >= limits.batch_cap) {
            break;
        }
        if (min_free_space > 0 && desc.free_space < min_free_space) {
            if (segment_descriptor_hist_options.bucket_of(desc.free_space) < threshold_bucket
                    || ++skipped >= limits.batch_cap) {
                break;
            }
            continue;
        }
        candidates.push_back(&desc);

        accum_record_bytes += desc.record_bytes(segment_size);
        accum_record_count += desc.record_count;

        const auto score = compaction_candidate_score{
            .n_in = candidates.size(),
            .n_out = estimate_required_segments(accum_record_bytes, accum_record_count, segment_size, schema_table_size),
            .live_bytes = accum_record_bytes,
        };
        prefix_scores.push_back(score);
    }

    // The group has too few candidates for a job. Dead segments do not wait for more candidates,
    // because a job reads and writes nothing for them.
    if (candidates.size() < limits.min_batch) {
        return dead_segment_batch(std::move(candidates), segment_size);
    }

    const auto selected_count = select_compaction_prefix(prefix_scores, limits.extension_tolerance);
    if (selected_count == 0) {
        return std::nullopt;
    }

    candidates.resize(selected_count);

    return compaction_batch{
        .segments = std::move(candidates),
        .score = prefix_scores[selected_count - 1],
    };
}

void schema_table_size_estimator::add_sample(table_id table, size_t schema_table_size) noexcept {
    const auto sample = double(schema_table_size);
    try {
        auto [it, inserted] = _sizes.try_emplace(table, sample);
        if (!inserted) {
            it->second += (sample - it->second) * sample_weight;
        }
    } catch (const std::bad_alloc&) {
        // Only the first sample of a table allocates.
    }
}

size_t schema_table_size_estimator::estimate(table_id table) const noexcept {
    auto it = _sizes.find(table);
    return it == _sizes.end() ? 0 : size_t(std::ceil(it->second));
}

} // namespace replica::logstor
