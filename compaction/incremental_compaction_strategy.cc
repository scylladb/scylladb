/*
 * Copyright (C) 2019-present ScyllaDB
 *
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "sstables/sstables.hh"
#include "sstables/sstable_set.hh"
#include "cql3/statements/property_definitions.hh"
#include "compaction.hh"
#include "compaction_manager.hh"
#include "incremental_compaction_strategy.hh"
#include "incremental_backlog_tracker.hh"
#include <ranges>
#include "utils/assert.hh"

namespace compaction {

extern logging::logger clogger;

static long validate_min_sstable_size(const std::map<sstring, sstring>& options) {
    auto tmp_value = compaction_strategy_impl::get_value(options,
        incremental_compaction_strategy_options::MIN_SSTABLE_SIZE_KEY);
    auto min_sstable_size = cql3::statements::property_definitions::to_long(incremental_compaction_strategy_options::MIN_SSTABLE_SIZE_KEY,
        tmp_value, incremental_compaction_strategy_options::DEFAULT_MIN_SSTABLE_SIZE);
    if (min_sstable_size < 0) {
        throw exceptions::configuration_exception(fmt::format("{} value ({}) must be non negative",
            incremental_compaction_strategy_options::MIN_SSTABLE_SIZE_KEY, min_sstable_size));
    }
    return min_sstable_size;
}

static std::chrono::seconds validate_min_sstable_age(const std::map<sstring, sstring>& options) {
    auto min_sstable_age = cql3::statements::property_definitions::to_long(incremental_compaction_strategy_options::MIN_SSTABLE_AGE_KEY,
        compaction_strategy_impl::get_value(options, incremental_compaction_strategy_options::MIN_SSTABLE_AGE_KEY),
        incremental_compaction_strategy_options::DEFAULT_MIN_SSTABLE_AGE.count());
    if (min_sstable_age < 0) {
        throw exceptions::configuration_exception(fmt::format("{} value ({}) must be non negative",
            incremental_compaction_strategy_options::MIN_SSTABLE_AGE_KEY, min_sstable_age));
    }
    return std::chrono::seconds(min_sstable_age);
}

static long validate_min_sstable_size(const std::map<sstring, sstring>& options, std::map<sstring, sstring>& unchecked_options) {
    auto min_sstable_size = validate_min_sstable_size(options);
    unchecked_options.erase(incremental_compaction_strategy_options::MIN_SSTABLE_SIZE_KEY);
    return min_sstable_size;
}

static std::chrono::seconds validate_min_sstable_age(const std::map<sstring, sstring>& options, std::map<sstring, sstring>& unchecked_options) {
    auto min_sstable_age = validate_min_sstable_age(options);
    unchecked_options.erase(incremental_compaction_strategy_options::MIN_SSTABLE_AGE_KEY);
    return min_sstable_age;
}

static double validate_bucket_low(const std::map<sstring, sstring>& options) {
    auto tmp_value = compaction_strategy_impl::get_value(options,
        incremental_compaction_strategy_options::BUCKET_LOW_KEY);
    auto bucket_low = cql3::statements::property_definitions::to_double(incremental_compaction_strategy_options::BUCKET_LOW_KEY,
        tmp_value, incremental_compaction_strategy_options::DEFAULT_BUCKET_LOW);
    if (bucket_low <= 0.0 || bucket_low >= 1.0) {
        throw exceptions::configuration_exception(fmt::format("{} value ({}) must be between 0.0 and 1.0",
            incremental_compaction_strategy_options::BUCKET_LOW_KEY, bucket_low));
    }
    return bucket_low;
}

static double validate_bucket_low(const std::map<sstring, sstring>& options, std::map<sstring, sstring>& unchecked_options) {
    auto bucket_low = validate_bucket_low(options);
    unchecked_options.erase(incremental_compaction_strategy_options::BUCKET_LOW_KEY);
    return bucket_low;
}

static double validate_bucket_high(const std::map<sstring, sstring>& options) {
    auto tmp_value = compaction_strategy_impl::get_value(options,
        incremental_compaction_strategy_options::BUCKET_HIGH_KEY);
    auto bucket_high = cql3::statements::property_definitions::to_double(incremental_compaction_strategy_options::BUCKET_HIGH_KEY,
        tmp_value, incremental_compaction_strategy_options::DEFAULT_BUCKET_HIGH);
    if (bucket_high <= 1.0) {
        throw exceptions::configuration_exception(fmt::format("{} value ({}) must be greater than 1.0",
            incremental_compaction_strategy_options::BUCKET_HIGH_KEY, bucket_high));
    }
    return bucket_high;
}

static double validate_bucket_high(const std::map<sstring, sstring>& options, std::map<sstring, sstring>& unchecked_options) {
    auto bucket_high = validate_bucket_high(options);
    unchecked_options.erase(incremental_compaction_strategy_options::BUCKET_HIGH_KEY);
    return bucket_high;
}

static int validate_fragment_size(const std::map<sstring, sstring>& options) {
    auto tmp_value = compaction_strategy_impl::get_value(options,
        incremental_compaction_strategy::FRAGMENT_SIZE_OPTION);
    auto fragment_size_in_mb = cql3::statements::property_definitions::to_int(incremental_compaction_strategy::FRAGMENT_SIZE_OPTION,
        tmp_value, incremental_compaction_strategy::DEFAULT_MAX_FRAGMENT_SIZE_IN_MB);
    if (fragment_size_in_mb < 100) {
        clogger.warn("SStable size of {}MB is configured. The value may lead to high memory overhead due to sstables proliferation.", fragment_size_in_mb);
    }
    return fragment_size_in_mb;
}

static int validate_fragment_size(const std::map<sstring, sstring>& options, std::map<sstring, sstring>& unchecked_options) {
    auto fragment_size_in_mb = validate_fragment_size(options);
    unchecked_options.erase(incremental_compaction_strategy::FRAGMENT_SIZE_OPTION);
    return fragment_size_in_mb;
}

static std::optional<double> validate_space_amplification_goal(const std::map<sstring, sstring>& options) {
    auto tmp_value = compaction_strategy_impl::get_value(options,
        incremental_compaction_strategy::SPACE_AMPLIFICATION_GOAL_OPTION);
    if (tmp_value) {
        auto space_amplification_goal = cql3::statements::property_definitions::to_double(incremental_compaction_strategy::SPACE_AMPLIFICATION_GOAL_OPTION,
            tmp_value, 0.0);
        if (space_amplification_goal <= 1.0 || space_amplification_goal > 2.0) {
            throw exceptions::configuration_exception(fmt::format("{} value ({}) must be greater than 1.0 and less than or equal to 2.0",
                incremental_compaction_strategy::SPACE_AMPLIFICATION_GOAL_OPTION, space_amplification_goal));
        }
        return space_amplification_goal;
    }
    return std::nullopt;
}

static std::optional<double> validate_space_amplification_goal(const std::map<sstring, sstring>& options, std::map<sstring, sstring>& unchecked_options) {
    auto space_amplification_goal = validate_space_amplification_goal(options);
    unchecked_options.erase(incremental_compaction_strategy::SPACE_AMPLIFICATION_GOAL_OPTION);
    return space_amplification_goal;
}

incremental_compaction_strategy_options::incremental_compaction_strategy_options(const std::map<sstring, sstring>& options) {
    min_sstable_size = validate_min_sstable_size(options);
    min_sstable_age = validate_min_sstable_age(options);
    bucket_low = validate_bucket_low(options);
    bucket_high = validate_bucket_high(options);
}

// options is a map of compaction strategy options and their values.
// unchecked_options is an analogical map from which already checked options are deleted.
// This helps making sure that only allowed options are being set.
void incremental_compaction_strategy_options::validate(const std::map<sstring, sstring>& options, std::map<sstring, sstring>& unchecked_options) {
    validate_min_sstable_size(options, unchecked_options);
    validate_min_sstable_age(options, unchecked_options);
    auto bucket_low = validate_bucket_low(options, unchecked_options);
    auto bucket_high = validate_bucket_high(options, unchecked_options);
    if (bucket_high <= bucket_low) {
        throw exceptions::configuration_exception(fmt::format("{} value ({}) is less than or equal to the {} "
            "value ({})", BUCKET_HIGH_KEY, bucket_high, BUCKET_LOW_KEY, bucket_low));
    }
    compaction_strategy_impl::validate_min_max_threshold(options, unchecked_options);
}

uint64_t incremental_compaction_strategy::avg_size(std::vector<sstables::frozen_sstable_run>& runs) {
    uint64_t n = 0;

    if (runs.empty()) {
        return 0;
    }
    for (auto& r : runs) {
        n += r->data_size();
    }
    return n / runs.size();
}

bool incremental_compaction_strategy::is_bucket_interesting(const std::vector<sstables::frozen_sstable_run>& bucket, size_t min_threshold) {
    return bucket.size() >= min_threshold;
}

bool incremental_compaction_strategy::is_any_bucket_interesting(const std::vector<std::vector<sstables::frozen_sstable_run>>& buckets, size_t min_threshold) const {
    return std::ranges::any_of(buckets, [&] (const std::vector<sstables::frozen_sstable_run>& bucket) {
        return this->is_bucket_interesting(bucket, min_threshold);
    });
}

std::vector<sstable_run_and_length>
incremental_compaction_strategy::create_run_and_length_pairs(const std::vector<sstables::frozen_sstable_run>& runs) {

    std::vector<sstable_run_and_length> run_length_pairs;
    run_length_pairs.reserve(runs.size());

    for(auto& r_ptr : runs) {
        auto& r = *r_ptr;
        SCYLLA_ASSERT(r.data_size() != 0);
        run_length_pairs.emplace_back(r_ptr, r.data_size());
    }

    return run_length_pairs;
}

std::vector<sstable_run_bucket_and_length>
incremental_compaction_strategy::get_buckets(const std::vector<sstables::frozen_sstable_run>& runs, const incremental_compaction_strategy_options& options) {
    auto sorted_runs = create_run_and_length_pairs(runs);

    std::sort(sorted_runs.begin(), sorted_runs.end(), [] (sstable_run_and_length& i, sstable_run_and_length& j) {
        return i.second < j.second;
    });

    // Loop-invariant: compute once instead of rescanning all runs per check (was O(n^2)).
    bool recently_written = tiny_sstables_written_recently(options.min_sstable_size, options.min_sstable_age, runs);
    auto min_sstable_size_check = [&options, recently_written] (uint64_t size) {
        return !recently_written && size < options.min_sstable_size;
    };

    std::vector<sstable_run_bucket_and_length> bucket_list;
    std::vector<double> bucket_average_size_list;

    for (auto& pair : sorted_runs) {
        size_t size = pair.second;

        // look for a bucket containing similar-sized runs:
        // group in the same bucket if it's w/in (bucket_low, bucket_high) of the average for this bucket,
        // or this file and the bucket are all considered "small" (less than `minSSTableSize`)
        if (!bucket_list.empty()) {
            auto& bucket_average_size = bucket_average_size_list.back();

            if ((size > (bucket_average_size * options.bucket_low) && size < (bucket_average_size * options.bucket_high)) ||
                    (min_sstable_size_check(size) && min_sstable_size_check(bucket_average_size))) {
                auto& [bucket, bucket_size] = bucket_list.back();
                auto total_size = bucket.size() * bucket_average_size;
                auto new_average_size = (total_size + size) / (bucket.size() + 1);
                auto smallest_run_in_bucket = bucket[0]->data_size();

                // SSTables are added in increasing size order so the bucket's
                // average might drift upwards.
                // Don't let it drift too high, to a point where the smallest
                // SSTable might fall out of range.
                if (min_sstable_size_check(size) || smallest_run_in_bucket > new_average_size * options.bucket_low) {
                    bucket.push_back(pair.first);
                    bucket_size += size;
                    bucket_average_size = new_average_size;
                    continue;
                }
            }
        }

        // no similar bucket found; put it in a new one
        bucket_list.emplace_back(std::vector<sstables::frozen_sstable_run>{pair.first}, size);
        bucket_average_size_list.push_back(size);
    }

    return bucket_list;
}

std::vector<sstables::frozen_sstable_run>
incremental_compaction_strategy::most_interesting_bucket(std::vector<std::vector<sstables::frozen_sstable_run>> buckets,
        size_t min_threshold, size_t max_threshold)
{
    std::vector<sstable_run_bucket_and_length> interesting_buckets;
    interesting_buckets.reserve(buckets.size());

    for (auto& bucket : buckets) {
        bucket.resize(std::min(bucket.size(), max_threshold));
        if (is_bucket_interesting(bucket, min_threshold)) {
            auto avg = avg_size(bucket);
            interesting_buckets.push_back({ std::move(bucket), avg });
        }
    }

    if (interesting_buckets.empty()) {
        return std::vector<sstables::frozen_sstable_run>();
    }
    // Pick the bucket with more elements, as efficiency of same-tier compactions increases with number of files.
    auto& max = *std::max_element(interesting_buckets.begin(), interesting_buckets.end(),
                    [] (sstable_run_bucket_and_length& i, sstable_run_bucket_and_length& j) {
        return i.first.size() < j.first.size();
    });
    return std::move(max.first);
}

// Returns the largest subset of the runs in which no run overlaps another, i.e. each run ends
// before the next one starts. The fragments of a run don't overlap and are kept in key order,
// so a run spans from the start of its first fragment to the end of its last one.
static std::vector<sstables::frozen_sstable_run> largest_disjoint_subset(std::vector<sstables::frozen_sstable_run> runs) {
    auto first_fragment = [] (const sstables::frozen_sstable_run& run) -> const sstables::shared_sstable& {
        return *run->all().begin();
    };
    auto last_fragment = [] (const sstables::frozen_sstable_run& run) -> const sstables::shared_sstable& {
        return *run->all().rbegin();
    };
    std::erase_if(runs, [] (const sstables::frozen_sstable_run& run) { return run->all().empty(); });
    if (runs.empty()) {
        return runs;
    }
    std::ranges::sort(runs, sstables::sstable_first_key_less_comparator{}, first_fragment);
    auto disjoint = [&] (const sstables::frozen_sstable_run& before, const sstables::frozen_sstable_run& after) {
        return sstables::completely_ordered_before(last_fragment(before), first_fragment(after));
    };
    auto ends_before = [&] (const sstables::frozen_sstable_run& a, const sstables::frozen_sstable_run& b) {
        auto& sst = last_fragment(a);
        return sst->get_last_decorated_key().tri_compare(*sst->get_schema(), last_fragment(b)->get_last_decorated_key()) < 0;
    };
    // The runs are taken in the order in which they start. A run which starts after the last
    // one taken ends is taken too. Otherwise the two overlap, and the one which ends first is
    // kept, as it leaves the most room for the runs to come. That gives the largest subset.
    std::vector<sstables::frozen_sstable_run> ret;
    for (auto& run : runs) {
        if (ret.empty() || disjoint(ret.back(), run)) {
            ret.push_back(std::move(run));
        } else if (ends_before(run, ret.back())) {
            // The run starts no earlier than the one it replaces, so it's disjoint with the
            // ones taken before that, too.
            ret.back() = std::move(run);
        }
    }
    return ret;
}

compaction_descriptor
incremental_compaction_strategy::make_same_tier_job(std::vector<sstables::frozen_sstable_run> runs) const {
    auto disjoint = largest_disjoint_subset(runs);
    if (disjoint.size() < 2) {
        return compaction_descriptor(runs_to_sstables(std::move(runs)), 0, _fragment_size);
    }
    // The spliced run gets a new identifier, like the output of a compaction does. The identifier
    // of an input run wouldn't do: the run may have sstables outside of this view, e.g. repaired
    // ones, which the sstables of the other input runs may overlap.
    auto run_identifier = sstables::run_id::create_random_id();
    clogger.debug("ICS: splicing {} disjoint runs, out of {} picked, into run {}", disjoint.size(), runs.size(), run_identifier);
    auto descriptor = compaction_descriptor(runs_to_sstables(std::move(disjoint)), 0, _fragment_size, run_identifier);
    descriptor.splice = true;
    return descriptor;
}

compaction_descriptor
incremental_compaction_strategy::find_garbage_collection_job(const compaction::compaction_group_view& t, std::vector<size_bucket_t>& buckets) {
    // min_memtable_timestamp() scans all memtables; hoist it out of the per-run loop below.
    auto worth_dropping_tombstones = [this, &t, now = db_clock::now(), min_memtable_ts = t.min_memtable_timestamp()] (const sstables::sstable_run& run, gc_clock::time_point compaction_time) {
        if (run.all().empty()) {
            return false;
        }
        // for the purpose of checking if a run is stale, picking any fragment *composing the same run*
        // will be enough as the difference in write time is acceptable.
        auto run_write_time = (*run.all().begin())->data_file_write_time();
        // FIXME: hack to avoid infinite loop, get rid of it once the root cause is fixed.
        // Refs #3571.
        auto min_gc_compaction_interval = std::min(db_clock::duration(std::chrono::seconds(3600)), _tombstone_compaction_interval);
        if ((now - min_gc_compaction_interval) < run_write_time) {
            return false;
        }
        if (_unchecked_tombstone_compaction) {
            return true;
        }
        auto run_max_timestamp = std::ranges::max(run.all() | std::views::transform([] (const sstables::shared_sstable& sstable) {
            return sstable->get_stats_metadata().max_timestamp;
        }));
        bool satisfy_staleness = (now - _tombstone_compaction_interval) > run_write_time;
        // Staleness condition becomes mandatory if memtable's data is possibly shadowed by tombstones.
        if (run_max_timestamp >= min_memtable_ts && !satisfy_staleness) {
            return false;
        }
        // If interval is not satisfied, we still consider tombstone GC if the gain outweighs the increased frequency.
        // By increasing threshold to a minimum of 0.5, we're only adding a maximum of 1 to write amp as we'll be halving
        // the SSTable, containing garbage, on every GC round.
        float actual_threshold = satisfy_staleness ? _tombstone_threshold : std::clamp(_tombstone_threshold * 2, 0.5f, 1.0f);

        return run.estimate_droppable_tombstone_ratio(compaction_time, t.get_tombstone_gc_state(), t.schema()) >= actual_threshold;
    };
    auto compaction_time = gc_clock::now();
    auto can_garbage_collect = [&] (const size_bucket_t& bucket) {
        return std::ranges::any_of(bucket, [&] (const sstables::frozen_sstable_run& r) {
            return worth_dropping_tombstones(*r, compaction_time);
        });
    };

    // To make sure that expired tombstones are persisted in a timely manner, ICS will cross-tier compact
    // two closest-in-size buckets such that tombstones will eventually reach the top of the LSM tree,
    // making it possible to purge them.

    // Start from the largest tier as it's more likely to satisfy conditions for tombstones to be purged.
    auto it = buckets.rbegin();
    for (; it != buckets.rend(); it++) {
        if (can_garbage_collect(*it)) {
            break;
        }
    }
    if (it == buckets.rend()) {
        clogger.debug("ICS: nothing to garbage collect in {} buckets for {}.{}", buckets.size(), t.schema()->ks_name(), t.schema()->cf_name());
        return compaction_descriptor();
    }

    size_bucket_t& first_bucket = *it;
    std::vector<sstables::frozen_sstable_run> input = std::move(first_bucket);

    if (buckets.size() >= 2) {
        // If the largest tier needs GC, then compact it with the second largest.
        // Any smaller tier needing GC will be compacted with the larger and closest-in-size one.
        // It's done this way to reduce write amplification and satisfy conditions for purging tombstones.
        it = it == buckets.rbegin() ? std::next(it) : std::prev(it);

        size_bucket_t& second_bucket = *it;

        input.reserve(input.size() + second_bucket.size());
        std::move(second_bucket.begin(), second_bucket.end(), std::back_inserter(input));
    }
    clogger.debug("ICS: starting garbage collection on {} runs for {}.{}", input.size(), t.schema()->ks_name(), t.schema()->cf_name());

    return compaction_descriptor(runs_to_sstables(std::move(input)), 0, _fragment_size);
}

future<compaction_descriptor>
incremental_compaction_strategy::get_sstables_for_compaction(compaction_group_view& t, strategy_control& control) {
    auto candidates = co_await control.candidates_as_runs(t);

    // make local copies so they can't be changed out from under us mid-method
    size_t min_threshold = t.min_compaction_threshold();
    size_t max_threshold = t.schema()->max_compaction_threshold();

    auto buckets = get_buckets(candidates)
            | std::views::transform([] (sstable_run_bucket_and_length& bucket) { return std::move(bucket.first); })
            | std::ranges::to<std::vector>();

    if (is_any_bucket_interesting(buckets, min_threshold)) {
        std::vector<sstables::frozen_sstable_run> most_interesting = most_interesting_bucket(std::move(buckets), min_threshold, max_threshold);
        co_return make_same_tier_job(std::move(most_interesting));
    }
    // If we are not enforcing min_threshold explicitly, try any pair of sstable runs in the same tier.
    if (!t.compaction_enforce_min_threshold() && is_any_bucket_interesting(buckets, 2)) {
        std::vector<sstables::frozen_sstable_run> most_interesting = most_interesting_bucket(std::move(buckets), 2, max_threshold);
        co_return make_same_tier_job(std::move(most_interesting));
    }

    // The cross-tier behavior is only triggered once we're done with all the pending same-tier compaction to
    // increase overall efficiency.
    if (control.has_ongoing_compaction(t)) {
        co_return compaction_descriptor();
    }

    auto desc = find_garbage_collection_job(t, buckets);
    if (!desc.sstables.empty()) {
        co_return desc;
    }

    if (_space_amplification_goal) {
        if (buckets.size() < 2) {
            co_return compaction_descriptor();
        }
        // Let S0 be the size of largest tier
        // Let S1 be the size of second-largest tier,
        // SA will be (S0 + S1) / S0

        // Don't try SAG if there's an ongoing compaction, because if largest tier is being compacted,
        // SA would be calculated incorrectly, which may result in an unneeded cross-tier compaction.

        auto find_two_largest_tiers = [] (std::vector<size_bucket_t>&& buckets) -> std::tuple<size_bucket_t, size_bucket_t> {
            // avg_size() is O(bucket.size()); cache it per bucket instead of recomputing it on every comparison.
            std::vector<std::pair<uint64_t, size_bucket_t>> sized_buckets;
            sized_buckets.reserve(buckets.size());
            for (auto& b : buckets) {
                sized_buckets.emplace_back(avg_size(b), std::move(b));
            }
            std::partial_sort(sized_buckets.begin(), sized_buckets.begin()+2, sized_buckets.end(), [] (auto& i, auto& j) {
                return i.first > j.first; // descending order
            });
            return { std::move(sized_buckets[0].second), std::move(sized_buckets[1].second) };
        };

        auto total_size = [] (const size_bucket_t& bucket) -> uint64_t {
            return std::ranges::fold_left(bucket | std::views::transform(std::mem_fn(&sstables::sstable_run::data_size)), uint64_t(0), std::plus{});
        };

        auto [s0, s1] = find_two_largest_tiers(std::move(buckets));
        uint64_t s0_size = total_size(s0), s1_size = total_size(s1);
        double space_amplification = double(s0_size + s1_size) / s0_size;

        if (space_amplification > _space_amplification_goal) {
            clogger.debug("ICS: doing cross-tier compaction of two largest tiers, to reduce SA {} to below SAG {}",
                          space_amplification, *_space_amplification_goal);
            // Aims at reducing space amplification, to below SAG, by compacting together the two largest tiers
            std::vector<sstables::frozen_sstable_run> cross_tier_input = std::move(s0);
            cross_tier_input.reserve(cross_tier_input.size() + s1.size());
            std::move(s1.begin(), s1.end(), std::back_inserter(cross_tier_input));

            co_return compaction_descriptor(runs_to_sstables(std::move(cross_tier_input)),
                                                   0, _fragment_size);
        }
    }

    co_return compaction_descriptor();
}

compaction_descriptor
incremental_compaction_strategy::get_major_compaction_job(compaction_group_view& t, std::vector<sstables::shared_sstable> candidates) {
    if (candidates.empty()) {
        return compaction_descriptor();
    }
    return make_major_compaction_job(std::move(candidates), 0, _fragment_size);
}

future<int64_t> incremental_compaction_strategy::estimated_pending_compactions(compaction_group_view& t) const {
    size_t min_threshold = t.schema()->min_compaction_threshold();
    size_t max_threshold = t.schema()->max_compaction_threshold();

    auto main_set = co_await t.main_sstable_set();
    co_return estimated_pending_compactions(main_set->all_sstable_runs(), min_threshold, max_threshold, _options);
}

int64_t incremental_compaction_strategy::estimated_pending_compactions(const std::vector<sstables::frozen_sstable_run>& runs,
        size_t min_threshold, size_t max_threshold, const incremental_compaction_strategy_options& options) {
    int64_t n = 0;
    for (auto& [bucket, _] : get_buckets(runs, options)) {
        if (bucket.size() >= min_threshold) {
            n += (bucket.size() + max_threshold - 1) / max_threshold;
        }
    }
    return n;
}

std::vector<sstables::frozen_sstable_run>
incremental_compaction_strategy::most_interesting_bucket(const std::vector<sstables::frozen_sstable_run>& runs,
        size_t min_threshold, size_t max_threshold, const incremental_compaction_strategy_options& options) {
    auto buckets = get_buckets(runs, options)
            | std::views::transform([] (sstable_run_bucket_and_length& bucket) { return std::move(bucket.first); })
            | std::ranges::to<std::vector>();
    return most_interesting_bucket(std::move(buckets), min_threshold, max_threshold);
}

std::vector<sstables::shared_sstable>
incremental_compaction_strategy::runs_to_sstables(std::vector<sstables::frozen_sstable_run> runs) {
    return runs
        | std::views::transform([] (auto& run) -> auto& { return run->all(); })
        | std::views::join
        | std::ranges::to<std::vector>();
}

std::vector<sstables::frozen_sstable_run>
incremental_compaction_strategy::sstables_to_runs(std::vector<sstables::shared_sstable> sstables) {
    std::unordered_map<sstables::run_id, sstables::sstable_run> runs;
    std::unordered_set<sstables::shared_sstable> seen;
    std::vector<sstables::frozen_sstable_run> ret;
    for (auto&& sst : sstables) {
        // okay to ignore duplicates
        if (!seen.insert(sst).second) {
            continue;
        }
        // Sstables sharing a run identifier may still overlap, e.g. the sstables written for
        // different time windows by a single compaction. Like sstable_set::all_sstable_runs(),
        // treat an sstable that its run cannot accept as a single-fragment run, rather than
        // dropping it.
        if (!runs[sst->run_identifier()].insert(sst)) {
            ret.push_back(make_lw_shared<const sstables::sstable_run>(std::move(sst)));
        }
    }
    auto freeze = [] (const sstables::sstable_run& run) { return make_lw_shared<const sstables::sstable_run>(run); };
    std::ranges::copy(runs | std::views::values | std::views::transform(freeze), std::back_inserter(ret));
    return ret;
}

size_t incremental_compaction_strategy::sstable_run_count(const std::vector<sstables::shared_sstable>& sstables) {
    return sstables_to_runs(sstables).size();
}

void incremental_compaction_strategy::sort_run_bucket_by_first_key(size_bucket_t& bucket, size_t max_elements, const schema_ptr& schema) {
    // sstable_run::all() is already ordered by first key, so its first entry is the minimum.
    std::partial_sort(bucket.begin(), bucket.begin() + max_elements, bucket.end(), [&schema](const sstables::frozen_sstable_run& a, const sstables::frozen_sstable_run& b) {
        auto& a_first = *a->all().begin();
        auto& b_first = *b->all().begin();
        return a_first->get_first_decorated_key().tri_compare(*schema, b_first->get_first_decorated_key()) <= 0;
    });
}

compaction_descriptor
incremental_compaction_strategy::get_reshaping_job(std::vector<sstables::shared_sstable> input, schema_ptr schema, reshape_config cfg) const {
    auto mode = cfg.mode;
    size_t offstrategy_threshold = std::max(schema->min_compaction_threshold(), 4);
    size_t max_sstables = std::max(schema->max_compaction_threshold(), int(offstrategy_threshold));

    if (mode == reshape_mode::relaxed) {
        offstrategy_threshold = max_sstables;
    }

    auto run_count = sstable_run_count(input);
    if (run_count >= offstrategy_threshold && mode == reshape_mode::strict) {
        std::sort(input.begin(), input.end(), [&schema] (const sstables::shared_sstable& a, const sstables::shared_sstable& b) {
            return dht::ring_position(a->get_first_decorated_key()).less_compare(*schema, dht::ring_position(b->get_first_decorated_key()));
        });
        // All sstables can be reshaped at once if the amount of overlapping will not cause memory usage to be high,
        // which is possible because partitioned set is able to incrementally open sstables during compaction
        if (sstable_set_overlapping_count(schema, input) <= max_sstables) {
            compaction_descriptor desc(std::move(input), 0/* level */, _fragment_size);
            desc.options = compaction_type_options::make_reshape();
            return desc;
        }
    }

    for (auto& [bucket, _] : get_buckets(sstables_to_runs(std::move(input)))) {
        if (bucket.size() >= offstrategy_threshold) {
            // preserve token contiguity by prioritizing runs with the lowest first keys.
            if (bucket.size() > max_sstables) {
                sort_run_bucket_by_first_key(bucket, max_sstables, schema);
                bucket.resize(max_sstables);
            }
            compaction_descriptor desc(runs_to_sstables(std::move(bucket)), 0/* level */, _fragment_size);
            desc.options = compaction_type_options::make_reshape();
            return desc;
        }
    }

    return compaction_descriptor();
}

std::vector<compaction_descriptor>
incremental_compaction_strategy::get_cleanup_compaction_jobs(compaction_group_view& t, std::vector<sstables::shared_sstable> candidates) const {
    std::vector<compaction_descriptor> ret;
    const auto& schema = t.schema();
    unsigned max_threshold = schema->max_compaction_threshold();

    for (auto& [bucket, _] : get_buckets(sstables_to_runs(std::move(candidates)))) {
        if (bucket.size() > max_threshold) {
            // preserve token contiguity
            sort_run_bucket_by_first_key(bucket, bucket.size(), schema);
        }
        auto it = bucket.begin();
        while (it != bucket.end()) {
            unsigned remaining = std::distance(it, bucket.end());
            unsigned needed = std::min(remaining, max_threshold);
            std::vector<sstables::frozen_sstable_run> runs;
            std::move(it, it + needed, std::back_inserter(runs));
            ret.push_back(compaction_descriptor(runs_to_sstables(std::move(runs)), 0/* level */, _fragment_size));
            std::advance(it, needed);
        }
    }
    return ret;
}

std::unique_ptr<compaction_backlog_tracker::impl>
incremental_compaction_strategy::make_backlog_tracker() const {
    return std::make_unique<incremental_backlog_tracker>(_options);
}

incremental_compaction_strategy::incremental_compaction_strategy(const std::map<sstring, sstring>& options)
    : compaction_strategy_impl(options)
    , _options(options)
{
    _fragment_size = parse_fragment_size(options);
    _space_amplification_goal = validate_space_amplification_goal(options);
}

incremental_compaction_strategy::incremental_compaction_strategy(incremental_compaction_strategy_options options, uint64_t fragment_size)
    : _options(std::move(options))
    , _fragment_size(fragment_size)
{
}

uint64_t incremental_compaction_strategy::parse_fragment_size(const std::map<sstring, sstring>& options) {
    return uint64_t(validate_fragment_size(options)) * 1024 * 1024;
}

void incremental_compaction_strategy::validate_fragment_size_option(const std::map<sstring, sstring>& options, std::map<sstring, sstring>& unchecked_options) {
    validate_fragment_size(options, unchecked_options);
}

// options is a map of compaction strategy options and their values.
// unchecked_options is an analogical map from which already checked options are deleted.
// This helps making sure that only allowed options are being set.
void incremental_compaction_strategy::validate_options(const std::map<sstring, sstring>& options, std::map<sstring, sstring>& unchecked_options) {
    incremental_compaction_strategy_options::validate(options, unchecked_options);
    validate_fragment_size_option(options, unchecked_options);
    validate_space_amplification_goal(options, unchecked_options);
}

}
