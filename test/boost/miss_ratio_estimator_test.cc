/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <boost/test/unit_test.hpp>

#include <cmath>
#include <list>
#include <random>
#include <unordered_map>
#include <vector>

#include "utils/miss_ratio_estimator.hh"

using utils::miss_ratio_estimator;

BOOST_AUTO_TEST_SUITE(miss_ratio_estimator_test)

namespace {

const std::vector<double> size_ratios{0.25, 0.5, 1, 2, 4, 8};

struct reference {
    uint64_t item;
    uint64_t size;
};

// A trace of references to items of different sizes (each item always has the
// same size), with a skewed popularity: item i is referenced about 1/(i+1)
// times as often as item 0. The generator has a fixed seed, so the trace is
// always the same.
std::vector<reference> make_trace(size_t items, size_t references, uint64_t min_size, uint64_t max_size) {
    std::mt19937_64 rng(1);
    std::vector<uint64_t> sizes(items);
    std::uniform_int_distribution<uint64_t> size_dist(min_size, max_size);
    for (auto& s : sizes) {
        s = size_dist(rng);
    }
    std::vector<double> weights(items);
    for (size_t i = 0; i < items; i++) {
        weights[i] = 1.0 / (i + 1);
    }
    std::discrete_distribution<size_t> item_dist(weights.begin(), weights.end());
    std::vector<reference> trace;
    trace.reserve(references);
    for (size_t i = 0; i < references; i++) {
        auto item = item_dist(rng);
        trace.push_back({item, sizes[item]});
    }
    return trace;
}

// The misses of an LRU cache of the given size, in bytes, simulated exactly.
uint64_t lru_misses(const std::vector<reference>& trace, uint64_t cache_size) {
    std::list<reference> lru;
    std::unordered_map<uint64_t, std::list<reference>::iterator> cached;
    uint64_t bytes = 0;
    uint64_t misses = 0;
    for (const auto& r : trace) {
        if (auto it = cached.find(r.item); it != cached.end()) {
            lru.splice(lru.begin(), lru, it->second);
            continue;
        }
        misses++;
        lru.push_front(r);
        cached[r.item] = lru.begin();
        bytes += r.size;
        while (bytes > cache_size) {
            bytes -= lru.back().size;
            cached.erase(lru.back().item);
            lru.pop_back();
        }
    }
    return misses;
}

void run(miss_ratio_estimator& est, const std::vector<reference>& trace, uint64_t cache_size) {
    int64_t time = 0;
    for (const auto& r : trace) {
        est.reference({0, r.item}, r.size, time++, cache_size);
    }
}

} // anonymous namespace

// When all the items are sampled, the estimator computes the exact reuse
// distances, so its misses are exactly those of an LRU cache of each size.
BOOST_AUTO_TEST_CASE(exact_when_all_items_are_sampled) {
    const uint64_t cache_size = 200'000;
    auto trace = make_trace(2000, 50'000, 100, 2000);
    miss_ratio_estimator est(size_ratios, 1'000'000);
    run(est, trace, cache_size);
    BOOST_REQUIRE_EQUAL(est.sampling_rate(), 1);
    for (size_t i = 0; i < size_ratios.size(); i++) {
        auto expected = lru_misses(trace, uint64_t(size_ratios[i] * cache_size));
        // Check that the estimate is the exact number of misses.
        BOOST_TEST_INFO("size ratio " << size_ratios[i]);
        BOOST_REQUIRE_EQUAL(est.estimated_misses(i), double(expected));
    }
}

// With fewer samples than items, the estimator samples a fraction of the
// items, and estimates the miss ratios of all the sizes closely - with 8192
// samples, as the object storage page cache uses (on this trace, the errors
// are below 0.01).
BOOST_AUTO_TEST_CASE(close_when_items_are_sampled) {
    // 4 KiB items, and a cache of 20000 of them, so the largest size holds
    // 160000 items - many more than the samples.
    const uint64_t cache_size = 20'000 * 4096;
    auto trace = make_trace(1'000'000, 2'000'000, 4096, 4096);
    miss_ratio_estimator est(size_ratios, 8192);
    run(est, trace, cache_size);
    // Check that the estimator sampled only some of the items, and kept at
    // most the maximum number of samples.
    BOOST_REQUIRE_LT(est.sampling_rate(), 0.1);
    BOOST_REQUIRE_LE(est.samples(), 8192);
    for (size_t i = 0; i < size_ratios.size(); i++) {
        double expected = double(lru_misses(trace, uint64_t(size_ratios[i] * cache_size))) / trace.size();
        double estimated = est.estimated_misses(i) / trace.size();
        // Check that the estimated miss ratio is close to the exact one.
        BOOST_TEST_INFO("size ratio " << size_ratios[i] << ": exact " << expected << ", estimated " << estimated);
        BOOST_REQUIRE_LT(std::abs(estimated - expected), 0.02);
    }
}

// Forgetting a group of items is like evicting them from the cache: the
// other items have more room, so a reference to one of them may hit, which
// would miss if the group were still cached.
BOOST_AUTO_TEST_CASE(forget_group) {
    const uint64_t cache_size = 10'000;
    auto run_groups = [&] (bool forget) {
        miss_ratio_estimator est({1, 8}, 1000);
        int64_t time = 0;
        // Fill the cache with group 2, and then with group 1.
        for (uint64_t group : {2, 1}) {
            for (uint64_t item = 0; item < 10; item++) {
                est.reference({group, item}, 1000, time++, cache_size);
            }
        }
        if (forget) {
            est.forget_group(1);
        }
        // Reference group 2 again.
        for (uint64_t item = 0; item < 10; item++) {
            est.reference({2, item}, 1000, time++, cache_size);
        }
        return est.estimated_misses(0);
    };
    // Check that with group 1 forgotten, group 2's second references all
    // hit, so only the first references missed; and that without, they all
    // missed, because group 1 pushed group 2 out of the cache.
    BOOST_REQUIRE_EQUAL(run_groups(true), 20);
    BOOST_REQUIRE_EQUAL(run_groups(false), 30);

    // Check that forget_groups_if() forgets the groups for which the
    // predicate is true, and only them.
    miss_ratio_estimator est({1}, 1000);
    for (uint64_t group = 0; group < 4; group++) {
        est.reference({group, 0}, 1, group, cache_size);
    }
    est.forget_groups_if([] (uint64_t group) { return group % 2 == 0; });
    BOOST_REQUIRE_EQUAL(est.samples(), 2);
}

// An item inserted without a reference is placed in the order of the
// references at the time given for it: as the most recently used item if
// that is now, or as the least recently used item if it is older than all.
BOOST_AUTO_TEST_CASE(insert) {
    const uint64_t cache_size = 10'000;
    auto run_insert = [&] (int64_t insert_time) {
        miss_ratio_estimator est({1, 8}, 1000);
        for (uint64_t item = 0; item < 10; item++) {
            est.reference({0, item}, 1000, 100 + item, cache_size);
        }
        est.insert({0, 100}, 1000, insert_time, cache_size);
        // Check that inserting counted no miss.
        BOOST_REQUIRE_EQUAL(est.estimated_misses(0), 10);
        est.reference({0, 100}, 1000, 200, cache_size);
        return est.estimated_misses(0);
    };
    // Check that the reference to the item inserted now hits, while the
    // reference to the item inserted as older than all the others misses -
    // the cache is full with the others.
    BOOST_REQUIRE_EQUAL(run_insert(150), 10);
    BOOST_REQUIRE_EQUAL(run_insert(0), 11);
}

// The items which no longer fit in a cache of the largest size are dropped,
// so the estimator keeps only the items within it.
BOOST_AUTO_TEST_CASE(drops_items_beyond_the_largest_size) {
    const uint64_t cache_size = 10'000;
    miss_ratio_estimator est({0.5, 1}, 1000);
    for (uint64_t item = 0; item < 100; item++) {
        est.reference({0, item}, 1000, item, cache_size);
    }
    // Check that only the 10 most recently referenced items are kept, and
    // all of them are still sampled.
    BOOST_REQUIRE_EQUAL(est.samples(), 10);
    BOOST_REQUIRE_EQUAL(est.sampling_rate(), 1);
    // Check that a reference to a dropped item misses at every size, and a
    // reference to a kept one hits in the larger size only.
    est.reference({0, 0}, 1000, 100, cache_size);
    BOOST_REQUIRE_EQUAL(est.estimated_misses(0), 101);
    BOOST_REQUIRE_EQUAL(est.estimated_misses(1), 101);
    est.reference({0, 95}, 1000, 101, cache_size);
    BOOST_REQUIRE_EQUAL(est.estimated_misses(0), 102);
    BOOST_REQUIRE_EQUAL(est.estimated_misses(1), 101);
}

BOOST_AUTO_TEST_SUITE_END()

