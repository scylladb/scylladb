/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <cstdint>
#include <unordered_map>
#include <vector>
#include <seastar/util/noncopyable_function.hh>
#include "seastarx.hh"

namespace utils {

struct miss_ratio_estimator_treap;

// Estimates how many misses an LRU cache would have, if it were of several
// other sizes, from the references to its items - so that a cache can say
// whether being larger would save many misses, or being smaller would cost
// few.
//
// It implements SHARDS ("Spatially Hashed Approximate Reuse Distance
// Sampling"), from C. A. Waldspurger, N. Park, A. Garthwaite and I. Ahmad,
// "Efficient MRC Construction with SHARDS", USENIX FAST 2015.
//
// An LRU cache of size C hits a reference to an item if the items referenced
// since the item's previous reference - its "reuse distance", counted in
// bytes of distinct items - fit in C with the item. So the reuse distances
// of all the references give the miss ratio of every size at once: the
// fraction of the references whose reuse distance is larger than the size,
// and those to items never referenced before. Computing exact reuse
// distances takes memory for every item, and time logarithmic in their
// number for every reference. SHARDS computes them for a sample of the
// items only: an item is sampled if a hash of its key is below a threshold,
// so a sampled item is sampled in all of its references (the sampling is
// "spatial", by item, not by reference), and a fraction R of the items is
// sampled. The reuse distance of a sampled reference, among the sampled
// items, is about R times its reuse distance among all the items - so it
// is scaled by 1/R - and each sampled reference stands for 1/R references.
//
// The number of sampled items is limited ("fixed-size SHARDS"): when there
// are too many, the threshold is lowered, and the sampled items whose hash
// is above it are dropped - so R starts at 1, and decreases as needed. Each
// sampled reference counts as 1/R references at the R of its time, so the
// counts need no rescaling when R decreases, unlike the paper's histogram.
//
// The sampled items may be referenced more, or less, often than the items
// on average - say, if a very hot item is sampled - so the sampled
// references may stand for more, or fewer, references than there were.
// The paper's SHARDS_adj corrects this bias by counting the difference as
// hits; the user of this class does the same by dividing
// estimated_misses() by the number of references which it counted, rather
// than by the number which the samples stand for. The paper reports that,
// over 124 traces of production storage systems, with 8K samples SHARDS_adj
// estimated the miss ratios of all sizes with a median mean absolute error
// of 0.0027 (0.017 in the worst trace), and with 128 samples, of 0.012.
//
// Unlike the paper's estimator, which builds a histogram of all reuse
// distances, this one counts the misses of a few sizes, given as multiples
// of the cache's current size - so it needs no histogram, and a change in
// the cache's size applies to the following references. And since reuse
// distances larger than the largest of these sizes are misses at all of
// them, it drops the sampled items which were last referenced so long ago
// that their reuse distance is already larger - and lowers the threshold
// only when the items referenced within the largest size are too many.
// The number of samples which estimate a size's miss ratio is then about the
// number of samples within that size, so the smaller sizes get fewer.
//
// Items are referenced by keys, which are in groups (say, an sstable's pages):
// the items of a group may be forgotten together, when they can no longer be
// referenced - as if they were evicted from the cache, which then has more
// room for the other items.
//
// The estimator only reads the clock which its user gives it: reference()
// and insert() take the time of the reference, in any unit, which orders
// the items. The reference to an item makes it the most recently used,
// except that insert() places an item which was put in the cache without
// a reference at the time of its last reference.
//
// The estimator is best-effort: when it fails to allocate memory, it ignores
// the reference.
class miss_ratio_estimator {
public:
    struct key {
        uint64_t group;
        uint64_t item;
        bool operator==(const key&) const = default;
    };
    // The sampling threshold is compared to the top bits of an item's hash -
    // as many as in the paper's modulus, 2^24.
    static constexpr int threshold_bits = 24;
    static constexpr uint64_t max_threshold = uint64_t(1) << threshold_bits;
private:
    // A sampled item, in the order of its last reference - a treap, ordered
    // by (time, seq), with the hash as the priority, where each node keeps
    // the sum of the sizes of the items in its subtree.
    struct entry {
        key k;
        uint64_t hash;
        int64_t time;
        uint64_t seq;
        uint64_t size;
        uint64_t sum;
        entry* left = nullptr;
        entry* right = nullptr;
    };
    struct key_hash {
        size_t operator()(const key& k) const noexcept;
    };
    std::vector<double> _size_ratios;
    double _max_size_ratio;
    size_t _max_samples;
    uint64_t _threshold = max_threshold;
    // Orders the references at the same time.
    uint64_t _seq = 0;
    entry* _root = nullptr;
    std::unordered_map<key, entry, key_hash> _entries;
    std::vector<double> _misses;
    friend struct miss_ratio_estimator_treap;
public:
    // Counts the misses of caches of the given sizes, as multiples of the
    // cache's size, with at most max_samples sampled items.
    miss_ratio_estimator(std::vector<double> size_ratios, size_t max_samples);
    miss_ratio_estimator(const miss_ratio_estimator&) = delete;
    miss_ratio_estimator& operator=(const miss_ratio_estimator&) = delete;

    // A reference to the item, of the given size, at the given time, when the
    // cache's size is cache_size (in the same unit as the items' sizes).
    void reference(const key& k, uint64_t size, int64_t time, uint64_t cache_size) noexcept;
    // An item which was put in the cache without being referenced - say,
    // copied from another item - and which was last referenced at the given
    // time: it is placed in the order of the items' references as if it were
    // referenced then, without counting a reference.
    void insert(const key& k, uint64_t size, int64_t time, uint64_t cache_size) noexcept;
    // Forgets the items of a group, or of all the groups for which the
    // predicate is true.
    void forget_group(uint64_t group) noexcept;
    void forget_groups_if(noncopyable_function<bool(uint64_t group)> pred) noexcept;

    // The sizes, as multiples of the cache's size.
    const std::vector<double>& size_ratios() const noexcept {
        return _size_ratios;
    }
    // The estimated misses which a cache of size_ratios()[i] times the
    // cache's size would have had, of all the references so far. Divided by
    // the number of references (which the user counts), it is the estimated
    // miss ratio of that size.
    double estimated_misses(size_t i) const noexcept {
        return _misses[i];
    }
    // The fraction of the items which are sampled.
    double sampling_rate() const noexcept {
        return double(_threshold) / max_threshold;
    }
    // The number of sampled items.
    size_t samples() const noexcept {
        return _entries.size();
    }
    // The hash of a key, whose top threshold_bits decide if it is sampled.
    static uint64_t hash(const key& k) noexcept;
    // Whether the item is sampled: reference() and insert() ignore the others,
    // so their caller can skip computing their arguments, like the time.
    bool is_sampled(const key& k) const noexcept {
        return sampled(hash(k));
    }
private:
    bool sampled(uint64_t hash) const noexcept {
        return (hash >> (64 - threshold_bits)) < _threshold;
    }
    // Places a sampled item, which is in _entries but not in the treap, in
    // the treap.
    void place(entry& e, int64_t time) noexcept;
    // Drops the sampled items which can no longer be hit in a cache of the
    // largest size, and lowers the threshold if there are too many sampled
    // items.
    void trim(uint64_t cache_size);
    void erase(std::unordered_map<key, entry, key_hash>::iterator it) noexcept;
};

} // namespace utils
