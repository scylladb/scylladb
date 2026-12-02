/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <algorithm>
#include <tuple>
#include "utils/miss_ratio_estimator.hh"

namespace utils {

namespace {

// The finalizer of splitmix64: mixes all the bits of x into all the bits of
// the result, so that the top bits of the hash of a key, which decide if it
// is sampled, depend on all of its bits.
uint64_t mix(uint64_t x) noexcept {
    x ^= x >> 30;
    x *= 0xbf58476d1ce4e5b9;
    x ^= x >> 27;
    x *= 0x94d049bb133111eb;
    x ^= x >> 31;
    return x;
}

} // anonymous namespace

uint64_t miss_ratio_estimator::hash(const key& k) noexcept {
    return mix(k.group ^ mix(k.item + 0x9e3779b97f4a7c15));
}

size_t miss_ratio_estimator::key_hash::operator()(const key& k) const noexcept {
    return miss_ratio_estimator::hash(k);
}

// The operations of the treap of the sampled items, in the order of their
// last references. The priority of an item is the low bits of its hash,
// which are independent of its top bits, which decide if it is sampled - so
// the treap is balanced, as with random priorities.
struct miss_ratio_estimator_treap {
    using entry = miss_ratio_estimator::entry;

    static bool before(const entry& a, const entry& b) noexcept {
        return std::tie(a.time, a.seq) < std::tie(b.time, b.seq);
    }
    static uint32_t priority(const entry& e) noexcept {
        return uint32_t(e.hash);
    }
    static uint64_t sum(const entry* e) noexcept {
        return e ? e->sum : 0;
    }
    static void update(entry* e) noexcept {
        e->sum = e->size + sum(e->left) + sum(e->right);
    }
    // Splits the treap t into the entries before e, and the others.
    static void split(entry* t, const entry& e, entry*& l, entry*& r) noexcept {
        if (!t) {
            l = r = nullptr;
        } else if (before(*t, e)) {
            split(t->right, e, t->right, r);
            update(t);
            l = t;
        } else {
            split(t->left, e, l, t->left);
            update(t);
            r = t;
        }
    }
    // Merges the treaps l and r, all of whose entries are before those of r.
    static entry* merge(entry* l, entry* r) noexcept {
        if (!l) {
            return r;
        }
        if (!r) {
            return l;
        }
        if (priority(*l) > priority(*r)) {
            l->right = merge(l->right, r);
            update(l);
            return l;
        }
        r->left = merge(l, r->left);
        update(r);
        return r;
    }
    static entry* insert(entry* t, entry& e) noexcept {
        e.left = e.right = nullptr;
        e.sum = e.size;
        entry* l;
        entry* r;
        split(t, e, l, r);
        return merge(merge(l, &e), r);
    }
    static entry* erase(entry* t, entry& e) noexcept {
        if (t == &e) {
            return merge(t->left, t->right);
        }
        if (before(e, *t)) {
            t->left = erase(t->left, e);
        } else {
            t->right = erase(t->right, e);
        }
        update(t);
        return t;
    }
    // The sum of the sizes of the entries after e.
    static uint64_t sum_after(const entry* t, const entry& e) noexcept {
        uint64_t s = 0;
        while (t) {
            if (t == &e) {
                return s + sum(t->right);
            }
            if (before(e, *t)) {
                s += t->size + sum(t->right);
                t = t->left;
            } else {
                t = t->right;
            }
        }
        return s;
    }
    static entry* first(entry* t) noexcept {
        while (t && t->left) {
            t = t->left;
        }
        return t;
    }
};

using treap = miss_ratio_estimator_treap;

miss_ratio_estimator::miss_ratio_estimator(std::vector<double> size_ratios, size_t max_samples)
    : _size_ratios(std::move(size_ratios))
    , _max_size_ratio(std::ranges::max(_size_ratios))
    , _max_samples(max_samples)
    , _misses(_size_ratios.size())
{}

void miss_ratio_estimator::place(entry& e, int64_t time) noexcept {
    e.time = time;
    e.seq = _seq++;
    _root = treap::insert(_root, e);
}

void miss_ratio_estimator::erase(std::unordered_map<key, entry, key_hash>::iterator it) noexcept {
    _root = treap::erase(_root, it->second);
    _entries.erase(it);
}

void miss_ratio_estimator::reference(const key& k, uint64_t size, int64_t time, uint64_t cache_size) noexcept {
    auto h = hash(k);
    if (!sampled(h)) {
        return;
    }
    try {
        // Each sampled reference stands for 1/R references, and the sizes of
        // the sampled items for 1/R times as many bytes.
        double scale = double(max_threshold) / _threshold;
        auto it = _entries.find(k);
        if (it == _entries.end()) {
            // The first reference to the item (since it was sampled): a miss
            // at every size. It may throw, before anything changed.
            it = _entries.emplace(k, entry{.k = k, .hash = h, .time = time, .seq = 0, .size = size, .sum = size}).first;
            for (auto& m : _misses) {
                m += scale;
            }
        } else {
            // The reuse distance: the bytes of the items referenced since the
            // item's last reference, and the item itself, which must all fit
            // in the cache for this reference to hit.
            auto& e = it->second;
            double distance = treap::sum_after(_root, e) * scale + size;
            for (size_t i = 0; i < _size_ratios.size(); i++) {
                if (distance > _size_ratios[i] * cache_size) {
                    _misses[i] += scale;
                }
            }
            _root = treap::erase(_root, e);
            e.size = size;
        }
        place(it->second, std::max(time, it->second.time));
        trim(cache_size);
    } catch (...) {
        // Only std::bad_alloc, from _entries before anything changed, or from
        // trim() before it lowered the threshold - which it then lowers on
        // a later reference. The estimate misses this reference.
    }
}

void miss_ratio_estimator::insert(const key& k, uint64_t size, int64_t time, uint64_t cache_size) noexcept {
    auto h = hash(k);
    if (!sampled(h)) {
        return;
    }
    try {
        auto it = _entries.find(k);
        if (it == _entries.end()) {
            it = _entries.emplace(k, entry{.k = k, .hash = h, .time = time, .seq = 0, .size = size, .sum = size}).first;
        } else {
            _root = treap::erase(_root, it->second);
            it->second.size = size;
            time = std::max(time, it->second.time);
        }
        place(it->second, time);
        trim(cache_size);
    } catch (...) {
        // Only std::bad_alloc, as in reference().
    }
}

void miss_ratio_estimator::trim(uint64_t cache_size) {
    // An item whose reuse distance is already larger than the largest size
    // would miss at every size if it were referenced again - as it would if
    // it weren't sampled - so it is dropped. The items are dropped from the
    // least recently referenced, until the rest fit in the largest size.
    double scale = double(max_threshold) / _threshold;
    double largest = _max_size_ratio * cache_size;
    while (_root && treap::sum(_root) * scale > largest) {
        erase(_entries.find(treap::first(_root)->k));
    }
    if (_entries.size() <= _max_samples) {
        return;
    }
    // Too many items are sampled: lower the threshold, so that about 7/8 of
    // them stay sampled, and drop the others. (The paper lowers it to drop
    // one item at a time; dropping a few at once is cheaper, as each time
    // costs a pass over all the sampled items.)
    std::vector<uint64_t> values;
    values.reserve(_entries.size());
    for (const auto& [k, e] : _entries) {
        values.push_back(e.hash >> (64 - threshold_bits));
    }
    auto keep = _max_samples * 7 / 8;
    std::ranges::nth_element(values, values.begin() + keep);
    _threshold = std::max<uint64_t>(values[keep], 1);
    for (auto it = _entries.begin(); it != _entries.end();) {
        auto next = std::next(it);
        if (!sampled(it->second.hash)) {
            erase(it);
        }
        it = next;
    }
}

void miss_ratio_estimator::forget_group(uint64_t group) noexcept {
    for (auto it = _entries.begin(); it != _entries.end();) {
        auto next = std::next(it);
        if (it->first.group == group) {
            erase(it);
        }
        it = next;
    }
}

void miss_ratio_estimator::forget_groups_if(noncopyable_function<bool(uint64_t group)> pred) noexcept {
    for (auto it = _entries.begin(); it != _entries.end();) {
        auto next = std::next(it);
        if (pred(it->first.group)) {
            erase(it);
        }
        it = next;
    }
}

} // namespace utils
