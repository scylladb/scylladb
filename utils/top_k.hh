/*
 * Copyright (C) 2011 Clearspring Technologies, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/*
 * Copyright (C) 2018-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

/*
 Based on the following implementation ([2]) for the Space-Saving algorithm from [1].

 [1] Metwally, A., Agrawal, D., & El Abbadi, A. (2005, January).
     Efficient computation of frequent and top-k elements in data streams.
     In International Conference on Database Theory (pp. 398-412). Springer, Berlin, Heidelberg.
     http://www.cse.ust.hk/~raywong/comp5331/References/EfficientComputationOfFrequentAndTop-kElementsInDataStreams.pdf

 [2] https://github.com/addthis/stream-lib/blob/master/src/main/java/com/clearspring/analytics/stream/StreamSummary.java

 The algorithm keeps a map between keys seen and their counts, keeping a bound on the number of tracked keys.
 Replacement policy evicts the key with the lowest count while inheriting its count, and recording an estimation
 of the error which results from that.
 This error estimation can be later used to prove if the distribution we arrived at corresponds to the real top-K,
 which we can display alongside the results.
 Accuracy depends on the number of tracked keys.

 Optionally, items have a weight (e.g. their size in bytes) and the tracked items together weigh at most
 max_weight. Admitting a new item evicts as many of the lowest-count keys as it takes to stay under both
 limits. That can free more room than the item needs, so a later new item may get in without evicting
 one; it still starts at the highest count ever evicted (as unweighted space-saving does once full,
 where that is the lowest tracked count), so the error bounds above still hold; a tighter weight limit
 only means fewer tracked keys and so larger errors. An item heavier than max_weight is not tracked.

*/

#include <algorithm>
#include <cstdio>
#include <functional>
#include <limits>
#include <list>
#include <optional>
#include <unordered_map>
#include <tuple>
#include <assert.h>

#include <seastar/core/coroutine.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/coroutine/exception.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include "utils/assert.hh"
#include "utils/chunked_vector.hh"

namespace utils {

using namespace seastar;

struct no_weight {
    template <class T>
    size_t operator()(const T&) const { return 0; }
};

template <class T, class Hash = std::hash<T>, class KeyEqual = std::equal_to<T>, class Weight = no_weight>
class space_saving_top_k {
private:
    struct bucket;
    using buckets_iterator = typename std::list<bucket>::iterator;

    struct counter {
        buckets_iterator bucket_it;
        T item;
        unsigned count = 0;
        unsigned error = 0;

        counter(T item, unsigned count = 0, unsigned error = 0) : item(std::move(item)), count(count), error(error) {}
    };

    using counter_ptr = lw_shared_ptr<counter>;

    using counters = std::list<counter_ptr>;
    using counters_iterator = typename counters::iterator;

    // Keyed by a reference to the counter's own item, so each item is stored once. A counter is
    // heap-allocated (counter_ptr), so the item does not move while it is in the map.
    using item_ref = std::reference_wrapper<const T>;
    struct item_ref_hash {
        size_t operator()(item_ref r) const { return Hash()(r.get()); }
    };
    struct item_ref_equal {
        bool operator()(item_ref a, item_ref b) const { return KeyEqual()(a.get(), b.get()); }
    };
    using counters_map = std::unordered_map<item_ref, counters_iterator, item_ref_hash, item_ref_equal>;
    using counters_map_iterator = typename counters_map::iterator;

    struct bucket {
        std::list<counter_ptr> counters;
        unsigned count;

        bucket(counter_ptr ctr) {
            count = ctr->count;
            counters.push_back(ctr);
        }

        bucket(T item, unsigned count, unsigned error) {
            counters.push_back(make_lw_shared<counter>(std::move(item), count, error));
            this->count = count;
        }
    };

    using buckets = std::list<bucket>;

    size_t _capacity;
    size_t _max_weight;
    size_t _weight = 0;
    // The highest count evicted so far; every tracked count is at least this. A new key may have
    // been counted up to this much before (and evicted), so it starts here, as its error.
    unsigned _floor = 0;
    counters_map _counters_map;
    buckets _buckets; // buckets list in ascending order
    bool _valid = true;

public:
    /// capacity: maximum number of elements to be tracked
    /// max_weight: maximum total Weight of the tracked elements; an element heavier than that is not tracked
    space_saving_top_k(size_t capacity = 256, size_t max_weight = std::numeric_limits<size_t>::max())
            : _capacity(capacity), _max_weight(max_weight) {}

    size_t capacity() const { return _capacity; }

    size_t size() const {
        if (!_valid) {
            throw std::runtime_error("space_saving_top_k state is invalid");
        }
        return _counters_map.size();
    }

    size_t weight() const { return _weight; }

    // Whether a new item would be tracked without evicting one.
    bool fits(const T& item) const {
        return _counters_map.size() < _capacity && _weight + Weight()(item) <= _max_weight;
    }

    bool valid() const { return _valid; }
    // For a failure to produce an item to append, which must be reported like a failed append.
    void invalidate() noexcept { _valid = false; }

    // returns true if item is a new one
    bool append(T item, unsigned inc = 1, unsigned err = 0) {
        return std::get<0>(append_return_all(std::move(item), inc, err));
    }

    // returns optionally dropped item (due to capacity or weight overflow; the last one if several)
    std::optional<T> append_return_dropped(T item, unsigned inc = 1, unsigned err = 0) {
        return std::get<1>(append_return_all(std::move(item), inc, err));
    }

    // returns whether an element is new and an optionally dropped item (due to capacity overflow)
    std::tuple<bool, std::optional<T>> append_return_all(T item, unsigned inc = 1, unsigned err = 0) {
        if (!_valid) {
            return {false, std::optional<T>()};
        }
        try {
            counters_map_iterator cmap_it = _counters_map.find(std::cref(item));
            bool is_new_item = cmap_it == _counters_map.end();
            std::optional<T> dropped_item;
            counters_iterator counter_it;
            if (is_new_item) {
                size_t weight = Weight()(item);
                if (weight > _max_weight) {
                    return {false, std::optional<T>()};
                }
                // Evict the lowest counts until the item fits.
                while (_counters_map.size() >= _capacity || _weight + weight > _max_weight) {
                    buckets_iterator min_bucket = _buckets.begin();
                    throwing_assert(min_bucket != _buckets.end() && !min_bucket->counters.empty());
                    counter_ptr ctr = min_bucket->counters.front();
                    _floor = std::max(_floor, min_bucket->count);
                    _counters_map.erase(std::cref(ctr->item));
                    _weight -= Weight()(ctr->item);
                    dropped_item = std::move(ctr->item);
                    min_bucket->counters.pop_front();
                    if (min_bucket->counters.empty()) {
                        _buckets.erase(min_bucket);
                    }
                }
                // Count added later via increment_counter. A bucket with the same count may follow;
                // increment_counter merges into it.
                _buckets.emplace_front(bucket(std::move(item), _floor, _floor + err));
                buckets_iterator new_bucket_it = _buckets.begin();
                counter_it = new_bucket_it->counters.begin();
                (*counter_it)->bucket_it = new_bucket_it;
                _weight += weight;
                _counters_map[std::cref((*counter_it)->item)] = counter_it;
            } else {
                counter_it = cmap_it->second;
                // Merging another sampler's entry adds its error as well as its count.
                (*counter_it)->error += err;
            }

            increment_counter(counter_it, inc);

            return {is_new_item, std::move(dropped_item)};
        } catch (...) {
            _valid = false;
            std::rethrow_exception(std::current_exception());
        }
    }

private:
    void increment_counter(counters_iterator counter_it, unsigned inc) {
        counter_ptr ctr = *counter_it;

        buckets_iterator old_bucket_it = ctr->bucket_it;
        auto& old_buck = *old_bucket_it;
        old_buck.counters.erase(counter_it);

        ctr->count += inc;

        buckets_iterator bi_prev = old_bucket_it;
        buckets_iterator bi_next = std::next(old_bucket_it);
        while (bi_next != _buckets.end()) {
            bucket& buck = *bi_next;
            if (ctr->count == buck.count) {
                buck.counters.push_back(ctr);
                counter_it = std::prev(buck.counters.end());
                break;
            } else if (ctr->count > buck.count) {
                bi_prev = bi_next;
                bi_next = std::next(bi_prev);
            } else {
                bi_next = _buckets.end(); // create new bucket
            }
        }

        if (bi_next == _buckets.end()) {
            bucket buck{ctr};
            counter_it = buck.counters.begin();
            bi_next = _buckets.insert(std::next(bi_prev), std::move(buck));
        }
        ctr->bucket_it = bi_next;
        _counters_map[std::cref(ctr->item)] = std::move(counter_it);

        if (old_buck.counters.empty()) {
            _buckets.erase(old_bucket_it);
        }
    }

    //-----------------------------------------------------------------------------------------
    // Results
public:
    struct result {
        T item;
        unsigned count;
        unsigned error;
    };

    using results = chunked_vector<result>;

    results top(unsigned k) const
    {
        if (!_valid) {
            throw std::runtime_error("space_saving_top_k state is invalid");
        }

        results list;
        // _buckets are in ascending order
        for (auto b_it = _buckets.rbegin(); b_it != _buckets.rend(); ++b_it) {
            auto& b = *b_it;
            for (auto& c: b.counters) {
                if (list.size() == k) {
                    return list;
                }
                list.emplace_back(result{c->item, c->count, c->error});
            }
        }
        return list;
    }

    // Like top(), but yields between entries, so *this must not change until it resolves.
    future<results> top_gently(unsigned k) const {
        if (!_valid) {
            co_return seastar::coroutine::exception(std::make_exception_ptr(std::runtime_error("space_saving_top_k state is invalid")));
        }
        results list;
        for (auto b_it = _buckets.rbegin(); b_it != _buckets.rend(); ++b_it) {
            for (auto& c : b_it->counters) {
                if (list.size() == k) {
                    co_return list;
                }
                list.emplace_back(result{c->item, c->count, c->error});
                co_await seastar::coroutine::maybe_yield();
            }
        }
        co_return list;
    }

    bool contains(const T& item) const {
        // After a failed append, the map may refer to freed counters.
        return _valid && _counters_map.contains(std::cref(item));
    }

    void append(const results& res) {
        for (auto& r: res) {
            append(r.item, r.count, r.error);
        }
    }

    //-----------------------------------------------------------------------------------------
    // Diagnostics
public:
    template <class TT>
    friend std::ostream& operator<<(std::ostream& out, const typename space_saving_top_k<TT>::counter& c);
    template <class TT>
    friend std::ostream& operator<<(std::ostream& out, const typename space_saving_top_k<TT>::counters_map& counters_map);
    template <class TT>
    friend std::ostream& operator<<(std::ostream& out, const typename space_saving_top_k<TT>::buckets& buckets);
    template <class TT>
    friend std::ostream& operator<<(std::ostream& out, const space_saving_top_k<TT>& top_k);
};

//---------------------------------------------------------------------------------------------

template <class T>
std::ostream& operator<<(std::ostream& out, const typename space_saving_top_k<T>::counter& c) {
    out << c.item << " " << c.count << "/" << c.error << " " << &*c.bucket_it;
    return out;
}

template <class T>
std::ostream& operator<<(std::ostream& out, const typename space_saving_top_k<T>::counters_map& counters_map) {
    out << "{\n";
    for (auto const& [item, counter_i]: counters_map) {
        out << item.get() << " => " << **counter_i << "\n";
    }
    out << "}\n";
    return out;
}

template <class T>
std::ostream& operator<<(std::ostream& out, const typename space_saving_top_k<T>::buckets& buckets) {
    for (auto& b: buckets) {
        out << &b << " " << b.count << " [";
        for (auto& c: b.counters) {
            out << *c << " ";
        }
        out << "]\n";
    }
    return out;
}

template <class T>
std::ostream& operator<<(std::ostream& out, const space_saving_top_k<T>& top_k) {
    out << top_k._buckets;
    out << top_k._counters_map;
    out << "---\n";
    return out;
}

} // namespace utils
