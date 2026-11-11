/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "repair/hash_sketch.hh"

#include <seastar/core/coroutine.hh>
#include <seastar/coroutine/maybe_yield.hh>

seastar::future<std::optional<repair_hash_sketch::difference>> repair_hash_sketch::decode(repair_hash_sketch s) {
    if (!s.well_formed()) {
        co_return std::nullopt;
    }
    difference d;
    utils::chunked_vector<uint32_t> pure_cells;
    for (size_t i = 0; i < s.cells(); ++i) {
        if (s.is_pure(i)) {
            pure_cells.push_back(uint32_t(i));
        }
        co_await seastar::coroutine::maybe_yield();
    }
    while (!pure_cells.empty()) {
        co_await seastar::coroutine::maybe_yield();
        auto i = pure_cells.back();
        pure_cells.pop_back();
        if (!s.is_pure(i)) {
            continue;
        }
        // A damaged sketch can keep producing pure cells; a sound one never
        // peels more hashes than it has cells.
        if (d.added.size() + d.removed.size() == s.cells()) {
            co_return std::nullopt;
        }
        auto h = s.key_sums[i];
        auto c = s.counts[i];
        (c > 0 ? d.added : d.removed).push_back(h);
        for (unsigned j = 0; j < hash_count; ++j) {
            auto t = s.index(h, j);
            s.counts[t] -= c;
            s.key_sums[t] ^= h;
            s.check_sums[t] ^= check(h);
            if (s.is_pure(t)) {
                pure_cells.push_back(uint32_t(t));
            }
        }
    }
    for (size_t i = 0; i < s.cells(); ++i) {
        if (s.counts[i] || s.key_sums[i] || s.check_sums[i]) {
            co_return std::nullopt;
        }
        co_await seastar::coroutine::maybe_yield();
    }
    co_return d;
}
