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

repair_hash_sketch repair_hash_sketch::fold(size_t cells) const {
    throwing_assert(cells && cells % hash_count == 0 && this->cells() % cells == 0);
    auto folded = with_cells(cells);
    const size_t sub = this->cells() / hash_count;
    const size_t fsub = folded.cells() / hash_count;
    const size_t stride = sub / fsub;
    for (unsigned j = 0; j < hash_count; ++j) {
        for (size_t i = 0; i < sub; ++i) {
            auto from = j * sub + i;
            auto to = j * fsub + i / stride;
            folded.counts[to] += counts[from];
            folded.key_sums[to] ^= key_sums[from];
            folded.check_sums[to] ^= check_sums[from];
        }
    }
    return folded;
}

seastar::future<repair_hash_sketch_extension> repair_hash_sketch::strip(size_t base_cells) const {
    throwing_assert(base_cells && base_cells % hash_count == 0 && cells() % base_cells == 0 && cells() > base_cells);
    const size_t sub = cells() / hash_count;
    const size_t bsub = base_cells / hash_count;
    const size_t stride = sub / bsub;
    throwing_assert(stride <= repair_hash_sketch_extension::max_stride);
    auto ext = repair_hash_sketch_extension{uint32_t(stride), with_cells(cells() - base_cells)};
    size_t o = 0;
    for (unsigned j = 0; j < hash_count; ++j) {
        for (size_t i = 0; i < sub; ++i) {
            co_await seastar::coroutine::maybe_yield();
            if (i % stride + 1 == stride) {
                continue;
            }
            auto from = j * sub + i;
            ext.partial.counts[o] = counts[from];
            ext.partial.key_sums[o] = key_sums[from];
            ext.partial.check_sums[o] = check_sums[from];
            ++o;
        }
    }
    co_return ext;
}

seastar::future<std::optional<repair_hash_sketch>> repair_hash_sketch::extended(const repair_hash_sketch& base, const repair_hash_sketch_extension& ext) {
    if (ext.stride < 2 || ext.stride > repair_hash_sketch_extension::max_stride || !base.well_formed() || !ext.partial.well_formed()
            || ext.partial.cells() != base.cells() * (ext.stride - 1)) {
        co_return std::nullopt;
    }
    const size_t stride = ext.stride;
    const size_t bsub = base.cells() / hash_count;
    const size_t sub = bsub * stride;
    auto s = with_cells(base.cells() * stride);
    size_t o = 0;
    for (unsigned j = 0; j < hash_count; ++j) {
        for (size_t g = 0; g < bsub; ++g) {
            auto last = j * sub + g * stride + stride - 1;
            s.counts[last] = base.counts[j * bsub + g];
            s.key_sums[last] = base.key_sums[j * bsub + g];
            s.check_sums[last] = base.check_sums[j * bsub + g];
            for (size_t t = 0; t + 1 < stride; ++t, ++o) {
                auto i = j * sub + g * stride + t;
                s.counts[i] = ext.partial.counts[o];
                s.key_sums[i] = ext.partial.key_sums[o];
                s.check_sums[i] = ext.partial.check_sums[o];
                s.counts[last] -= s.counts[i];
                s.key_sums[last] ^= s.key_sums[i];
                s.check_sums[last] ^= s.check_sums[i];
                co_await seastar::coroutine::maybe_yield();
            }
        }
    }
    co_return s;
}
