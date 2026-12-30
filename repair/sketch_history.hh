/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <algorithm>
#include <array>
#include <cstdint>
#include <limits>
#include <optional>
#include <tuple>
#include <unordered_map>

#include "locator/host_id.hh"
#include "schema/schema_fwd.hh"
#include "utils/hash.hh"

// The smallest row hash sketch a master asks for, and the unit its requests are
// rounded up to, so that any requested size folds to the smallest.
inline constexpr uint32_t repair_sketch_min_cells = 256;

// Row hash differences repairs measured between two hosts' rows (the master's
// at compare time, or another follower's), per table. Sizes the first sketch of
// a round.
class repair_sketch_history {
public:
    // The differences of one pair of hosts in the last rounds where the follower
    // differed from the master, zeros included. Empty means unknown.
    class pair_history {
        std::array<uint32_t, 4> _diffs{};
        uint8_t _next = 0;
        uint8_t _count = 0;
    public:
        void record(size_t d) {
            _diffs[_next++ % _diffs.size()] = std::min<size_t>(d, std::numeric_limits<uint32_t>::max() / 4);
            _count = std::min<uint8_t>(_count + 1, _diffs.size());
        }
        bool known() const {
            return _count > 0;
        }
        // 1.5 cells per differing hash, rounded up to a multiple of
        // repair_sketch_min_cells. The k=4 decode fails under 0.2% of the time at
        // 1.5x from 256 differences up, and a failed decode is retried with a
        // sketch sized from its own estimate.
        uint32_t cells() const {
            uint32_t d = 0;
            for (unsigned i = 0; i < _count; ++i) {
                d = std::max(d, _diffs[i]);
            }
            const auto unit = repair_sketch_min_cells;
            return std::max(unit, (d + d / 2 + unit - 1) / unit * unit);
        }
    };

    // The difference between two hosts' rows is symmetric, so the pair is
    // unordered: the same history serves whichever of the two is the master.
    void record(table_id t, locator::host_id a, locator::host_id b, size_t diff);
    // Cells the pair's history calls for, nullopt if it has none.
    std::optional<uint32_t> cells(table_id t, locator::host_id a, locator::host_id b) const;

private:
    using host_pair = std::tuple<locator::host_id, locator::host_id>;
    static host_pair make_pair(locator::host_id a, locator::host_id b) {
        return {std::min(a, b), std::max(a, b)};
    }

    static constexpr size_t max_pairs = 16384;
    std::unordered_map<table_id, std::unordered_map<host_pair, pair_history, utils::tuple_hash>> _tables;
    size_t _nr_pairs = 0;
};
