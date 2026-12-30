/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "repair/sketch_history.hh"

void repair_sketch_history::record(table_id t, locator::host_id a, locator::host_id b, size_t diff) {
    const auto pair = make_pair(a, b);
    // Entries of dropped tables and departed hosts are never removed; bound
    // the number of host pairs over all tables.
    if (_nr_pairs >= max_pairs) {
        auto it = _tables.find(t);
        if (it == _tables.end() || !it->second.contains(pair)) {
            _tables.clear();
            _nr_pairs = 0;
        }
    }
    auto [it, inserted] = _tables[t].try_emplace(pair);
    _nr_pairs += inserted;
    it->second.record(diff);
}

std::optional<uint32_t> repair_sketch_history::cells(table_id t, locator::host_id a, locator::host_id b) const {
    auto it = _tables.find(t);
    if (it == _tables.end()) {
        return std::nullopt;
    }
    auto pair_it = it->second.find(make_pair(a, b));
    if (pair_it == it->second.end()) {
        return std::nullopt;
    }
    return pair_it->second.cells();
}
