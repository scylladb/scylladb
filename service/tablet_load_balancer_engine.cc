/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

// The "pressure" tablet balancing engine.
//
// A candidate is one move, or a same-table swap of two tablets. It is graded by the
// exact change it causes in three measures of imbalance over the nodes in scope:
//
//   0 safety     per node, how far its utilization is above u_high
//   1 table      per (table, shard), how far the tablet count is outside [floor, ceil]
//                of the table's fair share; plus, per shard and per node, how far its
//                tablet total is outside [floor, ceil] of its fair share, weighted by
//                tot_weight
//   2 node disk  per node, how far its utilization is outside a band around the mean
//
// The fair share of a shard is its node's share of the scope's capacity, divided evenly
// among the node's shards.
//
// The changes are summed into one pressure. A candidate is accepted if it relieves more
// than gamma per move and does not raise the safety measure. Bytes moved only break ties. The best candidate is applied as long as one
// improves, up to one batch per round: the largest shard count of a node in scope. A swap
// picked last is not cut, so a round may plan one move more.
//
// The scope is whatever load_balancer::make_plan() balances: a rack, where a tablet has
// one replica in scope, or a DC, where it has up to RF.
//
//  * Each replica in scope counts as one tablet of its table.
//  * A candidate is one replica on one shard, or a co-located sibling pair, which
//    counts as two tablets and is only swapped with another pair.
//  * Moves between nodes are filtered by the caller's constraint check.
//  * Once a replica of a tablet is moved, no replica of that tablet is a candidate for
//    the rest of the round.
//  * Ties between equal candidates are broken by generation order: tables in table_id
//    order, nodes in host_id order.

#include "service/tablet_load_balancer_engine.hh"

#include <algorithm>
#include <cmath>
#include <limits>
#include <map>
#include <ranges>
#include <set>

#include <seastar/core/coroutine.hh>
#include <seastar/coroutine/maybe_yield.hh>

#include "utils/chunked_vector.hh"

namespace service::sblb {

namespace {

// Shard capacity weights are quantized to this step.
constexpr double share_step = 0.25;
constexpr double share_eps = 1e-9;

std::pair<int64_t, int64_t> share_bounds(int64_t total, double fraction) {
    double x = double(total) * fraction;
    return {int64_t(std::floor(x + share_eps)), int64_t(std::ceil(x - share_eps))};
}

// The count matrix is allocated in steps of this many cells.
constexpr size_t cells_per_step = size_t(1) << 18;

class engine {
    struct cand_entry {
        uint32_t handle;
        uint32_t table;
        uint32_t shard;
        uint32_t count;
        int64_t size;
    };

    struct node_state {
        locator::host_id id;
        int64_t cap = 0;
        int64_t used = 0;
        uint32_t first_shard = 0;
        uint32_t nr_shards = 0;
    };

    struct shard_state {
        uint32_t node = 0;
        unsigned id = 0;
        int64_t bytes = 0;
        uint32_t group = 0; // capacity share group
        // table -> candidate pool indices, in tablet id order
        std::map<uint32_t, std::vector<uint32_t>> cands;
    };

    std::vector<node_input> _input; // consumed by build()

    std::vector<node_state> _nodes;   // by host_id
    std::vector<shard_state> _shards; // by (host_id, shard id)
    utils::chunked_vector<table_id> _tables; // by table_id
    utils::chunked_vector<cand_entry> _pool;

    // Tablet counts per (table, shard), dense: _c[t * S + s].
    utils::chunked_vector<int32_t> _c;
    std::vector<int64_t> _totals;                          // per table, replicas in scope
    std::vector<double> _group_fraction;                   // per capacity share group
    std::vector<uint32_t> _group_size;                     // shards per group
    std::vector<std::vector<std::pair<int64_t, int64_t>>> _bounds; // [table][group] -> (floor, ceil)

public:
    explicit engine(std::vector<node_input> input)
        : _input(std::move(input))
    {
    }

    future<std::vector<planned_move>> plan() {
        std::vector<planned_move> out;
        co_await build(std::exchange(_input, {}));
        if (_nodes.empty()) {
            co_return out;
        }
        co_await setup();
        co_return out;
    }

private:
    size_t nr_shards() const {
        return _shards.size();
    }

    uint32_t table_index(table_id id) const {
        auto it = std::lower_bound(_tables.begin(), _tables.end(), id);
        return uint32_t(it - _tables.begin());
    }

    future<> build(std::vector<node_input> input) {
        std::ranges::sort(input, std::less<>(), &node_input::id);

        std::set<table_id> table_ids;
        size_t total_shards = 0;
        for (const auto& n : input) {
            for (const auto& s : n.shards) {
                for (const auto& [t, c] : s.tablet_count_per_table) {
                    table_ids.insert(t);
                }
                for (const auto& tc : s.candidates) {
                    table_ids.insert(tc.table);
                }
                co_await coroutine::maybe_yield();
            }
            total_shards += n.shards.size();
        }
        _tables.reserve(table_ids.size());
        for (auto t : table_ids) {
            _tables.push_back(t);
        }

        const size_t nr_tables = _tables.size();
        // The matrix is zeroed in steps, with a yield between them.
        const size_t cells = nr_tables * total_shards;
        while (_c.size() < cells) {
            _c.resize(std::min(cells, _c.size() + cells_per_step));
            co_await coroutine::maybe_yield();
        }
        _totals.assign(nr_tables, 0);

        for (auto& n : input) {
            const auto nid = uint32_t(_nodes.size());
            node_state ns{.id = n.id, .cap = int64_t(n.capacity), .used = int64_t(n.used),
                          .first_shard = uint32_t(_shards.size()), .nr_shards = uint32_t(n.shards.size())};
            for (unsigned sid = 0; sid < n.shards.size(); ++sid) {
                auto& si = n.shards[sid];
                const auto s = uint32_t(_shards.size());
                shard_state ss{.node = nid, .id = sid, .bytes = int64_t(si.used)};
                for (const auto& [tid, c] : si.tablet_count_per_table) {
                    auto t = table_index(tid);
                    _c[size_t(t) * total_shards + s] += int32_t(c);
                    _totals[t] += int64_t(c);
                }
                for (auto& tc : si.candidates) {
                    auto t = table_index(tc.table);
                    std::sort(tc.candidates.begin(), tc.candidates.end(), [] (const candidate& a, const candidate& b) {
                        return a.tablets.front() < b.tablets.front();
                    });
                    auto& list = ss.cands[t];
                    for (auto& c : tc.candidates) {
                        const auto idx = uint32_t(_pool.size());
                        _pool.push_back(cand_entry{.handle = c.handle, .table = t, .shard = s, .count = c.count,
                                                   .size = int64_t(c.size)});
                        list.push_back(idx);
                    }
                }
                _shards.push_back(std::move(ss));
                co_await coroutine::maybe_yield();
            }
            _nodes.push_back(std::move(ns));
        }
    }

    // ------------------------------------------------------------------ state

    future<> setup() {
        const size_t S = nr_shards();
        // Fair share: shard capacities relative to the smallest shard, quantized to
        // quarters, so that capacity jitter does not move the count targets.
        std::vector<double> shard_cap(S);
        double smallest = std::numeric_limits<double>::max();
        // A shard of a node without capacity gets no share.
        for (size_t s = 0; s < S; ++s) {
            const auto& n = _nodes[_shards[s].node];
            shard_cap[s] = double(n.cap) / double(n.nr_shards);
            if (shard_cap[s] > 0) {
                smallest = std::min(smallest, shard_cap[s]);
            }
        }
        const bool any_cap = smallest != std::numeric_limits<double>::max();
        std::map<double, uint32_t> group_of_weight;
        std::vector<double> group_weight;
        double total_weight = 0;
        for (size_t s = 0; s < S; ++s) {
            double w = !any_cap ? 1.0
                     : shard_cap[s] <= 0 ? 0.0
                     : std::max(1.0, std::nearbyint(shard_cap[s] / smallest / share_step) * share_step);
            total_weight += w;
            auto [it, inserted] = group_of_weight.emplace(w, uint32_t(group_weight.size()));
            if (inserted) {
                group_weight.push_back(w);
                _group_size.push_back(0);
            }
            _shards[s].group = it->second;
            _group_size[it->second]++;
        }
        for (double w : group_weight) {
            _group_fraction.push_back(w / total_weight);
        }

        const size_t T = _tables.size();
        _bounds.resize(T);
        for (uint32_t t = 0; t < T; ++t) {
            for (double f : _group_fraction) {
                _bounds[t].push_back(share_bounds(_totals[t], f));
            }
            co_await coroutine::maybe_yield();
        }
    }
};

} // anonymous namespace

future<std::vector<planned_move>> make_plan(const engine_config& cfg, std::vector<node_input> nodes,
        constraint_check constraints) {
    // Nothing is planned yet: the engine only builds its model of the scope.
    engine e(std::move(nodes));
    co_return co_await e.plan();
}

} // namespace service::sblb
