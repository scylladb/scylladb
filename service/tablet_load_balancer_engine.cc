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
#include <optional>
#include <ranges>
#include <set>

#include <absl/container/flat_hash_map.h>
#include <fmt/ranges.h>
#include <seastar/core/coroutine.hh>
#include <seastar/coroutine/maybe_yield.hh>

#include "utils/chunked_vector.hh"
#include "utils/log.hh"

namespace service::sblb {

static logging::logger elogger("tablet_balancer_engine");

namespace {

// One value per measure.
constexpr size_t nr_measures = 3;
using deltas = std::array<double, nr_measures>;

// One leg of a candidate: a candidate (index into the engine's pool) from shard src to
// shard dst. Shards are dense indices ordered by (host_id, shard id).
struct leg {
    uint32_t cand;
    uint32_t table;
    uint32_t src;
    uint32_t dst;
};

using moves = utils::small_vector<leg, 2>;

struct graded {
    deltas key;
    double cost;
    moves mv;
    deltas delta;
};

struct move_sig {
    std::array<uint32_t, 4> v{};
    uint32_t n = 0;

    explicit move_sig(const moves& mv) {
        for (const auto& m : mv) {
            v[2 * n] = m.cand;
            v[2 * n + 1] = m.dst;
            ++n;
        }
    }

    bool operator==(const move_sig&) const = default;

    template <typename H>
    friend H AbslHashValue(H h, const move_sig& s) {
        return H::combine(std::move(h), s.v, s.n);
    }
};

// Shard capacity weights are quantized to this step.
constexpr double share_step = 0.25;
constexpr double share_eps = 1e-9;

std::pair<int64_t, int64_t> share_bounds(int64_t total, double fraction) {
    double x = double(total) * fraction;
    return {int64_t(std::floor(x + share_eps)), int64_t(std::ceil(x - share_eps))};
}

// The count matrix is allocated in steps of this many cells.
constexpr size_t cells_per_step = size_t(1) << 18;

// A delta on a 1e-9 grid of its measure's scale, so that candidates which change the
// same terms by the same amounts tie exactly, whatever the order of summation.
double clean(double x, double scale) {
    double q = 1e-9 * scale;
    return std::nearbyint(x / q) * q;
}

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
        uint64_t ver = 0; // bumped whenever a pick touches the node
    };

    struct shard_state {
        uint32_t node = 0;
        unsigned id = 0;
        int64_t bytes = 0;
        uint32_t group = 0; // capacity share group
        // table -> candidate pool indices, in tablet id order
        std::map<uint32_t, std::vector<uint32_t>> cands;
    };

    struct dcache_entry {
        std::array<uint64_t, 4> vers{};
        deltas delta{};
    };

    const engine_config _cfg;
    constraint_check _constraints;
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
    std::vector<uint32_t> _above;                          // per table, shards above ceil
    std::vector<uint32_t> _below;                          // per table, shards below floor
    std::vector<double> _m;                                // per table, max(total / S, 1)

    deltas _p{};
    deltas _scale{};

    absl::flat_hash_map<move_sig, dcache_entry> _dcache;
    // The constraint check of each (candidate, destination node): unknown, no, yes.
    utils::chunked_vector<uint8_t> _constraint_cache;

public:
    engine(const engine_config& cfg, std::vector<node_input> input, constraint_check constraints)
        : _cfg(cfg)
        , _constraints(std::move(constraints))
        , _input(std::move(input))
    {
    }

    future<std::vector<planned_move>> plan() {
        std::vector<planned_move> out;
        co_await build(std::exchange(_input, {}));
        if (_nodes.empty()) {
            co_return out;
        }
        co_await setup();
        elogger.debug("engine: {} nodes, {} shards, {} tables, {} candidates, P={}",
                      _nodes.size(), _shards.size(), _tables.size(), _pool.size(), _p);
        co_return out;
    }

private:
    locator::tablet_replica replica(uint32_t s) const {
        return locator::tablet_replica{_nodes[_shards[s].node].id, _shards[s].id};
    }

    size_t nr_shards() const {
        return _shards.size();
    }

    int32_t& count_of(uint32_t t, uint32_t s) {
        return _c[size_t(t) * nr_shards() + s];
    }

    int32_t count_of(uint32_t t, uint32_t s) const {
        return _c[size_t(t) * nr_shards() + s];
    }

    int64_t lo(uint32_t t, uint32_t s) const {
        return _bounds[t][_shards[s].group].first;
    }

    int64_t hi(uint32_t t, uint32_t s) const {
        return _bounds[t][_shards[s].group].second;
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
        _above.assign(T, 0);
        _below.assign(T, 0);
        _m.assign(T, 1.0);
        for (uint32_t t = 0; t < T; ++t) {
            for (double f : _group_fraction) {
                _bounds[t].push_back(share_bounds(_totals[t], f));
            }
            for (uint32_t s = 0; s < S; ++s) {
                auto c = count_of(t, s);
                _above[t] += c > hi(t, s);
                _below[t] += c < lo(t, s);
            }
            _m[t] = std::max(double(_totals[t]) / double(S), 1.0);
            co_await coroutine::maybe_yield();
        }

        _p = co_await phi();
        for (size_t i = 0; i < nr_measures; ++i) {
            _scale[i] = std::max(1.0, std::abs(_p[i]));
        }
    }

    double t_excess(uint32_t t, int64_t e) const {
        return double(e) * double(e) / _m[t];
    }

    double t_table(uint32_t t, uint32_t s) const {
        int64_t c = count_of(t, s);
        return t_excess(t, std::max<int64_t>(0, c - hi(t, s)) + std::max<int64_t>(0, lo(t, s) - c));
    }

    future<deltas> phi() const {
        deltas p{};
        double tab = 0;
        for (uint32_t t = 0; t < _tables.size(); ++t) {
            for (uint32_t s = 0; s < nr_shards(); ++s) {
                tab += t_table(t, s);
            }
            co_await coroutine::maybe_yield();
        }
        p[1] = tab;
        co_return p;
    }

    // ------------------------------------------------------------ evaluation

    void update_count(uint32_t t, uint32_t s, int64_t d) {
        auto& c = count_of(t, s);
        const int64_t old = c;
        const int64_t nc = old + d;
        const int64_t l = lo(t, s);
        const int64_t h = hi(t, s);
        _above[t] += int(nc > h) - int(old > h);
        _below[t] += int(nc < l) - int(old < l);
        c = int32_t(nc);
    }

    void mutate(const moves& mv, int sign) {
        for (const auto& m : mv) {
            const auto& c = _pool[m.cand];
            const int64_t b = c.size * sign;
            auto& src = _shards[m.src];
            auto& dst = _shards[m.dst];
            src.bytes -= b;
            dst.bytes += b;
            _nodes[src.node].used -= b;
            _nodes[dst.node].used += b;
            update_count(m.table, m.src, -int64_t(c.count) * sign);
            update_count(m.table, m.dst, int64_t(c.count) * sign);
        }
    }

    // Touched nodes, sorted and unique.
    utils::small_vector<uint32_t, 4> touched_nodes(const moves& mv) const {
        utils::small_vector<uint32_t, 4> nids;
        for (const auto& m : mv) {
            nids.push_back(_shards[m.src].node);
            nids.push_back(_shards[m.dst].node);
        }
        std::ranges::sort(nids);
        auto dups = std::ranges::unique(nids);
        nids.erase(dups.begin(), dups.end());
        return nids;
    }

    // Change in each measure if the moves were applied: applies them, measures the
    // touched terms, reverts.
    deltas compute_delta(const moves& mv) {
        utils::small_vector<std::pair<uint32_t, uint32_t>, 4> tk;
        for (const auto& m : mv) {
            tk.emplace_back(m.table, m.src);
            tk.emplace_back(m.table, m.dst);
        }
        std::ranges::sort(tk);
        auto dups = std::ranges::unique(tk);
        tk.erase(dups.begin(), dups.end());

        double before_t = 0;
        for (auto [t, s] : tk) {
            before_t += t_table(t, s);
        }
        mutate(mv, +1);
        double after_t = 0;
        for (auto [t, s] : tk) {
            after_t += t_table(t, s);
        }
        mutate(mv, -1);

        deltas d{};
        d[1] = after_t - before_t;
        return d;
    }

    deltas delta(const moves& mv) {
        auto nids = touched_nodes(mv);
        std::array<uint64_t, 4> vers{};
        for (size_t i = 0; i < nids.size(); ++i) {
            vers[i] = _nodes[nids[i]].ver;
        }
        move_sig sig(mv);
        auto it = _dcache.find(sig);
        if (it != _dcache.end() && it->second.vers == vers) {
            return it->second.delta;
        }
        auto d = compute_delta(mv);
        _dcache.insert_or_assign(sig, dcache_entry{vers, d});
        return d;
    }

    double cost(const moves& mv) const {
        double c = 0;
        for (const auto& m : mv) {
            c += double(_pool[m.cand].size) * (_shards[m.src].node != _shards[m.dst].node ? _cfg.inter_factor : 1.0);
        }
        return c;
    }

    // (improves?, key); a lower key is better.
    std::pair<bool, deltas> key(const deltas& d, size_t nr_moves) const {
        double sum = 0;
        double scale = 0;
        for (size_t i = 0; i < nr_measures; ++i) {
            sum += d[i];
            scale += _scale[i];
        }
        double total = clean(sum, scale);
        const double n = double(std::max<size_t>(1, nr_moves));
        return {total < -_cfg.gamma * n, deltas{total, 0, 0}};
    }

    // Hard filters: the replication constraints.
    bool ok(const leg& m) {
        return feasible(m.cand, m.dst);
    }

    // The replication constraints alone. They depend only on the tablet and the
    // destination node, and tablet replicas do not change within a round.
    bool feasible(uint32_t cand, uint32_t dst) {
        const auto& c = _pool[cand];
        const auto dst_node = _shards[dst].node;
        if (_shards[c.shard].node == dst_node) {
            return true;
        }
        if (_constraint_cache.empty()) {
            _constraint_cache.resize(_pool.size() * _nodes.size());
        }
        auto& known = _constraint_cache[size_t(cand) * _nodes.size() + dst_node];
        if (!known) {
            known = _constraints(c.handle, replica(c.shard), replica(dst)) ? 2 : 1;
        }
        return known == 2;
    }

    std::optional<graded> grade(const moves& mv) {
        for (const auto& m : mv) {
            if (m.src == m.dst || !ok(m)) {
                return std::nullopt;
            }
        }
        auto d = delta(mv);
        auto [improves, k] = key(d, mv.size());
        if (!improves) {
            return std::nullopt;
        }
        return graded{k, cost(mv), mv, d};
    }
};

} // anonymous namespace

future<std::vector<planned_move>> make_plan(const engine_config& cfg, std::vector<node_input> nodes,
        constraint_check constraints) {
    engine e(cfg, std::move(nodes), std::move(constraints));
    co_return co_await e.plan();
}

} // namespace service::sblb
