/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "repair/row_hash_provider.hh"

#include <algorithm>
#include <cmath>
#include <limits>
#include <ranges>

#include <seastar/core/coroutine.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/coroutine/parallel_for_each.hh>

#include "utils/error_injection.hh"

using namespace seastar;

extern logging::logger rlogger;

future<std::optional<decoded_row_hashes>>
decode_peer_row_hashes(const repair_hash_set& reference, repair_hash_sketch peer_sketch, repair_hash peer_combined_hash, size_t* estimated_diff) {
    if (!peer_sketch.well_formed()) {
        co_return std::nullopt;
    }
    auto local_sketch = repair_hash_sketch::with_cells(peer_sketch.cells());
    for (auto& h : reference) {
        local_sketch.add(h.hash);
        co_await coroutine::maybe_yield();
    }
    peer_sketch.subtract(local_sketch);
    co_await coroutine::maybe_yield();
    if (estimated_diff) {
        *estimated_diff = size_t(peer_sketch.estimate_difference() + 0.5);
    }
    auto diff = co_await repair_hash_sketch::decode(std::move(peer_sketch));
    if (!diff) {
        co_return std::nullopt;
    }
    co_return co_await rebuild_peer_row_hashes(reference, std::move(*diff), peer_combined_hash);
}

future<std::optional<decoded_row_hashes>>
rebuild_peer_row_hashes(const repair_hash_set& reference, repair_hash_sketch::difference diff, repair_hash peer_combined_hash) {
    repair_hash combined;
    for (auto& h : reference) {
        combined.add(h);
        co_await coroutine::maybe_yield();
    }
    repair_hash_set removed;
    for (auto h : diff.removed) {
        if (!reference.contains(repair_hash(h)) || !removed.emplace(h).second) {
            co_return std::nullopt;
        }
        combined.add(repair_hash(h));
        co_await coroutine::maybe_yield();
    }
    repair_hash_set peer;
    for (auto h : diff.added) {
        if (reference.contains(repair_hash(h)) || !peer.emplace(h).second) {
            co_return std::nullopt;
        }
        combined.add(repair_hash(h));
        co_await coroutine::maybe_yield();
    }
    if (combined != peer_combined_hash) {
        co_return std::nullopt;
    }
    for (auto& h : reference) {
        if (!removed.contains(h)) {
            peer.insert(h);
        }
        co_await coroutine::maybe_yield();
    }
    co_return decoded_row_hashes{std::move(peer), diff.added.size() + diff.removed.size()};
}

// Size of the symmetric difference of two sorted sets.
static future<size_t>
get_set_diff_size(const repair_hash_set& x, const repair_hash_set& y) {
    size_t common = 0;
    auto xi = x.begin(), yi = y.begin();
    while (xi != x.end() && yi != y.end()) {
        auto c = *xi <=> *yi;
        common += c == 0;
        if (c <= 0) {
            ++xi;
        }
        if (c >= 0) {
            ++yi;
        }
        co_await coroutine::maybe_yield();
    }
    co_return x.size() + y.size() - 2 * common;
}

static future<repair_hash_set>
copy_hash_set(const repair_hash_set& x) {
    repair_hash_set copy;
    for (auto& h : x) {
        copy.insert(copy.end(), h);
        co_await coroutine::maybe_yield();
    }
    co_return copy;
}

uint32_t repair_sketch_extension_stride(size_t failed_cells, size_t estimated_diff) {
    double stride = std::ceil(1.7 * estimated_diff / failed_cells);
    return uint32_t(std::clamp<double>(stride, 2, repair_hash_sketch_extension::max_stride));
}

row_hash_provider::row_hash_provider(row_hash_peers& peers, const host_id_vector_replica_set& followers, std::optional<sketch_params> params)
    : _peers(peers)
    , _followers(followers)
    , _sketch_params(std::move(params))
    , _combined_hashes(followers.size() + 1)
    , _states(followers.size())
{}

future<> row_hash_provider::ask() {
    if (!_sketch_params) {
        co_await coroutine::parallel_for_each(std::views::iota(size_t(0), _followers.size() + 1), [this] (size_t idx) -> future<> {
            _combined_hashes[idx] = co_await (idx ? _peers.get_combined_hash(idx - 1) : _peers.get_own_combined_hash());
        });
        co_return;
    }
    // The master's own hash goes first: it rides on the request, and a follower
    // that matches it sends no sketch.
    _combined_hashes[0] = co_await _peers.get_own_combined_hash();
    co_await coroutine::parallel_for_each(std::views::iota(size_t(0), _followers.size()), [this] (size_t node_idx) -> future<> {
        auto request = repair_sketch_request{_combined_hashes[0], first_sketch_cells(node_idx)};
        auto resp = co_await _peers.get_combined_hash_and_sketch(node_idx, request);
        _combined_hashes[node_idx + 1] = resp.hash;
        _states[node_idx].sketch = std::move(resp.sketch);
    });
}

future<> row_hash_provider::recover() {
    if (!_sketch_params) {
        co_return;
    }
    auto& counters = _sketch_params->counters;
    _master_rows = co_await _peers.get_own_row_hashes();
    struct undecoded_sketch {
        unsigned node_idx;
        reference ref;
        size_t estimated_diff;
        std::optional<decoded_row_hashes> decoded;
    };
    std::vector<undecoded_sketch> to_extend;
    std::vector<peeled_pair> pairs;
    for (unsigned node_idx = 0; node_idx < _followers.size(); ++node_idx) {
        _peers.check_abort();
        const auto& sketch = _states[node_idx].sketch;
        if (!sketch) {
            // The follower matched the master's rows, or declined.
            ++(_combined_hashes[node_idx + 1] == _combined_hashes[0] ? counters.in_sync_nr : counters.declined_nr);
            continue;
        }
        if (!sketch->well_formed() || utils::get_local_injector().enter("repair_row_hash_sketch_decode_fail")) {
            ++counters.fallback_nr;
            continue;
        }
        auto result = co_await decode(node_idx);
        if (result.decoded) {
            counters.reference_hit_nr += result.ref != master_ref();
            co_await settle(node_idx, result.ref, std::move(result.decoded));
            continue;
        }
        if (auto pair = co_await peel_against_follower(node_idx)) {
            pairs.push_back(std::move(*pair));
            continue;
        }
        // A sketch that does not peel still measures the difference. Extending it
        // for that beats the full list unless the difference is most of the rows;
        // the follower applies the same size check and may decline.
        if (extension_is_worth(sketch->cells(), result.estimated_diff)) {
            to_extend.push_back(undecoded_sketch{node_idx, result.ref, result.estimated_diff});
        } else {
            co_await settle(node_idx, result.ref, std::nullopt);
        }
    }
    // All together, so that a round pays for one more round trip only.
    co_await coroutine::parallel_for_each(to_extend, [this] (undecoded_sketch& u) -> future<> {
        u.decoded = co_await extend_and_decode(u.node_idx, u.ref, u.estimated_diff);
    });
    for (auto& u : to_extend) {
        co_await settle(u.node_idx, u.ref, std::move(u.decoded));
    }
    // Earlier followers come first, so a pair's reference is settled by now.
    for (auto& pair : pairs) {
        _peers.check_abort();
        const auto node_idx = pair.node_idx;
        const auto ref = pair.ref;
        auto decoded = co_await apply_peeled_pair(std::move(pair));
        counters.reference_hit_nr += bool(decoded);
        co_await settle(node_idx, ref, std::move(decoded));
    }
}

future<> row_hash_provider::get_row_hashes(unsigned node_idx, repair_hash_set& rows) {
    auto& state = _states[node_idx];
    if (state.recovered) {
        rows = std::move(*state.recovered);
        state.recovered.reset();
        state.rows = &rows;
        co_return;
    }
    if (_sketch_params && _combined_hashes[node_idx + 1] == _combined_hashes[0]) {
        // Matched the master's rows, so it sent no sketch.
        rows = co_await copy_hash_set(_master_rows);
        co_return;
    }
    rows = co_await _peers.get_full_row_hashes(node_idx);
    if (_sketch_params) {
        co_await record_differences(node_idx, rows, std::nullopt);
    }
}

void row_hash_provider::pulled_all_rows(unsigned node_idx, size_t nr_rows) {
    if (_sketch_params) {
        record_difference(node_idx, master_ref(), nr_rows);
    }
}

std::optional<uint32_t> row_hash_provider::history_cells(unsigned node_idx, reference ref) const {
    return _sketch_params->history.cells(_sketch_params->table, _followers[node_idx], reference_host(ref));
}

uint32_t row_hash_provider::first_sketch_cells(unsigned node_idx) const {
    auto cells = history_cells(node_idx, master_ref());
    for (reference r = 0; r < node_idx; ++r) {
        if (auto c = history_cells(node_idx, r)) {
            cells = std::min(cells.value_or(*c), *c);
        }
    }
    return cells.value_or(repair_sketch_min_cells);
}

future<row_hash_provider::decode_result> row_hash_provider::decode(unsigned node_idx) {
    const auto& sketch = *_states[node_idx].sketch;
    // The master's rows break ties.
    std::vector<reference> refs{master_ref()};
    for (reference r = 0; r < node_idx; ++r) {
        if (_states[r].rows) {
            refs.push_back(r);
        }
    }
    std::ranges::stable_sort(refs, {}, [&] (reference ref) {
        return history_cells(node_idx, ref).value_or(std::numeric_limits<uint32_t>::max());
    });
    decode_result best{std::nullopt, master_ref(), 0};
    for (auto ref : refs) {
        size_t estimated_diff = 0;
        auto decoded = co_await decode_peer_row_hashes(reference_rows(ref), sketch, _combined_hashes[node_idx + 1], &estimated_diff);
        if (decoded) {
            best = decode_result{std::move(decoded), ref, estimated_diff};
            break;
        }
        if (!best.estimated_diff || estimated_diff < best.estimated_diff) {
            best = decode_result{std::nullopt, ref, estimated_diff};
        }
    }
    rlogger.debug("Row hash sketch from {}: cells={} decoded={} references={} estimated_diff={}",
            _followers[node_idx], sketch.cells(), bool(best.decoded), refs.size(), best.estimated_diff);
    co_return best;
}

future<std::optional<row_hash_provider::peeled_pair>> row_hash_provider::peel_against_follower(unsigned node_idx) {
    const auto& sketch = *_states[node_idx].sketch;
    for (reference r = 0; r < node_idx; ++r) {
        const auto& other = _states[r].sketch;
        if (_states[r].rows || !other || !other->well_formed()) {
            continue;
        }
        const auto small = std::min(sketch.cells(), other->cells());
        if (std::max(sketch.cells(), other->cells()) % small) {
            continue;
        }
        auto pair = sketch.cells() == small ? sketch : sketch.fold(small);
        pair.subtract(other->cells() == small ? *other : other->fold(small));
        if (auto diff = co_await repair_hash_sketch::decode(std::move(pair))) {
            co_return peeled_pair{node_idx, r, std::move(*diff)};
        }
    }
    co_return std::nullopt;
}

bool row_hash_provider::extension_is_worth(size_t cells, size_t estimated_diff) const {
    if (!estimated_diff) {
        return false;
    }
    auto stride = repair_sketch_extension_stride(cells, estimated_diff);
    return repair_hash_sketch::bytes(cells * (stride - 1)) < _master_rows.size() * sizeof(uint64_t);
}

future<std::optional<decoded_row_hashes>> row_hash_provider::extend_and_decode(unsigned node_idx, reference ref, size_t estimated_diff) {
    auto sketch = *_states[node_idx].sketch;
    for (int attempt = 0; attempt < 2; ++attempt) {
        _peers.check_abort();
        if (attempt && !extension_is_worth(sketch.cells(), estimated_diff)) {
            break;
        }
        auto stride = repair_sketch_extension_stride(sketch.cells(), estimated_diff);
        auto ext = co_await _peers.get_sketch_extension(node_idx, sketch.cells(), stride);
        if (!ext) {
            break;
        }
        auto grown = co_await repair_hash_sketch::extended(sketch, *ext);
        if (!grown) {
            break;
        }
        ++_sketch_params->counters.extended_nr;
        sketch = std::move(*grown);
        auto decoded = co_await decode_peer_row_hashes(reference_rows(ref), sketch, _combined_hashes[node_idx + 1], &estimated_diff);
        rlogger.debug("Extended row hash sketch from {}: cells={} decoded={} estimated_diff={}", _followers[node_idx], sketch.cells(), bool(decoded), estimated_diff);
        if (decoded) {
            co_return decoded;
        }
    }
    co_return std::nullopt;
}

future<std::optional<decoded_row_hashes>> row_hash_provider::apply_peeled_pair(peeled_pair pair) {
    std::optional<decoded_row_hashes> decoded;
    if (_states[pair.ref].rows) {
        decoded = co_await rebuild_peer_row_hashes(reference_rows(pair.ref), std::move(pair.diff), _combined_hashes[pair.node_idx + 1]);
    }
    rlogger.debug("Row hash sketch from {} peeled against {}: decoded={}", _followers[pair.node_idx], _followers[pair.ref], bool(decoded));
    co_return decoded;
}

future<> row_hash_provider::settle(unsigned node_idx, reference ref, std::optional<decoded_row_hashes> decoded) {
    if (!decoded) {
        ++_sketch_params->counters.fallback_nr;
        co_return;
    }
    ++_sketch_params->counters.decoded_nr;
    auto& state = _states[node_idx];
    state.recovered = std::move(decoded->hashes);
    state.rows = &*state.recovered;
    co_await record_differences(node_idx, *state.rows, measured_diff{ref, decoded->diff_size});
}

future<> row_hash_provider::record_differences(unsigned node_idx, const repair_hash_set& rows, std::optional<measured_diff> measured) {
    std::vector<reference> refs{master_ref()};
    for (reference r = 0; r < node_idx; ++r) {
        if (_states[r].rows) {
            refs.push_back(r);
        }
    }
    for (auto ref : refs) {
        const bool known = measured && measured->ref == ref;
        record_difference(node_idx, ref, known ? measured->size : co_await get_set_diff_size(rows, reference_rows(ref)));
    }
}

void row_hash_provider::record_difference(unsigned node_idx, reference ref, size_t diff) {
    _sketch_params->history.record(_sketch_params->table, _followers[node_idx], reference_host(ref), diff);
}
