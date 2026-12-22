/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "repair/row_hash_provider.hh"

#include <ranges>

#include <seastar/core/coroutine.hh>
#include <seastar/coroutine/parallel_for_each.hh>

using namespace seastar;

row_hash_provider::row_hash_provider(row_hash_peers& peers, const host_id_vector_replica_set& followers)
    : _peers(peers)
    , _followers(followers)
    , _combined_hashes(followers.size() + 1)
{}

future<> row_hash_provider::ask() {
    co_await coroutine::parallel_for_each(std::views::iota(size_t(0), _followers.size() + 1), [this] (size_t idx) -> future<> {
        _combined_hashes[idx] = co_await (idx ? _peers.get_combined_hash(idx - 1) : _peers.get_own_combined_hash());
    });
}

future<> row_hash_provider::get_row_hashes(unsigned node_idx, repair_hash_set& rows) {
    rows = co_await _peers.get_full_row_hashes(node_idx);
}
