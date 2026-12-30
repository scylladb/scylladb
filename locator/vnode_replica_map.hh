/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "inet_address_vectors.hh"
#include "locator/tablets.hh"
#include "dht/token.hh"
#include "utils/chunked_vector.hh"

namespace locator {

// Replica sets of the vnodes of a token ring.
//
// Vnode i owns the token range (t[i-1], t[i]], and vnode 0 also owns the
// wrap-around range (t[n-1], max]. A single vnode owns the whole ring.
class vnode_replica_map {
    // Maps a token to the index of the vnode which owns it. Entry n, if present,
    // covers the wrap-around range and stands for vnode 0.
    tablet_id_map _index;
    size_t _vnode_count = 0;
    // Replicas of vnode i are _replicas[_offsets[i], _offsets[i + 1]).
    utils::chunked_vector<uint32_t> _offsets;
    utils::chunked_vector<host_id> _replicas;

    vnode_replica_map(tablet_id_map index, size_t vnode_count);
    vnode_replica_map(tablet_id_map index, size_t vnode_count, utils::chunked_vector<uint32_t> offsets,
            utils::chunked_vector<host_id> replicas) noexcept;
public:
    // Prepares a map for the vnodes ending at vnode_tokens, which must increase.
    // Call push_back() once for each vnode, in token order.
    static future<vnode_replica_map> build(const utils::chunked_vector<dht::token>& vnode_tokens);

    // Sets the replicas of the next vnode.
    void push_back(const host_id_vector_replica_set& replicas);

    // Checks that push_back() ran once for each vnode. Call after the last push_back().
    void finish() const;

    size_t vnode_count() const noexcept { return _vnode_count; }

    // Returns the index of the vnode which owns t.
    size_t vnode_of(const dht::token& t) const;

    host_id_vector_replica_set get_replicas(size_t vnode) const;

    template <typename Func>
    requires std::is_invocable_r_v<stop_iteration, Func, const host_id&>
    stop_iteration for_each_replica_until(size_t vnode, Func&& func) const {
        const auto end = _offsets[vnode + 1];
        for (auto i = _offsets[vnode]; i < end; ++i) {
            if (func(_replicas[i]) == stop_iteration::yes) {
                return stop_iteration::yes;
            }
        }
        return stop_iteration::no;
    }

    future<vnode_replica_map> clone_gently() const;
    future<> clear_gently() noexcept;
};

} // namespace locator
