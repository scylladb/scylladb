/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <vector>

#include <seastar/core/future.hh>

#include "inet_address_vectors.hh"
#include "repair/hash.hh"

// What row_hash_provider needs from the repair it works for. Followers are
// numbered from 0.
class row_hash_peers {
public:
    virtual ~row_hash_peers() = default;

    // The combined hash of the master's working rows.
    virtual seastar::future<repair_hash> get_own_combined_hash() = 0;
    // The combined hash of a follower's working rows.
    virtual seastar::future<repair_hash> get_combined_hash(unsigned node_idx) = 0;
    // The full list of a follower's row hashes.
    virtual seastar::future<repair_hash_set> get_full_row_hashes(unsigned node_idx) = 0;
};

// Finds out, for the master, which rows each follower has in one round of
// row-level repair. One object per round: ask(), then get_row_hashes() for the
// followers whose rows the round needs.
class row_hash_provider {
    row_hash_peers& _peers;
    const host_id_vector_replica_set& _followers;
    std::vector<repair_hash> _combined_hashes;

public:
    // Both arguments must outlive the provider.
    row_hash_provider(row_hash_peers& peers, const host_id_vector_replica_set& followers);

    // Asks every node for its combined hash.
    seastar::future<> ask();

    // The master's combined hash, then the followers'. Valid after ask().
    const std::vector<repair_hash>& combined_hashes() const {
        return _combined_hashes;
    }

    // Sets `rows` to the hashes of the follower's working rows.
    seastar::future<> get_row_hashes(unsigned node_idx, repair_hash_set& rows);
};
