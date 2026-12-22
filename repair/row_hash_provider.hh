/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <optional>
#include <vector>

#include <seastar/core/future.hh>

#include "inet_address_vectors.hh"
#include "repair/hash.hh"
#include "repair/hash_sketch.hh"
#include "repair/repair.hh"
#include "repair/sketch_history.hh"

struct decoded_row_hashes {
    repair_hash_set hashes;
    size_t diff_size; // size of the symmetric difference with the reference set
};

// Rebuilds a peer's row hashes from its sketch and `reference`, a set of row
// hashes close to the peer's. Accepts the result only if the peeled difference is
// consistent with the reference and the rebuilt set reproduces the peer's combined
// hash; nullopt otherwise. If given, `estimated_diff` receives the sketch's own
// estimate of the symmetric difference, which is valid even when decoding fails.
seastar::future<std::optional<decoded_row_hashes>> decode_peer_row_hashes(const repair_hash_set& reference, repair_hash_sketch peer_sketch,
        repair_hash peer_combined_hash, size_t* estimated_diff = nullptr);

// Stride of the extension of a sketch that did not decode, as a multiple of
// its cells: 1.7 cells per differing hash of its estimate, which covers the
// estimate's 1% lower quantile of 0.8 at 256 cells for the 1.3 to 1.4 cells
// per hash the decode needs; from 2 to repair_hash_sketch_extension::max_stride.
uint32_t repair_sketch_extension_stride(size_t failed_cells, size_t estimated_diff);

// What row_hash_provider needs from the repair it works for. Followers are
// numbered from 0.
class row_hash_peers {
public:
    virtual ~row_hash_peers() = default;

    // The combined hash of the master's working rows.
    virtual seastar::future<repair_hash> get_own_combined_hash() = 0;
    // The hashes of the master's working rows.
    virtual seastar::future<repair_hash_set> get_own_row_hashes() = 0;
    // The combined hash of a follower's working rows.
    virtual seastar::future<repair_hash> get_combined_hash(unsigned node_idx) = 0;
    // The same, plus a sketch of the rows unless the follower leaves it out.
    virtual seastar::future<repair_sketch_response> get_combined_hash_and_sketch(unsigned node_idx, repair_sketch_request request) = 0;
    // The cells that grow the follower's sketch of base_cells cells to `stride`
    // times as many; nullopt if the follower declines.
    virtual seastar::future<std::optional<repair_hash_sketch_extension>> get_sketch_extension(unsigned node_idx, uint32_t base_cells, uint32_t stride) = 0;
    // The full list of a follower's row hashes.
    virtual seastar::future<repair_hash_set> get_full_row_hashes(unsigned node_idx) = 0;
    // Throws if the repair is aborted.
    virtual void check_abort() = 0;
};

struct repair_sketch_counters {
    uint64_t decoded_nr = 0;
    uint64_t fallback_nr = 0;
    uint64_t declined_nr = 0;
    uint64_t in_sync_nr = 0;
    uint64_t extended_nr = 0;
};

// Finds out, for the master, which rows each follower has in one round of
// row-level repair: from a sketch of the follower's row hashes where it can,
// from the full list otherwise. One object per round. The steps are ask(), then
// recover() if the combined hashes differ, then get_row_hashes() for the
// followers whose rows the round needs.
class row_hash_provider {
public:
    struct sketch_params {
        table_id table;
        locator::host_id master;
        repair_sketch_history& history;
        repair_sketch_counters& counters;
    };

private:
    struct follower_state {
        // As received, nullopt if none came.
        std::optional<repair_hash_sketch> sketch;
        // The follower's rows according to its sketch, until they are handed out.
        std::optional<repair_hash_set> recovered;
    };

    struct decode_result {
        std::optional<decoded_row_hashes> decoded;
        size_t estimated_diff; // with the reference, whether it decoded or not
    };

    row_hash_peers& _peers;
    const host_id_vector_replica_set& _followers;
    std::optional<sketch_params> _sketch_params;
    std::vector<repair_hash> _combined_hashes;
    std::vector<follower_state> _states;
    // The master's rows when the combined hashes were taken.
    repair_hash_set _master_rows;

public:
    // The references must outlive the provider. Without sketch_params every
    // follower is asked for its full list.
    row_hash_provider(row_hash_peers& peers, const host_id_vector_replica_set& followers, std::optional<sketch_params> params = std::nullopt);

    // Asks every node for its combined hash, and followers for a sketch.
    seastar::future<> ask();

    // The master's combined hash, then the followers'. Valid after ask().
    const std::vector<repair_hash>& combined_hashes() const {
        return _combined_hashes;
    }

    // Rebuilds the followers' rows from their sketches. Must run before the
    // master's working rows change. Does nothing without sketches.
    seastar::future<> recover();

    // Sets `rows` to the hashes of the follower's working rows.
    seastar::future<> get_row_hashes(unsigned node_idx, repair_hash_set& rows);

    // To be called instead of get_row_hashes() when the master had no rows and
    // pulled all `nr_rows` rows of the follower.
    void pulled_all_rows(unsigned node_idx, size_t nr_rows);

private:
    // Cells to ask the follower for, from the history of its differences with
    // the master's rows.
    uint32_t first_sketch_cells(unsigned node_idx) const;
    // Decodes the follower's sketch against the master's rows.
    seastar::future<decode_result> decode(unsigned node_idx);
    // Whether extending a sketch of `cells` cells for an estimated difference
    // costs less than the follower's full list, which has about as many rows as
    // the master's.
    bool extension_is_worth(size_t cells, size_t estimated_diff) const;
    // Asks the follower to grow its sketch, which did not decode, to a size for
    // the difference estimated from it, and decodes the result. If that does not
    // decode either, extends it once more from its own estimate.
    seastar::future<std::optional<decoded_row_hashes>> extend_and_decode(unsigned node_idx, size_t estimated_diff);
    // Keeps the rows the follower's sketch gave, nullopt if it did not decode.
    void settle(unsigned node_idx, std::optional<decoded_row_hashes> decoded);
    // Records the follower's difference with the master's rows.
    void record_difference(unsigned node_idx, size_t diff);
};
