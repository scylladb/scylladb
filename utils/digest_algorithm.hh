/*
 * Copyright (C) 2016-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <cstdint>

namespace query {

enum class digest_algorithm : uint8_t {
    none = 0,  // digest not required
    xxHash = 3, // default algorithm
    // Like xxHash, but the digest also covers what proves that each row of
    // the result is live. It covers everything which xxHash covers, so
    // results which differ in their xxHash digests differ in these too.
    //
    // A row is live through its marker or through any of its cells, and the
    // replicas merge each of these separately. xxHash covers only the cells
    // of the selected columns. Two replicas can then return the same row
    // with the same digest, while the merged row is dead: each replica holds
    // a live cell of a different unselected column, and a later tombstone of
    // the other replica's cell.
    //
    // After the selected cells of a row, this algorithm covers a tag and the
    // first of these which applies:
    // - nothing, if a selected cell is live;
    // - the row marker, if it is live;
    // - the live cells of the row, and the live elements of its collections.
    // If the digests match, the replicas hold the same live cell or marker,
    // which survives the merge. Dead cells are left out, because replicas
    // purge them at different times.
    //
    // The same holds for the static row of a partition which returns only
    // its static row, except that a static row has no marker. When the
    // query selects no static column, the xxHash digest of such a partition
    // covers only its key. It then equals the digest of a replica which
    // returns nothing from the partition, but read one of its tombstones.
    //
    // The READ_FRONTIERS cluster feature gates it, because a digest is only
    // comparable with digests of the same algorithm.
    xxHash_v2 = 4,
};

// Whether the digest of `algo` covers what proves that each row of the result
// is live, which can be the row marker or the cells of unselected columns.
inline bool digest_covers_liveness(digest_algorithm algo) {
    return algo == digest_algorithm::xxHash_v2;
}

}
