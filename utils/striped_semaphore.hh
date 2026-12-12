/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <bit>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <vector>

#include <seastar/core/future.hh>
#include <seastar/core/semaphore.hh>

#include "seastarx.hh"
#include "utils/murmur_hash.hh"

namespace utils {

/// A fixed table of semaphores that is shared by many keys.
///
/// Each key is hashed to one of the semaphores (its stripe) and uses it as
/// if it were its own. This suits objects that exist in large numbers and
/// are rarely locked: they need no semaphore of their own, only a key.
///
/// The table is allocated once, so acquiring units fails only where a plain
/// semaphore would (when it has to queue a waiter and is out of memory).
///
/// Keys that hash to the same stripe share its units, therefore:
///  - holders of unrelated keys may have to wait for each other;
///  - a holder must not wait for units of another key, as that key may
///    share its stripe and the wait would then never end.
template <typename Key, typename Hash = std::hash<Key>>
class striped_semaphore {
    // Allocated once. Plain semaphores, as there is no way yet to time out,
    // abort or break a wait. If one is added and named exceptions are wanted,
    // don't copy an exception factory into every stripe: keep a single one
    // here and give the stripes a factory that holds a pointer to it.
    std::vector<semaphore> _stripes;
    [[no_unique_address]] Hash _hash;

public:
    /// \param count the number of units of each stripe
    /// \param stripes the size of the table, rounded up to a power of two
    striped_semaphore(size_t count, size_t stripes) {
        const auto n = std::bit_ceil(stripes);
        _stripes.reserve(n);
        for (size_t i = 0; i < n; ++i) {
            _stripes.emplace_back(count);
        }
    }
    striped_semaphore(striped_semaphore&&) = delete;

    size_t stripes() const noexcept {
        return _stripes.size();
    }

    /// The index of the stripe that `key` uses.
    size_t stripe_of(const Key& key) const noexcept {
        // Mix the hash, so that all its bits affect the index. std::hash returns
        // integers and pointers as they are, and pointers to objects of one size
        // class differ only in some of their bits.
        return murmur_hash::fmix(_hash(key)) & (_stripes.size() - 1);
    }

    /// Waits for `n` units of the stripe of `key`. Waiters are served in FIFO order.
    future<semaphore_units<>> get_units(const Key& key, size_t n = 1) noexcept {
        return seastar::get_units(_stripes[stripe_of(key)], n);
    }
};

} // namespace utils
