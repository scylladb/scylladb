/*
 * Copyright (C) 2018-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "test/lib/scylla_test_case.hh"
#include <seastar/testing/test_case.hh>
#include "utils/top_k.hh"
#include "test/lib/test_utils.hh"
#include <fmt/ranges.h>
#include <vector>
#include <algorithm>
#include <optional>

//---------------------------------------------------------------------------------------------

using top_k_t = utils::space_saving_top_k<unsigned>;
using results_t = top_k_t::results;

// a permutation of 1..17
std::vector<unsigned> freq{13, 8, 12, 4, 11, 2, 15, 1, 5, 3, 16, 7, 6, 9, 14, 10, 17};

// expected results
std::vector<unsigned> exp_results(unsigned k = 10) {
    auto v = freq;
    std::sort(v.begin(), v.end(), std::greater<unsigned>());
    v.resize(k);
    return v;
}


std::vector<unsigned> count(const utils::space_saving_top_k<unsigned>::results& res) {
    std::vector<unsigned> v;
    for (auto& c : res) {
        v.push_back(c.count);
    }
    return v;
}

//---------------------------------------------------------------------------------------------

// items are inserted by their index as key, with frequencies given in freq
BOOST_AUTO_TEST_CASE(test_top_k_straight_insertion) {
    top_k_t top(32);

    for (unsigned i = 0; i < freq.size(); ++i) {
        for (unsigned j = 0; j < freq[i]; ++j) {
            top.append(i);
        }
    }

    std::vector<unsigned> res = count(top.top(10));
    BOOST_REQUIRE_EQUAL(res, exp_results());
}

//---------------------------------------------------------------------------------------------

// items inserted by interleaved index order, with frequencies given in freq
BOOST_AUTO_TEST_CASE(test_top_k_interleaved_insertion) {
    top_k_t top(32);
    auto f1 = freq;

    bool all_0;
    do {
        all_0 = true;
        for (unsigned i = 0; i < f1.size(); ++i) {
            if (f1[i] > 0) {
                --f1[i];
                top.append(i);
                all_0 = false;
            }
        }
    } while (!all_0);

    auto res{count(top.top(10))};
    BOOST_REQUIRE_EQUAL(res, exp_results());
}

//---------------------------------------------------------------------------------------------

// items inserted with their frequencies as weights
BOOST_AUTO_TEST_CASE(test_top_k_bulk_insertion) {
    top_k_t top(32);

    for (unsigned i = 0; i < freq.size(); ++i) {
        top.append(i, freq[i]);
    }

    auto res{count(top.top(10))};
    BOOST_REQUIRE_EQUAL(res, exp_results());
}

//---------------------------------------------------------------------------------------------

BOOST_AUTO_TEST_CASE(test_top_k_single_value) {
    top_k_t top(32);

    for (unsigned i = 0; i < 100; ++i) {
        top.append(1);
    }

    auto res{count(top.top(10))};
    BOOST_REQUIRE_EQUAL(res, (std::vector<unsigned>{100}));
}

//---------------------------------------------------------------------------------------------

// Reproduces SCYLLADB-7271: append() indexed its map with the item it had just moved into a counter.
BOOST_AUTO_TEST_CASE(test_top_k_append_moved_item) {
    // Long enough not to fit in the inline buffer, so moving it really empties it.
    const std::string a(100, 'a');
    const std::string b(100, 'b');
    utils::space_saving_top_k<std::string> top(1);

    top.append(a);
    top.append(a);
    BOOST_REQUIRE_EQUAL(top.size(), 1);
    BOOST_REQUIRE_EQUAL(top.top(1)[0].item, a);
    BOOST_REQUIRE_EQUAL(top.top(1)[0].count, 2);
    BOOST_REQUIRE_EQUAL(top.top(1)[0].error, 0);

    // At capacity: b replaces a in its counter.
    top.append(b);
    top.append(b);
    auto res = top.top(1);
    BOOST_REQUIRE_EQUAL(top.size(), 1);
    BOOST_REQUIRE_EQUAL(res[0].item, b);
    BOOST_REQUIRE_EQUAL(res[0].count, 4);
    BOOST_REQUIRE_EQUAL(res[0].error, 2);
}

//---------------------------------------------------------------------------------------------

struct bad_boy {
    unsigned n;
    bad_boy(unsigned n) : n(n) {}

    bad_boy(const bad_boy& bb) noexcept = default;

    bool operator==(const bad_boy& x) const {
        static unsigned zz = 0;
        if (++zz == 100) {
            throw "explode";
        }
        return n == x.n;
    }

    operator unsigned() const { return n; }
};

namespace std {
template<>
struct hash<bad_boy>
{
    size_t operator()(const bad_boy& x) const { return hash<unsigned>()(x.n); }
};
}

BOOST_AUTO_TEST_CASE(test_top_k_fail) {
    utils::space_saving_top_k<bad_boy> top(32);

    try {
        for (unsigned i = 0; i < 100; ++i) {
            top.append_return_all(bad_boy{1});
        }
        BOOST_FAIL("expected error");
    } catch (...) {
        BOOST_REQUIRE_EQUAL(top.valid(), false);
    }

    BOOST_CHECK_THROW(top.top(10), std::runtime_error);
    BOOST_CHECK_THROW(top.size(), std::runtime_error);
}

//---------------------------------------------------------------------------------------------

std::vector<unsigned> items(const results_t& res) {
    std::vector<unsigned> v;
    for (auto& c : res) {
        v.push_back(c.item);
    }
    return v;
}

// For SCYLLADB-7274: top_gently(), which keeps the toppartitions response from stalling, returns what top() does.
SEASTAR_TEST_CASE(test_top_k_top_gently) {
    top_k_t top(32);
    for (unsigned i = 0; i < freq.size(); ++i) {
        top.append(i, freq[i]);
    }
    for (unsigned k : {0u, 1u, 10u, unsigned(freq.size()), 32u}) {
        auto gently = co_await top.top_gently(k);
        auto plain = top.top(k);
        BOOST_REQUIRE_EQUAL(count(gently), count(plain));
        BOOST_REQUIRE_EQUAL(items(gently), items(plain));
    }
}

// Appending an item already held adds the given error to its own, as merging per-shard samplers needs.
BOOST_AUTO_TEST_CASE(test_top_k_append_existing_adds_error) {
    top_k_t top(4);
    top.append(1, 5, 2);
    top.append(1, 3, 4);
    auto res = top.top(1);
    BOOST_REQUIRE_EQUAL(res.size(), 1);
    BOOST_REQUIRE_EQUAL(res[0].count, 8);
    BOOST_REQUIRE_EQUAL(res[0].error, 6);
}

BOOST_AUTO_TEST_CASE(test_top_k_contains) {
    top_k_t top(2);
    BOOST_REQUIRE(!top.contains(1));
    top.append(1, 5);
    top.append(2, 3);
    BOOST_REQUIRE(top.contains(1));
    BOOST_REQUIRE(top.contains(2));
    // Full: 3 evicts the least counted entry, 2.
    top.append(3);
    BOOST_REQUIRE(top.contains(1));
    BOOST_REQUIRE(!top.contains(2));
    BOOST_REQUIRE(top.contains(3));
}

// Each item is stored once: the counters map refers to the counter's own copy.
struct copy_counted {
    static inline unsigned copies = 0;
    unsigned n;
    explicit copy_counted(unsigned n) : n(n) {}
    copy_counted(const copy_counted& o) : n(o.n) { ++copies; }
    copy_counted(copy_counted&&) noexcept = default;
    copy_counted& operator=(const copy_counted& o) { n = o.n; ++copies; return *this; }
    copy_counted& operator=(copy_counted&&) noexcept = default;
    bool operator==(const copy_counted& o) const { return n == o.n; }
};

struct copy_counted_hash {
    size_t operator()(const copy_counted& c) const { return std::hash<unsigned>()(c.n); }
};

BOOST_AUTO_TEST_CASE(test_top_k_stores_each_item_once) {
    utils::space_saving_top_k<copy_counted, copy_counted_hash> top(8);
    copy_counted::copies = 0;
    // Past capacity, so eviction replaces items too.
    for (unsigned i = 0; i < 32; ++i) {
        top.append(copy_counted(i % 20), i % 3 + 1);
    }
    BOOST_REQUIRE_EQUAL(copy_counted::copies, 0u);
    BOOST_REQUIRE_EQUAL(top.size(), 8u);
    for (auto& r : top.top(8)) {
        BOOST_REQUIRE(top.contains(r.item));
    }
}
