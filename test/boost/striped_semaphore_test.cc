/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <boost/test/unit_test.hpp>

#include "utils/striped_semaphore.hh"

#include <unordered_set>
#include <vector>

#include <seastar/core/coroutine.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/when_all.hh>
#include <seastar/util/later.hh>

#undef SEASTAR_TESTING_MAIN
#include <seastar/testing/test_case.hh>

using utils::striped_semaphore;

BOOST_AUTO_TEST_SUITE(striped_semaphore_test)

BOOST_AUTO_TEST_CASE(rounds_the_table_size_up_to_a_power_of_two) {
    BOOST_REQUIRE_EQUAL(striped_semaphore<int>(1, 1).stripes(), 1u);
    BOOST_REQUIRE_EQUAL(striped_semaphore<int>(1, 100).stripes(), 128u);
    BOOST_REQUIRE_EQUAL(striped_semaphore<int>(1, 128).stripes(), 128u);
}

BOOST_AUTO_TEST_CASE(spreads_aligned_pointers_over_the_table) {
    // Objects of a large size class are allocated at aligned addresses, which
    // differ only in their high bits. They must not all land in a few stripes.
    striped_semaphore<const void*> sem(1, 128);
    std::unordered_set<size_t> used;
    for (uintptr_t i = 0; i < 128; ++i) {
        const auto stripe = sem.stripe_of(reinterpret_cast<const void*>(0x600000000000 + i * 1536));
        BOOST_REQUIRE_LT(stripe, sem.stripes());
        used.insert(stripe);
    }
    BOOST_REQUIRE_GT(used.size(), 64u);
}

SEASTAR_TEST_CASE(serializes_holders_of_a_key_in_fifo_order) {
    striped_semaphore<int> sem(1, 16);
    std::vector<int> order;
    auto u = co_await sem.get_units(7);

    auto waiter = [&] (int id) -> future<> {
        auto units = co_await sem.get_units(7);
        order.push_back(id);
        // Let the next waiter run, if it wrongly could.
        co_await yield();
    };
    auto f1 = waiter(1);
    auto f2 = waiter(2);
    auto f3 = waiter(3);
    co_await yield();
    BOOST_REQUIRE(order.empty());

    u.return_all();
    co_await when_all_succeed(std::move(f1), std::move(f2), std::move(f3));
    BOOST_REQUIRE(order == (std::vector<int>{1, 2, 3}));
}

SEASTAR_TEST_CASE(keys_of_different_stripes_are_independent) {
    striped_semaphore<int> sem(1, 16);
    int other = 1;
    while (sem.stripe_of(other) == sem.stripe_of(0)) {
        ++other;
    }
    auto u1 = co_await sem.get_units(0);
    // Would never complete if the two keys shared units.
    auto u2 = co_await sem.get_units(other);
    BOOST_REQUIRE_EQUAL(u2.count(), 1u);
}

SEASTAR_TEST_CASE(keys_of_the_same_stripe_share_its_units) {
    striped_semaphore<int> sem(2, 1);
    auto u1 = co_await sem.get_units(1);
    auto u2 = co_await sem.get_units(2);
    auto f = sem.get_units(3);
    BOOST_REQUIRE(!f.available());
    u1.return_all();
    auto u3 = co_await std::move(f);
    BOOST_REQUIRE_EQUAL(u3.count(), 1u);
}

BOOST_AUTO_TEST_SUITE_END()
