/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "utils/notifier.hh"

#include "test/lib/scylla_test_case.hh"
#include <seastar/core/coroutine.hh>
#include <seastar/util/later.hh>

using namespace seastar;

// A notification that comes while the consumer isn't waiting is not lost.
SEASTAR_TEST_CASE(test_wait_remembers_notification) {
    utils::notifier n;
    n.notify();
    co_await n.wait();
    n.notify();
    co_await n.when();
    BOOST_REQUIRE(!n.has_waiters());
}

// Notifications that come while the consumer isn't waiting coalesce into one.
SEASTAR_TEST_CASE(test_wait_coalesces_notifications) {
    utils::notifier n;
    n.notify();
    n.notify();
    co_await n.wait();
    auto f = n.wait();
    co_await yield();
    BOOST_REQUIRE(!f.available());
    n.notify();
    co_await std::move(f);
}

static future<> consume_with_when(utils::notifier& n) {
    co_await n.when();
}

// Notifications that come after the consumer was woken up, but before it resumed,
// coalesce with the one that woke it.
SEASTAR_TEST_CASE(test_wait_coalesces_notifications_until_resumed) {
    utils::notifier n;
    auto f = consume_with_when(n);
    co_await yield();
    BOOST_REQUIRE(!f.available());
    n.notify();
    n.notify();
    co_await std::move(f);

    auto f2 = n.wait();
    co_await yield();
    BOOST_REQUIRE(!f2.available());
    n.notify();
    n.notify();
    co_await std::move(f2);

    auto f3 = n.wait();
    co_await yield();
    BOOST_REQUIRE(!f3.available());
    n.notify();
    co_await std::move(f3);
}

SEASTAR_TEST_CASE(test_wait_stop_predicate) {
    utils::notifier n;
    bool stopping = false;
    auto f = n.wait([&] { return stopping; });
    co_await yield();
    BOOST_REQUIRE(!f.available());
    stopping = true;
    n.notify();
    co_await std::move(f);
    // Already true: returns without a notification.
    co_await n.when([&] { return stopping; });
}

// All waiters of wait_since() wake up, unlike with condition_variable::signal().
SEASTAR_TEST_CASE(test_wait_since_wakes_all_waiters) {
    utils::notifier n;
    auto seen = n.generation();
    auto f1 = n.wait_since(seen);
    auto f2 = n.wait_since(seen);
    co_await yield();
    BOOST_REQUIRE(!f1.available() && !f2.available());
    n.notify();
    co_await std::move(f1);
    co_await std::move(f2);
    BOOST_REQUIRE(n.notified_since(seen));
    // A notification that came after the generation was captured.
    co_await n.when_since(seen);
}

SEASTAR_TEST_CASE(test_broken) {
    utils::notifier n;
    auto f = n.wait();
    n.broken();
    BOOST_REQUIRE_THROW(co_await std::move(f), broken_condition_variable);
    BOOST_REQUIRE_THROW(co_await n.when_since(n.generation()), broken_condition_variable);
}
