/*
 * Copyright (C) 2020-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <algorithm>
#include <compare>
#include <numeric>
#include <random>
#include <set>
#include <unordered_set>

#include <seastar/util/later.hh>

#include "test/lib/scylla_test_case.hh"
#include "test/lib/random_utils.hh"

#include "utils/stall_free.hh"
#include "utils/small_vector.hh"
#include "utils/chunked_vector.hh"
#include "utils/maybe_yield.hh"

SEASTAR_THREAD_TEST_CASE(test_merge1) {
    std::list<int> l1{1, 2, 5, 8};
    std::list<int> l2{3};
    std::list<int> expected{1,2,3,5,8};
    utils::merge_to_gently(l1, l2, std::less<int>());
    BOOST_CHECK(l1 == expected);
}

SEASTAR_THREAD_TEST_CASE(test_merge2) {
    std::list<int> l1{1};
    std::list<int> l2{3, 5, 6};
    std::list<int> expected{1,3,5,6};
    utils::merge_to_gently(l1, l2, std::less<int>());
    BOOST_CHECK(l1 == expected);
}

SEASTAR_THREAD_TEST_CASE(test_merge3) {
    std::list<int> l1{};
    std::list<int> l2{3, 5, 6};
    std::list<int> expected{3,5,6};
    utils::merge_to_gently(l1, l2, std::less<int>());
    BOOST_CHECK(l1 == expected);
}

SEASTAR_THREAD_TEST_CASE(test_merge4) {
    std::list<int> l1{1};
    std::list<int> l2{};
    std::list<int> expected{1};
    utils::merge_to_gently(l1, l2, std::less<int>());
    BOOST_CHECK(l1 == expected);
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_string) {
    sstring s0 = "hello";
    utils::clear_gently(s0).get();
    BOOST_CHECK(s0.empty());

    std::string s1 = "hello";
    utils::clear_gently(s1).get();
    BOOST_CHECK(s1.empty());
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_trivial_unique_ptr) {
    std::unique_ptr<int> p = std::make_unique<int>(0);

    // The unique_ptr is expected to be reset by clear_gently
    utils::clear_gently(p).get();
    BOOST_REQUIRE(!p);
}

template <typename T>
struct clear_gently_tracker {
    std::unique_ptr<T> v;
    std::function<void (T)> on_clear;
    utils::can_yield can_yield = utils::can_yield::yes;

    clear_gently_tracker() noexcept
        : on_clear([] (T) { BOOST_FAIL("clear_gently called on default-constructed clear_gently_tracker"); })
    {}
    clear_gently_tracker(T i, std::function<void (T)> f, utils::can_yield y = utils::can_yield::yes)
        : v(std::make_unique<T>(std::move(i))), on_clear(std::move(f)), can_yield(y) {}
    clear_gently_tracker(clear_gently_tracker&& x) noexcept : v(std::move(x.v)), on_clear(std::move(x.on_clear)), can_yield(x.can_yield) {}
    clear_gently_tracker& operator=(clear_gently_tracker&& x) noexcept {
        if (&x != this) {
            std::swap(v, x.v);
            std::swap(on_clear, x.on_clear);
            std::swap(can_yield, x.can_yield);
        }
        return *this;
    }
    bool operator==(const clear_gently_tracker& o) const noexcept {
        return ptr() == o.ptr();
    }
    std::strong_ordering operator<=>(const clear_gently_tracker& o) const noexcept {
        return uintptr_t(ptr()) <=> uintptr_t(o.ptr());
    }
    future<> clear_gently() noexcept {
        on_clear(*v);
        v.reset();
        if (can_yield) {
            return seastar::yield();
        }
        return make_ready_future<>();
    }
    operator bool() const noexcept {
        return bool(v);
    }
    const T* ptr() const noexcept {
        return v.get();
    }
};

namespace std {
    template <typename T>
    struct hash<clear_gently_tracker<T>> {
        size_t operator()(const clear_gently_tracker<T>& t) const noexcept {
            return std::hash<uintptr_t>()(uintptr_t(t.ptr()));
        }
    };
} // namespace std

// const objects should be cleared gently directly
// (only when they are held as elements in containers and the container is cleared gently)
SEASTAR_THREAD_TEST_CASE(test_no_clear_gently_const_object) {
    int cleared_gently = 0;
    const auto obj = clear_gently_tracker<int>(0, [&cleared_gently] (int) {
        cleared_gently++;
    });

    BOOST_REQUIRE_EQUAL(utils::HasClearGentlyMethod<decltype(obj)>, false);
    BOOST_REQUIRE_EQUAL(utils::internal::HasClearGentlyImpl<decltype(obj)>, false);
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_non_trivial_unique_ptr) {
    int cleared_gently = 0;
    std::unique_ptr<clear_gently_tracker<int>> p = std::make_unique<clear_gently_tracker<int>>(0, [&cleared_gently] (int) {
        cleared_gently++;
    });

    // The unique_ptr is expected to be reset by clear_gently
    // and the wrapped object to be cleared gently before destroyed
    utils::clear_gently(p).get();
    BOOST_REQUIRE(!p);
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);

    // Test re-clearing the already-reset unique_ptr, which should be a no-op
    cleared_gently = 0;
    p.reset();
    utils::clear_gently(p).get();
    BOOST_CHECK(!p);
    BOOST_REQUIRE_EQUAL(cleared_gently, 0);
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_unique_ptr_const_payload) {
    int cleared_gently = 0;
    auto p = std::make_unique<const clear_gently_tracker<int>>(0, [&cleared_gently] (int) {
        cleared_gently++;
    });

    // The unique_ptr is expected to be reset by clear_gently
    // and the wrapped object to be cleared gently before destroyed
    utils::clear_gently(p).get();
    BOOST_REQUIRE(!p);
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);

    // Test re-clearing the already-reset unique_ptr, which should be a no-op
    cleared_gently = 0;
    p.reset();
    utils::clear_gently(p).get();
    BOOST_CHECK(!p);
    BOOST_REQUIRE_EQUAL(cleared_gently, 0);
}

SEASTAR_THREAD_TEST_CASE(test_dispose_gently_non_trivial_unique_ptr) {
    int cleared_gently = 0;
    std::unique_ptr<clear_gently_tracker<int>> p = std::make_unique<clear_gently_tracker<int>>(0, [&cleared_gently] (int) {
        cleared_gently++;
    });

    // The unique_ptr is expected to be destroyed by dispose_gently
    // and the wrapped object to be reset gently before destroyed
    utils::dispose_gently(std::move(p)).get();
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_vector_of_unique_ptrs) {
    int cleared_gently = 0;
    std::vector<std::unique_ptr<clear_gently_tracker<int>>> v;
    v.emplace_back(std::make_unique<clear_gently_tracker<int>>(0, [&cleared_gently] (int) {
        cleared_gently++;
    }));
    v.emplace_back(nullptr);

    // The vector is expected to be reset by clear_gently
    // and the contained objects to be cleared gently before destroyed
    utils::clear_gently(v).get();
    BOOST_REQUIRE_EQUAL(v.size(), 0);
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);
}

SEASTAR_THREAD_TEST_CASE(test_dispose_gently_vector_of_unique_ptrs) {
    int cleared_gently = 0;
    std::vector<std::unique_ptr<clear_gently_tracker<int>>> v;
    v.emplace_back(std::make_unique<clear_gently_tracker<int>>(0, [&cleared_gently] (int) {
        cleared_gently++;
    }));
    v.emplace_back(nullptr);
    v.emplace_back(std::make_unique<clear_gently_tracker<int>>(2, [&cleared_gently] (int) {
        cleared_gently++;
    }));

    // The vector is expected to be destroyed by dispose_gently
    // and the contained objects to be cleared gently before destroyed
    utils::dispose_gently(std::move(v)).get();
    BOOST_REQUIRE_EQUAL(cleared_gently, 2);
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_foreign_unique_ptr) {
    int cleared_gently = 0;
    auto make_foreign_ptr = [&cleared_gently] () {
        return smp::submit_to((this_shard_id() + 1) % this_smp_shard_count(), [&cleared_gently] {
            auto p = std::make_unique<clear_gently_tracker<int>>(0, [&cleared_gently, owner_shard = this_shard_id()] (int) {
                BOOST_REQUIRE_EQUAL(owner_shard, this_shard_id());
                cleared_gently++;
            });
            return make_foreign<std::unique_ptr<clear_gently_tracker<int>>>(std::move(p));
        }).get();
    };
    foreign_ptr<std::unique_ptr<clear_gently_tracker<int>>> p0 = make_foreign_ptr();

    // The foreign unique_ptr is expected to be reset by clear_gently
    // and the wrapped object to be cleared gently before destroyed
    utils::clear_gently(p0).get();
    BOOST_REQUIRE(!p0);
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);

    // Test re-clearing the already-reset foreign unique_ptr, which should be a no-op
    utils::clear_gently(p0).get();
    BOOST_REQUIRE(!p0);
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_foreign_unique_ptr_const_payload) {
    int cleared_gently = 0;
    auto make_foreign_ptr = [&cleared_gently] () {
        return smp::submit_to((this_shard_id() + 1) % this_smp_shard_count(), [&cleared_gently] {
            auto p = std::make_unique<const clear_gently_tracker<int>>(0, [&cleared_gently, owner_shard = this_shard_id()] (int) {
                BOOST_REQUIRE_EQUAL(owner_shard, this_shard_id());
                cleared_gently++;
            });
            return make_foreign<std::unique_ptr<const clear_gently_tracker<int>>>(std::move(p));
        }).get();
    };
    foreign_ptr<std::unique_ptr<const clear_gently_tracker<int>>> p0 = make_foreign_ptr();

    // The foreign unique_ptr is expected to be reset by clear_gently
    // and the wrapped object to be cleared gently before destroyed
    utils::clear_gently(p0).get();
    BOOST_REQUIRE(!p0);
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);

    // Test re-clearing the already-reset foreign unique_ptr, which should be a no-op
    utils::clear_gently(p0).get();
    BOOST_REQUIRE(!p0);
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);
}

SEASTAR_THREAD_TEST_CASE(test_dispose_gently_foreign_unique_ptr) {
    int cleared_gently = 0;
    auto make_foreign_ptr = [&cleared_gently] () {
        return smp::submit_to((this_shard_id() + 1) % this_smp_shard_count(), [&cleared_gently] {
            auto p = std::make_unique<clear_gently_tracker<int>>(0, [&cleared_gently, owner_shard = this_shard_id()] (int) {
                BOOST_REQUIRE_EQUAL(owner_shard, this_shard_id());
                cleared_gently++;
            });
            return make_foreign<std::unique_ptr<clear_gently_tracker<int>>>(std::move(p));
        }).get();
    };
    foreign_ptr<std::unique_ptr<clear_gently_tracker<int>>> p0 = make_foreign_ptr();

    // The foreign unique_ptr is expected to be destroyed by dispose_gently
    // and the wrapped object to be cleared gently before destroyed
    utils::dispose_gently(std::move(p0)).get();
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_foreign_shared_ptr) {
    int cleared_gently = 0;
    auto make_foreign_ptr = [&cleared_gently] () {
        return smp::submit_to((this_shard_id() + 1) % this_smp_shard_count(), [&cleared_gently] {
            auto p = make_lw_shared<clear_gently_tracker<int>>(0, [&cleared_gently, owner_shard = this_shard_id()] (int) {
                BOOST_REQUIRE_EQUAL(owner_shard, this_shard_id());
                cleared_gently++;
            });
            return make_foreign<lw_shared_ptr<clear_gently_tracker<int>>>(std::move(p));
        }).get();
    };
    std::array<foreign_ptr<lw_shared_ptr<clear_gently_tracker<int>>>, 2> ptrs;
    auto& p0 = ptrs[0];
    p0 = make_foreign_ptr();

    // The foreign shared ptr is expected to be reset by clear_gently
    // and the shared object to be cleared gently before destroyed
    // since its use_count is 1
    utils::clear_gently(p0).get();
    BOOST_REQUIRE(!p0);
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);

    // Test re-clearing the already-reset foreign shared ptr, which should be a no-op
    utils::clear_gently(p0).get();
    BOOST_REQUIRE(!p0);
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);

    // Test clearing of foreign shared ptrs when the use_count is greater than 1
    // Both are expected to be reset by clear_gently, but the shared object
    // is expected to be cleared gently only once, before destroyed,
    // when its use_count reaches 1
    p0 = make_foreign_ptr();
    ptrs[1] = p0.copy().get();

    size_t i = tests::random::get_int<size_t>(0, 1);
    utils::clear_gently(ptrs[i]).get();
    BOOST_REQUIRE(!ptrs[i]);
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);
    utils::clear_gently(ptrs[i ^ 1]).get();
    BOOST_REQUIRE(!ptrs[i ^ 1]);
    BOOST_REQUIRE_EQUAL(cleared_gently, 2);
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_foreign_shared_ptr_const_payload) {
    int cleared_gently = 0;
    auto make_foreign_ptr = [&cleared_gently] () {
        return smp::submit_to((this_shard_id() + 1) % this_smp_shard_count(), [&cleared_gently] {
            auto p = make_lw_shared<const clear_gently_tracker<int>>(0, [&cleared_gently, owner_shard = this_shard_id()] (int) {
                BOOST_REQUIRE_EQUAL(owner_shard, this_shard_id());
                cleared_gently++;
            });
            return make_foreign<lw_shared_ptr<const clear_gently_tracker<int>>>(std::move(p));
        }).get();
    };
    std::array<foreign_ptr<lw_shared_ptr<const clear_gently_tracker<int>>>, 2> ptrs;
    auto& p0 = ptrs[0];
    p0 = make_foreign_ptr();

    // The foreign shared ptr is expected to be reset by clear_gently
    // and the shared object to be cleared gently before destroyed
    // since its use_count is 1
    utils::clear_gently(p0).get();
    BOOST_REQUIRE(!p0);
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);

    // Test re-clearing the already-reset foreign shared ptr, which should be a no-op
    utils::clear_gently(p0).get();
    BOOST_REQUIRE(!p0);
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);

    // Test clearing of foreign shared ptrs when the use_count is greater than 1
    // Both are expected to be reset by clear_gently, but the shared object
    // is expected to be cleared gently only once, before destroyed,
    // when its use_count reaches 1
    p0 = make_foreign_ptr();
    ptrs[1] = p0.copy().get();

    size_t i = tests::random::get_int<size_t>(0, 1);
    utils::clear_gently(ptrs[i]).get();
    BOOST_REQUIRE(!ptrs[i]);
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);
    utils::clear_gently(ptrs[i ^ 1]).get();
    BOOST_REQUIRE(!ptrs[i ^ 1]);
    BOOST_REQUIRE_EQUAL(cleared_gently, 2);
}

SEASTAR_THREAD_TEST_CASE(test_dispose_gently_foreign_shared_ptr) {
    int cleared_gently = 0;
    auto make_foreign_ptr = [&cleared_gently] () {
        return smp::submit_to((this_shard_id() + 1) % this_smp_shard_count(), [&cleared_gently] {
            auto p = make_lw_shared<clear_gently_tracker<int>>(0, [&cleared_gently, owner_shard = this_shard_id()] (int) {
                BOOST_REQUIRE_EQUAL(owner_shard, this_shard_id());
                cleared_gently++;
            });
            return make_foreign<lw_shared_ptr<clear_gently_tracker<int>>>(std::move(p));
        }).get();
    };
    std::array<foreign_ptr<lw_shared_ptr<clear_gently_tracker<int>>>, 2> ptrs;
    auto& p0 = ptrs[0];
    p0 = make_foreign_ptr();

    // The foreign shared ptr is expected to be destroyed by dispose_gently
    // and the shared object to be cleared gently before destroyed
    // since its use_count is 1
    utils::dispose_gently(std::move(p0)).get();
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);

    // Test disposing of foreign shared ptrs when the use_count is greater than 1
    // Both are expected to be destroyed by dispose_gently, but the shared object
    // is expected to be cleared gently only once, before destroyed,
    // when its use_count reaches 1
    p0 = make_foreign_ptr();
    ptrs[1] = p0.copy().get();

    size_t i = tests::random::get_int<size_t>(0, 1);
    utils::dispose_gently(std::move(ptrs[i])).get();
    BOOST_REQUIRE(!ptrs[i]);
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);
    utils::dispose_gently(std::move(ptrs[i ^ 1])).get();
    BOOST_REQUIRE(!ptrs[i ^ 1]);
    BOOST_REQUIRE_EQUAL(cleared_gently, 2);
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_shared_ptr) {
    int cleared_gently = 0;
    auto make_shared_ptr = [&cleared_gently] () {
        return make_lw_shared<clear_gently_tracker<int>>(cleared_gently, [&cleared_gently, owner_shard = this_shard_id()] (int) {
            cleared_gently++;
        });
    };
    std::array<lw_shared_ptr<clear_gently_tracker<int>>, 2> ptrs;
    auto& p0 = ptrs[0];
    p0 = make_shared_ptr();

    // The shared ptr is expected to be reset by clear_gently
    // and the shared object to be cleared gently before destroyed
    // since its use_count is 1
    utils::clear_gently(p0).get();
    BOOST_REQUIRE(!p0);
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);

    // Test re-clearing the already-reset shared ptr, which should be a no-op
    utils::clear_gently(p0).get();
    BOOST_REQUIRE(!p0);
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);

    // Test clearing of shared ptrs when the use_count is greater than 1
    // Both are expected to be reset by clear_gently, but the shared object
    // is expected to be cleared gently only once, before destroyed,
    // when its use_count reaches 1
    p0 = make_shared_ptr();
    ptrs[1] = p0;

    size_t i = tests::random::get_int<size_t>(0, 1);
    utils::clear_gently(ptrs[i]).get();
    BOOST_REQUIRE(!ptrs[i]);
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);
    utils::clear_gently(ptrs[i ^ 1]).get();
    BOOST_REQUIRE(!ptrs[i ^ 1]);
    BOOST_REQUIRE_EQUAL(cleared_gently, 2);
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_shared_ptr_const_payload) {
    int cleared_gently = 0;
    auto make_shared_ptr = [&cleared_gently] () {
        return make_lw_shared<const clear_gently_tracker<int>>(cleared_gently, [&cleared_gently, owner_shard = this_shard_id()] (int) {
            cleared_gently++;
        });
    };
    std::array<lw_shared_ptr<const clear_gently_tracker<int>>, 2> ptrs;
    auto& p0 = ptrs[0];
    p0 = make_shared_ptr();

    // The shared ptr is expected to be reset by clear_gently
    // and the shared object to be cleared gently before destroyed
    // since its use_count is 1
    utils::clear_gently(p0).get();
    BOOST_REQUIRE(!p0);
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);

    // Test re-clearing the already-reset shared ptr, which should be a no-op
    utils::clear_gently(p0).get();
    BOOST_REQUIRE(!p0);
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);

    // Test clearing of shared ptrs when the use_count is greater than 1
    // Both are expected to be reset by clear_gently, but the shared object
    // is expected to be cleared gently only once, before destroyed,
    // when its use_count reaches 1
    p0 = make_shared_ptr();
    ptrs[1] = p0;

    size_t i = tests::random::get_int<size_t>(0, 1);
    utils::clear_gently(ptrs[i]).get();
    BOOST_REQUIRE(!ptrs[i]);
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);
    utils::clear_gently(ptrs[i ^ 1]).get();
    BOOST_REQUIRE(!ptrs[i ^ 1]);
    BOOST_REQUIRE_EQUAL(cleared_gently, 2);
}

SEASTAR_THREAD_TEST_CASE(test_dispose_gently_shared_ptr) {
    int cleared_gently = 0;
    auto make_shared_ptr = [&cleared_gently] () {
        return make_lw_shared<clear_gently_tracker<int>>(cleared_gently, [&cleared_gently, owner_shard = this_shard_id()] (int) {
            cleared_gently++;
        });
    };
    std::array<lw_shared_ptr<clear_gently_tracker<int>>, 2> ptrs;
    auto& p0 = ptrs[0];
    p0 = make_shared_ptr();

    // The shared ptr is expected to be destroyed by dispose_gently
    // and the shared object to be cleared gently before destroyed
    // since its use_count is 1
    utils::dispose_gently(std::move(p0)).get();
    BOOST_REQUIRE(!p0);
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);

    // Test disposing of shared ptrs when the use_count is greater than 1
    // Both are expected to be destroyed by dispose_gently, but the shared object
    // is expected to be cleared gently only once, before destroyed,
    // when its use_count reaches 1
    p0 = make_shared_ptr();
    ptrs[1] = p0;

    size_t i = tests::random::get_int<size_t>(0, 1);
    utils::dispose_gently(std::move(ptrs[i])).get();
    BOOST_REQUIRE(!ptrs[i]);
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);
    utils::dispose_gently(std::move(ptrs[i ^ 1])).get();
    BOOST_REQUIRE(!ptrs[i ^ 1]);
    BOOST_REQUIRE_EQUAL(cleared_gently, 2);
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_trivial_array) {
    std::array<int, 3> a = {0, 1, 2};
    std::array<int, 3> ref = a;

    utils::clear_gently(a).get();
    // a is expected to remain unchanged
    BOOST_REQUIRE(a == ref);
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_non_trivial_array) {
    constexpr int count = 3;
    std::array<std::unique_ptr<clear_gently_tracker<int>>, count> a;
    int cleared_gently = 0;

    for (int i = 0; i < count; i++) {
        a[i] = std::make_unique<clear_gently_tracker<int>>(i, [&cleared_gently] (int) {
            cleared_gently++;
        });
    }

    BOOST_REQUIRE(std::ranges::all_of(a, std::mem_fn(&clear_gently_tracker<int>::operator bool)));

    utils::clear_gently(a).get();
    BOOST_REQUIRE_EQUAL(cleared_gently, count);

    BOOST_REQUIRE(std::ranges::none_of(a, std::mem_fn(&std::unique_ptr<clear_gently_tracker<int>>::operator bool)));
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_array_const_payload) {
    constexpr int count = 3;
    int cleared_gently = 0;
    auto tracker = [&cleared_gently] (int) { cleared_gently++; };
    std::array<const clear_gently_tracker<int>, count> a = {
        clear_gently_tracker<int>(0, tracker),
        clear_gently_tracker<int>(1, tracker),
        clear_gently_tracker<int>(2, tracker)
    };

    BOOST_REQUIRE(std::ranges::all_of(a, std::mem_fn(&clear_gently_tracker<int>::operator bool)));

    utils::clear_gently(a).get();
    BOOST_REQUIRE_EQUAL(cleared_gently, count);

    BOOST_REQUIRE(std::ranges::none_of(a, std::mem_fn(&clear_gently_tracker<int>::operator bool)));
}

SEASTAR_THREAD_TEST_CASE(test_dispose_gently_non_trivial_array) {
    constexpr int count = 3;
    std::array<std::unique_ptr<clear_gently_tracker<int>>, count> a;
    int cleared_gently = 0;

    for (int i = 0; i < count; i++) {
        a[i] = std::make_unique<clear_gently_tracker<int>>(i, [&cleared_gently] (int) {
            cleared_gently++;
        });
    }

    BOOST_REQUIRE(std::ranges::all_of(a, std::mem_fn(&clear_gently_tracker<int>::operator bool)));

    utils::dispose_gently(std::move(a)).get();
    BOOST_REQUIRE_EQUAL(cleared_gently, count);
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_trivial_vector) {
    constexpr int count = 100;
    std::vector<int> v;

    v.reserve(count);
    for (int i = 0; i < count; i++) {
        v.emplace_back(i);
    }

    utils::clear_gently(v).get();
    BOOST_CHECK(v.empty());
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_trivial_small_vector) {
    utils::small_vector<int, 1> v;
    constexpr int count = 10;

    v.reserve(count);
    for (int i = 0; i < count; i++) {
        v.emplace_back(i);
    }

    utils::clear_gently(v).get();
    BOOST_CHECK(v.empty());
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_vector) {
    std::vector<int> res;
    struct X {
        int v;
        std::vector<int>& r;
        X(int i, std::vector<int>& res) : v(i), r(res) {}
        X(X&& x) noexcept : v(x.v), r(x.r) {}
        future<> clear_gently() noexcept {
            r.push_back(v);
            return make_ready_future<>();
        }
    };
    // Make sure std::vector<X> is not considered as TriviallyClearableSequence
    // although struct X is trivially destructible - since it also
    // has a clear_gently method, that must be called.
    static_assert(std::is_trivially_destructible_v<X>);
    std::vector<X> v;
    constexpr int count = 100;

    res.reserve(count);
    v.reserve(count);
    for (int i = 0; i < count; i++) {
        v.emplace_back(X(i, res));
    }

    utils::clear_gently(v).get();
    BOOST_CHECK(v.empty());

    // verify that the items were cleared in reverse order
    for (int i = 0; i < count; i++) {
        BOOST_REQUIRE_EQUAL(res[i], 99 - i);
    }
}

SEASTAR_THREAD_TEST_CASE(test_dispose_gently_vector) {
    std::vector<int> res;
    struct X {
        int v;
        std::vector<int>& r;
        X(int i, std::vector<int>& res) : v(i), r(res) {}
        X(X&& x) noexcept : v(x.v), r(x.r) {}
        future<> clear_gently() noexcept {
            r.push_back(v);
            return make_ready_future<>();
        }
    };
    // Make sure std::vector<X> is not considered as TriviallyClearableSequence
    // although struct X is trivially destructible - since it also
    // has a clear_gently method, that must be called.
    static_assert(std::is_trivially_destructible_v<X>);
    std::vector<X> v;
    constexpr int count = 100;

    res.reserve(count);
    v.reserve(count);
    for (int i = 0; i < count; i++) {
        v.emplace_back(X(i, res));
    }

    utils::dispose_gently(std::move(v)).get();
    BOOST_CHECK(v.empty());

    // verify that the items were cleared in reverse order
    for (int i = 0; i < count; i++) {
        BOOST_REQUIRE_EQUAL(res[i], 99 - i);
    }
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_small_vector) {
    std::vector<int> res;
    utils::small_vector<clear_gently_tracker<int>, 1> v;
    constexpr int count = 100;

    res.reserve(count);
    v.reserve(count);
    for (int i = 0; i < count; i++) {
        v.emplace_back(clear_gently_tracker<int>(i, [&res] (int i) {
            res.emplace_back(i);
        }));
    }

    utils::clear_gently(v).get();
    BOOST_CHECK(v.empty());

    // verify that the items were cleared in reverse order
    for (int i = 0; i < count; i++) {
        BOOST_REQUIRE_EQUAL(res[i], 99 - i);
    }
}

SEASTAR_THREAD_TEST_CASE(test_dispose_gently_small_vector) {
    std::vector<int> res;
    utils::small_vector<clear_gently_tracker<int>, 1> v;
    constexpr int count = 100;

    res.reserve(count);
    v.reserve(count);
    for (int i = 0; i < count; i++) {
        v.emplace_back(clear_gently_tracker<int>(i, [&res] (int i) {
            res.emplace_back(i);
        }));
    }

    utils::dispose_gently(std::move(v)).get();
    BOOST_CHECK(v.empty());

    // verify that the items were cleared in reverse order
    for (int i = 0; i < count; i++) {
        BOOST_REQUIRE_EQUAL(res[i], 99 - i);
    }
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_chunked_vector) {
    std::vector<int> res;
    utils::chunked_vector<clear_gently_tracker<int>> v;
    constexpr int count = 100;

    res.reserve(count);
    v.reserve(count);
    for (int i = 0; i < count; i++) {
        v.emplace_back(clear_gently_tracker<int>(i, [&res] (int i) {
            res.emplace_back(i);
        }));
    }

    utils::clear_gently(v).get();
    BOOST_CHECK(v.empty());

    // verify that the items were cleared in reverse order
    for (int i = 0; i < count; i++) {
        BOOST_REQUIRE_EQUAL(res[i], 99 - i);
    }
}

SEASTAR_THREAD_TEST_CASE(test_dispose_gently_chunked_vector) {
    std::vector<int> res;
    utils::chunked_vector<clear_gently_tracker<int>> v;
    constexpr int count = 100;

    res.reserve(count);
    v.reserve(count);
    for (int i = 0; i < count; i++) {
        v.emplace_back(clear_gently_tracker<int>(i, [&res] (int i) {
            res.emplace_back(i);
        }));
    }

    utils::dispose_gently(std::move(v)).get();
    BOOST_CHECK(v.empty());

    // verify that the items were cleared in reverse order
    for (int i = 0; i < count; i++) {
        BOOST_REQUIRE_EQUAL(res[i], 99 - i);
    }
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_list) {
    constexpr int count = 100;
    std::list<clear_gently_tracker<int>> v;
    int cleared_gently = 0;

    for (int i = 0; i < count; i++) {
        v.emplace_back(clear_gently_tracker<int>(i, [&cleared_gently] (int) {
            cleared_gently++;
        }));
    }

    utils::clear_gently(v).get();
    BOOST_CHECK(v.empty());
    BOOST_REQUIRE_EQUAL(cleared_gently, count);
}

SEASTAR_THREAD_TEST_CASE(test_dispose_gently_list) {
    constexpr int count = 100;
    std::list<clear_gently_tracker<int>> v;
    int cleared_gently = 0;

    for (int i = 0; i < count; i++) {
        v.emplace_back(clear_gently_tracker<int>(i, [&cleared_gently] (int) {
            cleared_gently++;
        }));
    }

    utils::dispose_gently(std::move(v)).get();
    BOOST_CHECK(v.empty());
    BOOST_REQUIRE_EQUAL(cleared_gently, count);
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_deque) {
    constexpr int count = 100;
    std::deque<clear_gently_tracker<int>> v;
    int cleared_gently = 0;

    for (int i = 0; i < count; i++) {
        v.emplace_back(clear_gently_tracker<int>(i, [&cleared_gently] (int) {
            cleared_gently++;
        }));
    }

    utils::clear_gently(v).get();
    BOOST_CHECK(v.empty());
    BOOST_REQUIRE_EQUAL(cleared_gently, count);
}

SEASTAR_THREAD_TEST_CASE(test_dispose_gently_deque) {
    constexpr int count = 100;
    std::deque<clear_gently_tracker<int>> v;
    int cleared_gently = 0;

    for (int i = 0; i < count; i++) {
        v.emplace_back(clear_gently_tracker<int>(i, [&cleared_gently] (int) {
            cleared_gently++;
        }));
    }

    utils::dispose_gently(std::move(v)).get();
    BOOST_CHECK(v.empty());
    BOOST_REQUIRE_EQUAL(cleared_gently, count);
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_unordered_map) {
    std::unordered_map<int, sstring> c;
    constexpr int count = 100;

    for (int i = 0; i < count; i++) {
        c.insert(std::pair<int, sstring>(i, format("{}", i)));
    }

    utils::clear_gently(c).get();
    BOOST_CHECK(c.empty());
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_nested_vector) {
    constexpr int top_count = 10;
    constexpr int count = 10;
    std::vector<std::vector<clear_gently_tracker<std::pair<int, int>>>> c;
    int cleared_gently = 0;

    c.reserve(top_count);
    for (int i = 0; i < top_count; i++) {
        std::vector<clear_gently_tracker<std::pair<int, int>>> v;
        v.reserve(count);
        for (int j = 0; j < count; j++) {
            v.emplace_back(clear_gently_tracker<std::pair<int, int>>({i, j}, [&cleared_gently] (std::pair<int, int>) {
                cleared_gently++;
            }));
        }
        c.emplace_back(std::move(v));
    }

    utils::clear_gently(c).get();
    BOOST_CHECK(c.empty());
    BOOST_REQUIRE_EQUAL(cleared_gently, top_count * count);
}

SEASTAR_THREAD_TEST_CASE(test_dispose_gently_nested_vector) {
    constexpr int top_count = 10;
    constexpr int count = 10;
    std::vector<std::vector<clear_gently_tracker<std::pair<int, int>>>> c;
    int cleared_gently = 0;

    c.reserve(top_count);
    for (int i = 0; i < top_count; i++) {
        std::vector<clear_gently_tracker<std::pair<int, int>>> v;
        v.reserve(count);
        for (int j = 0; j < count; j++) {
            v.emplace_back(clear_gently_tracker<std::pair<int, int>>({i, j}, [&cleared_gently] (std::pair<int, int>) {
                cleared_gently++;
            }));
        }
        c.emplace_back(std::move(v));
    }

    utils::dispose_gently(std::move(c)).get();
    BOOST_CHECK(c.empty());
    BOOST_REQUIRE_EQUAL(cleared_gently, top_count * count);
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_nested_object) {
    constexpr int count = 100;
    std::vector<clear_gently_tracker<int>> v;
    int cleared_gently = 0;

    v.reserve(count);
    for (int i = 0; i < count; i++) {
        v.emplace_back(clear_gently_tracker<int>(i, [&cleared_gently] (int) {
            cleared_gently++;
        }));
    }

    utils::clear_gently(v).get();
    BOOST_CHECK(v.empty());
    BOOST_REQUIRE_EQUAL(cleared_gently, count);
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_map_object) {
    constexpr int count = 100;
    std::map<int, clear_gently_tracker<int>> v;
    int cleared_gently = 0;

    for (int i = 0; i < count; i++) {
        v.insert(std::pair<int, clear_gently_tracker<int>>(i, clear_gently_tracker<int>(i, [&cleared_gently] (int) {
            cleared_gently++;
        })));
    }

    utils::clear_gently(v).get();
    BOOST_CHECK(v.empty());
    BOOST_REQUIRE_EQUAL(cleared_gently, count);
}

SEASTAR_THREAD_TEST_CASE(test_dispose_gently_map_object) {
    std::map<int, clear_gently_tracker<int>> c;
    constexpr int count = 100;
    int cleared_gently = 0;

    for (int i = 0; i < count; i++) {
        c.emplace(~i, clear_gently_tracker<int>(i, [&cleared_gently] (int) {
            cleared_gently++;
        }));
    }

    utils::dispose_gently(std::move(c)).get();
    BOOST_CHECK(c.empty());
    BOOST_REQUIRE_EQUAL(cleared_gently, count);
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_unordered_map_object) {
    constexpr int count = 100;
    std::unordered_map<int, clear_gently_tracker<int>> v;
    int cleared_gently = 0;

    for (int i = 0; i < count; i++) {
        v.insert(std::pair<int, clear_gently_tracker<int>>(i, clear_gently_tracker<int>(i, [&cleared_gently] (int) {
            cleared_gently++;
        })));
    }

    utils::clear_gently(v).get();
    BOOST_CHECK(v.empty());
    BOOST_REQUIRE_EQUAL(cleared_gently, count);
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_unordered_map_const_payload) {
    std::unordered_map<int, const clear_gently_tracker<int>> c;
    constexpr int count = 100;
    int cleared_gently = 0;
    auto tracker = [&cleared_gently] (int) { cleared_gently++; };

    for (int i = 0; i < count; i++) {
        c.emplace(i, clear_gently_tracker<int>(i, tracker));
    }

    utils::clear_gently(c).get();
    BOOST_CHECK(c.empty());
    BOOST_REQUIRE_EQUAL(cleared_gently, count);
}

SEASTAR_THREAD_TEST_CASE(test_dispose_gently_unordered_map_object) {
    std::unordered_map<int, clear_gently_tracker<int>> c;
    constexpr int count = 100;
    int cleared_gently = 0;

    for (int i = 0; i < count; i++) {
        c.emplace(i, clear_gently_tracker<int>(i, [&cleared_gently] (int) {
            cleared_gently++;
        }));
    }

    utils::dispose_gently(std::move(c)).get();
    BOOST_CHECK(c.empty());
    BOOST_REQUIRE_EQUAL(cleared_gently, count);
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_set_object) {
    constexpr int count = 100;
    std::set<clear_gently_tracker<int>> s;
    int cleared_gently = 0;
    auto tracker = [&cleared_gently] (int) { cleared_gently++; };

    for (int i = 0; i < count; i++) {
        s.insert(clear_gently_tracker<int>(i, tracker));
    }
    BOOST_REQUIRE_EQUAL(s.size(), count);

    utils::clear_gently(s).get();
    BOOST_CHECK(s.empty());
    BOOST_REQUIRE_EQUAL(cleared_gently, count);
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_unordered_set_object) {
    constexpr int count = 100;
    std::unordered_set<clear_gently_tracker<int>> s;
    int cleared_gently = 0;
    auto tracker = [&cleared_gently] (int) { cleared_gently++; };

    for (int i = 0; i < count; i++) {
        s.insert(clear_gently_tracker<int>(i, tracker));
    }
    BOOST_REQUIRE_EQUAL(s.size(), count);

    utils::clear_gently(s).get();
    BOOST_CHECK(s.empty());
    BOOST_REQUIRE_EQUAL(cleared_gently, count);
}

SEASTAR_THREAD_TEST_CASE(test_dispose_gently_set_object) {
    constexpr int count = 100;
    std::set<clear_gently_tracker<int>> s;
    int cleared_gently = 0;
    auto tracker = [&cleared_gently] (int) { cleared_gently++; };

    for (int i = 0; i < count; i++) {
        s.insert(clear_gently_tracker<int>(i, tracker));
    }
    BOOST_REQUIRE_EQUAL(s.size(), count);

    utils::dispose_gently(std::move(s)).get();
    BOOST_CHECK(s.empty());
    BOOST_REQUIRE_EQUAL(cleared_gently, count);
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_nested_unordered_map) {
    constexpr int top_count = 10;
    constexpr int count = 10;
    std::unordered_map<int, std::vector<clear_gently_tracker<std::pair<int, int>>>> c;
    int cleared_gently = 0;

    for (int i = 0; i < top_count; i++) {
        std::vector<clear_gently_tracker<std::pair<int, int>>> v;
        v.reserve(count);
        for (int j = 0; j < count; j++) {
            v.emplace_back(clear_gently_tracker<std::pair<int, int>>({i, j}, [&cleared_gently] (std::pair<int, int>) {
                cleared_gently++;
            }));
        }
        c.insert(std::pair<int, std::vector<clear_gently_tracker<std::pair<int, int>>>>(i, std::move(v)));
    }

    utils::clear_gently(c).get();
    BOOST_CHECK(c.empty());
    BOOST_REQUIRE_EQUAL(cleared_gently, top_count * count);
}

SEASTAR_THREAD_TEST_CASE(test_dispose_gently_nested_unordered_map) {
    constexpr int top_count = 10;
    constexpr int count = 10;
    std::unordered_map<int, std::vector<clear_gently_tracker<std::pair<int, int>>>> c;
    int cleared_gently = 0;

    for (int i = 0; i < top_count; i++) {
        std::vector<clear_gently_tracker<std::pair<int, int>>> v;
        v.reserve(count);
        for (int j = 0; j < count; j++) {
            v.emplace_back(clear_gently_tracker<std::pair<int, int>>({i, j}, [&cleared_gently] (std::pair<int, int>) {
                cleared_gently++;
            }));
        }
        c.insert(std::pair<int, std::vector<clear_gently_tracker<std::pair<int, int>>>>(i, std::move(v)));
    }

    utils::dispose_gently(std::move(c)).get();
    BOOST_CHECK(c.empty());
    BOOST_REQUIRE_EQUAL(cleared_gently, top_count * count);
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_nested_container) {
    constexpr int top_count = 10;
    constexpr int count = 10;
    std::list<std::unordered_map<int, clear_gently_tracker<std::pair<int, int>>>> c;
    int cleared_gently = 0;

    for (int i = 0; i < top_count; i++) {
        std::unordered_map<int, clear_gently_tracker<std::pair<int, int>>> m;
        for (int j = 0; j < count; j++) {
            m.insert(std::pair<int, clear_gently_tracker<std::pair<int, int>>>(j, clear_gently_tracker<std::pair<int, int>>({i, j}, [&cleared_gently] (std::pair<int, int>) {
                cleared_gently++;
            })));
        }
        c.push_back(std::move(m));
    }

    utils::clear_gently(c).get();
    BOOST_CHECK(c.empty());
    BOOST_REQUIRE_EQUAL(cleared_gently, top_count * count);
}

SEASTAR_THREAD_TEST_CASE(test_dispose_gently_nested_container) {
    constexpr int top_count = 10;
    constexpr int count = 10;
    std::list<std::unordered_map<int, clear_gently_tracker<std::pair<int, int>>>> c;
    int cleared_gently = 0;

    for (int i = 0; i < top_count; i++) {
        std::unordered_map<int, clear_gently_tracker<std::pair<int, int>>> m;
        for (int j = 0; j < count; j++) {
            m.insert(std::pair<int, clear_gently_tracker<std::pair<int, int>>>(j, clear_gently_tracker<std::pair<int, int>>({i, j}, [&cleared_gently] (std::pair<int, int>) {
                cleared_gently++;
            })));
        }
        c.push_back(std::move(m));
    }

    utils::dispose_gently(std::move(c)).get();
    BOOST_CHECK(c.empty());
    BOOST_REQUIRE_EQUAL(cleared_gently, top_count * count);
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_multi_nesting) {
    struct V {
        std::vector<clear_gently_tracker<std::tuple<int, int, int>>> v;
        V(int i, int j, int count, std::function<void (std::tuple<int, int, int>)> f) {
            v.reserve(count);
            for (int k = 0; k < count; k++) {
                v.emplace_back(clear_gently_tracker<std::tuple<int, int, int>>({i, j, k}, f));
            }
        }
        future<> clear_gently() {
            return utils::clear_gently(v);
        }
    };
    constexpr int top_count = 10;
    constexpr int mid_count = 10;
    constexpr int count = 10;
    std::vector<std::map<int, V>> c;
    int cleared_gently = 0;

    for (int i = 0; i < top_count; i++) {
        std::map<int, V> m;
        for (int j = 0; j < mid_count; j++) {
            m.insert(std::pair<int, V>(j, V(i, j, count, [&cleared_gently] (std::tuple<int, int, int>) {
                cleared_gently++;
            })));
        }
        c.push_back(std::move(m));
    }

    utils::clear_gently(c).get();
    BOOST_CHECK(c.empty());
    BOOST_REQUIRE_EQUAL(cleared_gently, top_count * mid_count * count);
}

SEASTAR_THREAD_TEST_CASE(test_dispose_gently_multi_nesting) {
    struct V {
        std::vector<clear_gently_tracker<std::tuple<int, int, int>>> v;
        V(int i, int j, int count, std::function<void (std::tuple<int, int, int>)> f) {
            v.reserve(count);
            for (int k = 0; k < count; k++) {
                v.emplace_back(clear_gently_tracker<std::tuple<int, int, int>>({i, j, k}, f));
            }
        }
        future<> clear_gently() {
            return utils::clear_gently(v);
        }
    };
    constexpr int top_count = 10;
    constexpr int mid_count = 10;
    constexpr int count = 10;
    std::vector<std::map<int, V>> c;
    int cleared_gently = 0;

    for (int i = 0; i < top_count; i++) {
        std::map<int, V> m;
        for (int j = 0; j < mid_count; j++) {
            m.insert(std::pair<int, V>(j, V(i, j, count, [&cleared_gently] (std::tuple<int, int, int>) {
                cleared_gently++;
            })));
        }
        c.push_back(std::move(m));
    }

    utils::dispose_gently(std::move(c)).get();
    BOOST_CHECK(c.empty());
    BOOST_REQUIRE_EQUAL(cleared_gently, top_count * mid_count * count);
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_optional) {
    int cleared_gently = 0;
    std::optional<clear_gently_tracker<int>> opt = std::make_optional<clear_gently_tracker<int>>(0, [&cleared_gently] (int) {
        cleared_gently++;
    });

    BOOST_CHECK(opt);
    utils::clear_gently(opt).get();
    BOOST_CHECK(opt);
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);

    cleared_gently = 0;
    opt.reset();
    utils::clear_gently(opt).get();
    BOOST_REQUIRE_EQUAL(cleared_gently, 0);
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_optional_const_payload) {
    int cleared_gently = 0;
    std::optional<const clear_gently_tracker<int>> opt = std::make_optional<const clear_gently_tracker<int>>(0, [&cleared_gently] (int) {
        cleared_gently++;
    });

    BOOST_CHECK(opt);
    utils::clear_gently(opt).get();
    BOOST_CHECK(opt);
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);

    cleared_gently = 0;
    opt.reset();
    utils::clear_gently(opt).get();
    BOOST_REQUIRE_EQUAL(cleared_gently, 0);
}

SEASTAR_THREAD_TEST_CASE(test_dispose_gently_optional) {
    int cleared_gently = 0;
    std::optional<clear_gently_tracker<int>> opt = std::make_optional<clear_gently_tracker<int>>(0, [&cleared_gently] (int) {
        cleared_gently++;
    });

    BOOST_CHECK(opt);
    utils::dispose_gently(std::move(opt)).get();
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);

    cleared_gently = 0;
    opt = std::nullopt;
    utils::dispose_gently(std::move(opt)).get();
    BOOST_REQUIRE_EQUAL(cleared_gently, 0);
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_vector_of_optionals) {
    int cleared_gently = 0;
    std::vector<std::optional<clear_gently_tracker<int>>> v;
    v.emplace_back(std::make_optional<clear_gently_tracker<int>>(0, [&cleared_gently] (int) {
        cleared_gently++;
    }));
    v.emplace_back(std::nullopt);

    utils::clear_gently(v).get();
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);
}

SEASTAR_THREAD_TEST_CASE(test_dispose_gently_vector_of_optionals) {
    int cleared_gently = 0;
    std::vector<std::optional<clear_gently_tracker<int>>> v;
    v.emplace_back(std::make_optional<clear_gently_tracker<int>>(0, [&cleared_gently] (int) {
        cleared_gently++;
    }));
    v.emplace_back(std::nullopt);

    utils::dispose_gently(std::move(v)).get();
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_optimized_optional) {
    int cleared_gently = 0;
    seastar::optimized_optional<clear_gently_tracker<int>> opt(clear_gently_tracker<int>(0, [&cleared_gently] (int) {
        cleared_gently++;
    }));

    BOOST_CHECK(opt);
    utils::clear_gently(opt).get();
    BOOST_CHECK(!opt);
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);

    cleared_gently = 0;
    utils::clear_gently(opt).get();
    BOOST_REQUIRE_EQUAL(cleared_gently, 0);
}

SEASTAR_THREAD_TEST_CASE(test_dispose_gently_optimized_optional) {
    int cleared_gently = 0;
    seastar::optimized_optional<clear_gently_tracker<int>> opt(clear_gently_tracker<int>(0, [&cleared_gently] (int) {
        cleared_gently++;
    }));

    BOOST_CHECK(opt);
    utils::dispose_gently(std::move(opt)).get();
    BOOST_CHECK(!opt);
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);
}

SEASTAR_THREAD_TEST_CASE(test_clear_gently_vector_of_optimized_optionals) {
    int cleared_gently = 0;
    std::vector<seastar::optimized_optional<clear_gently_tracker<int>>> v;
    v.emplace_back(clear_gently_tracker<int>(0, [&cleared_gently] (int) {
        cleared_gently++;
    }));
    v.emplace_back(std::nullopt);

    utils::clear_gently(v).get();
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);
}

SEASTAR_THREAD_TEST_CASE(test_dispose_gently_vector_of_optimized_optionals) {
    int cleared_gently = 0;
    std::vector<seastar::optimized_optional<clear_gently_tracker<int>>> v;
    v.emplace_back(clear_gently_tracker<int>(0, [&cleared_gently] (int) {
        cleared_gently++;
    }));
    v.emplace_back(std::nullopt);

    utils::dispose_gently(std::move(v)).get();
    BOOST_REQUIRE_EQUAL(cleared_gently, 1);
}

SEASTAR_THREAD_TEST_CASE(test_dispose_gently_tuple) {
    int cleared_gently = 0;
    auto u = std::make_unique<clear_gently_tracker<int>>(0, [&cleared_gently] (int) {
        cleared_gently++;
    });
    auto s = make_lw_shared<clear_gently_tracker<int>>(1, [&cleared_gently] (int) {
        cleared_gently++;
    });
    std::vector<seastar::optimized_optional<clear_gently_tracker<int>>> v;
    v.emplace_back(clear_gently_tracker<int>(2, [&cleared_gently] (int) {
        cleared_gently++;
    }));

    utils::dispose_gently(std::move(u), std::move(s), std::move(v)).get();
    BOOST_REQUIRE_EQUAL(cleared_gently, 3);
}

SEASTAR_THREAD_TEST_CASE(test_reserve_gently_with_chunked_vector) {
    auto rand = std::default_random_engine();
    auto size_dist = std::uniform_int_distribution<unsigned>(1, 1 << 12);

    for (int i = 0; i < 100; ++i) {
        utils::chunked_vector<uint8_t, 512> v;
        const auto size = size_dist(rand);
        utils::reserve_gently(v, size).get();
        BOOST_REQUIRE_EQUAL(v.capacity(), size);
    }
}

namespace {

enum class sort_input {
    random,
    sorted,
    reverse_sorted,
    all_equal,
    few_distinct,
    organ_pipe,
};

constexpr auto all_sort_inputs = {
    sort_input::random,
    sort_input::sorted,
    sort_input::reverse_sorted,
    sort_input::all_equal,
    sort_input::few_distinct,
    sort_input::organ_pipe,
};

std::vector<uint64_t> make_sort_input(sort_input kind, size_t size) {
    std::vector<uint64_t> ret;
    ret.reserve(size);
    for (size_t i = 0; i < size; ++i) {
        switch (kind) {
        case sort_input::random:
            ret.push_back(tests::random::get_int<uint64_t>());
            break;
        case sort_input::sorted:
            ret.push_back(i);
            break;
        case sort_input::reverse_sorted:
            ret.push_back(size - i);
            break;
        case sort_input::all_equal:
            ret.push_back(42);
            break;
        case sort_input::few_distinct:
            ret.push_back(tests::random::get_int<uint64_t>(0, 7));
            break;
        case sort_input::organ_pipe:
            ret.push_back(std::min(i, size - i));
            break;
        }
    }
    return ret;
}

// Sizes around the incremental_sorter leaf size, and larger ones,
// that span many chunks of a chunked_vector<uint64_t, 512>
constexpr size_t sort_leaf_size = utils::incremental_sorter<uint64_t*>::leaf_size;
constexpr auto sort_test_sizes = {size_t(0), size_t(1), size_t(2), size_t(3), size_t(17),
        sort_leaf_size - 1, sort_leaf_size, sort_leaf_size + 1, 2 * sort_leaf_size + 1, size_t(1000), size_t(10000)};

} // anonymous namespace

SEASTAR_THREAD_TEST_CASE(test_incremental_sorter) {
    using vector_type = utils::chunked_vector<uint64_t, 512>;
    using sorter_type = utils::incremental_sorter<vector_type::iterator, std::function<bool (uint64_t, uint64_t)>>;
    const size_t default_budget = sorter_type::default_step_budget;
    // The work it takes to sort a leaf, by which a step may exceed its budget
    const size_t leaf_cost = 4 * sort_leaf_size * std::bit_width(sort_leaf_size);

    for (auto kind : all_sort_inputs) {
        for (auto size : sort_test_sizes) {
            const auto input = make_sort_input(kind, size);
            auto expected = input;
            std::ranges::sort(expected);
            // Allowing twice the usual depth is the default.
            // With no allowed depth the whole range is heap-sorted.
            for (unsigned depth_limit : {2 * unsigned(std::bit_width(size)), 0u, 1u, 3u}) {
                // Small budgets stop and resume the sorter at every possible point
                for (size_t budget : {size_t(1), size_t(7), size_t(100), default_budget}) {
                    if (budget < 100 && size > 1000) {
                        continue;
                    }
                    auto v = vector_type(input.begin(), input.end());
                    size_t comparisons = 0;
                    sorter_type sorter(v.begin(), v.end(), [&comparisons] (uint64_t a, uint64_t b) {
                        ++comparisons;
                        return a < b;
                    }, depth_limit);
                    size_t max_step_comparisons = 0;
                    bool done = false;
                    while (!done) {
                        const auto prev_comparisons = comparisons;
                        done = sorter.step(budget);
                        max_step_comparisons = std::max(max_step_comparisons, comparisons - prev_comparisons);
                    }
                    BOOST_REQUIRE(std::ranges::equal(v, expected));
                    // The work done by each step is bounded
                    BOOST_REQUIRE_LE(max_step_comparisons, budget + leaf_cost);
                    // and the sort is O(n log n) for all kinds of input
                    BOOST_REQUIRE_LE(comparisons, 4 * size * std::bit_width(size) + 8);
                    // Calling step() again does nothing
                    BOOST_REQUIRE(sorter.step(budget));
                    BOOST_REQUIRE(std::ranges::equal(v, expected));
                }
            }
        }
    }
}

SEASTAR_THREAD_TEST_CASE(test_sort_gently) {
    for (auto kind : all_sort_inputs) {
        for (auto size : sort_test_sizes) {
            const auto input = make_sort_input(kind, size);
            auto expected = input;
            std::ranges::sort(expected);

            auto v = input;
            utils::sort_gently(v).get();
            BOOST_REQUIRE(v == expected);

            auto cv = utils::chunked_vector<uint64_t, 512>(input.begin(), input.end());
            utils::sort_gently(cv).get();
            BOOST_REQUIRE(std::ranges::equal(cv, expected));

            // Custom comparator
            std::ranges::reverse(expected);
            utils::sort_gently(cv, std::greater<uint64_t>()).get();
            BOOST_REQUIRE(std::ranges::equal(cv, expected));
        }
    }
}

SEASTAR_THREAD_TEST_CASE(test_sort_gently_non_trivial_elements) {
    // Long enough to defeat the small string optimization
    auto to_string = [] (uint64_t x) {
        return fmt::format("{:040}", x);
    };
    for (auto kind : {sort_input::random, sort_input::few_distinct}) {
        const auto input = make_sort_input(kind, 5000);
        std::vector<std::string> expected;
        utils::chunked_vector<std::string, 512> v;
        for (auto x : input) {
            expected.push_back(to_string(x));
            v.push_back(to_string(x));
        }
        std::ranges::sort(expected);
        utils::sort_gently(v).get();
        BOOST_REQUIRE(std::ranges::equal(v, expected));

        // Sort by a key, using a comparator that captures state
        auto key = [] (const std::string& s) {
            return std::string_view(s).substr(30);
        };
        size_t comparisons = 0;
        std::ranges::shuffle(v, tests::random::gen());
        utils::sort_gently(v, [&] (const std::string& a, const std::string& b) {
            ++comparisons;
            return key(a) < key(b);
        }).get();
        BOOST_REQUIRE(std::ranges::is_sorted(v, std::less<>(), key));
        BOOST_REQUIRE_GT(comparisons, 0);
    }
}

// Temporaries and const ranges must not be accepted
template <typename T>
concept accepted_by_sort_gently = requires (T&& v) {
    utils::sort_gently(std::forward<T>(v));
};
static_assert(accepted_by_sort_gently<std::vector<int>&>);
static_assert(!accepted_by_sort_gently<std::vector<int>>);
static_assert(!accepted_by_sort_gently<const std::vector<int>&>);

SEASTAR_THREAD_TEST_CASE(test_sort_gently_throwing_comparator) {
    struct injected_failure {};
    const size_t size = 5000;
    const auto input = make_sort_input(sort_input::random, size);

    // Fail on the first comparison, while partitioning, and while sorting the leaves
    for (size_t fail_at : {size_t(0), size_t(1), size / 2, size, 3 * size, 10 * size}) {
        // Heap-allocated elements, so that losing or double-freeing one is detected
        utils::chunked_vector<std::string, 512> v;
        for (auto x : input) {
            v.push_back(fmt::format("{:040}", x));
        }
        size_t comparisons = 0;
        // The exception is returned in the future
        auto f = utils::sort_gently(v, [&] (const std::string& a, const std::string& b) {
            if (comparisons++ == fail_at) {
                throw injected_failure();
            }
            return a < b;
        });
        BOOST_REQUIRE_THROW(f.get(), injected_failure);
        // The range is left in a valid state
        BOOST_REQUIRE_EQUAL(v.size(), size);
        // and it can be sorted again
        for (size_t i = 0; i < size; ++i) {
            v[i] = fmt::format("{:040}", input[i]);
        }
        utils::sort_gently(v).get();
        BOOST_REQUIRE(std::ranges::is_sorted(v));
    }
}

SEASTAR_THREAD_TEST_CASE(test_set_union_gently) {
    using vector_type = utils::chunked_vector<uint64_t, 512>;
    auto rnd = std::mt19937_64(tests::random::get_int<uint64_t>());

    // Returns a sorted vector of `size` unique values out of [0, 2 * max_size),
    // so that two such vectors have many values in common.
    const size_t max_size = 3000;
    auto make_input = [&] (size_t size) {
        std::vector<uint64_t> all(2 * max_size);
        std::iota(all.begin(), all.end(), 0);
        std::ranges::shuffle(all, rnd);
        all.resize(size);
        std::ranges::sort(all);
        return all;
    };

    for (size_t left_size : {size_t(0), size_t(1), size_t(100), max_size}) {
        for (size_t right_size : {size_t(0), size_t(1), size_t(100), max_size}) {
            const auto left = make_input(left_size);
            const auto right = make_input(right_size);
            std::vector<uint64_t> expected;
            std::ranges::set_union(left, right, std::back_inserter(expected));

            const auto cleft = vector_type(left.begin(), left.end());
            // The ranges may be of different types. The result is of the left one.
            std::same_as<vector_type> auto result = utils::set_union_gently(cleft, right).get();
            BOOST_REQUIRE(std::ranges::equal(result, expected));
            BOOST_REQUIRE(std::ranges::adjacent_find(result) == result.end());

            std::same_as<std::vector<uint64_t>> auto result2 = utils::set_union_gently(right, cleft).get();
            BOOST_REQUIRE(std::ranges::equal(result2, expected));

            // A range united with itself is unchanged
            BOOST_REQUIRE(std::ranges::equal(utils::set_union_gently(cleft, cleft).get(), left));
        }
    }

    // Custom comparator. Equivalent elements are taken from the left range.
    using pair_type = std::pair<int, char>;
    const std::vector<pair_type> left = {{5, 'l'}, {3, 'l'}, {1, 'l'}};
    const std::vector<pair_type> right = {{6, 'r'}, {3, 'r'}, {2, 'r'}};
    const std::vector<pair_type> expected = {{6, 'r'}, {5, 'l'}, {3, 'l'}, {2, 'r'}, {1, 'l'}};
    auto result = utils::set_union_gently(left, right, [] (const pair_type& a, const pair_type& b) {
        return a.first > b.first;
    }).get();
    BOOST_REQUIRE(result == expected);
}
