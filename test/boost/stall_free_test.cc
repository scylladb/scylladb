/*
 * Copyright (C) 2020-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <compare>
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

SEASTAR_THREAD_TEST_CASE(test_clear_gently_chunked_vector_trivially_destructible) {
    using vector_type = utils::chunked_vector<uint64_t, 512>;
    // The chunks are freed one at a time
    static_assert(utils::TriviallyClearableSequence<vector_type>);
    static_assert(utils::PartiallyClearableSequence<vector_type>);
    const size_t c = vector_type::max_chunk_capacity();

    for (size_t size : {size_t(0), size_t(1), c - 1, c, c + 1, 3 * c + c / 2}) {
        vector_type v;
        for (size_t i = 0; i < size; ++i) {
            v.push_back(i);
        }
        // Reserve more chunks than are in use
        v.reserve(size + 2 * c);

        utils::clear_gently(v).get();
        BOOST_REQUIRE(v.empty());
        BOOST_REQUIRE_EQUAL(v.size(), 0);
        BOOST_REQUIRE_EQUAL(v.capacity(), 0);
        BOOST_REQUIRE_EQUAL(v.external_memory_usage(), 0);

        // The vector can be reused after clear_gently
        for (size_t i = 0; i < size; ++i) {
            v.push_back(2 * i);
        }
        BOOST_REQUIRE_EQUAL(v.size(), size);
        for (size_t i = 0; i < size; ++i) {
            BOOST_REQUIRE_EQUAL(v[i], 2 * i);
        }

        utils::dispose_gently(std::move(v)).get();
    }
}

namespace {

// Trivially destructible, yet it has a clear_gently method.
struct trivially_destructible_clear_gently_tracker {
    static inline size_t cleared = 0;
    future<> clear_gently() noexcept {
        ++cleared;
        return make_ready_future<>();
    }
};

} // anonymous namespace

SEASTAR_THREAD_TEST_CASE(test_clear_gently_chunked_vector_trivially_destructible_with_clear_gently_method) {
    using vector_type = utils::chunked_vector<trivially_destructible_clear_gently_tracker, 512>;
    static_assert(std::is_trivially_destructible_v<vector_type::value_type>);
    // clear_gently must still be called on each element,
    // so the vector must not be cleared a chunk at a time.
    static_assert(!utils::TriviallyClearableSequence<vector_type>);
    constexpr size_t count = 100;

    vector_type v(count);
    trivially_destructible_clear_gently_tracker::cleared = 0;
    utils::clear_gently(v).get();
    BOOST_REQUIRE(v.empty());
    BOOST_REQUIRE_EQUAL(trivially_destructible_clear_gently_tracker::cleared, count);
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

// A non-trivially copyable element that counts its live instances
// and can be told to throw on the n-th copy from now.
struct clone_tracker {
    static inline size_t live = 0;
    static inline std::optional<size_t> copies_until_throw;

    size_t value;

    explicit clone_tracker(size_t v) noexcept : value(v) {
        ++live;
    }
    clone_tracker(const clone_tracker& x) : value(x.value) {
        if (copies_until_throw) {
            if (*copies_until_throw == 0) {
                copies_until_throw.reset();
                throw std::runtime_error("clone_tracker: injected copy failure");
            }
            --*copies_until_throw;
        }
        ++live;
    }
    clone_tracker(clone_tracker&& x) noexcept : value(x.value) {
        ++live;
    }
    ~clone_tracker() {
        --live;
    }
    bool operator==(const clone_tracker& x) const noexcept {
        return value == x.value;
    }
};

template <typename Vector>
std::vector<size_t> clone_gently_test_sizes() {
    const size_t c = Vector::max_chunk_capacity();
    return {0, 1, c - 1, c, c + 1, 2 * c, 3 * c + c / 2};
}

} // anonymous namespace

SEASTAR_THREAD_TEST_CASE(test_chunked_vector_clone_gently_trivially_copyable) {
    using vector_type = utils::chunked_vector<uint64_t, 512>;
    static_assert(std::is_trivially_copyable_v<vector_type::value_type>);

    for (auto size : clone_gently_test_sizes<vector_type>()) {
        vector_type src;
        for (size_t i = 0; i < size; ++i) {
            src.push_back(i);
        }
        auto copy = utils::clone_gently(src).get();
        BOOST_REQUIRE_EQUAL(copy.size(), size);
        BOOST_REQUIRE_EQUAL(copy.capacity(), size);
        BOOST_REQUIRE(copy == src);
        // The copy must not share storage with the source
        if (size) {
            BOOST_REQUIRE_NE(&copy.front(), &src.front());
            BOOST_REQUIRE_NE(&copy.back(), &src.back());
        }
    }
}

SEASTAR_THREAD_TEST_CASE(test_chunked_vector_clone_gently_non_trivially_copyable) {
    using vector_type = utils::chunked_vector<clone_tracker, 512>;
    static_assert(!std::is_trivially_copyable_v<vector_type::value_type>);

    for (auto size : clone_gently_test_sizes<vector_type>()) {
        {
            vector_type src;
            for (size_t i = 0; i < size; ++i) {
                src.emplace_back(i);
            }
            auto copy = utils::clone_gently(src).get();
            BOOST_REQUIRE_EQUAL(copy.size(), size);
            BOOST_REQUIRE_EQUAL(copy.capacity(), size);
            BOOST_REQUIRE(copy == src);
            BOOST_REQUIRE_EQUAL(clone_tracker::live, 2 * size);
        }
        BOOST_REQUIRE_EQUAL(clone_tracker::live, 0);
    }
}

SEASTAR_THREAD_TEST_CASE(test_chunked_vector_clone_gently_exception_safety) {
    using vector_type = utils::chunked_vector<clone_tracker, 512>;
    const size_t c = vector_type::max_chunk_capacity();
    const size_t size = 3 * c + c / 2;

    {
        vector_type src;
        for (size_t i = 0; i < size; ++i) {
            src.emplace_back(i);
        }
        // Fail on the first element, in the middle of a chunk, on chunk
        // boundaries, and on the last element.
        for (size_t fail_at : {size_t(0), c / 2, c - 1, c, c + 1, 2 * c, size - 1}) {
            clone_tracker::copies_until_throw = fail_at;
            BOOST_REQUIRE_THROW(utils::clone_gently(src).get(), std::runtime_error);
            BOOST_REQUIRE(!clone_tracker::copies_until_throw);
            // All the elements copied before the failure must be destroyed
            BOOST_REQUIRE_EQUAL(clone_tracker::live, size);
        }
        // The source is intact and can still be cloned
        auto copy = utils::clone_gently(src).get();
        BOOST_REQUIRE(copy == src);
    }
    BOOST_REQUIRE_EQUAL(clone_tracker::live, 0);
}
