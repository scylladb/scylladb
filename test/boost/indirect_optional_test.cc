/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#define BOOST_TEST_MODULE core

#include "utils/indirect_optional.hh"

#include <boost/test/unit_test.hpp>

#include <concepts>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <stdexcept>
#include <type_traits>

using utils::indirect_optional;

BOOST_AUTO_TEST_CASE(test_empty) {
    indirect_optional<std::string> o;
    BOOST_REQUIRE(!o);
    BOOST_REQUIRE(!o.has_value());
    BOOST_REQUIRE(o.get() == nullptr);
    BOOST_REQUIRE_EQUAL(sizeof(o), sizeof(void*));
}

BOOST_AUTO_TEST_CASE(test_value_access) {
    indirect_optional<std::string> o(std::string("abc"));
    BOOST_REQUIRE(o);
    BOOST_REQUIRE_EQUAL(*o, "abc");
    BOOST_REQUIRE_EQUAL(o->size(), 3);
    BOOST_REQUIRE_EQUAL(*o.get(), "abc");
    o->append("d");
    BOOST_REQUIRE_EQUAL(*o, "abcd");
    o.reset();
    BOOST_REQUIRE(!o);
}

BOOST_AUTO_TEST_CASE(test_copy_is_deep) {
    indirect_optional<std::string> a(std::string("abc"));
    indirect_optional<std::string> b = a;
    BOOST_REQUIRE(b.get() != a.get());
    b->append("d");
    BOOST_REQUIRE_EQUAL(*a, "abc");
    BOOST_REQUIRE_EQUAL(*b, "abcd");

    auto* pa = a.get();
    a = b;
    BOOST_REQUIRE(a.get() == pa);
    BOOST_REQUIRE_EQUAL(*a, "abcd");

    auto& r = a;
    a = r;
    BOOST_REQUIRE(a.get() == pa);
    BOOST_REQUIRE_EQUAL(*a, "abcd");

    a = indirect_optional<std::string>();
    BOOST_REQUIRE(!a);
    b = a;
    BOOST_REQUIRE(!b);
}

BOOST_AUTO_TEST_CASE(test_move) {
    indirect_optional<std::string> a(std::string("abc"));
    auto* p = a.get();
    indirect_optional<std::string> b = std::move(a);
    BOOST_REQUIRE(b.get() == p);
    BOOST_REQUIRE_EQUAL(*b, "abc");
    // Unlike std::optional, the moved-from object is empty.
    BOOST_REQUIRE(!a);

    indirect_optional<std::string> c;
    c = std::move(b);
    BOOST_REQUIRE(c.get() == p);
    BOOST_REQUIRE(!b);
}

BOOST_AUTO_TEST_CASE(test_equality_compares_values) {
    indirect_optional<std::string> empty1;
    indirect_optional<std::string> empty2;
    indirect_optional<std::string> abc1(std::string("abc"));
    indirect_optional<std::string> abc2(std::string("abc"));
    indirect_optional<std::string> xyz(std::string("xyz"));

    BOOST_REQUIRE(empty1 == empty2);
    BOOST_REQUIRE(abc1 == abc2);
    BOOST_REQUIRE(abc1 != xyz);
    BOOST_REQUIRE(abc1 != empty1);
    BOOST_REQUIRE(empty1 != abc1);
}

// The value constructor allocates, so a T never converts implicitly.
static_assert(!std::is_convertible_v<std::string, indirect_optional<std::string>>);

BOOST_AUTO_TEST_CASE(test_equality_with_value) {
    indirect_optional<std::string> empty;
    indirect_optional<std::string> abc(std::string("abc"));
    const std::string s = "abc";
    const std::string t = "xyz";

    BOOST_REQUIRE(abc == s);
    BOOST_REQUIRE(s == abc);
    BOOST_REQUIRE(abc != t);
    BOOST_REQUIRE(t != abc);
    BOOST_REQUIRE(empty != s);
    BOOST_REQUIRE(s != empty);
}

BOOST_AUTO_TEST_CASE(test_nullopt) {
    indirect_optional<std::string> a = std::nullopt;
    BOOST_REQUIRE(!a);
    BOOST_REQUIRE(a == std::nullopt);
    BOOST_REQUIRE(std::nullopt == a);

    a.emplace("abc");
    BOOST_REQUIRE(a != std::nullopt);
    BOOST_REQUIRE(std::nullopt != a);
    a = std::nullopt;
    BOOST_REQUIRE(!a);
}

static_assert(std::is_nothrow_constructible_v<indirect_optional<std::string>, std::nullopt_t>);
static_assert(std::is_nothrow_assignable_v<indirect_optional<std::string>&, std::nullopt_t>);

BOOST_AUTO_TEST_CASE(test_assign_empty_braces) {
    indirect_optional<std::string> a(std::string("abc"));
    a = {};
    BOOST_REQUIRE(!a);
}

static_assert(std::is_nothrow_move_constructible_v<indirect_optional<std::string>>);
static_assert(std::is_nothrow_move_assignable_v<indirect_optional<std::string>>);
static_assert(!std::is_nothrow_copy_constructible_v<indirect_optional<int>>);

namespace {

struct not_comparable {
    int x;
};

struct not_assignable {
    const int x;
};

struct non_movable {
    int x;
    explicit non_movable(int x) : x(x) {}
    non_movable(non_movable&&) = delete;
};

struct holds_move_only {
    indirect_optional<std::unique_ptr<int>> p;
};

}

// Copy and comparison exist only when T supports them, so an enclosing type
// with defaulted members gets them deleted rather than ill-formed.
static_assert(!std::is_copy_constructible_v<indirect_optional<std::unique_ptr<int>>>);
static_assert(!std::is_copy_assignable_v<indirect_optional<std::unique_ptr<int>>>);
static_assert(std::is_move_constructible_v<indirect_optional<std::unique_ptr<int>>>);
static_assert(!std::equality_comparable<indirect_optional<not_comparable>>);
static_assert(!std::is_copy_constructible_v<holds_move_only>);
static_assert(std::is_move_constructible_v<holds_move_only>);
static_assert(std::is_copy_constructible_v<indirect_optional<not_assignable>>);
static_assert(!std::is_copy_assignable_v<indirect_optional<not_assignable>>);

BOOST_AUTO_TEST_CASE(test_non_comparable) {
    indirect_optional<not_comparable> a(not_comparable{1});
    auto b = a;
    BOOST_REQUIRE(b.get() != a.get());
    BOOST_REQUIRE_EQUAL(b->x, 1);
    a = b;
    BOOST_REQUIRE_EQUAL(a->x, 1);
}

// The wrapper moves its pointer, never T, so a non-movable T still gives a
// movable indirect_optional.
static_assert(std::is_nothrow_move_constructible_v<indirect_optional<non_movable>>);
static_assert(std::is_nothrow_move_assignable_v<indirect_optional<non_movable>>);
static_assert(!std::is_copy_constructible_v<indirect_optional<non_movable>>);

BOOST_AUTO_TEST_CASE(test_non_movable) {
    indirect_optional<non_movable> a(std::in_place, 1);
    BOOST_REQUIRE_EQUAL(a->x, 1);
    auto* p = a.get();
    indirect_optional<non_movable> b = std::move(a);
    BOOST_REQUIRE(!a);
    BOOST_REQUIRE(b.get() == p);
    BOOST_REQUIRE_EQUAL(b.emplace(2).x, 2);
    BOOST_REQUIRE_EQUAL(b->x, 2);
    a.emplace(3);
    BOOST_REQUIRE_EQUAL(a->x, 3);
    b = {};
    BOOST_REQUIRE(!b);
}

namespace {

struct throws_on_negative {
    int x;
    explicit throws_on_negative(int x) : x(x) {
        if (x < 0) {
            throw std::runtime_error("negative");
        }
    }
};

}

BOOST_AUTO_TEST_CASE(test_emplace_reuses_allocation) {
    indirect_optional<throws_on_negative> a(std::in_place, 1);
    auto* p = a.get();
    BOOST_REQUIRE_EQUAL(a.emplace(2).x, 2);
    BOOST_REQUIRE(a.get() == p);
}

BOOST_AUTO_TEST_CASE(test_emplace_empty_on_throw) {
    indirect_optional<throws_on_negative> a(std::in_place, 1);
    BOOST_REQUIRE_THROW(a.emplace(-1), std::runtime_error);
    BOOST_REQUIRE(!a);

    indirect_optional<throws_on_negative> b;
    BOOST_REQUIRE_THROW(b.emplace(-1), std::runtime_error);
    BOOST_REQUIRE(!b);
    BOOST_REQUIRE_THROW(indirect_optional<throws_on_negative>(std::in_place, -1), std::runtime_error);
}

namespace {

struct alignas(64) overaligned {
    int x;
};

}

BOOST_AUTO_TEST_CASE(test_overaligned) {
    indirect_optional<overaligned> a(std::in_place, 1);
    BOOST_REQUIRE_EQUAL(reinterpret_cast<uintptr_t>(a.get()) % 64, 0);
    auto b = a;
    BOOST_REQUIRE_EQUAL(reinterpret_cast<uintptr_t>(b.get()) % 64, 0);
    BOOST_REQUIRE_EQUAL(b->x, 1);
}

namespace {

struct S {
    int x;
    indirect_optional<std::string> s;
    bool operator==(const S&) const = default;
};

}

BOOST_AUTO_TEST_CASE(test_defaulted_equality_of_enclosing_type) {
    S a{1, indirect_optional(std::string("abc"))};
    S b{1, indirect_optional(std::string("abc"))};
    S c{1, {}};
    BOOST_REQUIRE(a == b);
    BOOST_REQUIRE(a != c);
    S d = a;
    BOOST_REQUIRE(d == a);
}
