/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#define BOOST_TEST_MODULE core

#include "utils/indirect_optional.hh"

#include <boost/test/unit_test.hpp>

#include <string>

using utils::indirect_optional;

BOOST_AUTO_TEST_CASE(test_empty) {
    indirect_optional<std::string> o;
    BOOST_REQUIRE(!o);
    BOOST_REQUIRE(!o.has_value());
    BOOST_REQUIRE(o.get() == nullptr);
    BOOST_REQUIRE_EQUAL(sizeof(o), sizeof(void*));
}

BOOST_AUTO_TEST_CASE(test_value_access) {
    indirect_optional<std::string> o = std::string("abc");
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
    indirect_optional<std::string> a = std::string("abc");
    indirect_optional<std::string> b = a;
    BOOST_REQUIRE(b.get() != a.get());
    b->append("d");
    BOOST_REQUIRE_EQUAL(*a, "abc");
    BOOST_REQUIRE_EQUAL(*b, "abcd");

    a = b;
    BOOST_REQUIRE(a.get() != b.get());
    BOOST_REQUIRE_EQUAL(*a, "abcd");

    a = indirect_optional<std::string>();
    BOOST_REQUIRE(!a);
    b = a;
    BOOST_REQUIRE(!b);
}

BOOST_AUTO_TEST_CASE(test_move) {
    indirect_optional<std::string> a = std::string("abc");
    auto* p = a.get();
    indirect_optional<std::string> b = std::move(a);
    BOOST_REQUIRE(b.get() == p);
    BOOST_REQUIRE_EQUAL(*b, "abc");
}

BOOST_AUTO_TEST_CASE(test_equality_compares_values) {
    indirect_optional<std::string> empty1;
    indirect_optional<std::string> empty2;
    indirect_optional<std::string> abc1 = std::string("abc");
    indirect_optional<std::string> abc2 = std::string("abc");
    indirect_optional<std::string> xyz = std::string("xyz");

    BOOST_REQUIRE(empty1 == empty2);
    BOOST_REQUIRE(abc1 == abc2);
    BOOST_REQUIRE(abc1 != xyz);
    BOOST_REQUIRE(abc1 != empty1);
    BOOST_REQUIRE(empty1 != abc1);
}

namespace {

struct S {
    int x;
    indirect_optional<std::string> s;
    bool operator==(const S&) const = default;
};

}

BOOST_AUTO_TEST_CASE(test_defaulted_equality_of_enclosing_type) {
    S a{1, std::string("abc")};
    S b{1, std::string("abc")};
    S c{1, {}};
    BOOST_REQUIRE(a == b);
    BOOST_REQUIRE(a != c);
    S d = a;
    BOOST_REQUIRE(d == a);
}
