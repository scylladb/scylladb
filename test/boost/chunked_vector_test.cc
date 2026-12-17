/*
 * Copyright (C) 2017-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#define BOOST_TEST_MODULE core

#include <generator>
#include <memory>
#include <ranges>
#include <stdexcept>
#include <optional>
#include <variant>
#include <algorithm>
#include <fmt/format.h>

#include <boost/test/unit_test.hpp>
#include <deque>
#include <random>
#include "utils/chunked_vector.hh"
#include "utils/amortized_reserve.hh"

#include <boost/range/algorithm/reverse.hpp>

using disk_array = utils::chunked_vector<uint64_t, 1024>;


using deque = std::deque<int>;

BOOST_AUTO_TEST_CASE(test_random_walk) {
    auto rand = std::default_random_engine();
    auto op_gen = std::uniform_int_distribution<unsigned>(0, 13);
    auto nr_dist = std::geometric_distribution<size_t>(0.7);
    deque d;
    disk_array c;
    for (auto i = 0; i != 1000000; ++i) {
        auto op = op_gen(rand);
        switch (op) {
        case 0: {
            auto n = rand();
            c.push_back(n);
            d.push_back(n);
            break;
        }
        case 1: {
            auto nr_pushes = nr_dist(rand);
            for (auto i : std::views::iota(size_t(0), nr_pushes)) {
                (void)i;
                auto n = rand();
                c.push_back(n);
                d.push_back(n);
            }
            break;
        }
        case 2: {
            if (!d.empty()) {
                auto n = d.back();
                auto m = c.back();
                BOOST_REQUIRE_EQUAL(n, m);
                c.pop_back();
                d.pop_back();
            }
            break;
        }
        case 3: {
            c.reserve(nr_dist(rand));
            break;
        }
        case 4: {
            std::ranges::sort(c);
            std::ranges::sort(d);
            break;
        }
        case 5: {
            if (!d.empty()) {
                auto u = std::uniform_int_distribution<size_t>(0, d.size() - 1);
                auto idx = u(rand);
                auto m = c[idx];
                auto n = c[idx];
                BOOST_REQUIRE_EQUAL(m, n);
            }
            break;
        }
        case 6: {
            c.clear();
            d.clear();
            break;
        }
        case 7: {
            boost::reverse(c);
            boost::reverse(d);
            break;
        }
        case 8: {
            c.clear();
            d.clear();
            break;
        }
        case 9: {
            auto nr = nr_dist(rand);
            c.resize(nr);
            d.resize(nr);
            break;
        }
        case 10: {
            auto pos = std::uniform_int_distribution<size_t>(0, d.size())(rand);
            auto n = rand();
            c.insert(c.begin() + pos, n);
            d.insert(d.begin() + pos, n);
            break;
        }
        case 11: {
            if (!c.empty()) {
                auto pos = std::uniform_int_distribution<size_t>(0, d.size() - 1)(rand);
                c.erase(c.begin() + pos);
                d.erase(d.begin() + pos);
            }
            break;
        }
        case 12: {
            auto start = std::uniform_int_distribution<size_t>(0, d.size())(rand);
            auto end = std::uniform_int_distribution<size_t>(start, d.size())(rand);
            c.erase(c.begin() + start, c.begin() + end);
            d.erase(d.begin() + start, d.begin() + end);
            break;
        }
        case 13: {
            auto start = std::uniform_int_distribution<size_t>(0, d.size())(rand);
            auto nr = std::uniform_int_distribution<size_t>(0, 20)(rand);
            auto n = rand();
            auto data = std::views::iota(n, n + nr);
            c.insert(c.begin() + start, data.begin(), data.end());
            d.insert(d.begin() + start, data.begin(), data.end());
            break;
        }
        default:
            abort();
        }
        BOOST_REQUIRE_EQUAL(c.size(), d.size());
        BOOST_REQUIRE(std::ranges::equal(c, d));
    }
}

class exception_safety_checker {
    int64_t _live_objects = 0;
    int64_t _countdown = std::numeric_limits<int64_t>::max();
public:
    bool ok() const {
        return !_live_objects;
    }
    int64_t live_objects() const {
        return _live_objects;
    }
    void set_countdown(unsigned x) {
        _countdown = x;
    }
    void add_live_object() {
        if (!_countdown--) { // auto-clears
            throw "ouch";
        }
        ++_live_objects;
    }
    void add_live_object_noexcept() noexcept {
        ++_live_objects;
    }
    void del_live_object() {
        --_live_objects;
    }
};

class exception_safe_class {
    exception_safety_checker& _esc;
public:
    explicit exception_safe_class(exception_safety_checker& esc) : _esc(esc) {
        _esc.add_live_object();
    }
    exception_safe_class(const exception_safe_class& x) : _esc(x._esc) {
        _esc.add_live_object();
    }
    exception_safe_class(exception_safe_class&& x) noexcept : _esc(x._esc) {
        _esc.add_live_object_noexcept();
    }
    ~exception_safe_class() {
        _esc.del_live_object();
    }
    exception_safe_class& operator=(const exception_safe_class& x) {
        if (this != &x) {
            auto tmp = x;
            this->~exception_safe_class();
            *this = std::move(tmp);
        }
        return *this;
    }
};

BOOST_AUTO_TEST_CASE(tests_constructor_exception_safety) {
    auto checker = exception_safety_checker();
    auto v = std::vector<exception_safe_class>(100, exception_safe_class(checker));
    checker.set_countdown(5);
    try {
        auto u = utils::chunked_vector<exception_safe_class>(v.begin(), v.end());
        BOOST_REQUIRE(false);
    } catch (...) {
        v.clear();
        BOOST_REQUIRE(checker.ok());
    }
}

BOOST_AUTO_TEST_CASE(tests_constructor_exception_safety_range) {
    auto checker = exception_safety_checker();
    auto v = std::vector<exception_safe_class>(100, exception_safe_class(checker));
    checker.set_countdown(5);
    try {
        auto u = utils::chunked_vector<exception_safe_class, 128>(std::from_range, v);
        BOOST_REQUIRE(false);
    } catch (...) {
        v.clear();
        BOOST_REQUIRE(checker.ok());
    }
}

BOOST_AUTO_TEST_CASE(tests_reserve_partial) {
    auto rand = std::default_random_engine();
    auto size_dist = std::uniform_int_distribution<unsigned>(1, 1 << 12);

    for (int i = 0; i < 100; ++i) {
        utils::chunked_vector<uint8_t, 512> v;
        const auto size = size_dist(rand);
        while (v.capacity() != size) {
            v.reserve_partial(size);
        }
        BOOST_REQUIRE_EQUAL(v.capacity(), size);
    }
}

// Tests the case of make_room() invoked with last_chunk_capacity_deficit but _size not in
// the last reserved chunk.
BOOST_AUTO_TEST_CASE(test_shrinking_and_expansion_involving_chunk_boundary) {
    using vector_type = utils::chunked_vector<std::unique_ptr<uint64_t>>;
    vector_type v;

    // Fill two chunks
    v.reserve(vector_type::max_chunk_capacity() * 3 / 2);
    for (uint64_t i = 0; i < vector_type::max_chunk_capacity() * 3 / 2; ++i) {
        v.emplace_back(std::make_unique<uint64_t>(i));
    }

    // Make the last chunk smaller than max size to trigger the last_chunk_capacity_deficit path in make_room()
    v.shrink_to_fit();

    // Leave the last chunk reserved but empty
    for (uint64_t i = 0; i < vector_type::max_chunk_capacity(); ++i) {
        v.pop_back();
    }

    // Try to reserve more than the currently reserved capacity and trigger last_chunk_capacity_deficit path
    // with _size not in the last chunk. Should not sigsegv.
    v.reserve(vector_type::max_chunk_capacity() * 4);

    for (uint64_t i = 0; i < vector_type::max_chunk_capacity() * 2; ++i) {
        v.emplace_back(std::make_unique<uint64_t>(i));
    }
}

BOOST_AUTO_TEST_CASE(test_amoritzed_reserve) {
    utils::chunked_vector<int> v;

    v.reserve(10);
    amortized_reserve(v, 1);
    BOOST_REQUIRE_EQUAL(v.capacity(), 10);
    BOOST_REQUIRE_EQUAL(v.size(), 0);

    v = {};
    amortized_reserve(v, 1);
    BOOST_REQUIRE_EQUAL(v.capacity(), 1);
    BOOST_REQUIRE_EQUAL(v.size(), 0);

    v = {};
    amortized_reserve(v, 1);
    BOOST_REQUIRE_EQUAL(v.capacity(), 1);
    amortized_reserve(v, 2);
    BOOST_REQUIRE_EQUAL(v.capacity(), 2);
    amortized_reserve(v, 3);
    BOOST_REQUIRE_EQUAL(v.capacity(), 4);
    amortized_reserve(v, 4);
    BOOST_REQUIRE_EQUAL(v.capacity(), 4);
    amortized_reserve(v, 5);
    BOOST_REQUIRE_EQUAL(v.capacity(), 8);
    amortized_reserve(v, 6);
    BOOST_REQUIRE_EQUAL(v.capacity(), 8);
    amortized_reserve(v, 7);
    BOOST_REQUIRE_EQUAL(v.capacity(), 8);
    amortized_reserve(v, 7);
    BOOST_REQUIRE_EQUAL(v.capacity(), 8);
    amortized_reserve(v, 1);
    BOOST_REQUIRE_EQUAL(v.capacity(), 8);
}

struct push_back_item {
    std::unique_ptr<int> p;
    push_back_item() = default;
    push_back_item(int v) : p(std::make_unique<int>(v)) {}
    // Note: the copy constructor adds 1 to the copied-from value
    // so it can be checked by test, in constrast to the move constructor.
    push_back_item(const push_back_item& x) : push_back_item(x.value() + 1) {}
    push_back_item(push_back_item&& x) noexcept : p(std::exchange(x.p, nullptr)) {}

    int value() const noexcept { return *p; }
};

template <class VectorType>
static void do_test_push_back_using_existing_element(std::function<void (VectorType&, const push_back_item&)> do_push_back, size_t count = 1000) {
    VectorType v;
    v.push_back(0);
    for (size_t i = 0; i < count; i++) {
        do_push_back(v, v.back());
    }
    for (size_t i = 0; i < count; i++) {
        BOOST_REQUIRE_EQUAL(v[i].value(), i);
    }
}

// Reproducer for https://github.com/scylladb/scylladb/issues/18072
// Test that we can push or emplace_back that copies another element
// that exists in the chunked_vector by reference.
// When reallocation occurs, the vector implementation must
// make sure that the new element is constructed first, before
// the reference to the existing element is invalidated.
// See also https://lists.isocpp.org/std-proposals/2024/03/9467.php
BOOST_AUTO_TEST_CASE(test_push_back_using_existing_element) {
    do_test_push_back_using_existing_element<std::vector<push_back_item>>([] (std::vector<push_back_item>& v, const push_back_item& x) { v.push_back(x); });
    do_test_push_back_using_existing_element<std::vector<push_back_item>>([] (std::vector<push_back_item>& v, const push_back_item& x) { v.emplace_back(x); });

    // Choose `max_contiguous_allocation` to exercise all cases in chunked_vector::reserve_and_emplace_back:
    // - Initial allocation (based on chunked_vector::min_chunk_capacity())
    // - Then the chunk is doubled, until it reaches half the max_chunk_size
    // - Then the chunk is reallocated to the max_chunk_size
    // - From then on, new chunks are allocated using max_chunk_size
    constexpr size_t max_contiguous_allocation = 4 * utils::chunked_vector<push_back_item>::min_chunk_capacity() * sizeof(push_back_item);
    using chunked_vector_type = utils::chunked_vector<push_back_item, max_contiguous_allocation>;

    do_test_push_back_using_existing_element<chunked_vector_type>([] (chunked_vector_type& v, const push_back_item& x) { v.push_back(x); },
            chunked_vector_type::max_chunk_capacity() + 2);
    do_test_push_back_using_existing_element<chunked_vector_type>([] (chunked_vector_type& v, const push_back_item& x) { v.emplace_back(x); },
            chunked_vector_type::max_chunk_capacity() + 2);
}

BOOST_AUTO_TEST_CASE(tests_insertion_exception_safety) {
    constexpr size_t chunk_size = 512;
    using chunked_vector = utils::chunked_vector<exception_safe_class, chunk_size>;
    constexpr size_t max_chunk_capacity = chunked_vector::max_chunk_capacity();

    // FIXME: convert to seastar test infstrature and use test::random
    // for reproducibility
    std::random_device r;
    auto seed = r();
    BOOST_TEST_MESSAGE(fmt::format("random-seed={}", seed));
    auto rand = std::default_random_engine(seed);
    auto size_dist = std::uniform_int_distribution<size_t>(1, 4 * max_chunk_capacity);

    auto checker = exception_safety_checker();
    auto count = size_dist(rand);
    BOOST_TEST_MESSAGE(fmt::format("count={}", count));
    checker.set_countdown(count - 1);
    try {
        chunked_vector v;
        for (size_t i = 0; i < count; i++) {
            v.emplace_back(checker);
        }
        BOOST_REQUIRE(false);
    } catch (...) {
        BOOST_REQUIRE_EQUAL(checker.live_objects(), 0);
    }
}

BOOST_AUTO_TEST_CASE(tests_insertion_exception_safety_with_reserve) {
    constexpr size_t chunk_size = 512;
    using chunked_vector = utils::chunked_vector<exception_safe_class, chunk_size>;
    constexpr size_t max_chunk_capacity = chunked_vector::max_chunk_capacity();

    // FIXME: convert to seastar test infstrature and use test::random
    // for reproducibility
    std::random_device r;
    auto seed = r();
    BOOST_TEST_MESSAGE(fmt::format("random-seed={}", seed));
    auto rand = std::default_random_engine(seed);
    auto size_dist = std::uniform_int_distribution<size_t>(1, 4 * max_chunk_capacity);
    auto count = size_dist(rand);
    BOOST_TEST_MESSAGE(fmt::format("count={}", count));
    auto checker = exception_safety_checker();
    checker.set_countdown(count - 1);
    try {
        chunked_vector v;
        auto reserve_count = size_dist(rand);
        BOOST_TEST_MESSAGE(fmt::format("reserve_count={}", reserve_count));
        v.reserve(reserve_count);
        for (size_t i = 0; i < count; i++) {
            v.emplace_back(checker);
        }
        BOOST_REQUIRE(false);
    } catch (...) {
        BOOST_REQUIRE_EQUAL(checker.live_objects(), 0);
    }
}

// Reproduces https://github.com/scylladb/scylladb/issues/18635
BOOST_AUTO_TEST_CASE(tests_fill_constructor_exception_safety) {
    constexpr size_t chunk_size = 512;
    using chunked_vector = utils::chunked_vector<exception_safe_class, chunk_size>;
    constexpr size_t max_chunk_capacity = chunked_vector::max_chunk_capacity();

    // FIXME: convert to seastar test infstrature and use test::random
    // for reproducibility
    std::random_device r;
    auto seed = r();
    BOOST_TEST_MESSAGE(fmt::format("random-seed={}", seed));
    auto rand = std::default_random_engine(seed);
    auto size_dist = std::uniform_int_distribution<size_t>(1, 4 * max_chunk_capacity);
    auto count = size_dist(rand);
    BOOST_TEST_MESSAGE(fmt::format("count={}", count));
    auto checker = exception_safety_checker();
    auto filler = std::optional<exception_safe_class>(checker);
    checker.set_countdown(count - 1);
    try {
        chunked_vector v(count, *filler);
        BOOST_REQUIRE(false);
    } catch (...) {
        filler.reset();
        BOOST_REQUIRE_EQUAL(checker.live_objects(), 0);
    }
}

BOOST_AUTO_TEST_CASE(tests_copy_constructor_exception_safety) {
    constexpr size_t chunk_size = 512;
    using chunked_vector = utils::chunked_vector<exception_safe_class, chunk_size>;
    constexpr size_t max_chunk_capacity = chunked_vector::max_chunk_capacity();

    // FIXME: convert to seastar test infstrature and use test::random
    // for reproducibility
    std::random_device r;
    auto seed = r();
    BOOST_TEST_MESSAGE(fmt::format("random-seed={}", seed));
    auto rand = std::default_random_engine(seed);
    auto size_dist = std::uniform_int_distribution<size_t>(1, 4 * max_chunk_capacity);
    auto count = size_dist(rand);
    BOOST_TEST_MESSAGE(fmt::format("count={}", count));
    auto checker = exception_safety_checker();
    chunked_vector src(count, exception_safe_class(checker));

    checker.set_countdown(count - 1);
    try {
        chunked_vector v(src);
        BOOST_REQUIRE(false);
    } catch (...) {
        src.clear();
        BOOST_REQUIRE_EQUAL(checker.live_objects(), 0);
    }
}

BOOST_AUTO_TEST_CASE(test_initializer_list_ctor) {
    using value_t = std::variant<int, double, std::string>;
    constexpr size_t chunk_size = 2;
    auto vec = utils::chunked_vector<value_t, chunk_size>({1, "two", 3.0});
    auto expected = std::vector<value_t>({1, "two", 3.0});
    BOOST_REQUIRE_EQUAL(vec.size(), expected.size());
    auto vit = vec.begin();
    for (auto it = expected.begin(); it != expected.end(); ++it, ++vit) {
        BOOST_REQUIRE(*it == *vit);
    }
    BOOST_REQUIRE(vit == vec.end());
}


BOOST_AUTO_TEST_CASE(test_range_ctor) {
    auto range = std::views::iota(0, 12345);
    auto vec = range | std::ranges::to<utils::chunked_vector<int, 512>>();
    BOOST_REQUIRE(std::ranges::equal(range, vec));
}

// Like the standard containers' container-compatible-range, the from_range
// constructor is constrained on the range's reference type, not its value type,
// so that a range of lvalue move-only elements is rejected by overload
// resolution instead of failing to compile inside the constructor body.
using unique_ptr_vector = utils::chunked_vector<std::unique_ptr<int>, 512>;
static_assert(!std::constructible_from<unique_ptr_vector, std::from_range_t, std::vector<std::unique_ptr<int>>&>);
static_assert(std::constructible_from<unique_ptr_vector, std::from_range_t,
        std::ranges::as_rvalue_view<std::ranges::owning_view<std::vector<std::unique_ptr<int>>>>>);

static std::generator<std::unique_ptr<int>> generate_unique_ptrs(int n) {
    for (int i = 0; i < n; ++i) {
        co_yield std::make_unique<int>(i);
    }
}

BOOST_AUTO_TEST_CASE(test_from_range_moves_elements) {
    std::vector<std::unique_ptr<int>> source;
    for (int i = 0; i < 10; ++i) {
        source.push_back(std::make_unique<int>(i));
    }
    // Forward range
    auto from_forward = std::move(source) | std::views::as_rvalue | std::ranges::to<unique_ptr_vector>();
    // Input range
    auto from_input = generate_unique_ptrs(10) | std::ranges::to<unique_ptr_vector>();
    BOOST_REQUIRE_EQUAL(from_forward.size(), 10);
    BOOST_REQUIRE_EQUAL(from_input.size(), 10);
    for (int i = 0; i < 10; ++i) {
        BOOST_REQUIRE_EQUAL(*from_forward[i], i);
        BOOST_REQUIRE_EQUAL(*from_input[i], i);
    }
}

BOOST_AUTO_TEST_CASE(test_value_default_init_ctor) {
    int n = 17;
    auto vec = utils::chunked_vector<std::string, 8>(n);
    BOOST_REQUIRE_EQUAL(vec.size(), n);
    for (auto it = vec.begin(); it != vec.end(); ++it) {
        BOOST_REQUIRE(it->empty());
    }
}

BOOST_AUTO_TEST_CASE(test_value_init_ctor) {
    double v = 3.14;
    int n = 17;
    auto vec = utils::chunked_vector<double, 8>(n, v);
    BOOST_REQUIRE_EQUAL(vec.size(), n);
    for (auto it = vec.begin(); it != vec.end(); ++it) {
        BOOST_REQUIRE_EQUAL(*it, v);
    }
}

BOOST_AUTO_TEST_CASE(test_insert_single) {
    auto vec = utils::chunked_vector<int, 8>();
    auto r1 = vec.insert(vec.begin(), 1);
    BOOST_REQUIRE_EQUAL(vec.size(), 1);
    BOOST_REQUIRE_EQUAL(r1 - std::begin(vec), 0);
    BOOST_REQUIRE_EQUAL(vec[0], 1);
    auto r2 = vec.insert(vec.begin(), 2);
    BOOST_REQUIRE_EQUAL(vec.size(), 2);
    BOOST_REQUIRE_EQUAL(r2 - std::begin(vec), 0);
    BOOST_REQUIRE_EQUAL(vec[0], 2);
    BOOST_REQUIRE_EQUAL(vec[1], 1);
    auto r3 = vec.insert(vec.end(), 3);
    BOOST_REQUIRE_EQUAL(vec.size(), 3);
    BOOST_REQUIRE_EQUAL(r3 - std::begin(vec), 2);
    BOOST_REQUIRE_EQUAL(vec[0], 2);
    BOOST_REQUIRE_EQUAL(vec[1], 1);
    BOOST_REQUIRE_EQUAL(vec[2], 3);
    auto r4 = vec.insert(vec.end() - 2, 4);
    BOOST_REQUIRE_EQUAL(vec.size(), 4);
    BOOST_REQUIRE_EQUAL(r4 - std::begin(vec), 1);
    BOOST_REQUIRE_EQUAL(vec[0], 2);
    BOOST_REQUIRE_EQUAL(vec[1], 4);
    BOOST_REQUIRE_EQUAL(vec[2], 1);
    BOOST_REQUIRE_EQUAL(vec[3], 3);
    auto r5 = vec.emplace(vec.end() - 2, 6);
    BOOST_REQUIRE_EQUAL(vec.size(), 5);
    BOOST_REQUIRE_EQUAL(r5 - std::begin(vec), 2);
    BOOST_REQUIRE_EQUAL(vec[0], 2);
    BOOST_REQUIRE_EQUAL(vec[1], 4);
    BOOST_REQUIRE_EQUAL(vec[2], 6);
    BOOST_REQUIRE_EQUAL(vec[3], 1);
    BOOST_REQUIRE_EQUAL(vec[4], 3);
}

BOOST_AUTO_TEST_CASE(test_erase_single) {
    auto vec = utils::chunked_vector<int, 8>();
    vec.push_back(1);
    vec.push_back(2);
    vec.push_back(3);
    vec.push_back(4);
    BOOST_REQUIRE_EQUAL(vec.size(), 4);
    auto r1 = vec.erase(vec.begin());
    BOOST_REQUIRE_EQUAL(vec.size(), 3);
    BOOST_REQUIRE_EQUAL(r1 - std::begin(vec), 0);
    BOOST_REQUIRE_EQUAL(vec[0], 2);
    BOOST_REQUIRE_EQUAL(vec[1], 3);
    BOOST_REQUIRE_EQUAL(vec[2], 4);
    auto r2 = vec.erase(vec.begin() + 1);
    BOOST_REQUIRE_EQUAL(vec.size(), 2);
    BOOST_REQUIRE_EQUAL(r2 - std::begin(vec), 1);
    BOOST_REQUIRE_EQUAL(vec[0], 2);
    BOOST_REQUIRE_EQUAL(vec[1], 4);
    vec.push_back(5);
    vec.push_back(6);
    vec.push_back(7);
    vec.push_back(8);
    auto r3 = vec.erase(vec.begin() + 1, vec.end() - 1);
    BOOST_REQUIRE_EQUAL(vec.size(), 2);
    BOOST_REQUIRE_EQUAL(r3 - std::begin(vec), 1);
    BOOST_REQUIRE_EQUAL(vec[0], 2);
    BOOST_REQUIRE_EQUAL(vec[1], 8);
}

BOOST_AUTO_TEST_CASE(test_insert_range) {
    auto vec = utils::chunked_vector<int, 8>();
    vec.push_back(1);
    vec.push_back(2);
    vec.push_back(3);
    vec.push_back(4);
    auto data = std::views::iota(8, 12);
    vec.insert(vec.begin() + 2, data.begin(), data.end());
    BOOST_REQUIRE(std::ranges::equal(vec, std::array{1, 2, 8, 9, 10, 11, 3, 4}));
}

BOOST_AUTO_TEST_CASE(test_swap) {
    auto v1 = utils::chunked_vector<int, 8>();
    auto v2 = utils::chunked_vector<int, 8>();

    v1.push_back(1);
    v2.push_back(2);
    v2.push_back(4);
    v1.swap(v2);
    BOOST_REQUIRE(std::ranges::equal(v1, std::array{2, 4}));
    BOOST_REQUIRE(std::ranges::equal(v2, std::array{1}));
}

// resize() value-initializes its elements, so unlike exception_safe_class the
// element type has to be default-constructible and can't be handed a checker.
static exception_safety_checker* resize_checker = nullptr;

class default_constructible_exception_safe_class {
public:
    default_constructible_exception_safe_class() {
        resize_checker->add_live_object();
    }
    default_constructible_exception_safe_class(const default_constructible_exception_safe_class&) {
        resize_checker->add_live_object();
    }
    default_constructible_exception_safe_class(default_constructible_exception_safe_class&&) noexcept {
        resize_checker->add_live_object_noexcept();
    }
    ~default_constructible_exception_safe_class() {
        resize_checker->del_live_object();
    }
};

// resize() constructs a whole chunk at a time, so cover growth that crosses
// chunk boundaries and growth starting mid-chunk, for a type that is neither
// trivially constructible nor trivially destructible.
BOOST_AUTO_TEST_CASE(test_resize_across_chunk_boundary) {
    constexpr size_t chunk_size = 512;
    using chunked_vector = utils::chunked_vector<std::string, chunk_size>;
    constexpr size_t max_chunk_capacity = chunked_vector::max_chunk_capacity();
    static_assert(max_chunk_capacity > 1);

    // Grow from empty, across several chunks, ending mid-chunk.
    chunked_vector v;
    v.resize(3 * max_chunk_capacity + max_chunk_capacity / 2);
    BOOST_REQUIRE_EQUAL(v.size(), 3 * max_chunk_capacity + max_chunk_capacity / 2);
    for (auto& s : v) {
        BOOST_REQUIRE(s.empty());
    }

    // Grow from a partial last chunk left by shrink_to_fit(), preserving the
    // existing elements.
    chunked_vector w;
    for (size_t i = 0; i < max_chunk_capacity + max_chunk_capacity / 2; ++i) {
        w.push_back(fmt::to_string(i));
    }
    w.shrink_to_fit();
    BOOST_REQUIRE_EQUAL(w.capacity(), w.size());
    const auto old_size = w.size();
    w.resize(4 * max_chunk_capacity);
    BOOST_REQUIRE_EQUAL(w.size(), 4 * max_chunk_capacity);
    for (size_t i = 0; i < old_size; ++i) {
        BOOST_REQUIRE_EQUAL(w[i], fmt::to_string(i));
    }
    for (size_t i = old_size; i < w.size(); ++i) {
        BOOST_REQUIRE(w[i].empty());
    }

    // Growing to the current size is a no-op, and growing to an exact chunk
    // multiple keeps the elements intact.
    w.resize(4 * max_chunk_capacity);
    BOOST_REQUIRE_EQUAL(w.size(), 4 * max_chunk_capacity);
    w.resize(5 * max_chunk_capacity);
    BOOST_REQUIRE_EQUAL(w.size(), 5 * max_chunk_capacity);
    for (size_t i = 0; i < old_size; ++i) {
        BOOST_REQUIRE_EQUAL(w[i], fmt::to_string(i));
    }
}

// The batched construction must value-initialize (not default-initialize) the
// new elements, including when the batch is memset-able.
BOOST_AUTO_TEST_CASE(test_resize_value_initializes) {
    constexpr size_t chunk_size = 1024;
    using chunked_vector = utils::chunked_vector<uint64_t, chunk_size>;
    constexpr size_t max_chunk_capacity = chunked_vector::max_chunk_capacity();

    chunked_vector v;
    // Dirty a chunk's worth of memory, then release it, so that a freshly
    // allocated chunk is likely to be served from the same non-zero memory.
    v.resize(max_chunk_capacity);
    for (auto& x : v) {
        x = ~uint64_t(0);
    }
    v.clear();

    v.push_back(~uint64_t(0));
    v.resize(2 * max_chunk_capacity + 1);
    BOOST_REQUIRE_EQUAL(v.size(), 2 * max_chunk_capacity + 1);
    BOOST_REQUIRE_EQUAL(v[0], ~uint64_t(0));
    for (size_t i = 1; i < v.size(); ++i) {
        BOOST_REQUIRE_EQUAL(v[i], uint64_t(0));
    }
}

BOOST_AUTO_TEST_CASE(tests_resize_exception_safety) {
    constexpr size_t chunk_size = 512;
    using chunked_vector = utils::chunked_vector<default_constructible_exception_safe_class, chunk_size>;
    constexpr size_t max_chunk_capacity = chunked_vector::max_chunk_capacity();
    static_assert(max_chunk_capacity > 1);

    auto checker = exception_safety_checker();
    resize_checker = &checker;
    {
        chunked_vector v;
        v.resize(max_chunk_capacity / 2);
        BOOST_REQUIRE_EQUAL(size_t(checker.live_objects()), v.size());

        // Throw while constructing the batch that fills the second chunk.
        checker.set_countdown(max_chunk_capacity);
        try {
            v.resize(4 * max_chunk_capacity);
            BOOST_REQUIRE(false);
        } catch (...) {
        }
        // The partially constructed batch is rolled back, so size() still
        // accounts for every live element.
        BOOST_REQUIRE_EQUAL(size_t(checker.live_objects()), v.size());
        BOOST_REQUIRE_LT(v.size(), 4 * max_chunk_capacity);
    }
    BOOST_REQUIRE(checker.ok());
    resize_checker = nullptr;
}

BOOST_AUTO_TEST_CASE(test_clone_partial) {
    constexpr size_t chunk_size = 512;
    using chunked_vector = utils::chunked_vector<uint64_t, chunk_size>;
    constexpr size_t c = chunked_vector::max_chunk_capacity();

    for (size_t size : {size_t(0), size_t(1), c - 1, c, c + 1, 2 * c, 3 * c + c / 2}) {
        chunked_vector src;
        for (size_t i = 0; i < size; ++i) {
            src.push_back(i);
        }

        chunked_vector v;
        size_t steps = 0;
        while (v.size() < src.size()) {
            auto prev_size = v.size();
            const bool done = v.clone_partial(src);
            ++steps;
            // It returns true only when nothing is left to copy
            BOOST_REQUIRE_EQUAL(done, v.size() == src.size());
            // Each step fills a single chunk, up to the end of src
            BOOST_REQUIRE_EQUAL(v.size(), std::min(prev_size + c, size));
            // and allocates only that chunk
            BOOST_REQUIRE_EQUAL(v.capacity(), v.size());
            BOOST_REQUIRE(std::equal(v.begin(), v.end(), src.begin()));
        }
        BOOST_REQUIRE_EQUAL(steps, (size + c - 1) / c);
        BOOST_REQUIRE(v == src);

        // Nothing to do when there is nothing more to copy
        BOOST_REQUIRE(v.clone_partial(src));
        BOOST_REQUIRE(v == src);
        BOOST_REQUIRE_EQUAL(v.capacity(), size);
        v.push_back(size);
        BOOST_REQUIRE(v.clone_partial(src));
        BOOST_REQUIRE_EQUAL(v.size(), size + 1);
        BOOST_REQUIRE_EQUAL(v.back(), size);
    }
}

BOOST_AUTO_TEST_CASE(test_clone_partial_into_non_empty_vector) {
    constexpr size_t chunk_size = 512;
    using chunked_vector = utils::chunked_vector<uint64_t, chunk_size>;
    constexpr size_t c = chunked_vector::max_chunk_capacity();
    constexpr size_t size = 3 * c + c / 2;

    chunked_vector src;
    for (size_t i = 0; i < size; ++i) {
        src.push_back(i);
    }

    // Start in the middle of a chunk, without and with spare capacity,
    // and on a chunk boundary.
    for (size_t prefix : {size_t(1), c / 2, c - 1, c, c + 1, size - 1}) {
        for (bool reserve : {false, true}) {
            chunked_vector v(src.begin(), src.begin() + prefix);
            if (reserve) {
                v.reserve(size + c);
            }
            v.clone_partial(src);
            // Copies up to the end of the chunk
            BOOST_REQUIRE_EQUAL(v.size(), std::min((prefix / c + 1) * c, size));
            while (!v.clone_partial(src)) {
            }
            BOOST_REQUIRE(v == src);
        }
    }
}

BOOST_AUTO_TEST_CASE(tests_clone_partial_exception_safety) {
    constexpr size_t chunk_size = 512;
    using chunked_vector = utils::chunked_vector<exception_safe_class, chunk_size>;
    constexpr size_t c = chunked_vector::max_chunk_capacity();
    constexpr size_t size = 3 * c + c / 2;

    auto checker = exception_safety_checker();
    {
        chunked_vector src(size, exception_safe_class(checker));
        BOOST_REQUIRE_EQUAL(size_t(checker.live_objects()), size);

        // Fail on the first element, in the middle of a chunk,
        // on chunk boundaries, and on the last element.
        for (size_t fail_at : {size_t(0), c / 2, c - 1, c, c + 1, 2 * c, size - 1}) {
            chunked_vector v;
            checker.set_countdown(fail_at);
            try {
                while (v.size() < src.size()) {
                    v.clone_partial(src);
                }
                BOOST_REQUIRE(false);
            } catch (...) {
            }
            // The failed step is rolled back, so the vector holds
            // the whole chunks that were copied before it.
            BOOST_REQUIRE_EQUAL(v.size(), fail_at / c * c);
            BOOST_REQUIRE_EQUAL(size_t(checker.live_objects()), size + v.size());

            // The copy can be resumed
            while (v.size() < src.size()) {
                v.clone_partial(src);
            }
            BOOST_REQUIRE_EQUAL(size_t(checker.live_objects()), 2 * size);
        }
        BOOST_REQUIRE_EQUAL(size_t(checker.live_objects()), size);
    }
    BOOST_REQUIRE(checker.ok());
}

BOOST_AUTO_TEST_CASE(test_clear_partial) {
    constexpr size_t chunk_size = 512;
    using chunked_vector = utils::chunked_vector<exception_safe_class, chunk_size>;
    constexpr size_t c = chunked_vector::max_chunk_capacity();

    auto checker = exception_safety_checker();
    for (size_t size : {size_t(0), size_t(1), c - 1, c, c + 1, 3 * c + c / 2}) {
        // Without and with chunks that are reserved beyond the vector size
        for (size_t reserved_chunks : {size_t(0), size_t(3)}) {
            chunked_vector v;
            v.reserve(size + reserved_chunks * c);
            for (size_t i = 0; i < size; ++i) {
                v.emplace_back(checker);
            }
            const auto capacity = v.capacity();
            size_t steps = 0;
            while (v.capacity()) {
                const auto prev_capacity = v.capacity();
                const bool done = v.clear_partial();
                ++steps;
                // It returns true only when no chunks are left
                BOOST_REQUIRE_EQUAL(done, v.capacity() == 0);
                // Each step frees a single chunk, the last one
                const auto expected_capacity = (prev_capacity - 1) / c * c;
                BOOST_REQUIRE_EQUAL(v.capacity(), expected_capacity);
                // and destroys only the elements that were in it
                BOOST_REQUIRE_EQUAL(v.size(), std::min(size, expected_capacity));
                BOOST_REQUIRE_EQUAL(size_t(checker.live_objects()), v.size());
            }
            BOOST_REQUIRE_EQUAL(steps, (capacity + c - 1) / c);
            BOOST_REQUIRE(v.empty());
            BOOST_REQUIRE_EQUAL(v.external_memory_usage(), 0);

            // Nothing to do when there is no capacity
            BOOST_REQUIRE(v.clear_partial());
            BOOST_REQUIRE(v.empty());
            BOOST_REQUIRE_EQUAL(v.capacity(), 0);

            // The vector can be reused
            for (size_t i = 0; i < size; ++i) {
                v.emplace_back(checker);
            }
            BOOST_REQUIRE_EQUAL(v.size(), size);
            BOOST_REQUIRE_EQUAL(size_t(checker.live_objects()), size);
        }
        BOOST_REQUIRE(checker.ok());
    }
}
