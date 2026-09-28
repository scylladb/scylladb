/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "utils/assert.hh"
#include <seastar/core/bitset-iter.hh>
#include "seastarx.hh"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <optional>
#include <ranges>
#include <stdexcept>
#include <type_traits>
#include <limits>
#include <bitset>

/**
 *
 * Allows to take full advantage of compile-time information when operating
 * on a set of enum values.
 *
 * Examples:
 *
 *   enum class x { A, B, C };
 *   using my_enum = super_enum<x, x::A, x::B, x::C>;
 *   using my_enumset = enum_set<my_enum>;
 *
 *   static_assert(my_enumset::frozen<x::A, x::B>::contains<x::A>(), "it should...");
 *
 *   SCYLLA_ASSERT(my_enumset::frozen<x::A, x::B>::contains(my_enumset::prepare<x::A>()));
 *
 *   SCYLLA_ASSERT(my_enumset::frozen<x::A, x::B>::contains(x::A));
 *
 */


template<typename EnumType, EnumType... Items>
struct super_enum {
    using enum_type = EnumType;

    template<enum_type... values>
    struct max {
        static constexpr enum_type max_of(enum_type a, enum_type b) {
            return a > b ? a : b;
        }

        template<enum_type first, enum_type second, enum_type... rest>
        static constexpr enum_type get() {
            return max_of(first, get<second, rest...>());
        }

        template<enum_type first>
        static constexpr enum_type get() { return first; }

        static constexpr enum_type value = get<values...>();
    };

    template<enum_type... values>
    struct min {
        static constexpr enum_type min_of(enum_type a, enum_type b) {
            return a < b ? a : b;
        }

        template<enum_type first, enum_type second, enum_type... rest>
        static constexpr enum_type get() {
            return min_of(first, get<second, rest...>());
        }

        template<enum_type first>
        static constexpr enum_type get() { return first; }

        static constexpr enum_type value = get<values...>();
    };

    using sequence_type = typename std::underlying_type<enum_type>::type;

    template <enum_type first, enum_type... rest>
    struct valid_sequence {
        static constexpr bool apply(sequence_type v) noexcept {
            return (v == static_cast<sequence_type>(first)) || valid_sequence<rest...>::apply(v);
        }
    };

    template <enum_type first>
    struct valid_sequence<first> {
        static constexpr bool apply(sequence_type v) noexcept {
            return v == static_cast<sequence_type>(first);
        }
    };

    static constexpr bool is_valid_sequence(sequence_type v) noexcept {
        return valid_sequence<Items...>::apply(v);
    }

    template<enum_type Elem>
    static constexpr sequence_type sequence_for() {
        return static_cast<sequence_type>(Elem);
    }

    static sequence_type sequence_for(enum_type elem) {
        return static_cast<sequence_type>(elem);
    }

    static constexpr sequence_type max_sequence = sequence_for<max<Items...>::value>();
    static constexpr sequence_type min_sequence = sequence_for<min<Items...>::value>();

    static_assert(min_sequence >= 0, "negative enum values unsupported");
};

class bad_enum_set_mask : public std::invalid_argument {
public:
    bad_enum_set_mask() : std::invalid_argument("Bit mask contains invalid enumeration indices.") {
    }
};

template<typename Enum>
class enum_set : public std::ranges::view_interface<enum_set<Enum>> {
private:
    // The number of bits needed to represent all the enumeration values.
    static constexpr size_t required_bit_count = size_t(Enum::max_sequence) + 1;

    // The widest mask we are able to accept in from_mask(), and the widest
    // mask type we can possibly use for storage.
    using widest_mask_type = uint64_t;
    static constexpr int widest_mask_digits = std::numeric_limits<widest_mask_type>::digits;

    static_assert(required_bit_count <= widest_mask_digits, "too many enumeration values for a mask");

    // The smallest unsigned integer type which can hold all the enumeration values.
    using smallest_sufficient_mask_type =
            std::conditional_t<required_bit_count <= 8, uint8_t,
            std::conditional_t<required_bit_count <= 16, uint16_t,
            std::conditional_t<required_bit_count <= 32, uint32_t, uint64_t>>>;

public:
    using mask_type = smallest_sufficient_mask_type;
    using enum_type = typename Enum::enum_type;

private:
    static constexpr int mask_digits = std::numeric_limits<mask_type>::digits;
    using mask_iterator = seastar::bitsets::set_iterator<mask_digits>;

    mask_type _mask;
    constexpr enum_set(mask_type mask) : _mask(mask) {}

    template<enum_type Elem>
    static constexpr unsigned shift_for() {
        return Enum::template sequence_for<Elem>();
    }

public:
    // Iterates over the enumeration values contained in the set. It holds
    // a copy of the mask, so it remains valid after the set is destroyed.
    class iterator {
        mask_iterator _iter;
    public:
        using iterator_category = std::input_iterator_tag;
        using iterator_concept = std::forward_iterator_tag;
        using value_type = enum_type;
        using difference_type = std::ptrdiff_t;

        iterator() = default;
        explicit iterator(mask_iterator iter) : _iter(std::move(iter)) {}

        enum_type operator*() const {
            return enum_type(*_iter);
        }

        iterator& operator++() {
            ++_iter;
            return *this;
        }

        iterator operator++(int) {
            auto ret = *this;
            ++_iter;
            return ret;
        }

        bool operator==(const iterator&) const = default;
    };
    static_assert(std::forward_iterator<iterator>);

    constexpr enum_set() : _mask(0) {}

    /**
     * \throws \ref bad_enum_set_mask
     */
    static constexpr enum_set from_mask(widest_mask_type mask) {
        const auto bit_range = seastar::bitsets::for_each_set(std::bitset<widest_mask_digits>(mask));

        if (!std::all_of(bit_range.begin(), bit_range.end(), &Enum::is_valid_sequence)) {
            throw bad_enum_set_mask();
        }

        return enum_set(static_cast<mask_type>(mask));
    }

    static constexpr mask_type full_mask() {
        const auto all_bits_set = std::numeric_limits<widest_mask_type>::max();
        return static_cast<mask_type>(required_bit_count == widest_mask_digits
                ? all_bits_set
                : ~(all_bits_set << required_bit_count));
    }

    static constexpr enum_set full() {
        return enum_set(full_mask());
    }

    static inline mask_type mask_for(enum_type e) {
        return static_cast<mask_type>(mask_type(1) << Enum::sequence_for(e));
    }

    template<enum_type Elem>
    static constexpr mask_type mask_for() {
        return static_cast<mask_type>(mask_type(1) << shift_for<Elem>());
    }

    struct prepared {
        mask_type mask;
        bool operator==(const prepared& o) const {
            return mask == o.mask;
        }
    };

    static prepared prepare(enum_type e) {
        return {mask_for(e)};
    }

    template<enum_type e>
    static constexpr prepared prepare() {
        return {mask_for<e>()};
    }

    static_assert(std::numeric_limits<mask_type>::max() >= (widest_mask_type(1) << Enum::max_sequence), "mask type too small");

    template<enum_type e>
    constexpr bool contains() const {
        return bool(_mask & mask_for<e>());
    }

    bool contains(enum_type e) const {
        return bool(_mask & mask_for(e));
    }

    constexpr bool intersects(const enum_set& other) const {
        return bool(_mask & other._mask);
    }

    template<enum_type e>
    void remove() {
        _mask &= static_cast<mask_type>(~mask_for<e>());
    }

    void remove(enum_type e) {
        _mask &= static_cast<mask_type>(~mask_for(e));
    }

    template<enum_type e>
    void set() {
        _mask |= mask_for<e>();
    }

    template<enum_type e>
    void set_if(bool condition) {
        _mask |= static_cast<mask_type>(mask_type(condition) << shift_for<e>());
    }

    void set(enum_type e) {
        _mask |= mask_for(e);
    }

    template<enum_type e>
    void toggle() {
        _mask ^= mask_for<e>();
    }

    void toggle(enum_type e) {
        _mask ^= mask_for(e);
    }

    void add(const enum_set& other) {
        _mask |= other._mask;
    }

    explicit operator bool() const {
        return bool(_mask);
    }

    constexpr mask_type mask() const {
        return _mask;
    }

    iterator begin() const {
        return iterator(mask_iterator(_mask));
    }

    iterator end() const {
        return iterator(mask_iterator(0));
    }

    template<enum_type... items>
    struct frozen {
        template<enum_type first>
        static constexpr mask_type make_mask() {
            return mask_for<first>();
        }

        static constexpr mask_type make_mask() {
            return 0;
        }

        template<enum_type first, enum_type second, enum_type... rest>
        static constexpr mask_type make_mask() {
            return static_cast<mask_type>(mask_for<first>() | make_mask<second, rest...>());
        }

        static constexpr mask_type mask = make_mask<items...>();

        template<enum_type Elem>
        static constexpr bool contains() {
            return bool(mask & mask_for<Elem>());
        }

        static bool contains(enum_type e) {
            return bool(mask & mask_for(e));
        }

        static bool contains(prepared e) {
            return bool(mask & e.mask);
        }

        static constexpr enum_set<Enum> unfreeze() {
            return enum_set<Enum>(mask);
        }
    };

    template<enum_type... items>
    static constexpr enum_set<Enum> of() {
        return frozen<items...>::unfreeze();
    }
};

// enum_set's iterators hold a copy of the mask, so they don't dangle when the set does.
template<typename Enum>
inline constexpr bool std::ranges::enable_borrowed_range<enum_set<Enum>> = true;
