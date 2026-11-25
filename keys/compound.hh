/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "types/types.hh"
#include <algorithm>
#include <vector>
#include <span>
#include <ranges>
#include "utils/assert.hh"
#include "utils/serialization.hh"
#include "exceptions/exceptions.hh"
#include <seastar/util/backtrace.hh>
#include <seastar/core/byteorder.hh>
#include <optional>

enum class allow_prefixes { no, yes };

template<allow_prefixes AllowPrefixes = allow_prefixes::no>
class compound_type final {
private:
    const std::vector<data_type> _types;
    const bool _byte_order_equal;
    const bool _byte_order_comparable;
    const bool _is_reversed;
public:
    static constexpr bool is_prefixable = AllowPrefixes == allow_prefixes::yes;
    using prefix_type = compound_type<allow_prefixes::yes>;
    using value_type = std::vector<bytes>;
    using size_type = uint16_t;

    compound_type(std::vector<data_type> types)
        : _types(std::move(types))
        , _byte_order_equal(std::all_of(_types.begin(), _types.end(), [] (const auto& t) {
                return t->is_byte_order_equal();
            }))
        , _byte_order_comparable(false)
        , _is_reversed(_types.size() == 1 && _types[0]->is_reversed())
    { }

    compound_type(compound_type&&) = default;

    auto const& types() const {
        return _types;
    }

    bool is_singular() const {
        return _types.size() == 1;
    }

    prefix_type as_prefix() {
        return prefix_type(_types);
    }
private:
    /*
     * Format:
     *   <len(value1)><value1><len(value2)><value2>...<len(value_n)><value_n>
     *
     */
    // out is a writer which managed_bytes::build() passes to its callback.
    template<typename RangeOfSerializedComponents, typename Out>
    static void serialize_value(RangeOfSerializedComponents&& values, Out& out) {
        for (auto&& val : values) {
            using val_type = std::remove_cvref_t<decltype(val)>;
            if constexpr (FragmentedView<val_type>) {
                SCYLLA_ASSERT(val.size_bytes() <= std::numeric_limits<size_type>::max());
                write<size_type>(out, size_type(val.size_bytes()));
                write_fragmented(out, val);
            } else if constexpr (std::same_as<val_type, managed_bytes>) {
                SCYLLA_ASSERT(val.size() <= std::numeric_limits<size_type>::max());
                write<size_type>(out, size_type(val.size()));
                write_fragmented(out, managed_bytes_view(val));
            } else {
                SCYLLA_ASSERT(val.size() <= std::numeric_limits<size_type>::max());
                write<size_type>(out, size_type(val.size()));
                write_fragmented(out, single_fragmented_view(val));
            }
        }
    }
    template <typename RangeOfSerializedComponents>
    static size_t serialized_size(RangeOfSerializedComponents&& values) {
        size_t len = 0;
        for (auto&& val : values) {
            using val_type = std::remove_cvref_t<decltype(val)>;
            if constexpr (FragmentedView<val_type>) {
                len += sizeof(size_type) + val.size_bytes();
            } else {
                len += sizeof(size_type) + val.size();
            }
        }
        return len;
    }
public:
    managed_bytes serialize_single(const managed_bytes& v) const {
        return serialize_value(std::ranges::subrange(&v, 1+&v));
    }
    managed_bytes serialize_single(const bytes& v) const {
        return serialize_value(std::ranges::subrange(&v, 1+&v));
    }
    template<typename RangeOfSerializedComponents>
    static managed_bytes serialize_value(RangeOfSerializedComponents&& values) {
        auto size = serialized_size(values);
        if (size > std::numeric_limits<size_type>::max()) {
            // Matches Cassandra's wording so CQL-level compatibility tests
            // (and client-visible error messages) line up.
            // Issues #10366 (SELECT) and #12247 (INSERT) both require a
            // clean InvalidRequest here rather than a generic server error.
            throw exceptions::invalid_request_exception(format("Key length of {:d} is longer than maximum of {:d}",
                    size, std::numeric_limits<size_type>::max()));
        }
        return managed_bytes::build(size, [&] (auto& out) {
            serialize_value(values, out);
        });
    }
    template<typename T>
    static managed_bytes serialize_value(std::initializer_list<T> values) {
        return serialize_value(std::span(values));
    }
    managed_bytes serialize_optionals(std::span<const bytes_opt> values) const {
        return serialize_value(values | std::views::transform([] (const bytes_opt& bo) -> bytes_view {
            if (!bo) {
                throw std::logic_error("attempted to create key component from empty optional");
            }
            return *bo;
        }));
    }
    managed_bytes serialize_optionals(std::span<const managed_bytes_opt> values) const {
        return serialize_value(values | std::views::transform([] (const managed_bytes_opt& bo) -> managed_bytes_view {
            if (!bo) {
                throw std::logic_error("attempted to create key component from empty optional");
            }
            return managed_bytes_view(*bo);
        }));
    }
    managed_bytes serialize_value_deep(const std::vector<data_value>& values) const {
        // TODO: Optimize
        std::vector<bytes> partial;
        partial.reserve(values.size());
        auto i = _types.begin();
        for (auto&& component : values) {
            SCYLLA_ASSERT(i != _types.end());
            partial.push_back((*i++)->decompose(component));
        }
        return serialize_value(partial);
    }
    managed_bytes decompose_value(const value_type& values) const {
        return serialize_value(values);
    }
    class iterator {
    public:
        using iterator_category = std::forward_iterator_tag;
        using iterator_concept = std::forward_iterator_tag;
        using value_type = const managed_bytes_view;
        using difference_type = std::ptrdiff_t;
    private:
        managed_bytes_view _v;
        managed_bytes_view _current;
        size_t _remaining = 0;
    private:
        void read_current() {
            _remaining = _v.size_bytes();
            size_type len;
            {
                if (_v.empty()) {
                    return;
                }
                len = read_simple<size_type>(_v);
                if (_v.size() < len) {
                    throw_with_backtrace<marshal_exception>(format("compound_type iterator - not enough bytes, expected {:d}, got {:d}", len, _v.size()));
                }
            }
            _current = _v.prefix(len);
            _v.remove_prefix(_current.size_bytes());
        }
    public:
        struct end_iterator_tag {};
        iterator(const managed_bytes_view& v) : _v(v.copy_by_fields()) {
            read_current();
        }
        iterator(end_iterator_tag, const managed_bytes_view& v) : _v() {}
        iterator() {}
        iterator& operator++() {
            read_current();
            return *this;
        }
        iterator operator++(int) {
            iterator i(*this);
            ++(*this);
            return i;
        }
        value_type operator*() const { return _current; }
        // Refers to the current component, which changes when the iterator advances.
        const managed_bytes_view& current() const noexcept { return _current; }
        bool operator==(const iterator& i) const { return _remaining == i._remaining; }
    };
    static iterator begin(const managed_bytes_view& v) {
        return iterator(v);
    }
    static iterator end(const managed_bytes_view& v) {
        return iterator(typename iterator::end_iterator_tag(), v);
    }
    static std::ranges::subrange<iterator> components(const managed_bytes_view& v) {
        return std::ranges::subrange(begin(v), end(v));
    }
    // Returns whether the first component of the representation v is empty.
    static bool first_component_empty(const managed_bytes_view& v) {
        bytes_view frag = v.current_fragment();
        if (frag.size() >= sizeof(size_type) && frag.size() == v.size_bytes()) [[likely]] {
            return seastar::read_be<size_type>(reinterpret_cast<const char*>(frag.data())) == 0;
        }
        return (*begin(v)).empty();
    }
    // Returns the only component of the representation v, if v holds a single component
    // and its bytes are contiguous.
    static std::optional<bytes_view> single_contiguous_component(const managed_bytes_view& v) noexcept {
        bytes_view frag = v.current_fragment();
        if (frag.size() == v.size_bytes() && frag.size() >= sizeof(size_type)
                && seastar::read_be<size_type>(reinterpret_cast<const char*>(frag.data())) == frag.size() - sizeof(size_type)) [[likely]] {
            return frag.substr(sizeof(size_type));
        }
        return std::nullopt;
    }
    value_type deserialize_value(const managed_bytes_view& v) const {
        std::vector<bytes> result;
        result.reserve(_types.size());
        std::transform(begin(v), end(v), std::back_inserter(result), [] (auto&& v) {
            return to_bytes(v);
        });
        return result;
    }
    bool less(const managed_bytes_view& b1, const managed_bytes_view& b2) const {
        return with_linearized(b1, [&] (bytes_view bv1) {
            return with_linearized(b2, [&] (bytes_view bv2) {
                return less(bv1, bv2);
            });
        });
    }
    bool less(bytes_view b1, bytes_view b2) const {
        return compare(b1, b2) < 0;
    }
    size_t hash(const managed_bytes_view& v) const{
        return with_linearized(v, [&] (bytes_view v) {
            return hash(v);
        });
    }
    size_t hash(bytes_view v) const {
        if (_byte_order_equal) {
            return std::hash<bytes_view>()(v);
        }
        auto t = _types.begin();
        size_t h = 0;
        for (auto&& value : components(v)) {
            h ^= (*t)->hash(value);
            ++t;
        }
        return h;
    }
    std::strong_ordering compare(const managed_bytes_view& b1, const managed_bytes_view& b2) const {
        return with_linearized(b1, [&] (bytes_view bv1) {
            return with_linearized(b2, [&] (bytes_view bv2) {
                return compare(bv1, bv2);
            });
        });
    }
    std::strong_ordering compare(bytes_view b1, bytes_view b2) const {
        if (_byte_order_comparable) {
            if (_is_reversed) {
                return compare_unsigned(b2, b1);
            } else {
                return compare_unsigned(b1, b2);
            }
        }
        return lexicographical_tri_compare(_types.begin(), _types.end(),
            begin(b1), end(b1), begin(b2), end(b2), [] (auto&& type, auto&& v1, auto&& v2) {
                return type->compare(v1, v2);
            });
    }
    // Returns true iff given prefix has no missing components
    bool is_full(const managed_bytes_view& v) const {
        SCYLLA_ASSERT(AllowPrefixes == allow_prefixes::yes);
        if (_types.size() == 0) {
            return v.empty();
        }
        return std::distance(begin(v), end(v)) == (ssize_t)_types.size();
    }
    bool is_empty(managed_bytes_view v) const {
        return v.empty();
    }
    bool is_empty(const managed_bytes& v) const {
        return v.empty();
    }
    bool is_empty(bytes_view v) const {
        return begin(v) == end(v);
    }
    void validate(const managed_bytes_view& v) const {
        size_t n_values = 0;
        for (auto it = begin(v), e = end(v); it != e; ++it) {
            ++n_values;
        }
        if (AllowPrefixes == allow_prefixes::no && n_values < _types.size()) {
            throw marshal_exception(fmt::format("compound::validate(): non-prefixable compound cannot be a prefix"));
        }
        if (n_values > _types.size()) {
            throw marshal_exception(fmt::format("compound::validate(): cannot have more values than types, have {} values but only {} types",
                        n_values, _types.size()));
        }
        auto type = _types.begin();
        for (auto it = begin(v), e = end(v); it != e; ++it, ++type) {
            //FIXME: is it safe to assume internal serialization-format format?
            (*type)->validate(it.current());
        }
    }
    bool equal(const managed_bytes_view& v1, const managed_bytes_view& v2) const {
        return with_linearized(v1, [&] (bytes_view bv1) {
            return with_linearized(v2, [&] (bytes_view bv2) {
                return equal(bv1, bv2);
            });
        });
    }
    bool equal(bytes_view v1, bytes_view v2) const {
        if (_byte_order_equal) {
            return compare_unsigned(v1, v2) == 0;
        }
        // FIXME: call equal() on each component
        return compare(v1, v2) == 0;
    }
};

using compound_prefix = compound_type<allow_prefixes::yes>;
