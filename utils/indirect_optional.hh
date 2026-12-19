/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <concepts>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>

namespace utils {

/// An optional value held in its own allocation, so that an empty one takes
/// the space of a pointer.
///
/// Like std::optional<T>:
///  - a copy copies the value;
///  - comparison compares the values;
///  - an empty object equals only another empty one.
///
/// Unlike std::optional<T>:
///  - a move transfers the allocation, so the value keeps its address;
///  - the moved-from object is empty;
///  - a move never moves T, so indirect_optional<T> is movable even when T isn't;
///  - a copy allocates, so it may throw std::bad_alloc even when T's copy doesn't;
///  - construction from T is explicit, since it allocates.
///
/// Self-move-assignment leaves the object in a valid but unspecified state,
/// as with std::optional. emplace() from arguments that refer to the object's
/// own value is not supported.
template <typename T>
class indirect_optional {
    // The storage is allocated apart from constructing T, so that emplace()
    // can reuse it and free it alone when constructing the new value throws.
    using allocator = std::allocator<T>;

    struct deleter {
        void operator()(T* p) const noexcept {
            std::destroy_at(p);
            allocator().deallocate(p, 1);
        }
    };

    using pointer = std::unique_ptr<T, deleter>;

    template <typename... Args>
    static pointer make(Args&&... args) {
        T* p = allocator().allocate(1);
        try {
            return pointer(std::construct_at(p, std::forward<Args>(args)...));
        } catch (...) {
            allocator().deallocate(p, 1);
            throw;
        }
    }

    pointer _value;
public:
    indirect_optional() noexcept = default;

    indirect_optional(std::nullopt_t) noexcept { }

    /// Allocates. Explicit, so that no allocation hides behind an implicit
    /// conversion from T.
    explicit indirect_optional(T value)
        : _value(make(std::move(value)))
    { }

    /// Constructs the value in place from args, so T need not be movable.
    template <typename... Args>
    requires std::constructible_from<T, Args...>
    explicit indirect_optional(std::in_place_t, Args&&... args)
        : _value(make(std::forward<Args>(args)...))
    { }

    /// Allocates when o holds a value, so it may throw std::bad_alloc even
    /// when T's copy constructor doesn't.
    indirect_optional(const indirect_optional& o) requires std::copy_constructible<T>
        : _value(o._value ? make(*o._value) : nullptr)
    { }

    indirect_optional(indirect_optional&&) noexcept = default;

    /// Assigns through when both hold a value, like std::optional, so the
    /// value keeps its address. Otherwise allocates when o holds a value, so
    /// it may throw std::bad_alloc even when T's copy constructor doesn't.
    indirect_optional& operator=(const indirect_optional& o) requires std::copy_constructible<T> && std::is_copy_assignable_v<T> {
        if (_value && o._value) {
            *_value = *o._value;
        } else {
            _value = o._value ? make(*o._value) : nullptr;
        }
        return *this;
    }

    indirect_optional& operator=(indirect_optional&&) noexcept = default;

    indirect_optional& operator=(std::nullopt_t) noexcept {
        _value.reset();
        return *this;
    }

    bool has_value() const noexcept { return bool(_value); }
    explicit operator bool() const noexcept { return has_value(); }

    T& operator*() noexcept { return *_value; }
    const T& operator*() const noexcept { return *_value; }
    T* operator->() noexcept { return _value.get(); }
    const T* operator->() const noexcept { return _value.get(); }

    /// The value, or nullptr when empty.
    T* get() noexcept { return _value.get(); }
    const T* get() const noexcept { return _value.get(); }

    void reset() noexcept { _value.reset(); }

    /// Replaces the value with one constructed in place from args. Reuses the
    /// allocation when there is a value, so the value keeps its address. If
    /// the construction throws, the object is empty, as with std::optional.
    template <typename... Args>
    requires std::constructible_from<T, Args...>
    T& emplace(Args&&... args) {
        if (!_value) {
            _value = make(std::forward<Args>(args)...);
            return *_value;
        }
        T* p = _value.release();
        std::destroy_at(p);
        try {
            std::construct_at(p, std::forward<Args>(args)...);
        } catch (...) {
            allocator().deallocate(p, 1);
            throw;
        }
        _value.reset(p);
        return *p;
    }

    friend bool operator==(const indirect_optional& a, const indirect_optional& b) requires std::equality_comparable<T> {
        if (!a._value || !b._value) {
            return !a._value && !b._value;
        }
        return *a._value == *b._value;
    }

    friend bool operator==(const indirect_optional& a, std::nullopt_t) noexcept {
        return !a._value;
    }

    /// Compares with a value without allocating; an empty object is unequal to any value.
    friend bool operator==(const indirect_optional& a, const T& b) requires std::equality_comparable<T> {
        return a._value && *a._value == b;
    }
};

} // namespace utils
