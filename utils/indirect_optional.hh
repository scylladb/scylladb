/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <memory>
#include <utility>

namespace utils {

/// An optional value held in its own allocation, so that an empty one takes
/// the space of a pointer. Behaves like std::optional<T>: copies copy the value,
/// and comparison compares the values, with an empty object equal only to
/// another empty one.
template <typename T>
class indirect_optional {
    std::unique_ptr<T> _value;
public:
    indirect_optional() noexcept = default;

    indirect_optional(T value)
        : _value(std::make_unique<T>(std::move(value)))
    { }

    indirect_optional(const indirect_optional& o)
        : _value(o._value ? std::make_unique<T>(*o._value) : nullptr)
    { }

    indirect_optional(indirect_optional&&) noexcept = default;

    indirect_optional& operator=(const indirect_optional& o) {
        if (this != &o) {
            _value = o._value ? std::make_unique<T>(*o._value) : nullptr;
        }
        return *this;
    }

    indirect_optional& operator=(indirect_optional&&) noexcept = default;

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

    friend bool operator==(const indirect_optional& a, const indirect_optional& b) {
        if (!a._value || !b._value) {
            return !a._value && !b._value;
        }
        return *a._value == *b._value;
    }
};

} // namespace utils
