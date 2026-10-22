/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <chrono>

namespace utils {

/// Tags naming what a rate counts.
namespace units {
struct bytes;
}

/// An amount counted over an interval of time, e.g. the bytes flushed over the
/// last 30 minutes. Keeping both, rather than a number per second, tells what
/// period the rate covers. Unit tags what is counted, e.g. units::bytes, so rates
/// of different things can't be mixed up.
template <typename Unit>
class rate {
public:
    using unit = Unit;
    using interval_type = std::chrono::duration<double>;
private:
    double _amount = 0;
    interval_type _interval = interval_type::zero();
public:
    constexpr rate() noexcept = default;
    constexpr rate(double amount, interval_type interval) noexcept
        : _amount(amount)
        , _interval(interval) {
    }

    /// How much accumulated over the interval, in Unit.
    constexpr double amount() const noexcept {
        return _amount;
    }

    constexpr interval_type interval() const noexcept {
        return _interval;
    }

    /// Units per second over the interval, or 0 over an empty interval.
    constexpr double per_second() const noexcept {
        return _interval > interval_type::zero() ? _amount / _interval.count() : 0;
    }
};

} // namespace utils
