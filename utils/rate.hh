/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <algorithm>
#include <chrono>
#include <fmt/format.h>

#include "utils/on_internal_error.hh"

namespace utils {

/// Tags naming what a rate counts. Higher-level modules define their own, e.g.
/// sstables::units::reads.
namespace units {
struct bytes;
struct reads;
struct writes;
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

    /// The rate scaled by `factor`, over the same period.
    friend constexpr rate operator*(const rate& r, double factor) noexcept {
        return rate(r._amount * factor, r._interval);
    }

    /// The sum of two rates of the same thing, per second. If they cover different
    /// periods, e.g. of compaction groups created at different times, the sum covers
    /// the shorter one, which both end with. A rate over an empty period measured
    /// nothing, so it adds nothing.
    friend constexpr rate operator+(const rate& a, const rate& b) noexcept {
        if (a._interval == b._interval) {
            return rate(a._amount + b._amount, a._interval);
        }
        if (a._interval <= interval_type::zero()) {
            return b;
        }
        if (b._interval <= interval_type::zero()) {
            return a;
        }
        auto interval = std::min(a._interval, b._interval);
        return rate((a.per_second() + b.per_second()) * interval.count(), interval);
    }

    /// This amount divided by `other`'s, e.g. sstables read per read, or 0 if
    /// `other`'s is 0. Both must cover the same interval.
    template <typename OtherUnit>
    double per(const rate<OtherUnit>& other) const {
        if (_interval != other.interval()) {
            on_internal_error(fmt::format("rate: dividing an amount over {}s by one over {}s",
                    _interval.count(), other.interval().count()));
        }
        return other.amount() != 0 ? _amount / other.amount() : 0;
    }
};

} // namespace utils
