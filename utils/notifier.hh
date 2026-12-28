/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <concepts>
#include <cstdint>
#include <exception>

#include <seastar/core/condition-variable.hh>
#include <seastar/core/future.hh>

namespace utils {

/// A condition variable that doesn't lose notifications.
///
/// seastar::condition_variable, like std::condition_variable, only wakes up
/// waiters that are already waiting. A fiber that does some asynchronous work
/// between its waits would miss a notification that comes meanwhile, so the
/// notifier usually sets a flag or bumps a counter next to each signal(), and
/// the waiter checks it in its wait predicate. This class bundles the two.
///
/// Every notify() bumps a generation counter and wakes all waiters. Waits come
/// in two forms:
///
/// - wait_since() / when_since(): wait until the generation differs from the
///   one passed in. Capture the generation with generation() before the work
///   that the wait must not miss a notification during. Any number of fibers
///   may wait this way.
/// - wait() / when(): for a single consumer fiber. Waits until notify() was
///   called since the previous wait() or when() returned, or returns at once
///   if it was. Notifications that come while the consumer isn't waiting, or
///   after it was woken up but before it resumed, are coalesced into one.
///
/// All waits take an optional stop predicate: they also return once it is
/// true, without waiting for a notification. Use it for conditions that are
/// state rather than events, e.g. a stopping flag; the code that sets them
/// must call notify(). A wait() or when() that returns because of the stop
/// predicate consumes a pending notification too.
///
/// wait() and wait_since() return a future; when() and when_since() return a
/// cheaper awaiter, for coroutines only. After broken(), waits that would block
/// fail with the exception passed to it, or with seastar::broken_condition_variable.
class notifier {
public:
    using generation_type = uint64_t;
private:
    seastar::condition_variable _cv;
    generation_type _generation = 0;
    // The generation that the single consumer of wait() and when() last saw.
    generation_type _consumed = 0;

    struct never {
        bool operator()() const noexcept { return false; }
    };

    template <std::predicate Stop>
    auto since(generation_type seen, Stop stop) {
        return [this, seen, stop = std::move(stop)] () mutable {
            return _generation != seen || stop();
        };
    }
    // Consumes the notifications when the waiter resumes, not when it is woken
    // up, so that the ones that come in between are coalesced with the one
    // that woke it.
    void consume() noexcept {
        _consumed = _generation;
    }

    template <typename Inner>
    struct consume_on_resume {
        notifier& n;
        Inner inner;

        bool await_ready() {
            return inner.await_ready();
        }
        template <typename Handle>
        auto await_suspend(Handle h) {
            return inner.await_suspend(h);
        }
        void await_resume() {
            inner.await_resume();
            n.consume();
        }
    };

    template <typename Awaiter>
    struct [[nodiscard("must co_await a when() call")]] consuming_awaiter {
        notifier& _n;
        Awaiter _awaiter;

        auto operator co_await() {
            return consume_on_resume<decltype(_awaiter.operator co_await())>{_n, _awaiter.operator co_await()};
        }
    };
public:
    /// Wakes all waiters, and makes the next wait() or when() of the
    /// single consumer return at once, if it isn't waiting now.
    void notify() noexcept {
        ++_generation;
        _cv.broadcast();
    }

    /// The current generation, to pass to wait_since() or when_since() later.
    generation_type generation() const noexcept {
        return _generation;
    }

    /// Whether notify() was called since generation() returned \p seen.
    bool notified_since(generation_type seen) const noexcept {
        return _generation != seen;
    }

    /// Waits until notify() is called, unless it was called since generation()
    /// returned \p seen, or until \p stop returns true.
    template <std::predicate Stop = never>
    seastar::future<> wait_since(generation_type seen, Stop stop = {}) noexcept {
        return _cv.wait(since(seen, std::move(stop)));
    }

    /// Like wait_since(), for coroutines.
    template <std::predicate Stop = never>
    auto when_since(generation_type seen, Stop stop = {}) noexcept {
        return _cv.when(since(seen, std::move(stop)));
    }

    /// Waits until notify() is called, unless it was called since the previous
    /// wait() or when() returned, or until \p stop returns true. For a single
    /// consumer.
    template <std::predicate Stop = never>
    seastar::future<> wait(Stop stop = {}) noexcept {
        return _cv.wait(since(_consumed, std::move(stop))).then([this] {
            consume();
        });
    }

    /// Like wait(), for coroutines.
    template <std::predicate Stop = never>
    auto when(Stop stop = {}) noexcept {
        return consuming_awaiter<decltype(_cv.when(since(_consumed, std::move(stop))))>{
            *this, _cv.when(since(_consumed, std::move(stop)))};
    }

    /// Fails all current waits, and the future ones that would block, with
    /// seastar::broken_condition_variable.
    void broken() noexcept {
        _cv.broken();
    }

    /// Fails all current waits, and the future ones that would block, with \p ep.
    void broken(std::exception_ptr ep) noexcept {
        _cv.broken(std::move(ep));
    }

    bool has_waiters() const noexcept {
        return _cv.has_waiters();
    }
};

} // namespace utils
