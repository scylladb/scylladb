/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "replica/logstor/segment_pool.hh"

#include <algorithm>
#include <stdexcept>

#include <fmt/format.h>

#include <seastar/core/coroutine.hh>
#include <seastar/core/memory.hh>
#include <seastar/core/on_internal_error.hh>
#include <seastar/core/timer.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/coroutine/exception.hh>
#include <seastar/coroutine/try_future.hh>
#include <seastar/util/defer.hh>
#include <seastar/util/log.hh>
#include <seastar/util/optimized_optional.hh>

#include "utils/error_injection.hh"

namespace replica::logstor {

extern seastar::logger logstor_logger;

// Makes each take() wait until the injection gets a message, also when the pool has a segment.
static constexpr std::string_view segment_wait_injection = "logstor_segment_pool_wait";

namespace {

// Returns the wait for the next signal of `cv`. The condition variable allocates the waiter in a
// noexcept function, and the refill and the allocator cannot handle a failed allocation of the
// waiter. So the allocation is critical, and the allocation failure injector does not fail it.
future<> wait_for_signal(seastar::condition_variable& cv) noexcept {
    memory::scoped_critical_alloc_section dfg;
    return cv.wait();
}

// Returns the same wait as wait_for_signal(cv), which fails with condition_variable_timed_out at
// `timeout`.
future<> wait_for_signal(seastar::condition_variable& cv, timer<>::time_point timeout) noexcept {
    memory::scoped_critical_alloc_section dfg;
    return cv.wait(timeout);
}

} // anonymous namespace

// The allocator goes to the next new segment only after the current new segment is allocated, so
// after a failure the next attempt tries the same new segment again. The allocator does not skip a
// new segment, because a skipped segment can be the first segment of a file, and then the
// allocation of the next file fails.
// The file of the new segment can be unavailable for a while, because its format failed or is not
// done. Then the allocator uses a free segment if there is one, so that the store continues with
// the files that it has.
// The allocator waits for the format only when there is no free segment.
future<seg_ptr> segment_allocator::allocate(abort_source& as) {
    while (true) {
        if (const auto new_seg_id = next_new_segment_id(); new_seg_id && (_free_segments.empty() || _opener.is_ready(*new_seg_id))) {
            auto seg_f = co_await coroutine::as_future(futurize_invoke([this, seg_id = *new_seg_id] { return _opener.open(seg_id); }));
            if (!seg_f.failed()) {
                ++_next_new_segment_id;
                co_return seg_f.get();
            }
            auto ex = seg_f.get_exception();
            if (_free_segments.empty()) {
                co_await coroutine::return_exception_ptr(std::move(ex));
            }
            static thread_local logger::rate_limit new_segment_failure_rate_limit(std::chrono::seconds(10));
            logstor_logger.log(log_level::warn, new_segment_failure_rate_limit, "Cannot allocate the new {}: {:t}. Using a free segment", *new_seg_id, ex);
        }

        if (!_free_segments.empty()) {
            // If the allocation fails, the segment goes back to the free list.
            auto seg_id = _free_segments.front();
            _free_segments.pop_front();
            auto seg_f = co_await coroutine::as_future(futurize_invoke([this, seg_id] { return _opener.open(seg_id); }));
            if (seg_f.failed()) {
                _free_segments.push_back(seg_id);
                co_await coroutine::return_exception_ptr(seg_f.get_exception());
            }
            co_return seg_f.get();
        }

        co_await wait_for_free_segment(as);
    }
}

// Waits for a free segment without a timeout. The allocator waits only when it has no free segment
// and no new segment, so only free() and an abort of `as` can end the wait, and both signal
// `_segment_freed`.
future<> segment_allocator::wait_for_free_segment(abort_source& as) {
    const auto abort_subscription = as.subscribe([this] () noexcept {
        _segment_freed.signal();
    });
    while (_free_segments.empty()) {
        as.check();
        co_await wait_for_signal(_segment_freed);
    }
    // A free() after the abort and before the wait resumes also ends the loop, so check the abort
    // again.
    as.check();
}

segment_pool::segment_pool(config cfg, segment_allocator& allocator)
    : _allocator(allocator)
    , _cfg(cfg)
{
    if (_cfg.capacity <= _cfg.compaction_reserve + _cfg.separator_reserve) {
        on_internal_error(logstor_logger, fmt::format("The segment pool capacity {} must be larger than the compaction reserve {} and the separator reserve {} together",
                _cfg.capacity, _cfg.compaction_reserve, _cfg.separator_reserve));
    }
    _segments.reserve(_cfg.capacity);
}

void segment_pool::start() {
    _refill = with_scheduling_group(_cfg.refill_sg, [this] {
        return refill();
    });
}

future<> segment_pool::stop() {
    _stopping = true;
    _refill_needed.signal();
    _refill_abort.request_abort();
    co_await std::move(_refill);
    if (std::ranges::any_of(_waiters, [] (const waiter_list& waiters) { return !waiters.empty(); })) [[unlikely]] {
        on_internal_error_noexcept(logstor_logger, "A consumer waits for a segment while the segment pool stops");
        fail_waiters(std::make_exception_ptr(std::runtime_error("The segment pool is stopped")));
    }
    _segments.clear();
}

future<seg_ptr> segment_pool::take(write_source src, abort_source* as) noexcept {
    try {
        if (_stopping) [[unlikely]] {
            on_internal_error(logstor_logger, "Cannot take a segment from a stopped segment pool");
        }
        const auto t = tier_of(src);
        const bool injected = utils::get_local_injector().is_enabled(segment_wait_injection);
        if (_waiters[static_cast<size_t>(t)].empty() && can_take(t) && !injected) {
            return make_ready_future<seg_ptr>(pop(src));
        }
        _stats.segments_wait[static_cast<size_t>(src)]++;
        return wait_for_segment(src, as, injected);
    } catch (...) {
        return current_exception_as_future<seg_ptr>();
    }
}

// Each wait of the refill also ends when the pool stops. Thus the refill stops after the allocation
// that it does at that time, and does not start a new one.
future<> segment_pool::refill() {
    while (true) {
        while (!_stopping && full()) {
            co_await wait_for_signal(_refill_needed);
        }
        if (_stopping) {
            break;
        }

        auto seg_f = co_await coroutine::as_future(_allocator.allocate(_refill_abort));
        if (seg_f.failed()) {
            auto ex = seg_f.get_exception();
            // stop() sets `_stopping` before it aborts the allocation. So the state of the pool, and
            // not the type of the error, tells if the refill must end.
            if (_stopping) {
                break;
            }
            ++_stats.refill_failures;
            static thread_local logger::rate_limit refill_failure_rate_limit(std::chrono::seconds(10));
            logstor_logger.log(log_level::warn, refill_failure_rate_limit, "Cannot refill the segment pool: {:t}. Trying again", ex);
            fail_waiters(std::move(ex));
            // The usual result of the wait is the timeout, and the loop continues after any result,
            // so ignore it.
            const auto retry_time = timer<>::clock::now() + _cfg.refill_retry_delay;
            while (!_stopping) {
                auto wait_f = co_await coroutine::as_future(wait_for_signal(_refill_needed, retry_time));
                if (wait_f.failed()) {
                    wait_f.ignore_ready_future();
                    break;
                }
            }
            continue;
        }

        put(seg_f.get());
    }

    logstor_logger.debug("Segment pool refill stopped");
}

void segment_pool::put(seg_ptr seg) {
    if (full()) [[unlikely]] {
        on_internal_error(logstor_logger, "Attempted to put a segment into a full segment pool");
    }
    _segments.push_back(std::move(seg));
    _stats.segments_put++;
    serve_waiters();
}

void segment_pool::serve_waiters() noexcept {
    for (size_t i = 0; i < tier_count; ++i) {
        auto& waiters = _waiters[i];
        while (!waiters.empty() && can_take(tier(i))) {
            auto& w = waiters.front();
            waiters.pop_front();
            w.pr.set_value(pop(w.src));
        }
    }
}

seg_ptr segment_pool::pop(write_source src) noexcept {
    _stats.segments_taken[static_cast<size_t>(src)]++;
    auto seg = std::move(_segments.front());
    _segments.pop_front();
    _refill_needed.signal();
    return seg;
}

future<seg_ptr> segment_pool::wait_for_segment(write_source src, abort_source* as, bool injected) {
    auto& waiter_count = _stats.waiters[static_cast<size_t>(src)];
    ++waiter_count;
    auto stop_waiting = defer([&waiter_count] noexcept { --waiter_count; });

    if (injected) {
        co_await utils::get_local_injector().inject(segment_wait_injection, utils::wait_for_message(std::chrono::seconds{60}, as));
    }

    auto& waiters = _waiters[static_cast<size_t>(tier_of(src))];
    waiter w(src);
    auto f = w.pr.get_future();
    seastar::optimized_optional<abort_source::subscription> abort_subscription;
    if (as) {
        abort_subscription = as->subscribe([&waiters, &w] () noexcept {
            if (w.is_linked()) {
                waiters.erase(waiters.iterator_to(w));
                w.pr.set_exception(abort_requested_exception());
            }
        });
        if (!abort_subscription) {
            co_await coroutine::return_exception(abort_requested_exception());
        }
    }
    waiters.push_back(w);
    if (injected) {
        // The pool can hold a segment for this waiter, and a full pool gets no put() that serves it.
        serve_waiters();
    }
    co_return co_await coroutine::try_future(std::move(f));
}

void segment_pool::fail_waiters(std::exception_ptr ex) noexcept {
    for (auto& waiters : _waiters) {
        while (!waiters.empty()) {
            auto& w = waiters.front();
            waiters.pop_front();
            w.pr.set_exception(ex);
        }
    }
}

} // namespace replica::logstor
