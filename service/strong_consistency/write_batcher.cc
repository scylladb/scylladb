/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "service/strong_consistency/write_batcher.hh"
#include "raft/raft.hh"
#include "utils/exceptions.hh"

#include <seastar/core/future-util.hh>
#include <seastar/util/defer.hh>
#include <seastar/util/later.hh>

namespace service::strong_consistency {

void write_batcher::pending_write::resolve(signal received) noexcept {
    abort_sub = {};
    if (waiter) {
        waiter->set_value(received);
        waiter.reset();
    } else if (received || !stored) {
        // A flush request never replaces an outcome that is already stored.
        stored = received;
    }
}

void write_batcher::pending_write::fail(std::exception_ptr error) noexcept {
    if (waiter) {
        waiter->set_exception(std::move(error));
        waiter.reset();
    } else {
        stored = std::move(error);
    }
}

future<write_batcher::signal> write_batcher::pending_write::wait(abort_source& as) {
    if (stored) {
        auto stored_value = std::exchange(stored, std::nullopt);
        if (auto* error = std::get_if<std::exception_ptr>(&*stored_value)) {
            return make_exception_future<signal>(std::move(*error));
        }
        return make_ready_future<signal>(std::get<signal>(*stored_value));
    }
    auto signalled = waiter.emplace().get_future();
    // A write not taken into an entry yet leaves the queue, so it is never appended.
    // One already taken may still commit; the coordinator reports a timeout either way,
    // like a write whose own add_entry() is aborted.
    auto on_abort = [this] () noexcept {
        unlink();
        fail(std::make_exception_ptr(raft::request_aborted("strongly consistent write aborted while batched")));
    };
    abort_sub = as.subscribe(on_abort);
    if (!abort_sub) {
        on_abort();
    }
    return signalled;
}

future<write_batcher::outcome> write_batcher::write(group& raft_group, mutation_gen& gen, const limits& batch_limits, abort_source& as) {
    _max_in_flight = batch_limits.max_in_flight;
    auto queued_write = make_lw_shared<pending_write>(gen, as);
    _pending.push_back(*queued_write);
    auto done = defer([&queued_write] () noexcept {
        // The write may still sit in an entry in flight, which holds `queued_write`.
        queued_write->unlink();
        queued_write->gen = nullptr;
        queued_write->as = nullptr;
        queued_write->abort_sub = {};
    });
    if (_in_flight < batch_limits.max_in_flight) {
        // The writes arriving during the yield queue behind this one and share its entry.
        // Each write at a free slot yields itself, so none waits for a coordinator that
        // runs in a starved scheduling group.
        co_await seastar::yield();
        if (as.abort_requested()) {
            // Never appended; wait() reports the abort. The writes queued behind it flush
            // after their own yields, or when an entry commits.
            queued_write->unlink();
        } else if (queued_write->is_linked()) {
            // Not taken into an entry by another coordinator's flush during the yield.
            flush(raft_group, batch_limits);
        }
    }
    while (true) {
        auto received = co_await queued_write->wait(as);
        if (received) {
            co_return *received;
        }
        flush(raft_group, batch_limits);
    }
}

void write_batcher::flush(group& raft_group, const limits& batch_limits) noexcept {
    while (_in_flight < batch_limits.max_in_flight && !_pending.empty()) {
        std::vector<lw_shared_ptr<pending_write>> writes;
        write_batch batch;
        // A write that would take a non-empty batch over max_bytes. It has its timestamp
        // already, so it is appended as its own entry right after the batch.
        std::vector<lw_shared_ptr<pending_write>> overflow;
        write_batch overflow_batch;
        try {
            size_t bytes = 0;
            while (!_pending.empty() && writes.size() < batch_limits.max_writes) {
                auto timestamp = raft_group.next_timestamp();
                if (!timestamp) {
                    // Lost the leadership. Every queued write goes back to its coordinator.
                    // Nothing here suspends, so this is the first write of the flush.
                    while (!_pending.empty()) {
                        auto& queued_write = _pending.front();
                        _pending.pop_front();
                        queued_write.resolve(outcome::retry_lost_leadership);
                    }
                    break;
                }
                auto queued_write = _pending.front().shared_from_this();
                if (queued_write->as->abort_requested()) {
                    // Aborted during its yield, or after kick() dropped its subscription.
                    auto error = std::make_exception_ptr(raft::request_aborted("strongly consistent write aborted while batched"));
                    queued_write->unlink();
                    queued_write->fail(std::move(error));
                    continue;
                }
                std::optional<frozen_mutation> frozen;
                try {
                    frozen.emplace(freeze((*queued_write->gen)(*timestamp)));
                } catch (...) {
                    queued_write->unlink();
                    queued_write->fail(std::current_exception());
                    continue;
                }
                const auto size = frozen->representation().size() + per_write_overhead;
                const bool fits = writes.empty() || bytes + size <= batch_limits.max_bytes;
                // The write leaves the queue once it is recorded, and is recorded before
                // its mutation, so the handler below fails it whichever push throws.
                (fits ? writes : overflow).push_back(queued_write);
                queued_write->unlink();
                (fits ? batch : overflow_batch).mutations.push_back(std::move(*frozen));
                if (!fits) {
                    break;
                }
                bytes += size;
            }
        } catch (...) {
            // Out of memory. A commit may not be left to wake the writes still queued,
            // so they fail with the writes taken so far.
            auto error = std::current_exception();
            for (auto& queued_write : writes) {
                queued_write->fail(error);
            }
            for (auto& queued_write : overflow) {
                queued_write->fail(error);
            }
            while (!_pending.empty()) {
                auto& queued_write = _pending.front();
                _pending.pop_front();
                queued_write.fail(error);
            }
            return;
        }
        if (!writes.empty()) {
            append(raft_group, std::move(writes), std::move(batch));
        }
        if (!overflow.empty()) {
            append(raft_group, std::move(overflow), std::move(overflow_batch));
        }
    }
}

void write_batcher::append(group& raft_group, std::vector<lw_shared_ptr<pending_write>> writes, write_batch batch) noexcept {
    ++_in_flight;
    // futurize_invoke: a synchronous throw must still resolve the writes.
    (void)futurize_invoke([&] {
        return raft_group.append(std::move(batch));
    }).then_wrapped([self = shared_from_this(), writes = std::move(writes)] (future<> appended) mutable noexcept {
        --self->_in_flight;
        if (!appended.failed()) {
            for (auto& batched_write : writes) {
                batched_write->resolve(outcome::committed);
            }
        } else {
            auto error = appended.get_exception();
            std::optional<outcome> retry;
            if (try_catch<raft::not_a_leader>(error)) {
                retry = outcome::retry_not_a_leader;
            } else if (try_catch<raft::dropped_entry>(error)) {
                retry = outcome::retry_dropped_entry;
            }
            for (auto& batched_write : writes) {
                if (retry) {
                    batched_write->resolve(*retry);
                } else {
                    batched_write->fail(error);
                }
            }
        }
        self->kick();
    });
}

void write_batcher::kick() noexcept {
    if (!_pending.empty() && _in_flight < _max_in_flight) {
        _pending.front().resolve(std::nullopt);
    }
}

}
