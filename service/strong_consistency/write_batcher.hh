/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <boost/intrusive/list.hpp>
#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/util/noncopyable_function.hh>
#include "mutation/mutation.hh"
#include "mutation/timestamp.hh"
#include "service/strong_consistency/state_machine.hh"

namespace service::strong_consistency {

// Group commit of the strongly consistent writes to one raft group. A write that finds
// fewer than `max_in_flight` entries of the group waiting for their commit yields once,
// then appends itself and the writes queued meanwhile. Otherwise it queues, and when an
// entry commits, the coordinator of the first queued write appends the queue. The
// coordinator that appends takes a timestamp for each write, generates and freezes the
// writes and appends them as one write_batch entry. Nothing in between suspends, so the
// log order of the writes is their timestamp order; see coordinator::mutate().
//
// A batch shares its fate: an append error fails or retries every write in it.
class write_batcher : public seastar::enable_lw_shared_from_this<write_batcher> {
public:
    struct limits {
        // Entries of the group appended and not committed yet. A write that does
        // not fit in the batch it was generated for may take one more.
        unsigned max_in_flight;
        size_t max_writes;
        // Of the frozen writes of one entry, counting `per_write_overhead` per write.
        size_t max_bytes;
    };

    // Bounds the serialization framing of one write in a write_batch: the frozen
    // mutation's own length prefix and the vector element.
    static constexpr size_t per_write_overhead = 16;

    // The raft group, as the batcher uses it.
    class group {
    public:
        virtual ~group() = default;
        // A timestamp higher than every timestamp handed out before in the current
        // term, or nullopt when this replica no longer leads the group. Never suspends.
        virtual std::optional<api::timestamp_type> next_timestamp() = 0;
        // Appends `batch` as one entry and resolves when the entry commits. Entries must
        // reach the log in call order, in the term next_timestamp() last checked.
        virtual future<> append(write_batch batch) = 0;
    };

    using mutation_gen = noncopyable_function<mutation(api::timestamp_type)>;

    enum class outcome {
        committed,
        // The entry was appended and then lost: retry the write with a new timestamp.
        retry_not_a_leader,
        retry_dropped_entry,
        // This replica lost the leadership before the write was appended.
        retry_lost_leadership,
    };

    // Appends the write `gen` makes as part of an entry of the group, and returns once
    // that entry commits, or with the reason to retry. Fails with raft::request_aborted
    // when `as` fires first, whether or not the write was appended; with the error of
    // `gen`; or with the error the entry's append, or the flush of the queue, failed
    // with. `gen` is not called after the returned future resolves.
    future<outcome> write(group& raft_group, mutation_gen& gen, const limits& batch_limits, abort_source& as);

    // Linear in the queue length.
    size_t queued() const noexcept {
        return _pending.size();
    }
    unsigned in_flight() const noexcept {
        return _in_flight;
    }

private:
    // nullopt asks the waiting coordinator to flush the queue.
    using signal = std::optional<outcome>;

    struct pending_write : public boost::intrusive::list_base_hook<boost::intrusive::link_mode<boost::intrusive::auto_unlink>>
            , public seastar::enable_lw_shared_from_this<pending_write> {
        // Owned by the coordinator. Cleared when write() returns.
        mutation_gen* gen;
        // Of the coordinator; flush() skips a queued write whose abort was requested.
        abort_source* as;
        // Engaged while the coordinator waits.
        std::optional<promise<signal>> waiter;
        // What arrived while the coordinator was not waiting.
        std::optional<std::variant<signal, std::exception_ptr>> stored;
        // Of the coordinator's abort source, while it waits.
        seastar::optimized_optional<seastar::abort_source::subscription> abort_sub;

        pending_write(mutation_gen& generator, abort_source& coordinator_abort) noexcept : gen(&generator), as(&coordinator_abort) {}
        // Not called from the abort callback, so it may drop the subscription.
        void resolve(signal received) noexcept;
        void fail(std::exception_ptr error) noexcept;
        future<signal> wait(abort_source& as);
    };

    using pending_list = boost::intrusive::list<pending_write, boost::intrusive::constant_time_size<false>>;

    // Queued writes, oldest first. A write leaves the list when it is taken into an
    // entry, sent back to retry, or given up by its coordinator.
    pending_list _pending;
    unsigned _in_flight = 0;
    unsigned _max_in_flight = 1;

    void flush(group& raft_group, const limits& batch_limits) noexcept;
    void append(group& raft_group, std::vector<lw_shared_ptr<pending_write>> writes, write_batch batch) noexcept;
    void kick() noexcept;
};

}
