/*
 * Copyright (C) 2023-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <seastar/core/gate.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/rwlock.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/sstring.hh>
#include "seastarx.hh"

#include <memory>
#include <unordered_set>

#include "compaction/compaction_fwd.hh"
#include "compaction/compaction_backlog_manager.hh"
#include "sstables/shared_sstable.hh"
#include "gc_clock.hh"

namespace sstables { class test_env_compaction_manager; }

namespace compaction {

// There's 1:1 relationship between compaction_grop_view and compaction_state.
// Two or more compaction_group_view can be served by the same instance of sstable::sstable_set,
// so it's not safe to track any sstable state here.
//
// Locking
// =======
//
// Two locks govern concurrency for compaction selection and sstable set mutation:
//
// 1) lock (rwlock)
//
//    Serializes major compaction against regular compaction selection.
//    Major compaction takes the write lock to ensure no regular compaction
//    is in the middle of selecting candidates -- so major sees all sstables.
//    Regular compaction takes the read lock, allowing multiple regular
//    compactions to select concurrently.
//
//    Lock ordering: lock is taken BEFORE sstable_set_lock when both are needed.
//
// 2) sstable_set_lock (semaphore, count=1)
//
//    Protects the atomicity of:
//      (a) regular compaction's: snapshot capture + eligibility filter + registration
//      (b) split/rewrite replacer's: on_compaction_completion (which mutates the
//          sstable set and deregisters old sstables from _compacting_sstables)
//
//    Without this lock, the following race is possible:
//      - Regular picker captures a snapshot of main_sstables (contains X).
//      - Split's replacer fires: moves X out of main_sstables AND deregisters
//        X from _compacting_sstables.
//      - Regular picker's filter runs on the stale snapshot, finds X eligible
//        (since it was deregistered), and selects it.
//      - Regular compaction completes, tries to remove X from main_sstables
//        where it no longer exists -> on_internal_error.
//
//    The sstable_set_lock ensures that (a) and (b) do not interleave.
//
// Lock ordering (when both are acquired):
//    lock -> sstable_set_lock
//
// Capturing sstables for a maintenance operation
// ==============================================
//
// Upgrade, scrub, cleanup, split and component rewrite capture the sstables of
// the view in run_with_compaction_disabled(), under sstable_set_lock: they pick
// the sstables, register them as compacting and register their task in the
// manager, which starts it once the capture released compaction. Anything that
// stops the tasks of the view first waits for sstable_set_lock, so an ongoing
// capture is either finished, and its task is stopped, or starts after the stop.
//
// Captures are serialized by run_with_compaction_disabled_lock, which a capture
// holds from before its stop until it registered its task. So the stop of a
// capture always sees the tasks of the captures before it, and two of them
// never hold the same sstables. sstable_set_lock can't be held over the stop
// instead: a stopped task may need it to finish, e.g. in its replacer. Tasks
// never take run_with_compaction_disabled_lock, so waiting for them while holding
// it is safe.
//
// Removing the sstables of the view (truncate) fences compaction, see
// compaction_fence_counter, and a capture under a fence captures nothing.
// Otherwise the task would rewrite sstables that were removed meanwhile.
//
// Lock ordering (when both are acquired):
//    run_with_compaction_disabled_lock -> sstable_set_lock
//
struct compaction_state {
private:
    // Used both by compaction tasks that refer to the compaction_state
    // and by any function running under run_with_compaction_disabled().
    // It is held through compaction_manager::hold_compaction_state_gate(),
    // which fails with an abort once the manager is stopped.
    seastar::named_gate gate;
    // The result of closing the gate, which both stopping the manager and removing
    // the table wait for, see compaction_manager::close_compaction_state_gate().
    std::optional<seastar::shared_future<>> gate_closed;

    friend class compaction_manager;
    friend class compaction_reenabler;
    friend class sstables::test_env_compaction_manager;

public:

    // Serializes major compaction selection against regular compaction selection.
    // Major takes write lock; regular takes read lock.
    seastar::rwlock lock;

    // Protects the view's sstable set ownership. Serializes sstable set reads
    // (snapshot + filter + registration) against sstable set mutations
    // (on_compaction_completion which moves sstables between groups/views).
    seastar::semaphore sstable_set_lock{1};

    // Only taken by run_with_compaction_disabled(): serializes the functions running under it,
    // together with its stop, see "Capturing sstables for a maintenance operation" above.
    seastar::semaphore run_with_compaction_disabled_lock{1};

    // Compations like major need to work on all sstables in the unrepaired
    // set, no matter if the sstable is being repaired or not. The
    // incremental_repair_lock lock is introduced to serialize repair and such
    // compactions. This lock guarantees that no sstables are being repaired.
    // Note that the minor compactions do not need to take this lock because
    // they ignore sstables that are being repaired.
    seastar::rwlock incremental_repair_lock;

    // Raised by any function running under run_with_compaction_disabled();
    long compaction_disabled_counter = 0;

    // Raised while the sstables of the view are being removed (truncate), see
    // "Capturing sstables for a maintenance operation" above.
    // Unlike compaction_disabled_counter, it also stops maintenance operations from capturing sstables.
    long compaction_fence_counter = 0;
    // The stop reason of the last fence, reported to maintenance operations that the fence
    // keeps from capturing sstables, as if they were stopped by it.
    sstring compaction_fence_reason;

    // Set by automatic scrub if compactions are disabled.
    // If set, the compaction reenabler will retrigger automatic scrub instead
    // of the periodic timer.
    bool automatic_scrub_blocked = false;

    // Broadcast by notify_compaction_done() whenever a compaction task completes
    // or compactions are stopped. A waiter waits until compactions_done changes
    // from its value before it checked whether to wait, so it doesn't miss a
    // notification while it checked.
    condition_variable compaction_done;
    uint64_t compactions_done = 0;

    void notify_compaction_done() noexcept {
        ++compactions_done;
        compaction_done.broadcast();
    }

    // Cleanup tracking is used only with vnodes (never with tablets) and only
    // while a cleanup is in progress. To avoid paying for it on every
    // compaction_state -- there is one per compaction group, and they are
    // long-lived -- it is held behind a lazily-allocated pointer that stays
    // null until the first sstable is marked as requiring cleanup, and is
    // released again once the set becomes empty.
    //
    // sizeof(cleanup_state) is ~64 bytes (an unordered_set plus an
    // owned_ranges_ptr), so this keeps that out of the common case where no
    // cleanup is running, shrinking compaction_state from 344 to 288 bytes.
    struct cleanup_state {
        // Set of sstables that still require cleanup.
        std::unordered_set<sstables::shared_sstable> sstables_requiring_cleanup;
        // Owned token ranges to keep while cleaning the above sstables.
        compaction::owned_ranges_ptr owned_ranges_ptr;
    };

    // Taken by automatic scrub each time before scrubbing an sstable and held
    // throughout the whole scrub compaction. Held by regular compaction while
    // it selects and registers sstables, if the strategy does not allow for
    // parallel compaction. Because of that, a running automatic scrub does not
    // delay a regular compaction more than the time needed to finish scrubbing
    // the current sstable.
    seastar::semaphore automatic_compaction_sem{1};
private:
    std::unique_ptr<cleanup_state> _cleanup_state;

public:
    // Read-only view of the sstables requiring cleanup; empty when no cleanup
    // is in progress.
    //
    // Lifetime: the returned reference aliases the lazily-allocated
    // cleanup_state and is only valid until the next cleanup-state mutation.
    // Erasing the last sstable (erase_sstable_requiring_cleanup) frees the
    // cleanup_state, so a reference held across such a mutation dangles. All
    // current callers consume it synchronously (iterate or copy out) before any
    // mutation; do not retain it.
    //
    // Note: the accessors that construct/destroy the cleanup_state (and its
    // unordered_set / owned_ranges_ptr) are defined out-of-line in
    // compaction_manager.cc, next to the destructor, so that including this
    // header does not require the complete sstable/dht::token types.
    const std::unordered_set<sstables::shared_sstable>& sstables_requiring_cleanup() const;

    // Whether any sstable currently requires cleanup.
    bool has_sstables_requiring_cleanup() const {
        return _cleanup_state && !_cleanup_state->sstables_requiring_cleanup.empty();
    }

    // Whether the given sstable currently requires cleanup.
    bool requires_cleanup(const sstables::shared_sstable& sst) const;

    // The owned ranges associated with the in-progress cleanup, or null when no
    // cleanup is in progress.
    //
    // Returned by value (a cheap lw_shared_ptr refcount bump) rather than by
    // reference: the underlying owned_ranges_ptr lives in the lazily-allocated
    // cleanup_state, which is freed when the cleanup set drains. Handing out a
    // copy keeps the ranges alive for the caller independently of that
    // lifetime, so it cannot dangle.
    compaction::owned_ranges_ptr cleanup_owned_ranges() const;

    // Mark an sstable as requiring cleanup, allocating the cleanup state on
    // demand.
    void insert_sstable_requiring_cleanup(const sstables::shared_sstable& sst);

    // Remove an sstable from the cleanup set if present, returning whether it
    // was present. Releases the cleanup state (including the owned ranges) once
    // the set becomes empty.
    bool erase_sstable_requiring_cleanup(const sstables::shared_sstable& sst);

    // Record the owned ranges to retain while cleaning up. Precondition:
    // has_sstables_requiring_cleanup() -- the ranges are released together with
    // the cleanup state once the sstable set drains, so they must not be set
    // without sstables to drain them.
    void set_cleanup_owned_ranges(compaction::owned_ranges_ptr ranges);

    gc_clock::time_point last_regular_compaction;

    explicit compaction_state(compaction_group_view& t);
    compaction_state(compaction_state&&) = delete;
    ~compaction_state();

    bool compaction_disabled() const noexcept {
        return compaction_disabled_counter > 0;
    }

    bool compaction_fenced() const noexcept {
        return compaction_fence_counter > 0;
    }
};

} // namespace compaction
