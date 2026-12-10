/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <seastar/core/scheduling.hh>
#include <seastar/core/semaphore.hh>
#include "service/strong_consistency/state_machine.hh"
#include "utils/observable.hh"

namespace netw {
class messaging_service;
}

namespace gms {
class feature_service;
}

namespace replica {
class database;
}

namespace service::strong_consistency {

class raft_resize_tracker;

// How long the prepare_snapshot_transfer handler waits until the sender applied the
// snapshot's index. A leader that restarted may be behind its own snapshot.
constexpr auto snapshot_sender_apply_timeout = std::chrono::seconds(60);

// What the snapshot transfers of every group on a shard share.
struct snapshot_transfer_context {
    netw::messaging_service& ms;
    replica::database& db;
    gms::feature_service& features;
    raft_resize_tracker& resize_tracker;
    // Scheduling group of the copy, the same one a tablet migration's copy uses.
    seastar::scheduling_group streaming_sg;
    // Caps the concurrent copies on a shard: a node back from downtime can need a copy for
    // every group at once. A transfer that finds no free slot is refused at once: during a wait
    // the leader takes new snapshots and trims the log entries the follower needs after the copy.
    semaphore transfer_slots{2};
};

// The snapshot_transfer_source of one raft group: asks the snapshot's sender for its
// metadata with the prepare_snapshot_transfer verb, and copies the whole tablet from it
// with tablet file streaming. Owned by the group's entry in groups_manager, which replaces
// it only when it starts the group again, after the previous state machine is destroyed.
// Temporary: SCYLLADB-2573 (two-sstable-set snapshot transfer) will replace the whole-tablet copy.
class tablet_snapshot_transfer final : public snapshot_transfer_source {
    snapshot_transfer_context& _ctx;
    locator::global_tablet_id _tablet;
    raft::group_id _group_id;
    utils::observable<std::exception_ptr> _failures;
    // Per group, so that one group's failures do not hide another's. Each leader keeps its
    // own backoff, starting at 1 s, so failures can still come often across leader changes.
    logging::logger::rate_limit _failure_log_rate_limit{std::chrono::seconds(10)};

    future<> do_stream(raft::server_id from, abort_source& as);

public:
    tablet_snapshot_transfer(snapshot_transfer_context& ctx, locator::global_tablet_id tablet, raft::group_id gid);

    void check_can_transfer() override;
    future<snapshot_transfer_metadata> prepare(raft::server_id from, raft::index_t snapshot_idx, abort_source& as) override;
    future<> stream(raft::server_id from, abort_source& as) override;
    std::optional<semaphore_units<>> try_acquire_transfer_slot() override;
    void transfer_failed(std::exception_ptr error) noexcept override;

    // `on_failure` is called with the error of every transfer_failed() while the observer lives.
    // It must not throw.
    utils::observable<std::exception_ptr>::observer observe_failures(std::function<void(std::exception_ptr)> on_failure);
};

} // namespace service::strong_consistency
