/*
 * Copyright (C) 2021-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#pragma once

#include <stdexcept>
#include "raft/raft.hh"

namespace service {

// Thrown by transfer_snapshot() when every transfer slot of the shard is taken. raft_rpc
// answers the leader with a failed reply rather than an error. The leader then retries on a
// later heartbeat with its latest snapshot, without the backoff of a failed transfer.
class snapshot_transfer_busy : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

// Scylla specific extension for raft state machine
// Snapshot transfer is delegated to a state machine implementation
class raft_state_machine : public raft::state_machine {
public:
    virtual future<> transfer_snapshot(raft::server_id from_id, raft::snapshot_descriptor snp) = 0;
};

} // end of namespace service
