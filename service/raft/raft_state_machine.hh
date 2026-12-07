/*
 * Copyright (C) 2021-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#pragma once

#include "raft/raft.hh"

namespace service {

// Scylla specific extension for raft state machine
// Snapshot transfer is delegated to a state machine implementation
class raft_state_machine : public raft::state_machine {
public:
    virtual future<> transfer_snapshot(raft::server_id from_id, raft::snapshot_descriptor snp) = 0;

    // Called when a transfer_snapshot(id) call returned and raft then refused the snapshot, so
    // what that call fetched won't be used. A snapshot may be transferred more than once:
    // load_snapshot(id) may still be called because of another call. For some refusals raft
    // calls drop_snapshot(id) as well. Not called once the server is aborted.
    virtual future<> snapshot_not_accepted(raft::snapshot_id id) {
        return make_ready_future<>();
    }
};

} // end of namespace service
