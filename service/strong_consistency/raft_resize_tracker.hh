/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <optional>
#include <unordered_map>
#include "raft/raft.hh"
#include "schema/schema_fwd.hh"
#include "service/strong_consistency/state_machine.hh"

namespace service::strong_consistency {

class state_machine;

// Per-parent state tracking the progress of a strongly consistent tablet resize on this replica:
// which of the parent's resize markers have been applied here.
//
// Created when the replica learns that the parent is being resized - from the tablet metadata, or
// by reloading the markers after a restart - and advanced as the parent applies the markers.
// Dropped by the teardown of the parent's raft server.
struct raft_resize_state {
    // Set once the start_resize marker has been applied on this replica, i.e. once the parent's
    // writes are handed off to its children. Never cleared.
    bool start_resize = false;

    // Set once the end_resize marker has been applied on this replica, i.e. once the parent's
    // log is final and applied here. Never cleared.
    bool end_resize = false;
    // The timestamp end_resize was stamped with, taken from the parent leader's clock, so it is
    // above every write in the parent's log. Set with end_resize.
    api::timestamp_type end_resize_timestamp = api::min_timestamp;

    // The highest timestamp of a marker applied here. The markers' cells carry it, and a deletion
    // of the parent's row has to be stamped above it.
    api::timestamp_type max_marker_timestamp = api::min_timestamp;

    // The children which replace the parent.
    utils::small_vector<raft::group_id, 2> children;
};

// Owns the state of every tablet resize the groups hosted on this shard take part in.
//
// A sharded service, one instance per shard, started before groups_manager and stopped after it.
// Anything needing the resize state - the state machines, the commitlog replay - can therefore
// reach it without depending on the raft servers being up.
class raft_resize_tracker {
    // Maps every child recorded on this replica to its parent. Each entry is owned by the child
    // group alone. It is dropped by the child's own teardown, or by finalize_resize(). Erasing a
    // parent's state leaves the mappings of its children to their owners. An entry also holds the
    // state machine of the child while it exists.
    struct child_entry {
        raft::group_id parent;
        state_machine* sm = nullptr;
    };
    std::unordered_map<raft::group_id, child_entry> _child_to_parent;
    std::unordered_map<raft::group_id, raft_resize_state> _resize_states;

    void erase_resize_state(raft::group_id parent_gid);

public:
    future<> stop();

    // Records the children which replace `parent_gid` on this replica, as read from the tablet
    // metadata. Creates the state if there is none yet.
    void set_children(raft::group_id parent_gid, const utils::small_vector<raft::group_id, 2>& child_gids);

    // Restores the markers the parent `parent_gid` applied before a restart, as read from its
    // system.raft_groups row by groups_manager::start() before any group starts. Creates the state
    // if any marker was applied: a parent with no marker applied gets it from set_children().
    void restore_markers(raft::group_id parent_gid, std::optional<api::timestamp_type> start_resize,
            std::optional<api::timestamp_type> end_resize);

    // Records that the parent `parent_gid` reached the resize phase `marker.kind`, stamped with
    // `marker.timestamp`. A marker of a resize with no state here is ignored rather than creating
    // one: the state is absent only once the resize has ended on this replica, and resurrecting it
    // would leave an entry nothing removes.
    //
    // Called by the applier fiber once the corresponding marker has been applied.
    void mark_resize_phase(raft::group_id parent_gid, const resize_marker& marker);

    // Drops `gid`'s part in its resize: a parent's whole state, or a child's mapping to its parent.
    // Called by the group's teardown.
    void erase_group(raft::group_id gid);

    // Called by groups_manager::update() once `child_gid` serves a tablet of its own, i.e. once
    // the resize which created it was finalized. Drops the child's mapping and the parent's
    // children, so that get_children() no longer returns them; the parent's markers stay until
    // its teardown, which needs them. A no-op if `child_gid` is not a child here.
    void finalize_resize(raft::group_id child_gid);

    // Returns the highest timestamp of a marker `parent_gid` has applied here, or api::min_timestamp
    // if it applied none or is not being resized.
    api::timestamp_type max_marker_timestamp(raft::group_id parent_gid) const;

    // Returns the parent of `child_gid`, or nullopt if it is not a child of a resize.
    std::optional<raft::group_id> get_parent_group(raft::group_id child_gid) const;

    // Returns the children which replace `parent_gid`, or none if it is not being resized or its
    // resize was finalized.
    utils::small_vector<raft::group_id, 2> get_children(raft::group_id parent_gid) const;

    // Returns true once `parent_gid` has applied start_resize, after which its children handle
    // its requests.
    bool should_handoff_requests(raft::group_id parent_gid) const;

    // Returns the end_resize timestamp of the parent of `child_gid`, once the parent has applied
    // end_resize.
    std::optional<api::timestamp_type> parent_end_resize_timestamp(raft::group_id child_gid) const;

    // Returns true while the parent of `child_gid` has not applied end_resize yet.
    bool is_held_back(raft::group_id child_gid) const;

    // Records `sm` as the state machine of `child_gid`, or clears it if `sm` is null. Does nothing
    // if `child_gid` is not a child of a resize here.
    void set_state_machine(raft::group_id child_gid, state_machine* sm);

    // Returns the state machine of `child_gid`, or nullptr if it has none or is not a child of a
    // resize here.
    state_machine* get_state_machine(raft::group_id child_gid) const;
};

} // namespace service::strong_consistency
