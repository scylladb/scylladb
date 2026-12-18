/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "service/strong_consistency/raft_resize_tracker.hh"

#include <seastar/core/on_internal_error.hh>

namespace service::strong_consistency {

static logging::logger logger("raft_resize_tracker");

future<> raft_resize_tracker::stop() {
    _resize_states.clear();
    _child_to_parent.clear();
    return make_ready_future<>();
}

void raft_resize_tracker::set_children(raft::group_id parent_gid, const utils::small_vector<raft::group_id, 2>& child_gids) {
    _resize_states.try_emplace(parent_gid).first->second.children = child_gids;
    for (const auto child_gid : child_gids) {
        _child_to_parent[child_gid].parent = parent_gid;
    }
}

void raft_resize_tracker::restore_markers(raft::group_id parent_gid, std::optional<api::timestamp_type> start_resize,
        std::optional<api::timestamp_type> end_resize) {
    if (!start_resize && !end_resize) {
        return;
    }
    _resize_states.try_emplace(parent_gid);
    if (start_resize) {
        mark_resize_phase(parent_gid, resize_marker{
            .kind = resize_marker_kind::start_resize,
            .timestamp = *start_resize,
        });
    }
    if (end_resize) {
        mark_resize_phase(parent_gid, resize_marker{
            .kind = resize_marker_kind::end_resize,
            .timestamp = *end_resize,
        });
    }
}

void raft_resize_tracker::mark_resize_phase(raft::group_id parent_gid, const resize_marker& marker) {
    auto it = _resize_states.find(parent_gid);
    if (it == _resize_states.end()) {
        logger.debug("group {}: a marker was applied after its resize ended here, ignoring it", parent_gid);
        return;
    }
    // The markers are monotonic: marking a phase which was already reached, which happens
    // whenever a state is reloaded, is a no-op.
    auto& state = it->second;
    state.max_marker_timestamp = std::max(state.max_marker_timestamp, marker.timestamp);
    switch (marker.kind) {
    case resize_marker_kind::start_resize:
        if (!state.start_resize) {
            logger.debug("group {}: start_resize applied, writes are now served by the children", parent_gid);
            state.start_resize = true;
        }
        return;
    case resize_marker_kind::end_resize:
        if (!state.end_resize) {
            logger.debug("group {}: end_resize applied, its log is final here", parent_gid);
            state.end_resize = true;
            state.end_resize_timestamp = marker.timestamp;
        }
        return;
    }
}

void raft_resize_tracker::erase_resize_state(raft::group_id parent_gid) {
    auto it = _resize_states.find(parent_gid);
    if (it == _resize_states.end()) {
        return;
    }
    if (!it->second.end_resize) {
        // The resize ended early: the node is shutting down, the table was dropped, or the parent
        // left this shard while the node was down.
        logger.debug("group {}: resize ended before end_resize was applied", parent_gid);
    }
    _resize_states.erase(it);
    logger.debug("group {}: resize is over, dropped its state", parent_gid);
}

void raft_resize_tracker::erase_group(raft::group_id gid) {
    const auto it = _child_to_parent.find(gid);
    if (it == _child_to_parent.end()) {
        // The parent itself, so its resize is over either way.
        erase_resize_state(gid);
        return;
    }
    // A child drops only its own mapping. Its parent is torn down on its own, together with it or
    // after it, and dropping the state is that teardown's part.
    logger.debug("group {}: dropped the mapping of its child {}", it->second.parent, gid);
    _child_to_parent.erase(it);
}

void raft_resize_tracker::finalize_resize(raft::group_id child_gid) {
    const auto it = _child_to_parent.find(child_gid);
    if (it == _child_to_parent.end()) {
        return;
    }
    logger.debug("group {}: the resize of its parent {} is finalized", child_gid, it->second.parent);
    // The parent's teardown, which drops its state, is scheduled only by the update() which
    // finalizes the resize, after this call.
    const auto state_it = _resize_states.find(it->second.parent);
    if (state_it == _resize_states.end()) {
        on_internal_error(logger, format("finalize_resize({}): its parent {} has no resize state", child_gid, it->second.parent));
    }
    state_it->second.children.clear();
    _child_to_parent.erase(it);
}

api::timestamp_type raft_resize_tracker::max_marker_timestamp(raft::group_id parent_gid) const {
    auto it = _resize_states.find(parent_gid);
    return it != _resize_states.end() ? it->second.max_marker_timestamp : api::min_timestamp;
}

std::optional<raft::group_id> raft_resize_tracker::get_parent_group(raft::group_id child_gid) const {
    auto it = _child_to_parent.find(child_gid);
    if (it != _child_to_parent.end()) {
        return it->second.parent;
    }
    return std::nullopt;
}

utils::small_vector<raft::group_id, 2> raft_resize_tracker::get_children(raft::group_id parent_gid) const {
    auto it = _resize_states.find(parent_gid);
    if (it != _resize_states.end()) {
        return it->second.children;
    }
    return {};
}

bool raft_resize_tracker::should_handoff_requests(raft::group_id parent_gid) const {
    auto it = _resize_states.find(parent_gid);
    return it != _resize_states.end() && it->second.start_resize;
}

std::optional<api::timestamp_type> raft_resize_tracker::parent_end_resize_timestamp(raft::group_id child_gid) const {
    const auto parent_gid = get_parent_group(child_gid);
    if (!parent_gid) {
        return std::nullopt;
    }
    const auto it = _resize_states.find(*parent_gid);
    if (it == _resize_states.end() || !it->second.end_resize) {
        return std::nullopt;
    }
    return it->second.end_resize_timestamp;
}

bool raft_resize_tracker::is_held_back(raft::group_id child_gid) const {
    const auto parent_gid = get_parent_group(child_gid);
    if (!parent_gid) {
        return false;
    }
    const auto it = _resize_states.find(*parent_gid);
    // If the parent has no state, the node is shutting down or the table was dropped.
    return it == _resize_states.end() || !it->second.end_resize;
}

void raft_resize_tracker::set_state_machine(raft::group_id child_gid, state_machine* sm) {
    if (const auto it = _child_to_parent.find(child_gid); it != _child_to_parent.end()) {
        it->second.sm = sm;
    }
}

state_machine* raft_resize_tracker::get_state_machine(raft::group_id child_gid) const {
    const auto it = _child_to_parent.find(child_gid);
    return it != _child_to_parent.end() ? it->second.sm : nullptr;
}

} // namespace service::strong_consistency
