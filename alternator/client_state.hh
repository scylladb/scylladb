/*
 * Copyright 2026-present ScyllaDB
 *
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <optional>
#include <utility>

#include <seastar/core/abort_source.hh>

#include "db/timeout_clock.hh"
#include "service/client_state.hh"
#include "utils/assert.hh"

namespace alternator {

/// State belonging to one HTTP request, including its optional timeout override.
class client_state : public service::client_state {
    std::optional<db::timeout_clock::time_point> _request_deadline;
    seastar::abort_source* _client_gone = nullptr;

    client_state(service::client_state&& state, std::optional<db::timeout_clock::time_point> deadline)
        : service::client_state(std::move(state)), _request_deadline(deadline) {}
public:
    using service::client_state::client_state;

    // A request has one deadline: set it once, before the operation starts.
    void set_request_deadline(db::timeout_clock::time_point deadline) {
        throwing_assert(!_request_deadline);
        _request_deadline = deadline;
    }

    // The X-Scylla-Timeout deadline. nullopt if the request has no header, and
    // for control operations. Then each backend step uses
    // executor::default_timeout().
    std::optional<db::timeout_clock::time_point> request_deadline() const {
        return _request_deadline;
    }

    // True if the request has an X-Scylla-Timeout deadline, and it has passed.
    bool request_deadline_passed() const {
        return _request_deadline && *_request_deadline <= db::timeout_clock::now();
    }

    // The abort_source of the request's connection, which is aborted when the
    // client closes the connection. It belongs to the connection's shard. Set it
    // once, before the operation starts.
    void set_client_gone(seastar::abort_source* client_gone) {
        throwing_assert(!_client_gone);
        _client_gone = client_gone;
    }

    // The connection's abort_source, or nullptr: on another shard, and for a
    // request that does not come from an HTTP connection.
    seastar::abort_source* client_gone_source() const {
        return _client_gone;
    }

    // True if the client closed the connection of this request.
    bool client_gone() const {
        return _client_gone && _client_gone->abort_requested();
    }

    /// A shard-safe snapshot that preserves the original request deadline. The
    /// connection's abort_source stays on its shard.
    struct client_state_for_another_shard {
        service::client_state::client_state_for_another_shard state;
        std::optional<db::timeout_clock::time_point> request_deadline;

        client_state get() const {
            return client_state(state.get(), request_deadline);
        }
    };

    // Hide the base method: reconstructing only service::client_state would
    // discard the HTTP deadline when an operation moves to another shard.
    client_state_for_another_shard move_to_other_shard() const {
        return {service::client_state::move_to_other_shard(), _request_deadline};
    }
};

}
