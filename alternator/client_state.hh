/*
 * Copyright 2026-present ScyllaDB
 *
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <optional>
#include <utility>

#include "db/timeout_clock.hh"
#include "service/client_state.hh"
#include "utils/assert.hh"

namespace alternator {

/// State belonging to one HTTP request, including its optional timeout override.
class client_state : public service::client_state {
    std::optional<db::timeout_clock::time_point> _request_deadline;
    bool _request_timeout_reported = false;

    client_state(service::client_state&& state, std::optional<db::timeout_clock::time_point> deadline, bool timeout_reported)
        : service::client_state(std::move(state)), _request_deadline(deadline), _request_timeout_reported(timeout_reported) {}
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

    // A batch can reject several partition operations. Count its HTTP request
    // once, while retaining a trace for each rejected step.
    bool mark_request_timeout_reported() {
        return !std::exchange(_request_timeout_reported, true);
    }

    /// A shard-safe snapshot that preserves the original request deadline.
    struct client_state_for_another_shard {
        service::client_state::client_state_for_another_shard state;
        std::optional<db::timeout_clock::time_point> request_deadline;
        bool request_timeout_reported;

        client_state get() const {
            return client_state(state.get(), request_deadline, request_timeout_reported);
        }
    };

    // Preserve the HTTP deadline when an operation moves to another shard;
    // reconstructing only service::client_state would discard it.
    client_state_for_another_shard move_to_other_shard() const {
        return {service::client_state::move_to_other_shard(), _request_deadline, _request_timeout_reported};
    }
};

}
