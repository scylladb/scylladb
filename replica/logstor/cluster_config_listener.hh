/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <vector>

#include <seastar/core/future.hh>

#include "db/cluster_config_manager.hh"
#include "replica/logstor/logstor_fwd.hh"

namespace replica::logstor {

// Sets the value sources of the `cluster_options` of this shard when cluster config delivers the
// values at the start, and again when a value changes.
class cluster_config_listener {
    std::vector<db::cluster_config_manager::config_callback_registration> _registrations;

public:
    // The caller must keep `options` alive until stop() returns.
    cluster_config_listener(db::cluster_config_manager& ccm, cluster_options& options);
    // Stops listening, and waits for a callback in flight.
    seastar::future<> stop();
};

}
