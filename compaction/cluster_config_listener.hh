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

namespace compaction {

class compaction_manager;

// Applies the cluster config options of compaction to this shard's compaction manager, once
// cluster config delivers them at startup, and again whenever they change. Until the first
// delivery, the compaction manager uses their defaults.
class cluster_config_listener {
    std::vector<db::cluster_config_manager::config_callback_registration> _registrations;
public:
    cluster_config_listener(db::cluster_config_manager& ccm, compaction_manager& cm);
    // Stops listening, and waits for a callback in flight.
    seastar::future<> stop();
};

}
