/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "utils/updateable_value.hh"
#include "replica/logstor/logstor_fwd.hh"

namespace replica::logstor {

// Holds the values of the logstor options of cluster config on one shard, with one value source
// for each option. A source has the default of its option until cluster config delivers a value.
struct cluster_options {
    utils::updateable_value_source<double> critical_disk_utilization_level{default_critical_disk_utilization_level};
    utils::updateable_value_source<double> critical_memory_utilization_level{default_critical_memory_utilization_level};
};

} // namespace replica::logstor
