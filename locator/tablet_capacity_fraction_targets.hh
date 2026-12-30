/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <unordered_map>

#include "locator/host_id.hh"

namespace locator {

/// The share of each node's storage capacity that tablet placement aims for, from the
/// tablet_capacity_fraction_target cluster config option (see docs/dev/tablet_capacity_fraction_target.md).
/// A target, not the current state: the load balancer moves replicas towards it over time.
///
/// The values are resolved from the cluster config by the caller, so that the placement code in
/// locator/ does not depend on it. A node that is not listed has the default fraction, 1.
class tablet_capacity_fraction_targets {
    std::unordered_map<host_id, double> _fractions;
public:
    /// Every node may use its whole capacity, as when the option is not set anywhere.
    static tablet_capacity_fraction_targets whole_capacity_on_every_node() {
        return {};
    }

    /// Sets the fraction of a node, a value in [0, 1].
    void set(host_id host, double fraction) {
        if (fraction == 1) {
            _fractions.erase(host);
        } else {
            _fractions.insert_or_assign(host, fraction);
        }
    }

    double get(host_id host) const {
        auto it = _fractions.find(host);
        return it == _fractions.end() ? 1 : it->second;
    }

    /// A node with fraction 0 takes no new tablet replicas unless replication cannot place them
    /// anywhere else, and the load balancer moves its replicas away.
    bool has_zero_capacity(host_id host) const {
        return get(host) == 0;
    }
};

}
