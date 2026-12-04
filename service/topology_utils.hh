/*
 * Copyright (C) 2026-present ScyllaDB
 *
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <seastar/core/future.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/sstring.hh>

#include <optional>
#include <set>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "locator/abstract_replication_strategy_fwd.hh"

namespace db {
class system_keyspace;
class cluster_config_manager;
}

namespace gms {
class feature_service;
}

namespace data_dictionary {
class keyspace_metadata;
}

namespace replica {
class database;
}

namespace service {

struct topology;
class group0_guard;

// A keyspace whose replication the topology coordinator manages (auto-RF).
struct auto_rf_keyspace {
    seastar::sstring name;
    // The number of racks per DC the keyspace aims for.
    unsigned racks_per_dc;
};

const std::vector<auto_rf_keyspace>& auto_rf_keyspaces();

bool is_auto_rf_keyspace(std::string_view ks_name);

seastar::future<bool> ongoing_rf_change(const topology& topology, db::system_keyspace& sys_ks, const group0_guard& guard, seastar::sstring ks);

// Whether some auto-RF keyspace has a keyspace_rf_change queued or in flight.
seastar::future<bool> auto_rf_change_ongoing(const topology& topology, db::system_keyspace& sys_ks, const group0_guard& guard);

// The same, for a caller without a group0 guard: it reads the locally applied state.
// Without the group0 read/apply mutex held, the answer can be stale.
seastar::future<bool> auto_rf_change_ongoing(const topology& topology, db::system_keyspace& sys_ks);

// Racks by DC.
using rack_map = std::unordered_map<seastar::sstring, std::set<seastar::sstring>>;

// Where the auto-RF keyspaces may replicate, computed once per reconciler pass.
struct auto_rf_racks {
    // The racks some non-auto-RF tablets keyspace lists: the racks the auto-RF
    // keyspaces follow. A rack outside this set is given up.
    rack_map eligible;
    // The racks with a token-owning, non-excluded normal node.
    rack_map usable;
    // The eligible racks which are usable: the racks an auto-RF keyspace may be
    // extended into.
    rack_map allowed;
};

// The racks the non-auto-RF tablets keyspaces list, by DC: auto_rf_racks::eligible.
rack_map get_auto_rf_eligible_racks(const replica::database& db);

auto_rf_racks get_auto_rf_racks(const replica::database& db, const topology& topo);

// The metadata of an auto-RF keyspace, or null if it does not exist or is on
// vnodes: auto-RF only manages tablets keyspaces.
seastar::lw_shared_ptr<data_dictionary::keyspace_metadata> auto_rf_keyspace_metadata(const replica::database& db, const seastar::sstring& ks_name);

// The replication options auto-RF gives the keyspace next, or nullopt if it has
// nothing to change. One step per change, tried in this order: give up a rack
// which is no longer eligible, add a rack to a DC below the goal, add a DC.
// Auto-RF manages rack lists only: a keyspace with a numeric RF is left alone.
std::optional<locator::replication_strategy_config_options> next_auto_rf_change(
        const data_dictionary::keyspace_metadata& ks_md, size_t goal, const auto_rf_racks& racks);

// Whether auto-RF has nothing left to do: no auto-RF keyspace on tablets has a next
// change, none has a keyspace_rf_change queued or in flight, and every tablet of their
// tables has exactly one replica in each listed rack. Reads the locally applied group0 state, so it is the
// same on every node which has applied it, whichever node coordinates the topology.
// Hold the group0 read/apply mutex around it: a command is applied in steps.
seastar::future<bool> auto_rf_converged(const replica::database& db, const topology& topo, db::system_keyspace& sys_ks);

// Whether the auto_replication_enabled cluster config option lets auto-RF schedule
// changes. On until every node knows the option, which is its default.
bool auto_rf_switch_on(const db::cluster_config_manager& ccm, const gms::feature_service& features);

}
