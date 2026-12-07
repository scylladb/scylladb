/*
 * Copyright (C) 2026-present ScyllaDB
 *
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "service/topology_utils.hh"

#include "db/cluster_config_manager.hh"
#include "db/cluster_config_registry.hh"
#include "db/system_keyspace.hh"
#include "locator/abstract_replication_strategy.hh"
#include "locator/tablets.hh"
#include "replica/database.hh"
#include "service/auto_rf_keyspaces.hh"
#include "service/topology_coordinator.hh"
#include "service/topology_state_machine.hh"
#include "utils/on_internal_error.hh"

#include <algorithm>

#include <seastar/coroutine/maybe_yield.hh>

namespace service {

const std::vector<auto_rf_keyspace>& auto_rf_keyspaces() {
    static const std::vector<auto_rf_keyspace> keyspaces = {{
        {.name = sstring(audit_keyspace_name), .racks_per_dc = audit_rf_goal_per_dc},
        {.name = sstring(system_traces_keyspace_name), .racks_per_dc = system_traces_rf_goal_per_dc},
    }};
    return keyspaces;
}

bool is_auto_rf_keyspace(std::string_view ks_name) {
    return std::ranges::any_of(auto_rf_keyspaces(), [&] (const auto_rf_keyspace& ks) { return ks.name == ks_name; });
}

future<bool> ongoing_rf_change(const topology& topology, db::system_keyspace& sys_ks, const group0_guard& guard, sstring ks) {
    auto ongoing_ks_rf_change = [&] (utils::UUID request_id) -> future<bool> {
        // The row may be gone (it has a TTL); this runs on every pass of the reconciler,
        // so a missing row must not be an error.
        auto req_entry = co_await sys_ks.get_topology_request_entry_opt(request_id);
        co_return req_entry && std::holds_alternative<global_topology_request>(req_entry->request_type) &&
            std::get<global_topology_request>(req_entry->request_type) == global_topology_request::keyspace_rf_change &&
            req_entry->new_keyspace_rf_change_ks_name.has_value() && req_entry->new_keyspace_rf_change_ks_name.value() == ks;
    };
    if (topology.global_request_id.has_value()) {
        auto req_id = topology.global_request_id.value();
        if (co_await ongoing_ks_rf_change(req_id)) {
            co_return true;
        }
    }
    for (auto request_id : topology.paused_rf_change_requests) {
        if (co_await ongoing_ks_rf_change(request_id)) {
            co_return true;
        }
    }
    for (auto request_id : topology.global_requests_queue) {
        if (co_await ongoing_ks_rf_change(request_id)) {
            co_return true;
        }
    }
    for (auto request_id : topology.ongoing_rf_changes) {
        if (co_await ongoing_ks_rf_change(request_id)) {
            co_return true;
        }
    }
    co_return false;
}

future<bool> auto_rf_change_ongoing(const topology& topology, db::system_keyspace& sys_ks, const group0_guard& guard) {
    for (const auto& [ks_name, goal] : auto_rf_keyspaces()) {
        if (co_await ongoing_rf_change(topology, sys_ks, guard, ks_name)) {
            co_return true;
        }
    }
    co_return false;
}

static bool contains_rack(const rack_map& racks, const sstring& dc, const sstring& rack) {
    auto it = racks.find(dc);
    return it != racks.end() && it->second.contains(rack);
}

// A rack of `rack_list` which no non-auto-RF tablets keyspace uses any more, one
// without a usable node first, so that the racks kept can hold replicas. A DC's
// last rack is never given up, nor any rack while no eligible keyspace exists
// (nothing then says where the operator wants the system keyspaces).
static std::optional<sstring> find_ineligible_rack(const auto_rf_racks& racks, const sstring& dc, const locator::rack_list& rack_list) {
    if (racks.eligible.empty() || rack_list.size() < 2) {
        return std::nullopt;
    }
    std::optional<sstring> ineligible;
    for (const auto& rack : rack_list) {
        if (contains_rack(racks.eligible, dc, rack)) {
            continue;
        }
        if (!contains_rack(racks.usable, dc, rack)) {
            return rack;
        }
        if (!ineligible) {
            ineligible = rack;
        }
    }
    return ineligible;
}

rack_map get_auto_rf_eligible_racks(const replica::database& db) {
    rack_map eligible;
    for (const auto& [ks_name, ks] : db.get_keyspaces()) {
        auto ks_md = ks->metadata();
        if (is_auto_rf_keyspace(ks_name) || !ks_md->uses_tablets()) {
            continue;
        }
        for (const auto& [dc, rf] : ks_md->strategy_options()) {
            // Auto-RF runs where rack lists are enforced, so a numeric RF is not expected.
            if (auto rf_data = locator::replication_factor_data(rf); rf_data.is_rack_based() && !rf_data.get_rack_list().empty()) {
                eligible[dc].insert(rf_data.get_rack_list().begin(), rf_data.get_rack_list().end());
            }
        }
    }
    return eligible;
}

auto_rf_racks get_auto_rf_racks(const replica::database& db, const topology& topo) {
    auto_rf_racks racks;
    racks.eligible = get_auto_rf_eligible_racks(db);
    const auto& excluded = topo.excluded_tablet_nodes;
    for (const auto& [id, rs] : topo.normal_nodes) {
        if (rs.ring && !rs.ring->tokens.empty() && !excluded.contains(id)) {
            racks.usable[rs.datacenter].insert(rs.rack);
            if (contains_rack(racks.eligible, rs.datacenter, rs.rack)) {
                racks.allowed[rs.datacenter].insert(rs.rack);
            }
        }
    }
    return racks;
}

lw_shared_ptr<data_dictionary::keyspace_metadata> auto_rf_keyspace_metadata(const replica::database& db, const sstring& ks_name) {
    if (!db.has_keyspace(ks_name)) {
        rtlogger.debug("Keyspace {} does not exist, skipping", ks_name);
        return nullptr;
    }
    auto ks_md = db.find_keyspace(ks_name).metadata();
    if (!ks_md->uses_tablets()) {
        rtlogger.debug("Keyspace {} is using vnodes, skipping", ks_name);
        return nullptr;
    }
    return ks_md;
}

std::optional<locator::replication_strategy_config_options> next_auto_rf_change(
        const data_dictionary::keyspace_metadata& ks_md, size_t goal, const auto_rf_racks& racks) {
    const auto& ks_name = ks_md.name();
    const auto& options = ks_md.strategy_options();
    if (!locator::uses_rack_list_exclusively(options)) {
        return std::nullopt;
    }

    auto with_racks = [&] (const sstring& dc, locator::rack_list rack_list) {
        auto new_options = options;
        new_options[dc] = std::move(rack_list);
        return new_options;
    };

    for (const auto& [dc, rf] : options) {
        auto rack_list = locator::replication_factor_data(rf).get_rack_list();
        if (auto rack = find_ineligible_rack(racks, dc, rack_list)) {
            rtlogger.debug("Keyspace {} replicates to rack {} of DC {}, which is no longer eligible, removing it", ks_name, *rack, dc);
            std::erase(rack_list, *rack);
            return with_racks(dc, std::move(rack_list));
        }
    }

    for (const auto& [dc, rf] : options) {
        auto rack_list = locator::replication_factor_data(rf).get_rack_list();
        auto it = racks.allowed.find(dc);
        if (rack_list.size() >= goal || it == racks.allowed.end()) {
            continue;
        }
        // The allowed racks the keyspace does not replicate to yet.
        std::vector<sstring> missing_racks;
        std::ranges::set_difference(it->second, rack_list | std::ranges::to<std::set<sstring>>(), std::back_inserter(missing_racks));
        if (!missing_racks.empty()) {
            rtlogger.debug("Keyspace {} is below the RF goal {} on DC {}, adding rack {}", ks_name, goal, dc, missing_racks.front());
            rack_list.push_back(missing_racks.front());
            return with_racks(dc, std::move(rack_list));
        }
    }

    for (const auto& [dc, dc_racks] : racks.allowed) {
        if (!options.contains(dc)) {
            rtlogger.debug("Keyspace {} does not replicate to DC {}, adding rack {}", ks_name, dc, *dc_racks.begin());
            return with_racks(dc, locator::rack_list{*dc_racks.begin()});
        }
    }
    return std::nullopt;
}

future<bool> auto_rf_change_ongoing(const topology& topology, db::system_keyspace& sys_ks) {
    // Without a guard or the read/apply mutex the topology can be reloaded while the
    // request rows are read, so take the request ids out of it first.
    std::vector<utils::UUID> request_ids;
    if (topology.global_request_id) {
        request_ids.push_back(*topology.global_request_id);
    }
    request_ids.insert(request_ids.end(), topology.paused_rf_change_requests.begin(), topology.paused_rf_change_requests.end());
    request_ids.insert(request_ids.end(), topology.global_requests_queue.begin(), topology.global_requests_queue.end());
    request_ids.insert(request_ids.end(), topology.ongoing_rf_changes.begin(), topology.ongoing_rf_changes.end());
    for (const auto& request_id : request_ids) {
        auto req_entry = co_await sys_ks.get_topology_request_entry_opt(request_id);
        if (req_entry && std::holds_alternative<global_topology_request>(req_entry->request_type) &&
                std::get<global_topology_request>(req_entry->request_type) == global_topology_request::keyspace_rf_change &&
                req_entry->new_keyspace_rf_change_ks_name && is_auto_rf_keyspace(*req_entry->new_keyspace_rf_change_ks_name)) {
            co_return true;
        }
    }
    co_return false;
}

future<bool> auto_rf_converged(const replica::database& db, const topology& topo, db::system_keyspace& sys_ks) {
    // The caller holds the group0 read/apply mutex, so this sees whole commands only.
    const auto racks = get_auto_rf_racks(db, topo);
    // The token metadata can be replaced outside group0 (snitch reconfiguration), so
    // keep it alive across the suspension points below.
    const auto tmptr = db.get_token_metadata_ptr();
    const auto& tablets = tmptr->tablets();
    const auto& topology = tmptr->get_topology();
    for (const auto& [ks_name, goal] : auto_rf_keyspaces()) {
        auto ks_md = auto_rf_keyspace_metadata(db, ks_name);
        if (!ks_md) {
            continue;
        }
        if (next_auto_rf_change(*ks_md, goal, racks)) {
            co_return false;
        }
        // The schema alone is not enough: a plain RF change commits the new replication
        // with its rebuilds, and a rebuild which fails is rolled back and retried later.
        // Every tablet needs one replica in each listed rack and none elsewhere.
        // Auto-RF leaves a keyspace with a numeric RF alone (next_auto_rf_change()).
        if (ks_md->strategy_options().empty() || !locator::uses_rack_list_exclusively(ks_md->strategy_options())) {
            continue;
        }
        rack_map expected;
        size_t expected_replicas = 0;
        for (const auto& [dc, rf] : ks_md->strategy_options()) {
            const auto rack_list = locator::replication_factor_data(rf).get_rack_list();
            if (!rack_list.empty()) {
                expected[dc].insert(rack_list.begin(), rack_list.end());
                expected_replicas += rack_list.size();
            }
        }
        for (const auto& [cf_name, s] : ks_md->cf_meta_data()) {
            if (!tablets.has_tablet_map(s->id())) {
                continue;
            }
            for (const auto& tinfo : tablets.get_tablet_map(s->id()).tablets()) {
                rack_map replicas;
                for (const auto& r : tinfo.replicas) {
                    const auto* node = topology.find_node(r.host);
                    if (!node) {
                        co_return false;
                    }
                    replicas[node->dc_rack().dc].insert(node->dc_rack().rack);
                }
                if (tinfo.replicas.size() != expected_replicas || replicas != expected) {
                    co_return false;
                }
                co_await coroutine::maybe_yield();
            }
        }
    }
    co_return !co_await auto_rf_change_ongoing(topo, sys_ks);
}

bool auto_rf_switch_on(const db::cluster_config_manager& ccm, const gms::feature_service& features) {
    const auto* option = db::cluster_config_registry::find(db::cluster_config_registry::option_name::auto_replication_enabled);
    if (!option) {
        on_internal_error(rtlogger, "auto_replication_enabled is not a registered cluster config option");
    }
    if (!db::cluster_config_registry::is_supported(*option, features) || !ccm.is_ready()) {
        return true;
    }
    return ccm.resolve_boolean_config(*option, {});
}

}
