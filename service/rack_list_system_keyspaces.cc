/*
 * Copyright (C) 2026-present ScyllaDB
 *
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "service/rack_list_system_keyspaces.hh"

#include <algorithm>
#include <map>
#include <ranges>
#include <set>
#include <vector>

#include <fmt/ranges.h>

#include "data_dictionary/data_dictionary.hh"
#include "data_dictionary/keyspace_metadata.hh"
#include "locator/abstract_replication_strategy.hh"
#include "locator/token_metadata.hh"

bool is_internal_keyspace(std::string_view name);

namespace service {

namespace {

// (DC, rack) pairs.
using rack_set = std::set<std::pair<seastar::sstring, seastar::sstring>>;

bool is_rack_list_system_keyspace(std::string_view name) {
    return std::ranges::contains(rack_list_system_keyspaces(), name);
}

bool is_user_keyspace(std::string_view name) {
    return !is_internal_keyspace(name) && !is_rack_list_system_keyspace(name);
}

// The racks which `ksm`, a keyspace on tablets, can place replicas in: the racks its rack lists
// name, and every token-owning rack of a DC with a numeric replication factor. With `guaranteed`,
// only those which it surely places replicas in: a numeric replication factor of a DC counts
// only once it reaches the DC's rack count, so that every rack gets a replica.
rack_set replica_racks(const locator::token_metadata& tm, const data_dictionary::keyspace_metadata& ksm, bool guaranteed) {
    rack_set res;
    const auto& owners = tm.get_datacenter_racks_token_owners();
    auto add_all_racks = [&] (const seastar::sstring& dc) {
        if (auto it = owners.find(dc); it != owners.end()) {
            for (const auto& rack : it->second | std::views::keys) {
                res.emplace(dc, rack);
            }
        }
    };
    const auto strategy = locator::abstract_replication_strategy::to_qualified_class_name(ksm.strategy_name());
    if (strategy == "org.apache.cassandra.locator.NetworkTopologyStrategy") {
        for (const auto& [dc, opt] : ksm.strategy_options()) {
            const locator::replication_factor_data rf(opt);
            if (rf.is_rack_based()) {
                for (const auto& rack : rf.get_rack_list()) {
                    res.emplace(dc, rack);
                }
            } else if (rf.count() > 0) {
                auto it = owners.find(dc);
                if (!guaranteed || (it != owners.end() && rf.count() >= it->second.size())) {
                    add_all_racks(dc);
                }
            }
        }
    }
    return res;
}

rack_set difference(const rack_set& a, const rack_set& b) {
    rack_set res;
    std::ranges::set_difference(a, b, std::inserter(res, res.end()));
    return res;
}

// The racks of `racks` as "dc1: [r1, r2], dc2: [r1]".
seastar::sstring format_racks(const rack_set& racks) {
    std::map<seastar::sstring, std::vector<seastar::sstring>> by_dc;
    for (const auto& [dc, rack] : racks) {
        by_dc[dc].push_back(rack);
    }
    return fmt::format("{}", fmt::join(by_dc | std::views::transform([] (const auto& e) {
        return fmt::format("{}: [{}]", e.first, fmt::join(e.second, ", "));
    }), ", "));
}

// The rack-list system keyspaces which use tablets, by name.
std::vector<seastar::lw_shared_ptr<data_dictionary::keyspace_metadata>> system_keyspaces_on_tablets(const data_dictionary::database& db) {
    std::vector<seastar::lw_shared_ptr<data_dictionary::keyspace_metadata>> res;
    for (const auto& name : rack_list_system_keyspaces()) {
        if (auto ks = db.try_find_keyspace(name); ks && ks->metadata()->uses_tablets()) {
            res.push_back(ks->metadata());
        }
    }
    return res;
}

std::optional<seastar::sstring> check_user_keyspace(const data_dictionary::database& db, const locator::token_metadata& tm,
        const data_dictionary::keyspace_metadata& ksm) {
    if (!ksm.uses_tablets()) {
        return std::nullopt;
    }
    auto needed = replica_racks(tm, ksm, false);
    // An ALTER is checked on the racks it adds, so that a keyspace which already replicates to
    // racks the system keyspaces lack can still be altered, in particular off those racks.
    if (auto old_ks = db.try_find_keyspace(ksm.name())) {
        needed = difference(needed, replica_racks(tm, *old_ks->metadata(), false));
    }
    rack_set missing;
    std::vector<seastar::sstring> lacking;
    for (const auto& sys_ksm : system_keyspaces_on_tablets(db)) {
        auto diff = difference(needed, replica_racks(tm, *sys_ksm, true));
        if (!diff.empty()) {
            lacking.push_back(sys_ksm->name());
            missing.insert(diff.begin(), diff.end());
        }
    }
    if (missing.empty()) {
        return std::nullopt;
    }
    return fmt::format("Keyspace {} would replicate to racks which system keyspaces {} do not replicate to: {}. "
            "Add the racks to the system keyspaces with ALTER KEYSPACE first (see the system_keyspace_rack_check cluster config option).",
            ksm.name(), fmt::join(lacking, ", "), format_racks(missing));
}

std::optional<seastar::sstring> check_system_keyspace(const data_dictionary::database& db, const locator::token_metadata& tm,
        const data_dictionary::keyspace_metadata& ksm) {
    auto old_ks = db.try_find_keyspace(ksm.name());
    if (!old_ks || !old_ks->metadata()->uses_tablets()) {
        return std::nullopt;
    }
    const auto removed = difference(replica_racks(tm, *old_ks->metadata(), true), replica_racks(tm, ksm, true));
    if (removed.empty()) {
        return std::nullopt;
    }
    rack_set still_used;
    std::vector<seastar::sstring> users;
    for (const auto& keyspace : db.get_keyspaces()) {
        const auto& ks = keyspace.metadata();
        const auto& name = ks->name();
        if (!is_user_keyspace(name) || !ks->uses_tablets()) {
            continue;
        }
        rack_set used;
        std::ranges::set_intersection(replica_racks(tm, *ks, false), removed, std::inserter(used, used.end()));
        if (!used.empty()) {
            users.push_back(name);
            still_used.insert(used.begin(), used.end());
        }
    }
    if (users.empty()) {
        return std::nullopt;
    }
    std::ranges::sort(users);
    return fmt::format("System keyspace {} would stop replicating to racks which keyspaces {} replicate to: {}. "
            "Remove the racks from those keyspaces with ALTER KEYSPACE first (see the system_keyspace_rack_check cluster config option).",
            ksm.name(), fmt::join(users, ", "), format_racks(still_used));
}

}

std::optional<seastar::sstring> check_system_keyspace_racks(const data_dictionary::database& db, const locator::token_metadata& tm,
        const data_dictionary::keyspace_metadata& ksm) {
    if (is_rack_list_system_keyspace(ksm.name())) {
        return check_system_keyspace(db, tm, ksm);
    }
    if (is_internal_keyspace(ksm.name())) {
        return std::nullopt;
    }
    return check_user_keyspace(db, tm, ksm);
}

}
