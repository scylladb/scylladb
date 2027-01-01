/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/pitr/repair.hh"

#include <algorithm>
#include <map>
#include <set>
#include <stdexcept>

#include <fmt/format.h>
#include <fmt/ranges.h>
#include <seastar/core/coroutine.hh>
#include <seastar/coroutine/maybe_yield.hh>

#include "gms/gossiper.hh"
#include "locator/tablets.hh"
#include "locator/token_metadata.hh"
#include "service/storage_service.hh"
#include "utils/log.hh"

namespace db::pitr {

static logging::logger rlogger("pitr_repair");

// How often to check that the nodes are still alive.
static constexpr std::chrono::seconds check_interval{1};

namespace {

struct repair_plan {
    // Whether any tablet has more than one replica.
    bool needed = false;
    // The replicas that are down.
    std::set<locator::host_id> left_out;
};

}

// Throws if the table can't be ready after a repair of only its live replicas.
static future<repair_plan> plan_repair(service::storage_service& ss, table_id table, tombstone_gc_mode gc_mode) {
    repair_plan plan;
    const auto tm = ss.get_token_metadata_ptr();
    const auto& topology = tm->get_topology();
    const auto& tmap = tm->tablets().get_tablet_map(table);
    co_await tmap.for_each_tablet([&] (locator::tablet_id id, const locator::tablet_info& info) -> future<> {
        plan.needed |= info.replicas.size() > 1;
        // For each datacenter, how many replicas there are, and how many live.
        std::map<sstring, std::pair<size_t, size_t>> counts;
        bool any_down = false;
        for (const auto& replica : info.replicas) {
            const auto* node = topology.find_node(replica.host);
            if (!node || node->is_excluded()) {
                throw std::runtime_error(fmt::format("node {} is permanently down, waiting until other nodes replace it as a replica of the table", replica.host));
            }
            auto& [all, live] = counts[node->dc_rack().dc];
            ++all;
            if (ss.gossiper().is_alive(replica.host)) {
                ++live;
            } else {
                any_down = true;
                plan.left_out.insert(replica.host);
            }
        }
        co_await coroutine::maybe_yield();
        if (!any_down) {
            co_return;
        }
        for (const auto& [dc, count] : counts) {
            if (count.second < count.first / 2 + 1) {
                throw std::runtime_error(fmt::format("only {} of the {} replicas of tablet {} in datacenter {} are up (down: {})",
                        count.second, count.first, id, dc, plan.left_out));
            }
        }
        // A tombstone must not be purged while a replica that is down may have
        // the data that it deletes, but not the tombstone. In the mode "repair",
        // tombstones are purged only after a repair of all the replicas. A
        // repair from before the restore wrote all the data doesn't count.
        if (gc_mode == tombstone_gc_mode::timeout || gc_mode == tombstone_gc_mode::immediate) {
            throw std::runtime_error(fmt::format("nodes {} are down, and tombstone_gc of the table will not wait for them to be repaired", plan.left_out));
        }
        if (gc_mode == tombstone_gc_mode::repair && info.repair_time != db_clock::time_point()) {
            throw std::runtime_error(fmt::format("nodes {} are down, and tablet {} was already repaired before the restore wrote all its data", plan.left_out, id));
        }
    });
    co_return plan;
}

// Another leader may have started a repair, which may be waiting for a node that
// is down now. There can be only one request for each tablet.
static future<> delete_other_repairs(service::storage_service& ss, table_id table) {
    std::set<locator::tablet_task_id> ids;
    {
        const auto tm = ss.get_token_metadata_ptr();
        co_await tm->tablets().get_tablet_map(table).for_each_tablet([&] (locator::tablet_id, const locator::tablet_info& info) -> future<> {
            for (const auto* request : {info.repair_task_info.get(), info.pending_repair_request.get()}) {
                if (request && request->is_user_repair_request()) {
                    ids.insert(request->tablet_task_id);
                }
            }
            co_await coroutine::maybe_yield();
        });
    }
    for (auto id : ids) {
        co_await ss.del_repair_tablet_request(table, id);
    }
}

static future<restore_repair_request> request_repair(service::storage_service& ss, table_id table, std::set<locator::host_id> left_out) {
    // Without a filter, the repair would wait for the nodes that are down.
    std::unordered_set<locator::host_id> hosts;
    if (!left_out.empty()) {
        const auto tm = ss.get_token_metadata_ptr();
        tm->get_topology().for_each_node([&] (const locator::node& node) {
            // Not only those that are alive now: if another one just went down,
            // the repair must not succeed without it.
            if (node.is_member() && !left_out.contains(node.host_id())) {
                hosts.insert(node.host_id());
            }
        });
        rlogger.info("Repairing the restored table {} without the nodes that are down: {}", table, left_out);
    } else {
        rlogger.info("Repairing the restored table {}", table);
    }
    const auto mode = hosts.empty() ? locator::default_tablet_repair_incremental_mode : locator::tablet_repair_incremental_mode::disabled;
    const auto response = co_await ss.add_repair_tablet_request(table, service::storage_service::all_tokens_tag(), hosts, {}, false, mode);
    co_return restore_repair_request{.id = utils::UUID(response.at("tablet_task_id")), .left_out = std::move(left_out)};
}

future<> repair_restored_table(service::storage_service& ss, table_id table, tombstone_gc_mode gc_mode,
        noncopyable_function<bool(locator::host_id)> has_no_data, std::optional<restore_repair_request>& request,
        noncopyable_function<future<>()> save, abort_source& as) {
    using repair_state = service::storage_service::tablet_repair_state;
    auto table_exists = [&] {
        return ss.get_token_metadata().tablets().has_tablet_map(table);
    };

    if (!table_exists()) {
        co_return;
    }
    auto check_left_out = [&] (const std::set<locator::host_id>& left_out) {
        for (auto host : left_out) {
            // It may have the only copy of some of the data.
            if (!has_no_data(host)) {
                throw std::runtime_error(fmt::format("node {} went down before the restored table was repaired", host));
            }
        }
    };
    const auto plan = co_await plan_repair(ss, table, gc_mode);
    check_left_out(plan.left_out);
    if (!plan.needed || !table_exists()) {
        co_return;
    }
    if (request && (request->left_out != plan.left_out
            || co_await ss.wait_for_tablet_repair(table, locator::tablet_task_id(request->id), std::chrono::milliseconds(0)) == repair_state::deleted)) {
        request.reset();
    }
    if (request) {
        rlogger.info("Waiting for the repair of the restored table {} that was already requested: {}", table, request->id);
    } else {
        co_await delete_other_repairs(ss, table);
        as.check();
        request = co_await request_repair(ss, table, plan.left_out);
        co_await save();
    }
    const auto id = locator::tablet_task_id(request->id);

    auto check_same_down = [&] () -> future<> {
        const auto now = co_await plan_repair(ss, table, gc_mode);
        if (now.left_out != plan.left_out) {
            throw std::runtime_error("other nodes are down than when the repair of the restored table began");
        }
        check_left_out(now.left_out);
    };
    auto state = repair_state::running;
    while (state == repair_state::running) {
        as.check();
        state = co_await ss.wait_for_tablet_repair(table, id, check_interval);
        if (!table_exists()) {
            co_return;
        }
        if (state == repair_state::running) {
            // If another replica went down, the repair would try again until
            // it is up.
            co_await check_same_down();
        }
    }
    if (state == repair_state::deleted) {
        request.reset();
        throw std::runtime_error("the repair of the restored table was aborted");
    }
    // If a node came back, it was not repaired, but the reasons to leave it out
    // are no longer true.
    if (!plan.left_out.empty()) {
        co_await check_same_down();
    }
    rlogger.info("Repaired the restored table {}", table);
}

}
