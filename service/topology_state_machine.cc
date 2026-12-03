/*
 * Copyright (C) 2022-present ScyllaDB
 *
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 */

#include "topology_state_machine.hh"
#include <algorithm>
#include <seastar/core/coroutine.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include "utils/log.hh"
#include "db/system_keyspace.hh"
#include "gms/gossiper.hh"
#include "replica/database.hh"
#include "locator/tablets.hh"
#include "topology_mutation.hh"
#include "raft/raft_group0_client.hh"
#include "raft/raft_group0.hh"

namespace service {

logging::logger tsmlogger("topology_state_machine");

const std::pair<const raft::server_id, replica_state>* topology::find(raft::server_id id) const {
    auto it = normal_nodes.find(id);
    if (it != normal_nodes.end()) {
        return &*it;
    }
    it = transition_nodes.find(id);
    if (it != transition_nodes.end()) {
        return &*it;
    }
    it = new_nodes.find(id);
    if (it != new_nodes.end()) {
        return &*it;
    }
    return nullptr;
}

bool topology::contains(raft::server_id id) {
    return normal_nodes.contains(id) ||
           transition_nodes.contains(id) ||
           new_nodes.contains(id) ||
           left_nodes.contains(id);
}

bool topology::is_busy() const {
    return tstate.has_value();
}

// Hosts in `wanted` holding any tablet replica (current, pending or leaving), as in has_replica_on(); stops once all are found.
static future<std::unordered_set<locator::host_id>> hosts_with_tablet_replicas(const locator::tablet_metadata& tablets,
        const std::unordered_set<locator::host_id>& wanted) {
    std::unordered_set<locator::host_id> hosts;
    if (wanted.empty()) {
        co_return hosts;
    }
    auto note = [&] (locator::host_id h) {
        if (wanted.contains(h)) {
            hosts.insert(h);
        }
    };
    for (auto&& [id, map] : tablets.all_tables_ungrouped()) {
        for (auto&& tablet : map->tablet_ids()) {
            auto& tinfo = map->get_tablet_info(tablet);
            for (auto&& r : tinfo.replicas) {
                note(r.host);
            }
            auto* trinfo = map->get_tablet_transition_info(tablet);
            if (trinfo && trinfo->pending_replica) {
                note(trinfo->pending_replica->host);
            }
            if (hosts.size() == wanted.size()) {
                co_return hosts;
            }
            co_await coroutine::maybe_yield();
        }
    }
    co_return hosts;
}

future<> topology::update_tablet_dependent_state(const locator::tablet_metadata& tablets, const gms::feature_service& features) {
    std::unordered_set<locator::host_id> wanted;
    for (const auto& [id, _] : left_nodes_rs) {
        wanted.insert(locator::host_id(id.uuid()));
    }
    if (features.parallel_tablet_draining) {
        for (const auto& [id, req] : requests) {
            if (req == topology_request::leave || req == topology_request::remove) {
                wanted.insert(locator::host_id(id.uuid()));
            }
        }
    }
    auto hosts_with_replicas = co_await hosts_with_tablet_replicas(tablets, wanted);

    // left_nodes_rs: drop nodes that no longer have a tablet replica; new
    // `left` nodes are added by the caller, not here.
    std::erase_if(left_nodes_rs, [&] (auto& kv) {
        return !hosts_with_replicas.contains(locator::host_id(kv.first.uuid()));
    });
    excluded_tablet_nodes = ignored_nodes;
    for (const auto& [id, _] : left_nodes_rs) {
        excluded_tablet_nodes.insert(id);
    }

    if (features.parallel_tablet_draining) {
        // paused_requests is fully derived from requests + tablet placement,
        // so rebuild it from scratch rather than only ever adding to it.
        paused_requests.clear();
        for (auto&& [node, req] : requests) {
            if ((req == topology_request::leave || req == topology_request::remove)
                    && hosts_with_replicas.contains(locator::host_id(node.uuid()))) {
                paused_requests.emplace(node, req);
            }
        }
    }
}

raft::server_id topology::parse_replaced_node(const std::optional<request_param>& req_param) {
    if (req_param) {
        auto *param = std::get_if<replace_param>(&*req_param);
        if (param) {
            return param->replaced_id;
        }
    }
    return {};
}

std::optional<request_param> topology::get_request_param(raft::server_id id) const {
    auto rit = req_param.find(id);
    if (rit != req_param.end()) {
        return rit->second;
    }
    return std::nullopt;
};

std::optional<topology_request> topology::get_request(raft::server_id id) const {
    auto it = requests.find(id);
    if (it != requests.end()) {
        return it->second;
    }
    return std::nullopt;
};

std::set<sstring> calculate_not_yet_enabled_features(const std::set<sstring>& enabled_features, const auto& supported_features) {
    std::set<sstring> to_enable;
    bool first = true;

    for (const auto& supported_features : supported_features) {
        if (!first && to_enable.empty()) {
            break;
        }

        if (first) {
            // This is the first node that we process.
            // Calculate the set of features that this node understands
            // but are not enabled yet.
            std::ranges::set_difference(supported_features, enabled_features, std::inserter(to_enable, to_enable.begin()));
            first = false;
        } else {
            // Erase the elements that this node doesn't support
            std::erase_if(to_enable, [&supported_features = supported_features] (const sstring& f) {
                return !supported_features.contains(f);
            });
        }
    }

    return to_enable;
}

std::set<sstring> topology_features::calculate_not_yet_enabled_features() const {
    return ::service::calculate_not_yet_enabled_features(
            enabled_features,
            normal_supported_features | std::views::values);
}

std::set<sstring> topology::calculate_not_yet_enabled_features() const {
    return ::service::calculate_not_yet_enabled_features(
            enabled_features,
            normal_nodes
            | std::views::values
            | std::views::transform([] (const replica_state& rs) -> const std::set<sstring>& {
                return rs.supported_features;
            }));
}

std::unordered_set<raft::server_id> topology::get_normal_zero_token_nodes() const {
    std::unordered_set<raft::server_id> normal_zero_token_nodes;
    for (const auto& node: normal_nodes) {
        if (node.second.ring.value().tokens.empty()) {
            normal_zero_token_nodes.insert(node.first);
        }
    }
    return normal_zero_token_nodes;
}

size_t topology::size() const {
    return normal_nodes.size() + transition_nodes.size() + new_nodes.size();
}

bool topology::is_empty() const {
    return size() == 0;
}

static std::unordered_map<topology::transition_state, sstring> transition_state_to_name_map = {
    {topology::transition_state::join_group0, "join group0"},
    {topology::transition_state::commit_cdc_generation, "commit cdc generation"},
    {topology::transition_state::write_both_read_old, "write both read old"},
    {topology::transition_state::write_both_read_new, "write both read new"},
    {topology::transition_state::tablet_migration, "tablet migration"},
    {topology::transition_state::tablet_split_finalization, "tablet split finalization"},
    {topology::transition_state::tablet_resize_finalization, "tablet resize finalization"},
    {topology::transition_state::tablet_draining, "tablet draining"},
    {topology::transition_state::left_token_ring, "left token ring"},
    {topology::transition_state::rollback_to_normal, "rollback to normal"},
    {topology::transition_state::truncate_table, "truncate table"},
    {topology::transition_state::snapshot_tables, "snapshot tables"},
    {topology::transition_state::lock, "lock"},
};

topology::transition_state transition_state_from_string(const sstring& s) {
    for (auto&& e : transition_state_to_name_map) {
        if (e.second == s) {
            return e.first;
        }
    }
    on_internal_error(tsmlogger, format("cannot map name {} to transition_state", s));
}

static std::unordered_map<node_state, sstring> node_state_to_name_map = {
    {node_state::bootstrapping, "bootstrapping"},
    {node_state::decommissioning, "decommissioning"},
    {node_state::removing, "removing"},
    {node_state::normal, "normal"},
    {node_state::left, "left"},
    {node_state::replacing, "replacing"},
    {node_state::rebuilding, "rebuilding"},
    {node_state::none, "none"},
};

node_state node_state_from_string(const sstring& s) {
    for (auto&& e : node_state_to_name_map) {
        if (e.second == s) {
            return e.first;
        }
    }
    on_internal_error(tsmlogger, format("cannot map name {} to node_state", s));
}

static std::unordered_map<topology_request, sstring> topology_request_to_name_map = {
    {topology_request::join, "join"},
    {topology_request::leave, "leave"},
    {topology_request::remove, "remove"},
    {topology_request::replace, "replace"},
    {topology_request::rebuild, "rebuild"}
};

std::optional<topology_request> try_topology_request_from_string(const sstring& s) {
    for (auto&& e : topology_request_to_name_map) {
        if (e.second == s) {
            return e.first;
        }
    }
    return std::nullopt;
}

topology_request topology_request_from_string(const sstring& s) {
    auto r = try_topology_request_from_string(s);
    if (r) {
        return *r;
    }
    throw std::runtime_error(fmt::format("cannot map name {} to topology_request", s));
}

static std::unordered_map<global_topology_request, sstring> global_topology_request_to_name_map = {
    {global_topology_request::new_cdc_generation, "new_cdc_generation"},
    {global_topology_request::cleanup, "cleanup"},
    {global_topology_request::keyspace_rf_change, "keyspace_rf_change"},
    {global_topology_request::truncate_table, "truncate_table"},
    {global_topology_request::snapshot_tables, "snapshot_tables"},
    {global_topology_request::noop_request, "noop_request"},
    {global_topology_request::finalize_migration, "finalize_migration"},
    {global_topology_request::quiesce, "quiesce"},
    {global_topology_request::restore_tablets, "restore_tablets"},
    {global_topology_request::prepare_migration, "prepare_migration"},
    {global_topology_request::switch_cdc_logs_to_tablet_streams, "switch_cdc_logs_to_tablet_streams"},
};

global_topology_request global_topology_request_from_string(const sstring& s) {
    for (auto&& e : global_topology_request_to_name_map) {
        if (e.second == s) {
            return e.first;
        }
    }

    on_internal_error(tsmlogger, format("cannot map name {} to global_topology_request", s));
}

static std::unordered_map<cleanup_status, sstring> cleanup_status_to_name_map = {
    {cleanup_status::clean, "clean"},
    {cleanup_status::needed, "needed"},
    {cleanup_status::running, "running"},
};

cleanup_status cleanup_status_from_string(const sstring& s) {
    for (auto&& e : cleanup_status_to_name_map) {
        if (e.second == s) {
            return e.first;
        }
    }
    throw std::runtime_error(fmt::format("cannot map name {} to cleanup_status", s));
}

static std::unordered_map<storage_mode, sstring> storage_mode_to_name_map = {
    {storage_mode::vnodes, "vnodes"},
    {storage_mode::tablets, "tablets"},
};

storage_mode storage_mode_from_string(const sstring& s) {
    for (auto&& e : storage_mode_to_name_map) {
        if (e.second == s) {
            return e.first;
        }
    }
    throw std::runtime_error(fmt::format("cannot map name {} to storage_mode", s));
}

future<> topology_state_machine::await_not_busy(abort_source& as) {
    const auto wake_up = as.subscribe([this] () noexcept { event.broadcast(); });
    while (_topology.is_busy()) {
        as.check();
        co_await event.wait();
    }
}

node_validation_result
validate_removing_node(replica::database& db, locator::host_id host_id) {
    auto tmptr = db.get_token_metadata_ptr();
    auto* node = tmptr->get_topology().find_node(host_id);
    if (!node) {
        return node_validation_failure{fmt::format("Node {} not found in topology", host_id)};
    }
    auto op = locator::rf_rack_topology_operation{
            locator::rf_rack_topology_operation::type::remove, host_id, node->dc(), node->rack()};
    if (!db.check_rf_rack_validity_with_topology_change(tmptr, std::move(op))) {
        return node_validation_failure{"Cannot remove the node because its removal would make some existing keyspace RF-rack-invalid"};
    }
    return node_validation_success {};
}

future<sstring> topology_state_machine::wait_for_request_completion(db::system_keyspace& sys_ks,
        raft_group0_client& group0_client, abort_source& as, utils::UUID id, bool require_entry,
        std::optional<lowres_clock::time_point> deadline) {
    if (this_shard_id() != 0) {
        on_internal_error(tsmlogger, "wait_for_request_completion() must run on shard 0");
    }
    tsmlogger.debug("Start waiting for topology request completion (request id {})", id);
    const auto wake_up = as.subscribe([this] () noexcept { event.broadcast(); });
    while (true) {
        auto c = reload_count;
        auto [done, error] = co_await sys_ks.get_topology_request_state(id, require_entry);
        if (done) {
            // The group0 command that marks the request done also carries its effects.
            // Applying it writes the mutations first and rebuilds the in-memory state
            // only afterwards, so the flag read above can already be visible while the
            // schema and topology state still describe the request as outstanding. The
            // apply holds the read/apply mutex across both steps, so taking (and immediately
            // releasing) the mutex here waits for it to finish and keeps callers from
            // acting on stale state.
            co_await group0_client.hold_read_apply_mutex(as);
            tsmlogger.debug("Request with id {} is completed with status: {}", id, error.empty() ? sstring("success") : error);
            co_return error;
        }
        as.check();
        // Checked after reading the state, so that a request done by the deadline is reported as done.
        if (deadline && lowres_clock::now() >= *deadline) {
            throw seastar::timed_out_error{};
        }
        if (c == reload_count) {
            // wait only if the state was not reloaded while we were preempted
            tsmlogger.debug("Waiting for a topology event while waiting for topology request completion (request id {})", id);
            if (deadline) {
                try {
                    co_await event.when(*deadline);
                } catch (const seastar::condition_variable_timed_out&) {
                    // Read the state once more before giving up.
                }
            } else {
                co_await event.when();
            }
        }
    }

    co_return sstring();
}

static future<std::optional<utils::UUID>> find_queued_global_request(const topology& topo, db::system_keyspace& sys_ks,
        global_topology_request type, noncopyable_function<bool(const db::system_keyspace::topology_requests_entry&)> matches) {
    const auto queue = topo.global_requests_queue;
    for (const auto request_id : queue) {
        auto entry = co_await sys_ks.get_topology_request_entry(request_id);
        const auto* req = std::get_if<global_topology_request>(&entry.request_type);
        if (req && *req == type && matches(entry)) {
            co_return request_id;
        }
    }
    co_return std::nullopt;
}

future<std::optional<utils::UUID>> topology_state_machine::find_queued_prepare_migration(db::system_keyspace& sys_ks,
        std::optional<std::string_view> ks) const {
    // A prepare_migration request always goes through the queue, never through
    // global_request_id.
    return find_queued_global_request(_topology, sys_ks, global_topology_request::prepare_migration, [ks] (const auto& entry) {
        return !ks || (entry.prepare_migration_ks_name && std::string_view(*entry.prepare_migration_ks_name) == *ks);
    });
}

future<bool> topology_state_machine::is_cdc_switch_to_tablet_streams_queued(db::system_keyspace& sys_ks) const {
    auto id = co_await find_queued_global_request(_topology, sys_ks, global_topology_request::switch_cdc_logs_to_tablet_streams,
            [] (const auto&) { return true; });
    co_return id.has_value();
}

void topology_state_machine::generate_cancel_request_update(utils::chunked_vector<canonical_mutation>& muts,
                                                            gms::feature_service& features,
                                                            const group0_guard& guard,
                                                            raft::server_id node,
                                                            sstring reason) {
    auto* server_rs = _topology.find(node);
    if (!server_rs) {
        return;
    }

    auto request_id = server_rs->second.request_id;
    if (!request_id) {
        return;
    }

    auto i = _topology.requests.find(node);
    if (i == _topology.requests.end()) {
        // Request is not pending, and not cancelable at this stage.
        return;
    }
    auto req = i->second;

    // Request will not be considered as failed if reason is empty.
    if (reason.empty()) {
        tsmlogger.warn("Request {} canceled without specifying a reason, at: {}", request_id, seastar::current_backtrace());
        reason = "canceled";
    }

    tsmlogger.info("Will cancel {} request {} for node {}: {}", req, request_id, node, reason);

    topology_mutation_builder builder(guard.write_timestamp());
    auto& node_builder = builder.with_node(node)
            .del("topology_request");

    switch (req) {
        case topology_request::replace:
            [[fallthrough]];
        case topology_request::join:
            node_builder.mark_left();
            break;
        case topology_request::leave:
            [[fallthrough]];
        case topology_request::rebuild:
            [[fallthrough]];
        case topology_request::remove:
            break;
    }

    muts.emplace_back(builder.build());

    topology_request_tracking_mutation_builder rtbuilder(request_id);
    rtbuilder.done(std::move(reason));
    muts.emplace_back(rtbuilder.build());
}

future<> topology_state_machine::abort_request(service::raft_group0& group0,
                                               abort_source& as,
                                               gms::feature_service& features,
                                               utils::UUID request_id) {
    while (true) {
        auto guard = co_await group0.client().start_operation(as, raft_timeout{});

        utils::chunked_vector<canonical_mutation> muts;

        for (auto& [node, rs] : _topology.transition_nodes) {
            if (rs.request_id == request_id) {
                throw std::runtime_error(format("request {} for node {} is already running and cannot be aborted", request_id, node));
            }
        }

        for (auto& [node, req] : _topology.requests) {
            auto *server_rs = _topology.find(node);
            if (!server_rs || server_rs->second.request_id != request_id) {
                continue;
            }

            if (req == topology_request::join || req == topology_request::replace) {
                // Only topology coordinator can abort join requests. It sends reject RPC.
                throw std::runtime_error(format("cannot abort {} request for node {}", req, node));
            }

            tsmlogger.info("aborting {} request {} for node {}", req, request_id, node);
            generate_cancel_request_update(muts, features, guard, node, "aborted on user request");
            break;
        }

        if (muts.empty()) {
            // FIXME: Handle global requests.
            throw std::runtime_error(format("Don't know how to abort {}", request_id));
        }

        topology_change change{std::move(muts)};
        group0_command cmd = group0.client().prepare_command(std::move(change), guard,
                                                              ::format("aborting topology request {}", request_id));

        try {
            co_await group0.client().add_entry(std::move(cmd), std::move(guard), as, raft_timeout{});
        } catch (group0_concurrent_modification&) {
            tsmlogger.info("aborting request {}: concurrent modification, retrying.", request_id);
            continue;
        }
        break;
    }
}

}

auto fmt::formatter<service::cleanup_status>::format(service::cleanup_status status,
                                                     fmt::format_context& ctx) const -> decltype(ctx.out()) {
    return fmt::format_to(ctx.out(), "{}", service::cleanup_status_to_name_map[status]);
}

auto fmt::formatter<service::storage_mode>::format(service::storage_mode mode,
                                                     fmt::format_context& ctx) const -> decltype(ctx.out()) {
    return fmt::format_to(ctx.out(), "{}", service::storage_mode_to_name_map[mode]);
}

auto fmt::formatter<service::topology::transition_state>::format(service::topology::transition_state s,
                                                                 fmt::format_context& ctx) const -> decltype(ctx.out()) {
    auto it = service::transition_state_to_name_map.find(s);
    if (it == service::transition_state_to_name_map.end()) {
        on_internal_error(service::tsmlogger, "cannot print transition_state");
    }
    return formatter<string_view>::format(std::string_view(it->second), ctx);
}

auto fmt::formatter<service::node_state>::format(service::node_state s,
                                                 fmt::format_context& ctx) const -> decltype(ctx.out()) {
    auto it = service::node_state_to_name_map.find(s);
    if (it == service::node_state_to_name_map.end()) {
        on_internal_error(service::tsmlogger, "cannot print node_state");
    }
    return formatter<string_view>::format(std::string_view(it->second), ctx);
}


auto fmt::formatter<service::topology_request>::format(service::topology_request req,
                                                       fmt::format_context& ctx) const -> decltype(ctx.out()) {
    return formatter<string_view>::format(std::string_view(service::topology_request_to_name_map[req]), ctx);
}

auto fmt::formatter<service::global_topology_request>::format(service::global_topology_request req,
                                                              fmt::format_context& ctx) const -> decltype(ctx.out()) {
    auto it = service::global_topology_request_to_name_map.find(req);
    if (it == service::global_topology_request_to_name_map.end()) {
        on_internal_error(service::tsmlogger, fmt::format("cannot print global topology request {}", static_cast<uint8_t>(req)));
    }
    return formatter<string_view>::format(std::string_view(it->second), ctx);
}


auto fmt::formatter<service::raft_topology_cmd::command>::format(service::raft_topology_cmd::command cmd,
                                                     fmt::format_context& ctx) const -> decltype(ctx.out()) {
    std::string_view name;
    using enum service::raft_topology_cmd::command;
    switch (cmd) {
        case barrier:
            name = "barrier";
            break;
        case barrier_and_drain:
            name = "barrier_and_drain";
            break;
        case stream_ranges:
            name = "stream_ranges";
            break;
        case wait_for_ip:
            name = "wait_for_ip";
            break;
    }
    return formatter<string_view>::format(name, ctx);
}
