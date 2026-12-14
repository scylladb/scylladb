/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "coordinator.hh"
#include "db/consistency_level_type.hh"
#include "exceptions/exceptions.hh"
#include "raft/raft.hh"
#include "locator/tablets.hh"
#include "schema/schema.hh"
#include "replica/database.hh"
#include "locator/tablet_replication_strategy.hh"
#include "service/strong_consistency/state_machine.hh"
#include "service/strong_consistency/groups_manager.hh"
#include "service/strong_consistency/serving_set.hh"
#include "utils/error_injection.hh"
#include "idl/strong_consistency/state_machine.dist.hh"
#include "idl/strong_consistency/state_machine.dist.impl.hh"
#include "gms/gossiper.hh"
#include "utils/chain_abort_source.hh"
#include "utils/histogram_metrics_helper.hh"
#include "utils/abstract_formatter.hh"
#include "tracing/trace_state.hh"
#include <seastar/coroutine/try_future.hh>
#include <seastar/core/when_any.hh>

#include <fmt/ranges.h>
#include <fmt/std.h>

#include <algorithm>

namespace service::strong_consistency {

using namespace std::chrono_literals;

static logging::logger logger("sc_coordinator");

// Timeouts carry the request's consistency level: drivers read it back from the
// error and hand it to their retry policy.
//
// FIXME: a write timeout is safe to retry only if it happened before the Raft
// append, which the driver can't tell from this error. Once drivers support a
// dedicated error code for strongly consistent writes (SCYLLADB-5717), use it
// instead of mutation_write_timeout_exception.
struct write_timeout : public exceptions::mutation_write_timeout_exception {
    write_timeout(std::string_view ks, std::string_view cf, db::consistency_level cl, int32_t required_replicas)
        : exceptions::mutation_write_timeout_exception(
            seastar::format("Query timed out for {}.{}", ks, cf),
            cl, 0, required_replicas, db::write_type::SIMPLE
        )
    {}
};

struct read_timeout : public exceptions::read_timeout_exception {
    read_timeout(std::string_view ks, std::string_view cf, db::consistency_level cl, int32_t required_replicas)
        : exceptions::read_timeout_exception(
            seastar::format("Query timed out for {}.{}", ks, cf),
            cl, 0, required_replicas, false
        )
    {}
};

void stats::register_stats() {
    namespace sm = seastar::metrics;
    sm::label reason_label("reason");
    sm::label read_type_label("read_type");
    const sm::label_instance sg_label("scheduling_group_name", current_scheduling_group().name());

    // Called again when the scheduling group is renamed.
    auto new_metrics = sm::metric_groups();
    new_metrics.add_group("strong_consistency_coordinator", {
        sm::make_summary("write_latency_summary", sm::description("Strong consistency write latency summary"),
            [this] { return to_metrics_summary(write.summary()); })(sg_label).set_skip_when_empty(),

        sm::make_histogram("write_latency", sm::description("Strong consistency write latency histogram"),
            {sg_label}, [this] { return to_metrics_histogram(write.histogram()); })
            .aggregate({seastar::metrics::shard_label}).set_skip_when_empty(),

        sm::make_gauge("foreground_writes", foreground_writes,
            sm::description("number of strong consistency write requests being executed on this shard, "
                "a request forwarded to another node is counted there"), {sg_label}),

        sm::make_counter("write_errors", write_errors_timeout,
            sm::description("number of strong consistency write requests that failed"),
            {reason_label("timeout"), sg_label})
            .set_skip_when_empty(),

        sm::make_counter("write_errors", write_errors_status_unknown,
            sm::description("number of strong consistency write requests that failed"),
            {reason_label("status_unknown"), sg_label})
            .set_skip_when_empty(),

        sm::make_counter("write_errors", write_errors_unavailable,
            sm::description("number of strong consistency write requests that failed"),
            {reason_label("unavailable"), sg_label})
            .set_skip_when_empty(),

        sm::make_counter("write_errors", write_errors_table_dropped,
            sm::description("number of strong consistency write requests that failed"),
            {reason_label("table_dropped"), sg_label})
            .set_skip_when_empty(),

        sm::make_counter("write_errors", write_errors_other,
            sm::description("number of strong consistency write requests that failed"),
            {reason_label("other"), sg_label})
            .set_skip_when_empty(),

        sm::make_counter("write_retries", write_retries_wait_for_leader,
            sm::description("number of times strong consistency write requests were retried"),
            {reason_label("wait_for_leader"), sg_label})
            .set_skip_when_empty(),

        sm::make_counter("write_retries", write_retries_stale_leader,
            sm::description("number of times strong consistency write requests were retried"),
            {reason_label("stale_leader"), sg_label})
            .set_skip_when_empty(),

        sm::make_counter("write_retries", write_retries_not_a_leader,
            sm::description("number of times strong consistency write requests were retried"),
            {reason_label("not_a_leader"), sg_label})
            .set_skip_when_empty(),

        sm::make_counter("write_retries", write_retries_dropped_entry,
            sm::description("number of times strong consistency write requests were retried"),
            {reason_label("dropped_entry"), sg_label})
            .set_skip_when_empty(),

        sm::make_counter("write_retries", write_retries_child_not_a_leader,
            sm::description("number of times strong consistency write requests were retried"),
            {reason_label("child_not_a_leader"), sg_label})
            .set_skip_when_empty(),

        sm::make_counter("write_node_bounces", write_node_bounces,
            sm::description("number of strong consistency write requests bounced to another node"), {sg_label})
            .set_skip_when_empty(),

        sm::make_counter("write_shard_bounces", write_shard_bounces,
            sm::description("number of strong consistency write requests bounced to another shard"), {sg_label})
            .set_skip_when_empty(),

        sm::make_summary("read_latency_summary", sm::description("Strong consistency read latency summary"),
            [this] { return to_metrics_summary(linearizable_read.summary()); })(read_type_label("linearizable"))(sg_label)
            .set_skip_when_empty(),

        sm::make_histogram("read_latency", sm::description("Strong consistency read latency histogram"),
            {sg_label}, [this] { return to_metrics_histogram(linearizable_read.histogram()); })
            .aggregate({seastar::metrics::shard_label})(read_type_label("linearizable"))
            .set_skip_when_empty(),

        sm::make_summary("read_latency_summary", sm::description("Strong consistency read latency summary"),
            [this] { return to_metrics_summary(non_linearizable_read.summary()); })(read_type_label("non_linearizable"))(sg_label)
            .set_skip_when_empty(),

        sm::make_histogram("read_latency", sm::description("Strong consistency read latency histogram"),
            {sg_label}, [this] { return to_metrics_histogram(non_linearizable_read.histogram()); })
            .aggregate({seastar::metrics::shard_label})(read_type_label("non_linearizable"))
            .set_skip_when_empty(),

        sm::make_gauge("foreground_reads", foreground_reads,
            sm::description("number of strong consistency read requests being executed on this shard, "
                "a request forwarded to another node is counted there"), {sg_label}),

        sm::make_counter("read_errors", read_errors_timeout,
            sm::description("number of strong consistency read requests that failed"),
            {reason_label("timeout"), sg_label})
            .set_skip_when_empty(),

        sm::make_counter("read_errors", read_errors_unavailable,
            sm::description("number of strong consistency read requests that failed"),
            {reason_label("unavailable"), sg_label})
            .set_skip_when_empty(),

        sm::make_counter("read_errors", read_errors_table_dropped,
            sm::description("number of strong consistency read requests that failed"),
            {reason_label("table_dropped"), sg_label})
            .set_skip_when_empty(),

        sm::make_counter("read_errors", read_errors_other,
            sm::description("number of strong consistency read requests that failed"),
            {reason_label("other"), sg_label})
            .set_skip_when_empty(),

        sm::make_counter("read_retries", read_retries_wait_for_leader,
            sm::description("number of times strong consistency read requests were retried"),
            {reason_label("wait_for_leader"), sg_label})
            .set_skip_when_empty(),

        sm::make_counter("read_retries", read_retries_stale_leader,
            sm::description("number of times strong consistency read requests were retried"),
            {reason_label("stale_leader"), sg_label})
            .set_skip_when_empty(),

        sm::make_counter("read_retries", read_retries_child_not_a_leader,
            sm::description("number of times strong consistency read requests were retried"),
            {reason_label("child_not_a_leader"), sg_label})
            .set_skip_when_empty(),

        sm::make_counter("read_node_bounces", read_node_bounces,
            sm::description("number of strong consistency read requests bounced to another node"), {sg_label})
            .set_skip_when_empty(),

        sm::make_counter("read_shard_bounces", read_shard_bounces,
            sm::description("number of strong consistency read requests bounced to another shard"), {sg_label})
            .set_skip_when_empty(),
    });
    _metrics = std::exchange(new_metrics, {});
}

template <std::predicate<const locator::tablet_replica&> Pred>
const locator::tablet_replica* replica_set_view::find_if(Pred pred) const {
    if (const auto it = std::ranges::find_if(_base, pred); it != _base.end()) {
        return &*it;
    }
    return _extra && pred(*_extra) ? _extra : nullptr;
}

const locator::tablet_replica* replica_set_view::find_replica(locator::host_id host) const {
    return find_if([host] (const locator::tablet_replica& r) { return r.host == host; });
}

const locator::tablet_replica* replica_set_view::find_replica(const locator::tablet_replica& replica) const {
    return find_if([&replica] (const locator::tablet_replica& r) { return r == replica; });
}

locator::tablet_replica_set replica_set_view::materialize() const {
    locator::tablet_replica_set replicas;
    replicas.reserve(_base.size() + (_extra ? 1 : 0));
    replicas.insert(replicas.end(), _base.begin(), _base.end());
    if (_extra) {
        replicas.push_back(*_extra);
    }
    return replicas;
}

static replica_set_view current_set(const locator::tablet_info& tinfo) {
    return replica_set_view(tinfo.replicas);
}

static replica_set_view next_set(const locator::tablet_transition_info& trinfo) {
    return replica_set_view(trinfo.next);
}

// A transition may have no pending replica: a rebuild that only drops a replica, which
// is what lowering the replication factor schedules, goes through the same stages as
// a migration.
//
// FIXME: of the transitions that aren't migrations, only a rebuild raising the
// replication factor is tested with strongly consistent tablets. Rebuilds for
// lowering it, for removenode and for replace have to be tested or refused.
static replica_set_view current_plus_pending(const locator::tablet_info& tinfo,
        const locator::tablet_transition_info& trinfo) {
    return replica_set_view(tinfo.replicas, trinfo.pending_replica ? &*trinfo.pending_replica : nullptr);
}

replica_set_view serving_replicas(const locator::tablet_info& tinfo, const locator::tablet_transition_info* trinfo) {
    if (!trinfo) {
        return current_set(tinfo);
    }

    using enum locator::tablet_transition_stage;
    switch (trinfo->stage) {
        case start_migration:
        case sc_add_nonvoter:
        case sc_snapshot_transfer:
            // The pending replica is at most a non-voter, and nothing bounds how far
            // behind it is until its snapshot transfer completes.
            return current_set(tinfo);

        case sc_become_voter:
            // The pending replica is promoted and the leaving one demoted, and either
            // may lead. The leaving replica stays a member until the next stage's
            // barrier has drained the requests of this one.
        case sc_rollback:
            // The same with the roles swapped: entered only from sc_become_voter, the
            // rollback demotes the pending replica and promotes the leaving one.
            return current_plus_pending(tinfo, *trinfo);

        case use_new:
        case cleanup:
        case end_migration:
            return next_set(*trinfo);

        case sc_remove_pending:
        case cleanup_target:
        case revert_migration:
            return current_set(tinfo);

        case write_both_read_old_fallback_cleanup:
            // A strongly consistent migration that fails at sc_become_voter rolls
            // back through sc_rollback instead.
        case rebuild_repair:
            // A strongly consistent rebuild transfers a raft snapshot at
            // sc_snapshot_transfer instead.
        case repair:
        case end_repair:
            // A strongly consistent tablet needs no repair: raft keeps its replicas
            // in sync. Neither a user nor an automatic repair of one is scheduled.
        case restore:
        case restore_repair:
            // FIXME: nothing refuses to schedule a restore of a strongly consistent
            // tablet yet.
            break;
    }
    on_internal_error(logger, format("serving_replicas: unexpected transition stage {} "
            "of a strongly consistent tablet", trinfo->stage));
}

// Answers, for one request to a strongly consistent tablet, which replicas the request
// may be served by: the serving set at the stage the tablet's migration is in.
//
// The selector looks replicas up in the tablet's metadata in place, and owns the
// effective replication map it was built from, which keeps that metadata alive.
//
// The tablet map has no tablet for a child of a resize until the resize is finalized, so the
// selector of a request handed off to a child is the selector of the parent, switched to the group
// of the child. A child has the replicas of the tablet it replaces, which is not in transition while
// it is resized, so the rest of the selector holds for the child as is.
class coordinator::replica_selector {
    locator::effective_replication_map_ptr _erm;
    const locator::tablet_map& _tablet_map;
    locator::tablet_id _tablet_id;
    const locator::tablet_info& _tablet_info;
    // Looked up once, because finding a tablet's transition is a hash lookup and a
    // request asks about its replicas more than once.
    const locator::tablet_transition_info* _trinfo;
    // The replicas the request may be served by.
    replica_set_view _serving;
    // The tablet's own group, or the child the request was handed off to.
    raft::group_id _group_id;

public:
    replica_selector(locator::effective_replication_map_ptr erm, table_id table, const dht::token& token)
        : _erm(std::move(erm))
        , _tablet_map(_erm->get_token_metadata().tablets().get_tablet_map(table))
        , _tablet_id(_tablet_map.get_tablet_id(token))
        , _tablet_info(_tablet_map.get_tablet_info(_tablet_id))
        , _trinfo(_tablet_map.get_tablet_transition_info(_tablet_id))
        , _serving(serving_replicas(_tablet_info, _trinfo))
        , _group_id(_tablet_map.get_tablet_raft_info(_tablet_id).group_id)
    {}

    // Returns the selector of the child which covers `token`, for a request which the group of this
    // selector hands off during a split. Called once the group has applied start_resize here, by
    // which time the tablet map of the selector names the children. The topology coordinator runs a
    // global token metadata barrier after it records the children in the tablet map and before it
    // appends start_resize, so a request whose tablet map does not name the children finishes
    // before start_resize can be applied.
    replica_selector for_split_child(const dht::token& token) const {
        const auto [left, right] = _tablet_map.get_raft_split_child_group_ids(_tablet_id);
        auto child = *this;
        child._group_id = _tablet_map.get_tablet_range_side(token) == locator::tablet_range_side::left ? left : right;
        return child;
    }

    locator::tablet_id tablet_id() const {
        return _tablet_id;
    }

    raft::group_id group_id() const {
        return _group_id;
    }

    // Formats " at stage X" while the tablet migrates and nothing otherwise, for log
    // and trace messages.
    auto stage_suffix() const {
        return lambda_formatter([this] (fmt::format_context& ctx) {
            if (_trinfo) {
                fmt::format_to(ctx.out(), " at stage {}", _trinfo->stage);
            }
        });
    }

    // Whether the request may be served by this shard.
    bool may_serve_here() const {
        const auto this_replica = locator::tablet_replica{
            .host = _erm->get_token_metadata().get_my_id(),
            .shard = this_shard_id(),
        };
        return _serving.find_replica(this_replica) != nullptr;
    }

    // The replica on `host` the request may be served by, or null if there is none.
    const locator::tablet_replica* find_replica(locator::host_id host) const {
        return _serving.find_replica(host);
    }

    size_t quorum() const {
        return raft::configuration::voter_count(expected_raft_config(_tablet_info, _trinfo)) / 2 + 1;
    }

    // How many replicas a request requires: a majority of the voters if it needs the
    // leader, and 1 if any replica holding the tablet's data can serve it.
    int32_t required_replicas(bool needs_leader) const {
        return needs_leader ? quorum() : 1;
    }

    // The live replica the request may be served by that is closest to this node,
    // preferring the same rack. Nullopt if none is alive: there is no node worth
    // forwarding to.
    std::optional<locator::tablet_replica> closest_replica(const gms::gossiper& gossiper) const {
        // sort_by_proximity() works on hosts, so the replica is looked up again after it.
        host_id_vector_replica_set hosts;
        _serving.for_each([&] (const locator::tablet_replica& replica) {
            if (gossiper.is_alive(replica.host)) {
                hosts.push_back(replica.host);
            }
        });

        if (hosts.empty()) {
            return std::nullopt;
        }
        const auto& topo = _erm->get_token_metadata().get_topology();
        topo.sort_by_proximity(topo.my_host_id(), hosts);
        return *find_replica(hosts.front());
    }

    // The routing information to hand back to a driver that sent `block` with the
    // request, or nullopt if the block matches the tablet's current version. That version
    // is a hash of the serving set, rotated to start with `leader`, so where a driver is
    // told to go and where it will actually be answered agree. `leader` must be in the
    // serving set; callers check that.
    std::optional<locator::tablet_routing_info_v2> routing_info(locator::host_id leader,
            locator::tablet_version_block block) const {
        auto replicas = _serving.materialize();
        std::ranges::sort(replicas);
        const auto leader_it = std::ranges::find(replicas, leader, &locator::tablet_replica::host);
        if (leader_it == replicas.end()) [[unlikely]] {
            on_internal_error(logger, fmt::format("replica_selector::routing_info: leader {} is not among the serving "
                    "replicas {} of tablet {}{}", leader, replicas, _tablet_id, stage_suffix()));
        }
        std::ranges::rotate(replicas, leader_it);

        const auto hash = locator::internal::hash_replica_list(replicas);
        if (locator::compare_tablet_version_block(hash, block)) [[likely]] {
            return std::nullopt;
        }

        const dht::token first_token = (_tablet_id == _tablet_map.first_tablet())
                ? dht::minimum_token()
                : _tablet_map.get_last_token(locator::tablet_id(size_t(_tablet_id) - 1));
        const dht::token last_token = _tablet_map.get_last_token(_tablet_id);

        return locator::tablet_routing_info_v2{
            .tablet_replicas = std::move(replicas),
            .token_range = std::make_pair(first_token, last_token),
            .hash = hash,
        };
    }
};

static std::exception_ptr make_table_dropped_error(const schema& s) {
    return std::make_exception_ptr(exceptions::table_not_defined_exception(s.ks_name(), s.cf_name()));
}

static need_redirect redirect_to_leader(locator::tablet_replica target, groups_manager& gm, raft::group_id group_id, int32_t required_replicas) {
    return {
        .target = target,
        .required_replicas = required_replicas,
        // The `local()` here is needed to update the cache on the shard handling
        // the client request which may be different from the shard currently
        // executing the statement.
        .on_forwarding_finished = [container = &gm.container(), group_id] (locator::host_id_or_exception leader) {
            if (std::holds_alternative<locator::host_id>(leader)) {
                logger.trace("Raft group {} has leader {}, caching it.", group_id, std::get<locator::host_id>(leader));
                container->local().leader_cache().put(group_id, std::get<locator::host_id>(leader));
            } else {
                logger.trace("Forwarding to the leader of raft group {} failed, forgetting it as the cached leader.", group_id);
                container->local().leader_cache().erase(group_id);
            }
        },
    };
}

static need_redirect redirect_to_replica(locator::tablet_replica target, int32_t required_replicas) {
    // When redirecting to a replica, there's no need to update the leader cache
    return { .target = target, .required_replicas = required_replicas };
}

// Returns the error of the abort if one was requested or the deadline has passed, null otherwise. The clock
// is compared as well, because abort_on_expiry fires only when the reactor next polls its timers.
static std::exception_ptr check_aborted(abort_on_expiry<db::timeout_clock>& aoe, db::timeout_clock::time_point timeout) {
    if (db::timeout_clock::now() >= timeout) {
        aoe.abort_source().request_abort_ex(seastar::timed_out_error());
    }
    if (!aoe.abort_source().abort_requested()) {
        return nullptr;
    }
    return aoe.abort_source().abort_requested_exception_ptr();
}

auto coordinator::select_replicas(const schema& schema, const dht::token& token) -> std::optional<replica_selector> {
    const auto* table = schema.maybe_table();
    if (!table) {
        return std::nullopt;
    }
    auto erm = table->get_effective_replication_map();
    if (const auto* tablet_aware_rs = erm->get_replication_strategy().maybe_as_tablet_aware();
        !tablet_aware_rs || 
        tablet_aware_rs->get_consistency() != data_dictionary::consistency_config_option::global)
    {
        on_internal_error(logger,
            format("Unexpected replication strategy '{}' with consistency '{}' for table {}.{}",
                erm->get_replication_strategy().get_type(),
                tablet_aware_rs
                    ? consistency_config_option_to_string(tablet_aware_rs->get_consistency())
                    : "<undefined>",
                schema.ks_name(), schema.cf_name()));
    }

    return replica_selector(std::move(erm), schema.id(), token);
}

auto coordinator::acquire_server(const schema& schema, const replica_selector& replicas, db::consistency_level cl,
        abort_source& as, bool needs_leader, const tracing::trace_state_ptr& trace_state)
    -> future<value_or_redirect<raft_server>>
{
    if (!replicas.may_serve_here()) {
        const auto group_id = replicas.group_id();
        // For writes, check the leader cache to avoid an extra roundtrip.
        // For now, reads skip the cache because any replica holding the data can serve them.
        if (needs_leader) {
            if (const auto cached = _groups_manager.leader_cache().get(group_id)) {
                if (const auto* target = replicas.find_replica(*cached); target && _gossiper.is_alive(target->host)) {
                    tracing::trace(trace_state, "This shard isn't a serving replica of tablet {} of raft group {}{}, redirecting to the cached leader {}",
                            replicas.tablet_id(), group_id, replicas.stage_suffix(), *target);
                    return make_ready_future<value_or_redirect<raft_server>>(
                        redirect_to_leader(*target, _groups_manager, group_id, replicas.required_replicas(needs_leader)));
                }
                // Cached leader is no longer a replica/alive, evict it.
                tracing::trace(trace_state, "The cached leader {} of raft group {} is not a live serving replica, evicting it",
                        *cached, group_id);
                _groups_manager.leader_cache().erase(group_id);
            }
        }
        const auto target = replicas.closest_replica(_gossiper);
        if (!target) {
            return make_exception_future<value_or_redirect<raft_server>>(exceptions::unavailable_exception(
                    format("All replicas of tablet {} are down", replicas.tablet_id()), cl, replicas.required_replicas(needs_leader), 0));
        }
        tracing::trace(trace_state, "This shard isn't a serving replica of tablet {} of raft group {}{}, "
                "redirecting to the closest serving replica {}{}",
                replicas.tablet_id(), group_id, replicas.stage_suffix(), *target, needs_leader ? " to find the leader" : "");
        return make_ready_future<value_or_redirect<raft_server>>(needs_leader
                ? redirect_to_leader(*target, _groups_manager, group_id, replicas.required_replicas(needs_leader))
                : redirect_to_replica(*target, replicas.required_replicas(needs_leader)));
    }

    tracing::trace(trace_state, "This shard serves tablet {} of raft group {}{}",
            replicas.tablet_id(), replicas.group_id(), replicas.stage_suffix());

    return utils::get_local_injector().inject(
        "sc_coordinator_wait_before_acquire_server", utils::wait_for_message(5min)
    ).then([this, tid = schema.id(), group_id = replicas.group_id(), &as] {
        return _groups_manager.acquire_server(tid, group_id, as);
    }).then([] (raft_server server) {
        return value_or_redirect<raft_server>(std::move(server));
    });
}

coordinator::coordinator(groups_manager& groups_manager, replica::database& db, gms::gossiper& gossiper,
        scheduling_group_key stats_key)
    : _groups_manager(groups_manager)
    , _db(db)
    , _gossiper(gossiper)
    , _stats_key(stats_key)
{
}

future<> coordinator::hand_off(std::optional<replica_selector>& replicas, std::optional<raft_server>& server,
        std::optional<raft_server>& parent, const schema& schema, dht::token token, std::string_view request,
        const tracing::trace_state_ptr& trace_state, abort_source& as) {
    auto child = replicas->for_split_child(token);
    auto child_server = co_await coroutine::try_future(_groups_manager.acquire_server(schema.id(), child.group_id(), as));
    logger.debug("Handing off the {} of table {}.{}, tablet {} from raft group {} to its child {}.",
            request, schema.ks_name(), schema.cf_name(), replicas->tablet_id(), replicas->group_id(),
            child.group_id());
    tracing::trace(trace_state, "Handing the request off from raft group {} to its child {}",
            replicas->group_id(), child.group_id());
    parent.emplace(std::move(*server));
    server.emplace(std::move(child_server));
    replicas.emplace(std::move(child));
}

future<> coordinator::hand_back(std::optional<replica_selector>& replicas, std::optional<raft_server>& server,
        std::optional<raft_server>& parent, const raft::not_a_leader& not_a_leader, const schema& schema,
        dht::token token, std::string_view request, uint64_t& retries, const tracing::trace_state_ptr& trace_state,
        abort_source& as) {
    logger.debug("Raft group {} of table {}.{}, tablet {} turned the handed-off {} away with {}, "
            "handing it back to the parent.", replicas->group_id(), schema.ks_name(), schema.cf_name(),
            replicas->tablet_id(), request, not_a_leader);
    tracing::trace(trace_state, "This replica doesn't lead raft group {}, handing the request back to its parent",
            replicas->group_id());
    ++retries;
    auto child = std::move(*server);
    server.reset();
    // We drop the replica selector before the wait, because its tablet map would hold up a global
    // token metadata barrier for as long as the request waits.
    replicas.reset();
    auto parent_server = std::move(*parent);
    parent.reset();

    // We wait until the leadership of the parent or of the child changes on this node, because only
    // such a change can bring the leaders together. Retrying the request against the parent is what
    // finds the node leading both. A change which happens before the wait starts is not reported.
    // Nothing suspends between the child turning the request away and the check below, so the child
    // cannot have changed since then. The parent may no longer be led here, and then we do not wait.
    // If the resize is finalized meanwhile, the deletion of the parent aborts its server, which ends
    // the wait too.
    if (parent_server.server().is_leader()) {
        abort_source wait_as;
        const auto sub = utils::chain_abort_source(wait_as, as);
        auto changed = co_await when_any(parent_server.server().wait_for_state_change(&wait_as),
                child.server().wait_for_state_change(&wait_as));
        // We stop the other wait, which has to end before wait_as goes away. How either wait ended
        // does not matter, because the request starts over from the tablet map either way.
        wait_as.request_abort();
        auto& [parent_changed, child_changed] = changed.futures;
        (co_await coroutine::as_future(std::move(parent_changed))).ignore_ready_future();
        (co_await coroutine::as_future(std::move(child_changed))).ignore_ready_future();
    }
    // We select the replicas again even if the wait was aborted, because the error which the request
    // then returns reports how many replicas it required.
    auto selected = select_replicas(schema, token);
    if (!selected) {
        co_await coroutine::return_exception_ptr(std::make_exception_ptr(
                replica::no_such_column_family(schema.ks_name(), schema.cf_name())));
    }
    replicas.emplace(std::move(*selected));
    if (as.abort_requested()) {
        co_await coroutine::return_exception_ptr(as.abort_requested_exception_ptr());
    }
}

auto coordinator::mutate(schema_ptr schema,
        const dht::token& token,
        db::consistency_level cl,
        mutation_gen&& mutation_gen,
        tracing::trace_state_ptr trace_state,
        timeout_clock::time_point timeout,
        abort_source& as,
        std::optional<locator::tablet_version_block> tablet_version_block)
    -> future<value_or_redirect<mutate_result>>
{
    tracing::trace(trace_state, "Starting a strongly consistent write to {}.{}, token {}", schema->ks_name(), schema->cf_name(), token);

    auto aoe = abort_on_expiry<timeout_clock>(timeout);
    [[maybe_unused]] const auto sub = utils::chain_abort_source(aoe.abort_source(), as);

    utils::latency_counter lc;
    lc.start();
    lw_shared_ptr<table_request_stats> table_stats;
    auto mark_write_latency = defer([this, &lc, &table_stats] noexcept {
        const auto latency = lc.stop().latency();
        get_stats().write.mark(latency);
        if (table_stats) {
            table_stats->write_latency.add(latency);
        }
    });
    auto count_error = [this, &table_stats] (auto increment) {
        increment(get_stats());
        if (table_stats) {
            increment(*table_stats);
        }
    };
    ++get_stats().foreground_writes;
    auto end_foreground_write = defer([this] noexcept { --get_stats().foreground_writes; });

    std::optional<replica_selector> replicas = select_replicas(*schema, token);

    // The timestamp which a handed-off write got from the parent. The child hands the write a
    // higher one, so that the write stays ordered after everything committed in the parent.
    std::optional<api::timestamp_type> parent_timestamp;
    // The server of the parent of a handed-off request. The request waits on it if the child turns
    // the request away.
    std::optional<raft_server> parent;

    // State of the request as it advances through its stages. Each is
    // unset until the corresponding stage has been reached, so log messages
    // never print stale or uninitialized values.
    std::optional<raft_server> server;
    const raft_server::timestamp_with_term* ts_with_term = nullptr;
    bool entry_may_commit = false;

    // Rendered only when a log line is actually emitted.
    const auto state_fmt = lambda_formatter([&] (fmt::format_context& ctx) {
        if (!server) {
            fmt::format_to(ctx.out(), "no raft server yet");
        } else if (!ts_with_term) {
            fmt::format_to(ctx.out(), "tablet {}, raft group {}{}, no timestamp yet",
                    replicas->tablet_id(), replicas->group_id(), replicas->stage_suffix());
        } else {
            fmt::format_to(ctx.out(), "tablet {}, raft group {}{}, term {}, timestamp {}",
                    replicas->tablet_id(), replicas->group_id(), replicas->stage_suffix(),
                    ts_with_term->term, ts_with_term->timestamp);
        }
    });

    auto outcome_unknown_error = [&] (std::string_view reason) {
        exceptions::replica_failure_map failed_replicas;
        failed_replicas.add(locator::host_id{server->server().id().uuid()}, exceptions::request_failure_reason::UNKNOWN);
        return std::make_exception_ptr(exceptions::mutation_write_failure_exception(
                seastar::format("Write to {}.{} may or may not have been applied: {}.", schema->ks_name(), schema->cf_name(), reason),
                cl, 0, 1, replicas.value().required_replicas(true), db::write_type::SIMPLE, std::move(failed_replicas)));
    };

    auto table_dropped_error = [&] {
        return entry_may_commit
                ? outcome_unknown_error("the table was dropped after the write was submitted to Raft")
                : make_table_dropped_error(*schema);
    };

    auto filter_error = [&] (std::exception_ptr ex) -> std::exception_ptr {
        tracing::trace(trace_state, "The strongly consistent write failed: {}", ex);
        // Unfortunately, timeouts can materialize in different forms depending
        // on which statement throws the exception.
        //
        // * raft::request_aborted: If the abort source passed to a raft::server's
        //     method was triggered.
        // * seastar::abort_requested_exception: Can be thrown by acquire_server.
        // * timed_out_error: Can be thrown by the abort_on_expiry.
        // * raft::stopped_error: The raft server was aborted (e.g. table being dropped).
        //
        // We handle them collectively here.
        if (try_catch<raft::request_aborted>(ex)
                || try_catch<seastar::abort_requested_exception>(ex)
                || try_catch<seastar::timed_out_error>(ex)
                || try_catch<raft::stopped_error>(ex)) {
            if (!_db.column_family_exists(schema->id())) {
                ++get_stats().write_errors_table_dropped;
                return table_dropped_error();
            }
            logger.debug("mutate(): request timed out with error {}, table {}.{}, token {}, {}",
                ex, schema->ks_name(), schema->cf_name(), token, state_fmt);
            count_error([] (auto& s) { ++s.write_errors_timeout; });
            return std::make_exception_ptr(write_timeout(schema->ks_name(), schema->cf_name(), cl, replicas.value().required_replicas(true)));
        } else if (try_catch<raft::commit_status_unknown>(ex)) {
            logger.debug("mutate(): add_entry, got commit_status_unknown {}, table {}.{}, {}",
                ex, schema->ks_name(), schema->cf_name(), state_fmt);

            count_error([] (auto& s) { ++s.write_errors_status_unknown; });
            // FIXME: use a dedicated ERROR_CODE instead of SERVER_ERROR
            return std::make_exception_ptr(exceptions::server_exception(
                "The outcome of this statement is unknown. It may or may not have been applied. "
                "Retrying the statement may be necessary."));
        } else if (try_catch<exceptions::unavailable_exception>(ex)) {
            logger.trace("mutate(): no live replica, table {}.{}, token {}", schema->ks_name(), schema->cf_name(), token);
            ++get_stats().write_errors_unavailable;
            return ex;
        } else if (try_catch<replica::no_such_column_family>(ex)
                // The exception type doesn't say which table is missing.
                && !_db.column_family_exists(schema->id())) {
            logger.trace("mutate(): table {}.{} was dropped, token {}", schema->ks_name(), schema->cf_name(), token);
            ++get_stats().write_errors_table_dropped;
            return table_dropped_error();
        } else if (auto* too_big = try_catch<raft::command_is_too_big_error>(ex)) {
            logger.trace("mutate(): command of {} bytes exceeds the limit of {}, table {}.{}, token {}",
                too_big->command_size, too_big->limit, schema->ks_name(), schema->cf_name(), token);
            count_error([] (auto& s) { ++s.write_errors_other; });
            return std::make_exception_ptr(exceptions::invalid_request_exception(fmt::format(
                "Strongly consistent write of {} bytes exceeds the limit of {} bytes", too_big->command_size, too_big->limit)));
        } else {
            count_error([] (auto& s) { ++s.write_errors_other; });
            logger.debug("mutate(): unknown exception {}, table {}.{}, token {}, {}",
                ex, schema->ks_name(), schema->cf_name(), token, state_fmt);
            // We know nothing about other errors. Let the CQL server convert them to SERVER_ERROR.
            return ex;
        }
    };

    while (true) {
        // `disposition` below is local to one iteration, so the pointer into
        // it must not survive into the next one.
        ts_with_term = nullptr;

        // We acquire the raft server of the request on the first pass, and again after a child turned
        // the handed-off write away.
        if (!server) {
            if (!replicas) {
                co_await coroutine::return_exception_ptr(filter_error(std::make_exception_ptr(
                        replica::no_such_column_family(schema->ks_name(), schema->cf_name()))));
            }

            auto op_result_future = co_await coroutine::as_future(
                    acquire_server(*schema, *replicas, cl, aoe.abort_source(), true, trace_state));

            if (op_result_future.failed()) {
                co_await coroutine::return_exception_ptr(filter_error(std::move(op_result_future).get_exception()));
            }

            auto op_result = std::move(op_result_future).get();

            if (auto* redirect = get_if<need_redirect>(&op_result)) {
                // A redirected request is timed where it is executed.
                mark_write_latency.cancel();
                co_return std::move(*redirect);
            }
            server.emplace(std::move(get<raft_server>(op_result)));
            table_stats = server->table_stats();
        }

        co_await utils::get_local_injector().inject("sc_coordinator_wait_before_begin_mutate",
            utils::wait_for_message(5min));

        // A retry may come straight back here without suspending on anything that
        // observes the deadline, so observe it before retrying.
        if (auto ex = check_aborted(aoe, timeout)) {
            co_await coroutine::return_exception_ptr(filter_error(std::move(ex)));
        }

        auto disposition = server->begin_mutate(aoe.abort_source(), parent_timestamp);
        if (const auto* not_a_leader = get_if<raft::not_a_leader>(&disposition)) {
            if (parent) {
                // A handed-off write has to be timestamped by the clock of the node which led
                // the parent, so we do not forward it. We retry it against the parent instead.
                parent_timestamp.reset();
                auto f = co_await coroutine::as_future(hand_back(replicas, server, parent, *not_a_leader, *schema,
                        token, "write", get_stats().write_retries_child_not_a_leader, trace_state, aoe.abort_source()));
                if (f.failed()) {
                    co_await coroutine::return_exception_ptr(filter_error(std::move(f).get_exception()));
                }
                continue;
            }
            const auto leader_host_id = locator::host_id{not_a_leader->leader.uuid()};
            const auto* target = replicas->find_replica(leader_host_id);
            if (!target) {
                // The leader the local raft server names is outside the serving set. A
                // migration makes sure every serving replica names a voter before the
                // next stage is published, so this happens in one corner only: a replica
                // the migration demoted campaigns once more, and wins for one commit.
                // Raft lets a server campaign as a non-voter of its newest configuration
                // if, as far as it knows, that configuration is uncommitted and it was a
                // voter in the previous one - after a restart that lost the stored commit
                // index, or when the leader died before telling it about the commit. On
                // its first commit it sees that it can't vote and hands leadership over.
                // See "Strongly-consistent tablets" in docs/dev/topology-over-raft.md.
                //
                // It is a legal raft state, not an error. There is nowhere to redirect to,
                // so tell the local server to forget that leader and wait for the next
                // one. The wait may resolve with the same leader again, as long as it
                // still leads; the retries end once it hands leadership over.
                logger.debug("mutate(): table {}.{}, tablet {}, reported leader {} cannot be the leader{}, "
                    "waiting for a new leader",
                    schema->ks_name(), schema->cf_name(), replicas->tablet_id(), leader_host_id,
                    replicas->stage_suffix());
                tracing::trace(trace_state, "The reported leader {} can't lead{}, waiting for a new leader",
                    leader_host_id, replicas->stage_suffix());

                ++get_stats().write_retries_stale_leader;
                auto f = co_await coroutine::as_future(
                        server->server().wait_for_leader(&aoe.abort_source(), true));
                if (f.failed()) {
                    co_await coroutine::return_exception_ptr(filter_error(std::move(f).get_exception()));
                }
                continue;
            }
            tracing::trace(trace_state, "This replica doesn't lead raft group {}, redirecting to the leader {}",
                    replicas->group_id(), *target);
            // A redirected request is timed where it is executed.
            mark_write_latency.cancel();
            co_return redirect_to_leader(*target, _groups_manager, replicas->group_id(), replicas->required_replicas(true));
        }
        if (auto* wait_for_leader = get_if<raft_server::need_wait_for_leader>(&disposition)) {
            ++get_stats().write_retries_wait_for_leader;
            if (trace_state) {
                tracing::trace(trace_state, "Waiting for a leader of raft group {}: {}, this replica is {} of its configuration",
                        replicas->group_id(), server->server().current_leader() ? "its leader state isn't ready yet" : "no leader is known",
                        server->server().get_configuration().contains(server->server().id()) ? "a member" : "not a member");
            }
            auto f = co_await coroutine::as_future(std::move(wait_for_leader->future));
            if (f.failed()) {
                co_await coroutine::return_exception_ptr(filter_error(std::move(f).get_exception()));
            }
            continue;
        }

        ts_with_term = &get<raft_server::timestamp_with_term>(disposition);

        // Nothing between begin_mutate() above and add_entry() below may
        // suspend this coroutine, not even a co_await on a ready future
        // (Seastar suspends on those too when the task quota is exhausted).
        // begin_mutate() hands out timestamps in call order and raft appends
        // entries in add_entry() call order. If another write could slip in
        // between, the raft log order and the timestamp order would diverge:
        // a reader could observe the first log entry alone, and then, after
        // the second entry with the lower timestamp is applied, a state in
        // which cells from the second entry are visible while the first entry
        // still wins on the cells they share. Such a history is not
        // linearizable.
        //
        // The same holds for the check below, because a write which found start_resize not yet
        // applied has to be appended to the parent's log ahead of the end_resize marker, and that
        // marker is appended once start_resize is already applied.
        if (_groups_manager.should_handoff_requests(replicas->group_id())) {
            parent_timestamp = ts_with_term->timestamp;
            auto f = co_await coroutine::as_future(
                    hand_off(replicas, server, parent, *schema, token, "write", trace_state, aoe.abort_source()));
            if (f.failed()) {
                co_await coroutine::return_exception_ptr(filter_error(std::move(f).get_exception()));
            }
            continue;
        }

        write_mutation write {
            .mutation{mutation_gen(ts_with_term->timestamp)}
        };
        logger.trace("mutate(): add_entry({}), {}",
            write.mutation.pretty_printer(schema), state_fmt);

        raft::command raft_cmd;
        ser::serialize(raft_cmd, raft_command{.change = std::move(write)});
        tracing::trace(trace_state, "Adding an entry of {} bytes to raft group {} in term {} with timestamp {}",
            raft_cmd.size(), replicas->group_id(), ts_with_term->term, ts_with_term->timestamp);

        // On a drop, add_entry() fails with the same error whether it appended the entry or was still
        // waiting for admission. So both cases are deliberately treated as a write that may commit.
        entry_may_commit = true;

        // CAUTION: If a preemption point gets added between `begin_mutate`
        // and `add_entry`, add an explicit check that the term has not
        // changed since `begin_mutate`.
        future<> add_entry_result = co_await coroutine::as_future(
            server->server().add_entry(std::move(raft_cmd),
                raft::wait_type::committed,
                &aoe.abort_source()));

        if (!add_entry_result.failed()) {
            logger.trace("The raft entry for table {}.{} was committed, {}.",
                schema->ks_name(), schema->cf_name(), state_fmt);
            tracing::trace(trace_state, "The raft entry was committed");
            // Names this node as the leader: begin_mutate() found it to be the leader, and
            // it is in the serving set.
            co_return mutate_result{
                .routing_info = tablet_version_block
                        ? replicas->routing_info(locator::host_id{server->server().id().uuid()}, *tablet_version_block)
                        : std::nullopt,
            };
        }

        auto ex = std::move(add_entry_result).get_exception();
        if (try_catch<raft::not_a_leader>(ex) || try_catch<raft::dropped_entry>(ex)) {
            logger.debug("mutate(): add_entry, got retriable error {}, table {}.{}, {}",
                ex, schema->ks_name(), schema->cf_name(), state_fmt);
            tracing::trace(trace_state, "Adding the raft entry failed, retrying: {}", ex);

            if (try_catch<raft::not_a_leader>(ex)) {
                ++get_stats().write_retries_not_a_leader;
            } else {
                ++get_stats().write_retries_dropped_entry;
            }
            // Neither error leaves an entry of this write that can still commit.
            entry_may_commit = false;
            continue;
        }

        co_await coroutine::return_exception_ptr(filter_error(std::move(ex)));
    }
}

auto coordinator::query(schema_ptr schema,
        const query::read_command& cmd,
        const dht::partition_range_vector& ranges,
        db::consistency_level cl,
        tracing::trace_state_ptr trace_state,
        timeout_clock::time_point timeout,
        abort_source& as,
        std::optional<locator::tablet_version_block> tablet_version_block
    ) -> future<query_result_type>
{
    // The statement accepts only QUORUM/LOCAL_QUORUM and ONE/LOCAL_ONE.
    const auto rtype = cl == db::consistency_level::ONE || cl == db::consistency_level::LOCAL_ONE
            ? read_type::non_linearizable : read_type::linearizable;

    auto aoe = abort_on_expiry<timeout_clock>(timeout);
    [[maybe_unused]] const auto sub = utils::chain_abort_source(aoe.abort_source(), as);

    utils::latency_counter lc;
    lc.start();

    lw_shared_ptr<table_request_stats> table_stats;
    auto mark_read_latency = defer([this, &lc, &table_stats, rtype] noexcept {
        const auto latency = lc.stop().latency();
        const bool linearizable = rtype == read_type::linearizable;
        (linearizable ? get_stats().linearizable_read : get_stats().non_linearizable_read).mark(latency);
        if (table_stats) {
            (linearizable ? table_stats->linearizable_read_latency : table_stats->non_linearizable_read_latency).add(latency);
        }
    });
    auto count_error = [this, &table_stats] (auto increment) {
        increment(get_stats());
        if (table_stats) {
            increment(*table_stats);
        }
    };
    ++get_stats().foreground_reads;
    auto end_foreground_read = defer([this] noexcept { --get_stats().foreground_reads; });

    tracing::trace(trace_state, "Starting a strongly consistent {} read from {}.{}, token {}",
        rtype == read_type::linearizable ? "linearizable" : "non-linearizable",
        schema->ks_name(), schema->cf_name(), ranges[0].start()->value().token());

    std::optional<replica_selector> replicas = select_replicas(*schema, ranges[0].start()->value().token());

    auto filter_error = [&] (std::exception_ptr ex) -> std::exception_ptr {
        tracing::trace(trace_state, "The strongly consistent read failed: {}", ex);
        // Unfortunately, timeouts can materialize in different forms depending
        // on which statement throws the exception.
        //
        // * raft::request_aborted: If the abort source passed to a raft::server's
        //     method was triggered.
        // * seastar::abort_requested_exception: Can be thrown by acquire_server.
        // * timed_out_error: Can be thrown by the abort_on_expiry.
        // * raft::stopped_error: The raft server was aborted (e.g. table being dropped).
        //
        // We handle them collectively here.
        if (try_catch<raft::request_aborted>(ex)
                || try_catch<seastar::abort_requested_exception>(ex)
                || try_catch<timed_out_error>(ex)
                || try_catch<raft::stopped_error>(ex)) {
            if (!_db.column_family_exists(schema->id())) {
                ++get_stats().read_errors_table_dropped;
                return make_table_dropped_error(*schema);
            }
            logger.debug("query(): request timed out with error {}, table {}.{}, read cmd {}",
                ex, schema->ks_name(), schema->cf_name(), cmd);
            count_error([] (auto& s) { ++s.read_errors_timeout; });
            return std::make_exception_ptr(read_timeout(schema->ks_name(), schema->cf_name(), cl,
                    replicas.value().required_replicas(rtype == read_type::linearizable)));
        } else if (try_catch<exceptions::unavailable_exception>(ex)) {
            logger.trace("query(): no live replica, table {}.{}, read cmd {}", schema->ks_name(), schema->cf_name(), cmd);
            ++get_stats().read_errors_unavailable;
            return ex;
        } else if (try_catch<replica::no_such_column_family>(ex)
                // The exception type doesn't say which table is missing.
                && !_db.column_family_exists(schema->id())) {
            logger.trace("query(): table {}.{} was dropped, read cmd {}", schema->ks_name(), schema->cf_name(), cmd);
            ++get_stats().read_errors_table_dropped;
            return make_table_dropped_error(*schema);
        } else {
            logger.debug("query(): unknown exception {}, table {}.{}, read cmd {}",
                ex, schema->ks_name(), schema->cf_name(), cmd);
            count_error([] (auto& s) { ++s.read_errors_other; });
            // We know nothing about other errors. Let the CQL server convert them to SERVER_ERROR.
            return ex;
        }
    };

    if (!replicas) {
        co_await coroutine::return_exception_ptr(filter_error(std::make_exception_ptr(
                replica::no_such_column_family(schema->ks_name(), schema->cf_name()))));
    }

    auto op_result_future = co_await coroutine::as_future(acquire_server(
        *schema,
        *replicas,
        cl,
        aoe.abort_source(),
        rtype == read_type::linearizable,
        trace_state));

    if (op_result_future.failed()) {
        co_await coroutine::return_exception_ptr(filter_error(std::move(op_result_future).get_exception()));
    }

    auto op_result = std::move(op_result_future).get();

    if (auto* redirect = get_if<need_redirect>(&op_result)) {
        // A redirected request is timed where it is executed.
        mark_read_latency.cancel();
        co_return std::move(*redirect);
    }
    // The server of the parent of a handed-off request. The request waits on it if the child turns
    // the request away.
    std::optional<raft_server> parent;
    std::optional<raft_server> server(std::move(get<raft_server>(op_result)));
    table_stats = server->table_stats();

    if (rtype == read_type::linearizable) {
        // For linearizable reads we may need to forward to the raft leader.
        while (true) {
            // We acquire the raft server again after a child turned the handed-off read away.
            if (!server) {
                if (!replicas) {
                    co_await coroutine::return_exception_ptr(filter_error(std::make_exception_ptr(
                            replica::no_such_column_family(schema->ks_name(), schema->cf_name()))));
                }
                auto op_result_future = co_await coroutine::as_future(acquire_server(*schema, *replicas, cl,
                        aoe.abort_source(), true, trace_state));
                if (op_result_future.failed()) {
                    co_await coroutine::return_exception_ptr(filter_error(std::move(op_result_future).get_exception()));
                }
                auto op_result = std::move(op_result_future).get();
                if (auto* redirect = get_if<need_redirect>(&op_result)) {
                    // A redirected request is timed where it is executed.
                    mark_read_latency.cancel();
                    co_return std::move(*redirect);
                }
                server.emplace(std::move(get<raft_server>(op_result)));
            }

            // See mutate() for why the deadline is checked here.
            if (auto ex = check_aborted(aoe, timeout)) {
                co_await coroutine::return_exception_ptr(filter_error(std::move(ex)));
            }

            auto disposition = server->begin_read(aoe.abort_source());
            if (const auto* not_a_leader = get_if<raft::not_a_leader>(&disposition)) {
                if (parent) {
                    // The child serves a handed-off read only on the node which leads the parent, so we
                    // do not forward it. We retry it against the parent instead.
                    auto f = co_await coroutine::as_future(hand_back(replicas, server, parent, *not_a_leader, *schema,
                            ranges[0].start()->value().token(), "read", get_stats().read_retries_child_not_a_leader,
                            trace_state, aoe.abort_source()));
                    if (f.failed()) {
                        co_await coroutine::return_exception_ptr(filter_error(std::move(f).get_exception()));
                    }
                    continue;
                }
                const auto leader_host_id = locator::host_id{not_a_leader->leader.uuid()};
                const auto* target = replicas->find_replica(leader_host_id);
                if (!target) {
                    // A leader outside the serving set: a replica a migration demoted,
                    // leading for one commit. Forget it and wait for the next one; see
                    // mutate().
                    logger.debug("query(): table {}.{}, tablet {}, reported leader {} cannot be the leader{}, "
                        "waiting for a new leader",
                        schema->ks_name(), schema->cf_name(), replicas->tablet_id(), leader_host_id,
                        replicas->stage_suffix());
                    tracing::trace(trace_state, "The reported leader {} can't lead{}, waiting for a new leader",
                        leader_host_id, replicas->stage_suffix());

                    ++get_stats().read_retries_stale_leader;
                    future<> f = co_await coroutine::as_future(
                            server->server().wait_for_leader(&aoe.abort_source(), true));
                    if (f.failed()) {
                        co_await coroutine::return_exception_ptr(filter_error(std::move(f).get_exception()));
                    }
                    continue;
                }
                tracing::trace(trace_state, "This replica doesn't lead raft group {}, redirecting to the leader {}",
                        replicas->group_id(), *target);
                // A redirected request is timed where it is executed.
                mark_read_latency.cancel();
                co_return redirect_to_leader(*target, _groups_manager, replicas->group_id(), replicas->required_replicas(true));
            }
            if (auto* wait_for_leader = get_if<raft_server::need_wait_for_leader>(&disposition)) {
                ++get_stats().read_retries_wait_for_leader;
                if (trace_state) {
                    tracing::trace(trace_state, "Waiting for a leader of raft group {}: no leader is known, this replica is {} of its configuration",
                            replicas->group_id(),
                            server->server().get_configuration().contains(server->server().id()) ? "a member" : "not a member");
                }
                future<> f = co_await coroutine::as_future(std::move(wait_for_leader->future));
                if (f.failed()) {
                    co_await coroutine::return_exception_ptr(filter_error(std::move(f).get_exception()));
                }
                continue;
            }

            co_await utils::get_local_injector().inject("sc_coordinator_wait_before_query_read_barrier",
                utils::wait_for_message(5min));

            tracing::trace(trace_state, "Running a read barrier on raft group {}", replicas->group_id());
            future<> f = co_await coroutine::as_future(server->server().read_barrier(&aoe.abort_source()));
            if (f.failed()) {
                co_await coroutine::return_exception_ptr(filter_error(std::move(f).get_exception()));
            }
            tracing::trace(trace_state, "The read barrier on raft group {} completed", replicas->group_id());
            // Check after the barrier because the barrier may be what applies start_resize.
            if (_groups_manager.should_handoff_requests(replicas->group_id())) {
                auto f = co_await coroutine::as_future(hand_off(replicas, server, parent, *schema,
                        ranges[0].start()->value().token(), "read", trace_state, aoe.abort_source()));
                if (f.failed()) {
                    co_await coroutine::return_exception_ptr(filter_error(std::move(f).get_exception()));
                }
                continue;
            }
            break;
        }
    }

    // The local query can succeed even if its deadline has already passed.
    if (auto ex = check_aborted(aoe, timeout)) {
        co_await coroutine::return_exception_ptr(filter_error(std::move(ex)));
    }

    // We're either a raft leader or it's a non-linearizable read. In both cases we can directly execute the read on this replica.
    auto query_future = co_await coroutine::as_future(_db.query(schema, cmd,
        query::result_options::only_result(), ranges, trace_state, timeout));

    if (query_future.failed()) {
        co_await coroutine::return_exception_ptr(filter_error(std::move(query_future).get_exception()));
    }

    auto [result, cache_temp] = std::move(query_future).get();
    tracing::trace(trace_state, "The local query completed");

    // A linearizable read names this node as the leader: begin_read() found it to be the
    // leader, and it is in the serving set. A non-linearizable read knows only the leader
    // its raft names, if any, which may be outside the serving set; it then returns no
    // routing info.
    std::optional<locator::host_id> leader;
    if (rtype == read_type::linearizable) {
        leader = locator::host_id{server->server().id().uuid()};
    } else if (const auto named = server->server().current_leader();
            named && replicas->find_replica(locator::host_id{named.uuid()})) {
        leader = locator::host_id{named.uuid()};
    }
    co_return query_result{
        .result = std::move(result),
        .routing_info = tablet_version_block && leader
                ? replicas->routing_info(*leader, *tablet_version_block)
                : std::nullopt,
    };
}

future<> coordinator::wait_for_table_raft_groups_on_all_hosts(table_id table, lowres_clock::time_point timeout) {
    return _groups_manager.wait_for_table_raft_groups_on_all_hosts(table, timeout);
}

}
