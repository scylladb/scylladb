/*
 * Copyright (C) 2023-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "cdc/cdc_options.hh"
#include "cql3/statements/ks_prop_defs.hh"
#include "db/system_keyspace.hh"
#include "db/view/view_build_status.hh"
#include "dht/token.hh"
#include "locator/tablets.hh"
#include "locator/token_metadata.hh"
#include "locator/topology.hh"
#include "locator/network_topology_strategy.hh"
#include "replica/tablets.hh"
#include "locator/tablet_replication_strategy.hh"
#include "replica/database.hh"
#include "service/migration_listener.hh"
#include "service/tablet_allocator.hh"
#include "service/topology_state_machine.hh"
#include "service/tablet_load_balancer_engine.hh"
#include "utils/UUID.hh"
#include "utils/assert.hh"
#include "utils/error_injection.hh"
#include "utils/stall_free.hh"
#include "utils/overloaded_functor.hh"
#include "utils/div_ceil.hh"
#include "db/config.hh"
#include "db/cluster_config_manager.hh"
#include "db/cluster_config_registry.hh"
#include "locator/abstract_replication_strategy.hh"
#include "db/tablet_options.hh"
#include "locator/load_sketch.hh"
#include "replica/database.hh"
#include "gms/feature_service.hh"
#include <algorithm>
#include <bit>
#include <deque>
#include <iterator>
#include <ranges>
#include <utility>
#include <fmt/ranges.h>
#include <seastar/core/on_internal_error.hh>
#include <seastar/coroutine/generator.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/coroutine/switch_to.hh>
#include <absl/container/flat_hash_map.h>
#include <fmt/format.h>
#include <fmt/chrono.h>
#include "service/topology_state_machine.hh"

using namespace locator;
using namespace replica;

namespace service {

seastar::logger lblogger("load_balancer");

void load_balancer_stats_manager::setup_metrics(const dc_name& dc, load_balancer_dc_stats& stats) {
    namespace sm = seastar::metrics;
    auto dc_lb = dc_label(dc);
    _metrics.add_group(group_name, {
        sm::make_counter("calls", sm::description("number of calls to the load balancer"),
                         stats.calls)(dc_lb),
        sm::make_counter("migrations_produced", sm::description("number of migrations produced by the load balancer"),
                         stats.migrations_produced)(dc_lb),
        sm::make_counter("migrations_skipped", sm::description("number of migrations skipped by the load balancer due to load limits"),
                         stats.migrations_skipped)(dc_lb),
        sm::make_counter("cross_rack_collocations", sm::description("number of co-locating migrations which move replica across racks"),
                         stats.cross_rack_collocations)(dc_lb),
        sm::make_counter("rebuilds_produced", sm::description("number of rebuilds produced by the load balancer"),
                         stats.rebuilds_produced)(dc_lb),
    });
}

void load_balancer_stats_manager::setup_metrics(const dc_name& dc, host_id node, load_balancer_node_stats& stats) {
    namespace sm = seastar::metrics;
    auto dc_lb = dc_label(dc);
    auto node_lb = node_label(node);
    _metrics.add_group(group_name, {
        sm::make_gauge("load", sm::description("node load during last load balancing"),
                       stats.load)(dc_lb)(node_lb)
    });
}

void load_balancer_stats_manager::setup_metrics(load_balancer_cluster_stats& stats) {
    namespace sm = seastar::metrics;
    // FIXME: we can probably improve it by making it per resize type (split, merge or none).
    _metrics.add_group(group_name, {
        sm::make_counter("resizes_emitted", sm::description("number of resizes produced by the load balancer"),
            stats.resizes_emitted),
        sm::make_counter("resizes_revoked", sm::description("number of resizes revoked by the load balancer"),
            stats.resizes_revoked),
        sm::make_counter("resizes_finalized", sm::description("number of resizes finalized by the load balancer"),
            stats.resizes_finalized),
        sm::make_counter("auto_repair_needs_repair_nr", sm::description("number of tablets with auto repair enabled that currently needs repair"),
            stats.auto_repair_needs_repair_nr),
        // Gauges, unlike the neighbouring counters: these are set anew by every planning round
        // and fall as the backlog drains, which a counter must never do.
        sm::make_gauge("auto_repair_needs_repair_by_time_nr", sm::description("number of tablets selected for auto repair by the time based trigger"),
            stats.auto_repair_needs_repair_by_time_nr),
        sm::make_gauge("auto_repair_needs_repair_by_size_nr", sm::description("number of tablets selected for auto repair by the size based trigger"),
            stats.auto_repair_needs_repair_by_size_nr),
        sm::make_counter("auto_repair_enabled_nr", sm::description("number of tablets with auto repair enabled"),
            stats.auto_repair_enabled_nr),
        sm::make_counter("repairs_produced", sm::description("number of repairs produced by the load balancer"),
                         stats.repairs_produced),
    });
}

load_balancer_stats_manager::load_balancer_stats_manager(sstring group_name):
    group_name(std::move(group_name))
{
    setup_metrics(_cluster_stats);
}

const lw_shared_ptr<load_balancer_dc_stats>& load_balancer_stats_manager::for_dc(const dc_name& dc) {
    auto it = _dc_stats.find(dc);
    if (it == _dc_stats.end()) {
        auto stats = make_lw_shared<load_balancer_dc_stats>();
        setup_metrics(dc, *stats);
        it = _dc_stats.emplace(dc, std::move(stats)).first;
    }
    return it->second;
}

load_balancer_node_stats& load_balancer_stats_manager::for_node(const dc_name& dc, host_id node) {
    auto it = _node_stats.find(node);
    if (it == _node_stats.end()) {
        auto stats = std::make_unique<load_balancer_node_stats>();
        setup_metrics(dc, node, *stats);
        it = _node_stats.emplace(node, std::move(stats)).first;
    }
    return *it->second;
}

load_balancer_cluster_stats& load_balancer_stats_manager::for_cluster() {
    return _cluster_stats;
}

void load_balancer_stats_manager::unregister() {
    _metrics.clear();
}

template <std::ranges::range R>
requires std::convertible_to<std::ranges::range_value_t<R>, db::tablet_options>
db::tablet_options combine_tablet_options(R&& opts) {
    db::tablet_options combined_opts;

    using data_size_type = decltype(db::tablet_options::expected_data_size_in_gb)::value_type;
    data_size_type total_expected_data_size_in_gb = 0;
    size_t total_expected_data_size_in_gb_count = 0;

    for (const auto& opt : opts) {
        if (opt.min_tablet_count) {
            combined_opts.min_tablet_count = std::max(combined_opts.min_tablet_count.value_or(0), *opt.min_tablet_count);
        }
        if (opt.min_per_shard_tablet_count) {
            combined_opts.min_per_shard_tablet_count = std::max(combined_opts.min_per_shard_tablet_count.value_or(0), *opt.min_per_shard_tablet_count);
        }
        if (opt.expected_data_size_in_gb) {
            total_expected_data_size_in_gb += *opt.expected_data_size_in_gb;
            total_expected_data_size_in_gb_count++;
        }
        if (opt.max_tablet_count) {
            if (!combined_opts.max_tablet_count) {
                combined_opts.max_tablet_count = *opt.max_tablet_count;
            } else {
                combined_opts.max_tablet_count = std::min(*combined_opts.max_tablet_count, *opt.max_tablet_count);
            }
        }
        if (opt.pow2_count) {
            // We need some way to resolve conflicts.
            // pow2_count will be true if any of the options wants pow2_count, because
            // we want to treat pow2_count == true as a requirement (for backwards compatibility)
            // while pow2_count = false like a preference. Not a hard reason.
            if (!combined_opts.pow2_count || *opt.pow2_count) {
                combined_opts.pow2_count = *opt.pow2_count;
            }
        }
    }

    if (total_expected_data_size_in_gb_count) {
        combined_opts.expected_data_size_in_gb = total_expected_data_size_in_gb / total_expected_data_size_in_gb_count;
    }

    return combined_opts;
}

static std::unordered_set<locator::tablet_id> split_string_to_tablet_id(std::string_view s, char delimiter) {
    auto tokens_view = s | std::views::split(delimiter)
         | std::views::transform([](auto&& range) {
             return std::string_view(&*range.begin(), std::ranges::distance(range));
         })
         | std::views::transform([](std::string_view sv) {
             return locator::tablet_id(std::stoul(std::string(sv)));
         });
    return std::unordered_set<locator::tablet_id>{tokens_view.begin(), tokens_view.end()};
}

double auto_repair_urgency(std::chrono::seconds time_since_repair, std::chrono::seconds interval,
        std::optional<double> unrepaired_fraction, double size_fraction) {
    double urgency = 0;
    if (interval > std::chrono::seconds::zero()) {
        urgency = double(time_since_repair.count()) / double(interval.count());
    }
    if (unrepaired_fraction && size_fraction > 0) {
        urgency = std::max(urgency, std::min(*unrepaired_fraction / size_fraction, max_auto_repair_size_urgency));
    }
    return urgency;
}

auto_repair_settings resolve_auto_repair_settings(const replica::database& db, const db::cluster_config_manager& cluster_config_manager,
        table_id table) {
    namespace opt = db::cluster_config_registry::option_name;
    auto enabled = cluster_config_manager.resolve_boolean_config_no_default(opt::auto_repair_enabled, table)
            .value_or(db.get_config().auto_repair_enabled_default());
    auto threshold = cluster_config_manager.resolve_integer_config_no_default(opt::auto_repair_threshold_in_seconds, table)
            .value_or(db.get_config().auto_repair_threshold_default_in_seconds());
    auto_repair_settings settings{
        .enabled = enabled,
        .threshold = std::chrono::seconds(threshold),
    };
    // Resolving the size thresholds is only worth it where the trigger could fire.
    // Without incremental repair, repairing a tablet does not mark its sstables as
    // repaired, so its unrepaired size would never drop and the trigger would select it
    // again on every round; leave such a cluster to the time-based trigger. Unlike the
    // two options above, these have no yaml counterpart, so the registry's own default
    // is the right answer when no scope stores a value.
    if (settings.enabled && db.features().tablet_incremental_repair) {
        settings.size_fraction = cluster_config_manager.resolve_floating_point_config(
                opt::auto_repair_threshold_size_fraction, table);
        settings.min_size_in_bytes = cluster_config_manager.resolve_integer_config(
                opt::auto_repair_threshold_min_size_in_bytes, table);
    }
    lblogger.debug("Auto repair settings for table {}: enabled={} threshold={} size_fraction={} min_size_in_bytes={}",
            table, settings.enabled, settings.threshold, settings.size_fraction, settings.min_size_in_bytes);
    return settings;
}

struct repair_plan {
    locator::global_tablet_id gid;
    locator::tablet_info tinfo;
    dht::token_range range;
    dht::token last_token;
    db_clock::duration repair_time_diff;
    bool is_user_request;
    // none for a user request, which is ordered ahead of every auto repair anyway.
    auto_repair_decision auto_repair;
};

// Used to compare different migration choices in regard to impact on load imbalance.
// There is a total order on migration_badness such that better migrations are ordered before worse ones.
struct migration_badness {
    double src_shard_badness = 0;
    double src_node_badness = 0;
    double dst_shard_badness = 0;
    double dst_node_badness = 0;
    bool bad;

    migration_badness()
        : bad(false)
    {}

    migration_badness(double src_shard_badness, double src_node_badness, double dst_shard_badness, double dst_node_badness)
        : src_shard_badness(src_shard_badness)
        , src_node_badness(src_node_badness)
        , dst_shard_badness(dst_shard_badness)
        , dst_node_badness(dst_node_badness)
        , bad(src_shard_badness > 0 || src_node_badness > 0 || dst_shard_badness > 0 || dst_node_badness > 0)
    {}

    double node_badness() const {
        return std::max(src_node_badness, dst_node_badness);
    }

    double shard_badness() const {
        return std::max(src_shard_badness, dst_shard_badness);
    }

    bool is_bad() const {
        return bad;
    }

    bool operator<(const migration_badness& other) const {
        // Prefer candidates with no across-node badness to those with across-node badness.
        // Then, prefer those with lowest shard badness.
        // We want to balance nodes first as balancing nodes internally between shards is cheap.
        if (node_badness() == other.node_badness()) {
            return shard_badness() < other.shard_badness();
        }
        if (node_badness() > 0 || other.node_badness() > 0) {
            return node_badness() < other.node_badness();
        }
        return shard_badness() < other.shard_badness();
    }

    bool operator<=>(const migration_badness& other) const = default;
};

struct colocated_tablets {
    global_tablet_id left_tablet;
    global_tablet_id right_tablet;

    auto operator<=>(const colocated_tablets&) const = default;
};

// Represents either a single tablet replica or co-located replicas of sibling
// tablets. The migration tablet set is logically treated by balancer as a single
// candidate. When candidate represents co-located replicas, it means that
// the balancer will work to preserve the co-location by migrating those replicas
// to same destination.
struct migration_tablet_set {
    std::variant<global_tablet_id, colocated_tablets> tablet_s;
    uint64_t tablet_set_disk_size = 0;

    table_id table() const {
        return std::visit(
            overloaded_functor{
                [](global_tablet_id t) { return t.table; },
                [](colocated_tablets t) { return t.left_tablet.table; },
            },
            tablet_s);
    }

    using tablet_small_vector = utils::small_vector<global_tablet_id, 2>;

    tablet_small_vector tablets() const {
        return std::visit(
            overloaded_functor{
                [](global_tablet_id t) {
                    return tablet_small_vector{t}; },
                [](colocated_tablets t) {
                    return tablet_small_vector{t.left_tablet, t.right_tablet};
                },
            },
            tablet_s);
    }

    bool colocated() const {
        return std::holds_alternative<colocated_tablets>(tablet_s);
    }

    bool operator==(const migration_tablet_set& rhs) const {
        return tablet_s == rhs.tablet_s;
    }
};

struct migration_candidate {
    migration_tablet_set tablets;
    tablet_replica src;
    tablet_replica dst;
    migration_badness badness;
};

struct colocation_source {
    locator::global_tablet_id gid;
    locator::tablet_replica replica;
};

using colocation_source_set = utils::chunked_vector<colocation_source>;
using colocation_sources_by_dc_rack = std::map<sstring, std::map<sstring, colocation_source_set>>;

struct rack_list_colocation_state {
    colocation_sources_by_dc_rack dst_dc_rack_to_tablets;
    std::unordered_map<sstring, std::unordered_map<sstring, std::unordered_set<utils::UUID>>> dst_to_requests;
    utils::UUID request_to_resume;

    void maybe_set_request_to_resume(const utils::UUID& id) {
        if (!request_to_resume) {
            request_to_resume = id;
        }
    }
};

/// Formattable wrapper for migration_plan, whose formatter prints a short summary of the plan.
struct plan_summary {
    migration_plan& plan;
    explicit plan_summary(migration_plan& plan) : plan(plan) {}
};

future<rack_list_colocation_state> find_required_rack_list_colocations(
        replica::database& db,
        token_metadata_ptr tmptr,
        db::system_keyspace* sys_ks,
        const std::unordered_set<utils::UUID>& paused_rf_change_requests,
        const std::unordered_set<locator::global_tablet_id>& already_planned_migrations) {
    rack_list_colocation_state state;

    auto get_node = [&] (locator::host_id host) -> const locator::node& {
        auto* node = tmptr->get_topology().find_node(host);
        if (!node) {
            on_internal_error(lblogger, format("Node {} not found in topology", host));
        }
        return *node;
    };
    for (const auto& request_id : paused_rf_change_requests) {
        auto req_entry = co_await sys_ks->get_topology_request_entry(request_id);
        sstring ks_name = *req_entry.new_keyspace_rf_change_ks_name;

        if (!db.has_keyspace(ks_name)) {
            state.maybe_set_request_to_resume(request_id);
            continue;
        }
        auto& ks = db.find_keyspace(ks_name);
        std::unordered_map<sstring, sstring> saved_ks_props = *req_entry.new_keyspace_rf_change_data;
        cql3::statements::ks_prop_defs new_ks_props{std::map<sstring, sstring>{saved_ks_props.begin(), saved_ks_props.end()}};
        new_ks_props.validate(db.features());
        auto ks_md = new_ks_props.as_ks_metadata_update(ks.metadata(), *tmptr, db.features(), db.get_config());

        auto tables_with_mvs = ks.metadata()->tables();
        auto views = ks.metadata()->views();
        tables_with_mvs.insert(tables_with_mvs.end(), views.begin(), views.end());
        if (tables_with_mvs.empty()) {
            state.maybe_set_request_to_resume(request_id);
            continue;
        }
        bool no_changes_needed = true;
        for (const auto& table_or_mv : tables_with_mvs) {
            if (!tmptr->tablets().is_base_table(table_or_mv->id())) {
                continue;
            }
            const auto& tmap = tmptr->tablets().get_tablet_map(table_or_mv->id());
            const auto& new_replication_strategy_config = ks_md->strategy_options();
            for (auto& [dc, rf_value] : new_replication_strategy_config) {
                if (!std::holds_alternative<rack_list>(rf_value)) {
                    continue;
                }

                auto racks = std::get<rack_list>(rf_value) | std::ranges::to<std::unordered_set<sstring>>();
                co_await tmap.for_each_tablet([&] (tablet_id tid, const tablet_info& ti) -> future<> {
                    auto gid = locator::global_tablet_id{table_or_mv->id(), tid};

                    // Current replicas in this DC. There might be multiple replicas in the same rack.
                    auto dc_replicas = ti.replicas | std::views::filter([&] (const tablet_replica& r) {
                        return get_node(r.host).dc_rack().dc == dc;
                    }) | std::ranges::to<std::vector<tablet_replica>>();

                    if (dc_replicas.empty()) {
                        return make_ready_future<>();
                    }

                    // Find replicas that are not in the desired racks (src_replicas)
                    // and racks that do not have replicas yet (dst_racks).
                    auto dst_racks = racks;
                    std::vector<tablet_replica> src_replicas;
                    for (const auto& r : dc_replicas) {
                        auto rack = get_node(r.host).dc_rack().rack;
                        if (dst_racks.find(rack) != dst_racks.end()) {
                            // There is already a replica in this rack.
                            dst_racks.erase(rack);
                        } else {
                            // There is a replica in this rack, but it needs to be moved.
                            src_replicas.push_back(r);
                        }
                    }

                    auto zipped = std::views::zip(src_replicas, dst_racks);
                    if (!std::ranges::empty(zipped)) {
                        no_changes_needed = false;
                    }

                    // Skip tablet that is in transitions.
                    auto* tti = tmap.get_tablet_transition_info(tid);
                    if (tti) {
                        lblogger.debug("Skipped colocation for tablet={} which is already in transition={}", gid, tti->transition);
                        return make_ready_future<>();
                    }

                    // Skip tablet that is about to be in transition.
                    if (already_planned_migrations.contains(gid)) {
                        return make_ready_future<>();
                    }

                    for (auto src_dst : zipped) {
                        auto src = std::get<0>(src_dst);
                        auto dst_rack = std::get<1>(src_dst);

                        state.dst_dc_rack_to_tablets[dc][dst_rack].emplace_back(colocation_source{{table_or_mv->id(), tid}, src});
                        state.dst_to_requests[dc][dst_rack].insert(request_id);
                    }
                    return make_ready_future<>();
                });
            }
        }
        if (no_changes_needed) {
            state.maybe_set_request_to_resume(request_id);
        }
    }
    co_return state;
}

future<bool> requires_rack_list_colocation(
        replica::database& db,
        locator::token_metadata_ptr tmptr,
        db::system_keyspace* sys_ks,
        utils::UUID request_id) {
    auto res = co_await find_required_rack_list_colocations(db, tmptr, sys_ks, {request_id}, {});
    co_return res.request_to_resume != request_id;
}

}

template<>
struct fmt::formatter<service::migration_badness> : fmt::formatter<std::string_view> {
    template <typename FormatContext>
    auto format(const service::migration_badness& badness, FormatContext& ctx) const {
        return fmt::format_to(ctx.out(), "{{s: {:.4f}, n: {:.4f}}}", badness.shard_badness(), badness.node_badness());
    }
};

template<>
struct fmt::formatter<service::migration_tablet_set> : fmt::formatter<std::string_view> {
    template <typename FormatContext>
    auto format(const service::migration_tablet_set& tablet_set, FormatContext& ctx) const {
        if (tablet_set.colocated()) {
            return fmt::format_to(ctx.out(), "{{colocated: {}}}", tablet_set.tablets());
        }
        return fmt::format_to(ctx.out(), "{}", tablet_set.tablets().front());
    }
};

template<>
struct fmt::formatter<service::migration_candidate> : fmt::formatter<std::string_view> {
    template <typename FormatContext>
    auto format(const service::migration_candidate& candidate, FormatContext& ctx) const {
        fmt::format_to(ctx.out(), "{{tablet: {}, {} -> {}, badness: {}", candidate.tablets, candidate.src,
                       candidate.dst, candidate.badness);
        if (candidate.badness.is_bad()) {
            fmt::format_to(ctx.out(), " (bad!)");
        }
        fmt::format_to(ctx.out(), "}}");
        return ctx.out();
    }
};

template<>
struct fmt::formatter<service::auto_repair_trigger> : fmt::formatter<std::string_view> {
    template <typename FormatContext>
    auto format(service::auto_repair_trigger trigger, FormatContext& ctx) const {
        std::string_view name;
        switch (trigger) {
        case service::auto_repair_trigger::none:
            name = "none";
            break;
        case service::auto_repair_trigger::forced:
            name = "forced";
            break;
        case service::auto_repair_trigger::time:
            name = "time";
            break;
        case service::auto_repair_trigger::size:
            name = "size";
            break;
        }
        return fmt::formatter<std::string_view>::format(name, ctx);
    }
};

auto fmt::formatter<service::auto_repair_decision>::format(const service::auto_repair_decision& d, fmt::format_context& ctx) const
        -> decltype(ctx.out()) {
    fmt::format_to(ctx.out(), "trigger={}", d.trigger);
    if (d.trigger == service::auto_repair_trigger::size) {
        fmt::format_to(ctx.out(), " unrepaired_fraction={:.3f}", d.unrepaired_fraction);
    }
    if (d.trigger == service::auto_repair_trigger::size || d.trigger == service::auto_repair_trigger::time) {
        fmt::format_to(ctx.out(), " urgency={:.3f}", d.urgency);
    }
    return ctx.out();
}

template<>
struct fmt::formatter<service::repair_plan> : fmt::formatter<std::string_view> {
    template <typename FormatContext>
    auto format(const service::repair_plan& p, FormatContext& ctx) const {
        auto diff_seconds = std::chrono::duration<float>(p.repair_time_diff).count();
        fmt::format_to(ctx.out(), "{{tablet={} last_token={} is_user_req={} diff_seconds={} trigger={} unrepaired_fraction={} urgency={}}}",
                p.gid, p.last_token, p.is_user_request, diff_seconds, p.auto_repair.trigger, p.auto_repair.unrepaired_fraction,
                p.auto_repair.urgency);
        return ctx.out();
    }
};

template<>
struct fmt::formatter<service::plan_summary> : fmt::formatter<std::string_view> {
    template <typename FormatContext>
    auto format(const service::plan_summary& p, FormatContext& ctx) const {
        auto& plan = p.plan;
        std::string_view delim = "";
        auto get_delim = [&] { return std::exchange(delim, ", "); };
        if (plan.migrations().size()) {
            fmt::format_to(ctx.out(), "{}migrations: {}", get_delim(), plan.migrations().size());
        }
        if (plan.repair_plan().repairs().size()) {
            fmt::format_to(ctx.out(), "{}repairs: {}", get_delim(), plan.repair_plan().repairs().size());
        }
        if (plan.resize_plan().resize.size()) {
            fmt::format_to(ctx.out(), "{}resize: {}", get_delim(), plan.resize_plan().resize.size());
        }
        if (plan.resize_plan().finalize_resize.size()) {
            fmt::format_to(ctx.out(), "{}resize-ready: {}", get_delim(), plan.resize_plan().finalize_resize.size());
        }
        if (plan.rack_list_colocation_plan().request_to_resume()) {
            fmt::format_to(ctx.out(), "{}rack-list colocation ready: {}", get_delim(), plan.rack_list_colocation_plan().request_to_resume());
        }
        if (const auto& failure = plan.rack_list_colocation_plan().request_to_fail(); failure) {
            fmt::format_to(ctx.out(), "{}rack-list colocation failed: {} ({})", get_delim(), failure->request_id, failure->error);
        }
        if (!plan.restore_completions().empty()) {
            fmt::format_to(ctx.out(), "{}restore completed for: {}", get_delim(), plan.restore_completions() | std::views::transform(&service::restore_completion_info::table));
        }
        if (delim.empty()) {
            fmt::format_to(ctx.out(), "empty");
        }
        return ctx.out();
    }
};

namespace std {

using namespace service;

template <>
struct hash<colocated_tablets> {
    size_t operator()(const colocated_tablets& id) const {
        return utils::hash_combine(std::hash<global_tablet_id>()(id.left_tablet),
                                   std::hash<global_tablet_id>()(id.right_tablet));
    }
};

template <>
struct hash<migration_tablet_set> {
    size_t operator()(const migration_tablet_set& tablet_set) const {
        return std::hash<decltype(migration_tablet_set::tablet_s)>()(tablet_set.tablet_s);
    }
};

}

namespace service {

// Subtract right from left. The result contains only keys from left.
std::unordered_map<sstring, std::vector<sstring>> subtract_replication(const std::unordered_map<sstring, std::vector<sstring>>& left, const std::unordered_map<sstring, std::vector<sstring>>& right) {
    std::unordered_map<sstring, std::vector<sstring>> res;
    for (const auto& [dc, rf_value] : left) {
        auto it = right.find(dc);
        if (it == right.end()) {
            res[dc] = rf_value;
        } else {
            std::vector<sstring> diff = rf_value | std::views::filter([&] (const sstring& rack) {
                return std::find(it->second.begin(), it->second.end(), rack) == it->second.end();
            }) | std::ranges::to<std::vector<sstring>>();
            if (!diff.empty()) {
                res[dc] = diff;
            }
        }
    }
    return res;
}

bool rf_count_per_dc_equals(const locator::replication_strategy_config_options& current, const locator::replication_strategy_config_options& next) {
    if (current.size() != next.size()) {
        return false;
    }
    for (const auto& [dc, current_rf_value] : current) {
        auto it = next.find(dc);
        if (it == next.end() || get_replication_factor(it->second) != get_replication_factor(current_rf_value)) {
            return false;
        }
    }
    return true;
}

/// The algorithm aims to equalize tablet count on each shard.
/// This goal is based on the assumption that every shard has similar processing power and space capacity,
/// and that each tablet has equal consumption of those resources. So by equalizing tablet count per shard we
/// equalize resource utilization.
///
/// The algorithm produces a migration plan which is a set of instructions about which tablets to move
/// where. The plan is a small increment, not a complete plan. To achieve balance, the algorithm should
/// be invoked iteratively until an empty plan is returned.
///
/// The algorithm keeps track of load at two levels, per node and per shard. The reason for this is that
/// we want to equalize the per-node score first, by moving tablets across nodes. Tablets are moved away
/// from the most loaded node first. We also track load per shard, so that we move tablets from the most
/// loaded shard on a given node first.
///
/// The metric for node load is (number of tablets / shard count) which is the average
/// per-shard load. If we achieve balance according to this metric, and then rebalance the nodes internally,
/// we will achieve global balance on all shards in the cluster.
///
/// The reason why we focus on nodes first before rebalancing them internally is that this results
/// in less tablet movements than looking at shards only.
///
/// It would be still beneficial to rebalance tablet-receiving nodes internally before moving tablets
/// to them so that we can distribute load equally without overloading shards which are out of balance,
/// but this is not implemented yet.
///
/// The outline of the inter-node balancing algorithm is as follows:
///
///   1. Determine the set of nodes whose load should be balanced.
///   2. Divide the nodes into two sets, sources and destinations.
///      Tablets are only moved from sources to destinations.
///      When nodes are drained (e.g. on decommission), the drained nodes are sources and all other
///      nodes are destinations.
///      During free load balancing, we pick a single destination node which is the least loaded node
///      and all other nodes are sources.
///   3. Move tablets from sources to destinations until load order between nodes would get inverted after the movement:
///      3.1. Pick the most-loaded source node (src.host)
///           3.1.1 Pick the most-loaded shard (src.shard) on src.host
///      3.2. Pick the least-loaded destination node (dst.host)
///      3.3. Pick the least-loaded shard (dst.shard) on dst.host
///      3.4. If candidate is not chosen, pick the best candidate tablet on src to move to dst.
///      3.5. If movement impact is bad:
///           3.5.1. Consider moving from other shards on src.host and to other destination hosts and shards.
///                  Picks the best candidate according to the impact of the movement on load imbalance.
///      3.6. Evaluate collocation constraints for tablet replicas
///           3.6.1. If met, schedule migration
///           3.6.2. If not, add the tablet to the list of skipped tablets on src.host
///
///
/// Even though the algorithm focuses on a single target, the fact the the produced plan is just an increment
/// means that many under-loaded nodes can be driven forward to balance concurrently because the load balancer
/// will alternate between them across make_plan() calls.
///
/// The algorithm behaves differently when there are decommissioning nodes which have tablet replicas.
/// In this case, we move those tablets away first. The balancing works in the opposite direction.
/// Rather than picking a single least-loaded target and moving tablets into it from many sources,
/// we have a single source and move tablets to multiple targets. This process necessarily disregards
/// convergence checks, and the stop condition is that the source is drained. We still take target
/// load into consideration and pick least-loaded targets first. When draining is not possible
/// because there is no viable new replica for a tablet, load balancing will throw an exception.
///
/// After scheduling inter-node migrations, the algorithm schedules intra-node migrations.
/// This means that across-node migrations can proceed in parallel with intra-node migrations
/// if there is free capacity to carry them out, but across-node migrations have higher priority.
///
/// Intra-node migrations are scheduled for each node independently with the aim to equalize
/// per-shard tablet count on each node.
///
/// If the algorithm is called with active tablet migrations in tablet metadata, those are treated
/// by load balancer as if they were already completed. This allows the algorithm to incrementally
/// make decision which when executed with active migrations will produce the desired result.
/// Overload of shards which still contain migrated-away tablets is limited by the fact
/// that the algorithm tracks streaming concurrency on both source and target shards of active
/// migrations and takes concurrency limit into account when producing new migrations.
///
/// The cost of make_plan() is relatively heavy in terms of preparing data structures, so the current
/// implementation is not efficient if the scheduler would like to call make_plan() multiple times
/// to parallelize execution. This will be addressed in the future by keeping the data structures
/// valid across calls and only recalculating them when starting a new round with a new token metadata version.
///
class load_balancer {
    using global_shard_id = tablet_replica;
    using shard_id = seastar::shard_id;

    // Represents metric for load which we want to equalize between shards or nodes.
    // Load balancer equalizes storage utilization.
    // In case force_capacity_based_balancing is true, it is assumed that each tablet has equal size and that
    // shards and nodes can have different capacity. If force_capacity_based_balancing is false,
    // tablet sizes are fetched from load_stats.
    // So we equalize: sum of tablet_sizes / capacity_in_bytes.
    using load_type = double;

    using table_candidates_map = std::unordered_map<table_id, std::unordered_set<migration_tablet_set>>;

    struct shard_load {
        size_t tablet_count = 0;
        std::optional<disk_usage> dusage;

        absl::flat_hash_map<table_id, size_t> tablet_count_per_table;
        absl::flat_hash_map<table_id, uint64_t> tablet_sizes_per_table;

        // Tablets which still have a replica on this shard which are candidates for migrating away from this shard.
        // Grouped by table. Used when _use_table_aware_balancing == true.
        // The set of candidates per table may be empty.
        table_candidates_map candidates;
        // For all tables. Used when _use_table_aware_balancing == false.
        std::unordered_set<migration_tablet_set> candidates_all_tables;

        future<> clear_gently() {
            co_await utils::clear_gently(candidates);
            co_await utils::clear_gently(candidates_all_tables);
        }

        bool has_candidates() const {
            for (const auto& [table, tablets] : candidates) {
                if (!tablets.empty()) {
                    return true;
                }
            }
            return !candidates_all_tables.empty();
        }

        size_t candidate_count() const {
            size_t result = 0;
            for (const auto& [table, tablets] : candidates) {
                result += tablets.size();
            }
            return result + candidates_all_tables.size();
        }
    };

    struct skipped_candidate {
        tablet_replica replica;
        migration_tablet_set tablets;
        std::unordered_set<host_id> viable_targets;
    };

    struct node_load {
        host_id id;
        uint64_t shard_count = 0;
        uint64_t tablet_count = 0;
        std::optional<disk_usage> dusage; // Invariant: bool(dusage) || drained.
        bool drained = false;
        bool excluded = false;

        // Engaged if and only if drained == true.
        // Determines whether the action is to migrate (leave request) or rebuild (remove request).
        // Looking at is_excluded() is not sufficient because a node may be marked as excluded during decommission,
        // and we don't want to silently upgrade it to a remove operation, which accepts a replica loss.
        std::optional<topology_request> req;

        const locator::node* node; // never nullptr

        // The average shard load on this node.
        // Valid only when "dusage" is set.
        load_type avg_load = 0;

        absl::flat_hash_map<table_id, size_t> tablet_count_per_table;
        absl::flat_hash_map<table_id, uint64_t> tablet_sizes_per_table;

        // heap which tracks most-loaded shards using shards_by_load_cmp().
        // Valid during intra-node plan-making for nodes which are in the source node set.
        std::vector<shard_id> shards_by_load;

        std::vector<shard_load> shards; // Indexed by shard_id to which a given shard_load corresponds.

        utils::chunked_vector<skipped_candidate> skipped_candidates;

        std::optional<double> capacity_per_shard() const {
            return dusage.transform([&] (auto du) {
                return load_type(du.capacity) / shard_count;
            });
        }

        const sstring& dc() const {
            return node->dc_rack().dc;
        }

        const sstring& rack() const {
            return node->dc_rack().rack;
        }

        locator::node::state state() const {
            return node->get_state();
        }

        // Call when tablet_count or capacity changes.
        void update() {
            if (auto load = get_avg_load()) {
                avg_load = *load;
            }
        }

        // Result engaged when !drained.
        std::optional<load_type> get_avg_load(uint64_t used_size_delta = 0) const {
            return dusage.transform([&] (auto du) {
                du.used += used_size_delta;
                return du.get_load();
            });
        }

        double tablets_per_shard(uint64_t tablets) const {
            return double(tablets) / shard_count;
        }

        double tablets_per_shard() const {
            return tablets_per_shard(tablet_count);
        }

        // Result engaged for !drained nodes.
        std::optional<load_type> shard_load(shard_id shard, int64_t used_size_delta = 0) const {
            return shards[shard].dusage.transform([&] (auto du) {
                du.used += used_size_delta;
                return du.get_load();
            });
        }

        auto shards_by_load_cmp() {
            return [this] (const auto& a, const auto& b) {
                if (dusage) {
                    return shards[a].dusage->get_load() < shards[b].dusage->get_load();
                } else {
                    return shards[a].tablet_count < shards[b].tablet_count;
                }
            };
        }

        future<> clear_gently() {
            co_await utils::clear_gently(shards);
            co_await utils::clear_gently(skipped_candidates);
        }
    };

    // Data structure used for making load-balancing decisions over a set of nodes.
    using node_load_map = std::unordered_map<host_id, node_load>;

    // Less-comparator which orders nodes by load.
    struct nodes_by_load_cmp {
        node_load_map& nodes;

        bool operator()(host_id a, host_id b) const {
            return nodes[a].avg_load < nodes[b].avg_load;
        }
    };

    // We have split and merge thresholds, which work respectively as (target) upper and lower
    // bound for average size of tablets.
    //
    // The merge threshold is 50% of target tablet size (a midpoint between split and merge),
    // such that after a merge, the average size is equally far from split and merge.
    // The same applies to split. It's 100% of target size, so after split, the average is
    // close to the target size (assuming small variations during the operation).
    //
    // It might happen that during a resize decision, average size changes drastically, and
    // split or merge might get cancelled. E.g. after deleting a large partition or lots of
    // data becoming suddenly expired.
    // If we're splitting, we will only cancel it, if the average size dropped below the
    // target size. That's because a merge would be required right after split completes,
    // due to the average size dropping below the merge threshold, as tablet count doubles.
    const uint64_t _target_tablet_size = default_target_tablet_size;

    const unsigned _tablets_per_shard_goal;

    uint64_t target_max_tablet_size(uint64_t target_tablet_size) const noexcept {
        return target_tablet_size * 2;
    }

    uint64_t target_min_tablet_size(uint64_t target_tablet_size) const noexcept {
        return target_tablet_size / 2;
    }

    struct table_size_desc {
        uint64_t target_tablet_size;
        uint64_t avg_tablet_size;
        locator::resize_decision resize_decision;
        locator::resize_decision new_resize_decision;
        size_t tablet_count;
        size_t shard_count;
        sstring reason; // reason for target_tablet_count
    };

    struct cluster_resize_load {
        using table_id_and_size_desc = std::pair<table_id, table_size_desc>;
        utils::chunked_vector<table_id_and_size_desc> tables_need_resize;
        utils::chunked_vector<table_id_and_size_desc> tables_being_resized;

        static locator::resize_decision to_resize_decision(const table_size_desc& d) {
            return d.new_resize_decision;
        }

        bool table_needs_resize(const table_size_desc& d) const {
            return to_resize_decision(d).split_or_merge();
        }

        // Resize cancellation will account for possible oscillations caused by compaction, etc.
        // We shouldn't rush into cancelling an ongoing resize. That will only happen if the
        // average size is past the point it would be if either split or merge had completed.
        // If we cancel a split, that's because average size dropped so much a merge would be
        // required post completion, and vice-versa.
        bool table_needs_resize_cancellation(const table_size_desc& d) const {
            if (auto value = utils::get_local_injector().inject_parameter("resize_cancellation")) {
                return *value == "force";  // any other value (e.g. "skip") suppresses cancellation
            }
            return d.resize_decision.split_or_merge() && to_resize_decision(d).way != d.resize_decision.way;
        }

        void update(table_id id, table_size_desc d) {
            bool table_undergoing_resize = d.resize_decision.split_or_merge();

            // Resizing tables that no longer need resize will have the resize decision revoked,
            // therefore they must be listed as being resized.
            if (!table_needs_resize(d) && !table_undergoing_resize) {
                return;
            }

            auto entry = std::make_pair(id, std::move(d));
            if (table_undergoing_resize) {
                tables_being_resized.push_back(entry);
            } else {
                tables_need_resize.push_back(entry);
            }
        }

        // Comparator that measures the weight of the need for resizing.
        auto resize_urgency_cmp() const {
            return [] (const table_id_and_size_desc& a, const table_id_and_size_desc& b) {
                auto urgency = [] (const table_size_desc& d) -> double {
                    // FIXME: only takes into account split today.
                    return double(d.avg_tablet_size);
                };
                return urgency(a.second) < urgency(b.second);
            };
        }

        // Resize decisions can be revoked with an empty (none) decision, so replicas
        // will know they're no longer required to prepare storage for the execution of
        // topology changes.
        static locator::resize_decision revoke_resize_decision() {
            return locator::resize_decision{};
        }
    };

    // Per-shard limits for active tablet streaming sessions.
    //
    // There is no hard reason for these values being what they are other than
    // the guidelines below.
    //
    // We want to limit concurrency of active streaming for several reasons.
    // One is that we want to prevent over-utilization of memory required to carry out streaming,
    // as that may lead to OOM or excessive cache eviction.
    //
    // There is no network scheduler yet, so we want to avoid over-utilization of network bandwidth.
    // Limiting per-shard concurrency is a lame way to achieve that, but it's better than nothing.
    //
    // Scheduling groups should limit impact of streaming on other kinds of processes on the same node,
    // so this aspect is not the reason for limiting concurrency.
    //
    // We don't want too much parallelism because it means that we have plenty of migrations
    // which progress slowly. It's better to have fewer which complete faster because
    // less user requests suffer from double-quorum overhead, and under-loaded nodes can take
    // the load sooner. At the same time, we want to have enough concurrency to fully utilize resources.
    //
    // Streaming speed is supposed to be I/O bound and writes are more expensive in terms of IO than reads,
    // so we allow more read concurrency.
    //
    // We allow at least two sessions per shard so that there is less chance for idling until load balancer
    // makes the next decision after streaming is finished.
    size_t max_write_streaming_load;
    size_t max_read_streaming_load;

    replica::database& _db;
    const db::cluster_config_manager& _cluster_config_manager;
    token_metadata_ptr _tm;
    service::topology* _topology;
    db::system_keyspace* _sys_ks;
    // Holds the set of tablets already scheduled for transition during plan-making.
    std::unordered_set<global_tablet_id> _scheduled_tablets;
    // State of making the plan of one DC or DC/rack, local to a make_plan(dc, rack) call.
    struct dc_rack_plan_state {
        std::optional<locator::load_sketch> load_sketch;
        // Holds tablet replica count per table in the balanced node set (within a single DC).
        absl::flat_hash_map<table_id, size_t> tablet_count_per_table;
        // Holds total used storage per table in the DC
        absl::flat_hash_map<table_id, uint64_t> disk_used_per_table;
        dc_name dc;
        std::optional<sstring> rack; // Set when plan making is limited to a single rack.
        sstring location; // Name of the current scope of plan making. DC or DC+rack.
        lw_shared_ptr<load_balancer_dc_stats> stats; // Stats for current scope of plan making.
        size_t total_capacity_shards = 0; // Total number of non-drained shards in the balanced node set.
        size_t total_capacity_nodes = 0; // Total number of non-drained nodes in the balanced node set.
        uint64_t total_capacity_storage = 0; // Total storage of non-drained nodes in the balanced node set.
        size_t migrating_candidates = 0; // Number of candidate replicas skipped because tablet is migrating.
        uint64_t minimal_tablet_size = 0; // The floor of the tablet sizes in the node loads, set by make_plan().
        // Engine scopes: per node, the bytes of transitions on its disk which the node loads and
        // the other files miss, see add_leaving().
        std::unordered_map<host_id, uint64_t> leaving;
    };
    struct streaming_shard_load {
        size_t read_load = 0;
        size_t write_load = 0;
    };
    // Per-shard streaming load of the whole cluster, kept for the whole planning round, so
    // that the streaming concurrency caps hold across all scopes. Seeded with the transitions
    // which are in progress, then charged by every plan maker as it schedules a migration.
    std::unordered_map<tablet_replica, streaming_shard_load> _streaming_load;
    // Number of tablet repairs (kind repair) each host takes part in, as master or follower,
    // in progress or planned in this round.
    std::unordered_map<host_id, size_t> _repair_count;
    locator::load_stats_ptr _table_load_stats;
    load_balancer_stats_manager& _stats;
    std::unordered_set<host_id> _skiplist;
    bool _use_table_aware_balancing = true;
    double _initial_scale = 1;

    // This is the maximum load delta between the most and least loaded nodes,
    // below which the balancer considers the DC balanced
    double _size_based_balance_threshold = 0.01;

    // When this is set to true, the balancer assumes all tablets
    // have the same size: _target_tablet_size
    bool _force_capacity_based_balancing = false;

    // The minimal tablet size the balancer will compute load with. For any tablet smaller than this,
    // the balancer will use this size instead of the actual tablet size.
    uint64_t _minimal_tablet_size = service::default_target_tablet_size / 100;

    // Set when the pressure engine is selected. make_plan() decides per scope whether it plans.
    std::optional<sblb::engine_config> _engine_cfg;
    // Owned by tablet_allocator_impl, keyed by dc_rack_plan_state::location.
    std::unordered_map<sstring, lw_shared_ptr<sblb::persistent_state>>* _engine_state = nullptr;

private:
    tablet_replica_set get_replicas_for_tablet_load(const tablet_info& ti, const tablet_transition_info* trinfo) const {
        // We reflect migrations in the load as if they already happened,
        // optimistically assuming that they will succeed.
        return trinfo ? trinfo->next : ti.replicas;
    }

    tablet_replica_set sorted_replicas_for_tablet_load(const tablet_info& ti, const tablet_transition_info* trinfo) const {
        auto set = get_replicas_for_tablet_load(ti, trinfo);
        std::ranges::sort(set, std::less<tablet_replica>());
        return set;
    }

    // Whether to count the tablet as putting streaming load on the system.
    // Tablets which are streaming or are yet-to-stream are counted.
    bool is_streaming(const tablet_transition_info* trinfo) {
        if (!trinfo) {
            return false;
        }
        switch (trinfo->stage) {
            case tablet_transition_stage::allow_write_both_read_old:
                return true;
            case tablet_transition_stage::write_both_read_old:
                return true;
            case tablet_transition_stage::write_both_read_old_fallback_cleanup:
                return false;
            case tablet_transition_stage::streaming:
                return true;
            case tablet_transition_stage::rebuild_repair:
                return true;
            case tablet_transition_stage::repair:
                return true;
            case tablet_transition_stage::restore:
                return true;
            case tablet_transition_stage::restore_repair:
                return true;
            case tablet_transition_stage::end_repair:
                return false;
            case tablet_transition_stage::write_both_read_new:
                return false;
            case tablet_transition_stage::use_new:
                return false;
            case tablet_transition_stage::cleanup:
                return false;
            case tablet_transition_stage::sc_rollback:
                return false;
            case tablet_transition_stage::sc_remove_pending:
                return false;
            case tablet_transition_stage::cleanup_target:
                return false;
            case tablet_transition_stage::revert_migration:
                return false;
            case tablet_transition_stage::end_migration:
                return false;
        }
        on_internal_error(lblogger, format("Invalid transition stage: {}", static_cast<int>(trinfo->stage)));
    }

    using migration_vector = migration_plan::migrations_vector;
    static migration_vector
    get_migration_info(const migration_tablet_set& tablet_set, tablet_transition_kind kind, tablet_replica src, tablet_replica dst) {
        migration_vector infos;
        for (auto tablet : tablet_set.tablets()) {
            infos.push_back(tablet_migration_info{kind, tablet, src, dst});
        }
        return infos;
    }

    // Plan makers write into the plan of their scope and yield after each migration group
    // they add, so that the plan makers of different scopes can take turns. The yielded
    // value carries no information.
    using plan_generator = seastar::coroutine::experimental::generator<stop_iteration>;

    // A plan maker for one location, and the plan it has made so far. The plans are
    // kept apart until the round ends, to be logged and merged per location.
    struct plan_maker {
        sstring location;
        migration_plan plan;
        plan_generator generator;
    };
    using plan_makers = std::deque<plan_maker>; // The generators refer to the plans, so the elements must not move.

    // Lets the generators take turns, one migration group each, until all of them are done.
    plan_generator take_turns(std::vector<plan_generator> generators) {
        while (!generators.empty()) {
            for (auto it = generators.begin(); it != generators.end();) {
                if (co_await (*it)()) {
                    co_yield stop_iteration::no;
                    ++it;
                } else {
                    it = generators.erase(it);
                }
            }
        }
    }

    // The plan makers take turns, so that no location is favoured when they compete for
    // a shared resource. Otherwise the location planned first would take the whole share
    // and the others would not progress. The order is random.
    future<> plan_in_turns(plan_makers& makers) {
        std::vector<plan_maker*> order;
        for (auto& pm : makers) {
            order.push_back(&pm);
        }
        std::ranges::shuffle(order, rand_engine());
        lblogger.debug("Planning order: {}", fmt::join(order | std::views::transform(&plan_maker::location), ", "));
        std::vector<plan_generator> generators;
        for (auto* pm : order) {
            generators.push_back(std::move(pm->generator));
        }
        auto turns = take_turns(std::move(generators));
        while (co_await turns()) {
        }
    }

    using migration_streaming_info_vector = utils::small_vector<tablet_migration_streaming_info, 2>;
    static migration_streaming_info_vector
    get_migration_streaming_infos(const locator::topology& topology, const tablet_map& tmap, const migration_vector& infos) {
        migration_streaming_info_vector streaming_infos;
        for (auto& info : infos) {
            auto& ti = tmap.get_tablet_info(info.tablet.tablet);
            streaming_infos.push_back(get_migration_streaming_info(topology, ti, info));
        }
        return streaming_infos;
    }
public:
    load_balancer(replica::database& db, const db::cluster_config_manager& cluster_config_manager, token_metadata_ptr tm,
            service::topology* topology,
            db::system_keyspace* sys_ks,
            locator::load_stats_ptr table_load_stats,
            load_balancer_stats_manager& stats,
            uint64_t target_tablet_size,
            unsigned tablets_per_shard_goal,
            std::unordered_set<host_id> skiplist)
        : _target_tablet_size(target_tablet_size)
        , _tablets_per_shard_goal(tablets_per_shard_goal)
        , _db(db)
        , _cluster_config_manager(cluster_config_manager)
        , _tm(std::move(tm))
        , _topology(topology)
        , _sys_ks(sys_ks)
        , _table_load_stats(std::move(table_load_stats))
        , _stats(stats)
        , _skiplist(std::move(skiplist))
        , _size_based_balance_threshold(db.get_config().size_based_balance_threshold_percentage() / 100.0)
        , _force_capacity_based_balancing(db.get_config().force_capacity_based_balancing())
        , _minimal_tablet_size(db.get_config().minimal_tablet_size_for_balancing()) {

        // Force capacity based balancing until all the nodes have been upgraded
        if (!_db.features().size_based_load_balancing && !_force_capacity_based_balancing) {
            lblogger.info("Size based load balancing cluster feature disabled; forcing capacity based balancing");
            _force_capacity_based_balancing = true;
        }
        max_read_streaming_load = db.get_config().tablet_streaming_read_concurrency_per_shard();
        max_write_streaming_load = db.get_config().tablet_streaming_write_concurrency_per_shard();
    }

    bool ongoing_rack_list_colocation() const {
        return _topology != nullptr && _sys_ks != nullptr && !_topology->paused_rf_change_requests.empty();
    }

    bool ongoing_rf_change() const {
        return _topology != nullptr && _sys_ks != nullptr && !_topology->ongoing_rf_changes.empty();
    }

    bool ongoing_restore() const {
        return _topology != nullptr && _sys_ks != nullptr && !_topology->ongoing_restore_requests.empty();
    }

    // Check if any ongoing restore requests have completed (all their transitions cleared).
    future<> check_restore_completions(migration_plan& plan) {
        if (!ongoing_restore()) {
            co_return;
        }
        for (const auto& request_id : _topology->ongoing_restore_requests) {
            auto req_entry = co_await _sys_ks->get_topology_request_entry(request_id);
            auto restore_tid = *req_entry.restore_table_id;

            if (!_tm->tablets().has_tablet_map(restore_tid)) {
                plan.add_restore_completion(restore_completion_info{
                    .request_id = request_id,
                    .table = restore_tid,
                    .error = format("Table {} was dropped during restore", restore_tid),
                });
                continue;
            }
            const auto& tmap = _tm->tablets().get_tablet_map(restore_tid);
            bool has_restore_transitions = false;
            for (auto tablet : tmap.tablet_ids()) {
                auto* trinfo = tmap.get_tablet_transition_info(tablet);
                if (trinfo && trinfo->transition == locator::tablet_transition_kind::restore) {
                    has_restore_transitions = true;
                    break;
                }
            }
            if (!has_restore_transitions) {
                plan.add_restore_completion(restore_completion_info{
                    .request_id = request_id,
                    .table = restore_tid,
                    .error = req_entry.error,
                });
            }
        }
    }

    future<migration_plan> make_plan() {
        const locator::topology& topo = _tm->get_topology();
        migration_plan plan;

        co_await consider_scheduled_load();

        auto rack_list_colocation = ongoing_rack_list_colocation();
        auto rf_change_prep = co_await prepare_per_rack_rf_change_plan(plan);

        plan_makers makers;
        auto add_plan_maker = [&] (sstring location, dc_name dc, std::optional<sstring> rack, std::vector<rf_change_action> rf_change_actions) {
            auto& pm = makers.emplace_back(plan_maker{.location = std::move(location)});
            pm.generator = make_plan(pm.plan, dc, rack, std::move(rf_change_actions));
        };
        for (auto&& dc : topo.get_datacenters()) {
            if (_db.get_config().rf_rack_valid_keyspaces() || _db.get_config().enforce_rack_list() || rack_list_colocation || !rf_change_prep.actions.empty()) {
                for (auto rack : topo.get_datacenter_racks().at(dc) | std::views::keys) {
                    add_plan_maker(fmt::format("{}/{}", dc, rack), dc, rack, rf_change_prep.actions[{dc, rack}]);
                }
            } else {
                add_plan_maker(dc, dc, std::nullopt, {});
            }
        }

        co_await plan_in_turns(makers);
        for (auto& pm : makers) {
            auto level = pm.plan.empty() ? seastar::log_level::debug : seastar::log_level::info;
            lblogger.log(level, "Plan for {}: {}", pm.location, plan_summary(pm.plan));
            plan.merge(std::move(pm.plan));
        }

        if (rack_list_colocation) {
            plan.merge(co_await make_rack_list_colocation_plan());
        }

        // Merge table-wide resize decisions, may emit new decisions, revoke or finalize ongoing ones.
        // Note : Resize plans should be generated before repair plans to avoid scheduling repairs when there is pending resize finalization
        plan.merge_resize_plan(co_await make_resize_plan(plan));

        // Skip making repair plans if resize finalizations are pending, since repairs could delay finalization.
        if (plan.resize_plan().finalize_resize.empty()) {
            plan.set_repair_plan(co_await make_repair_plan(plan));
        }

        co_await check_restore_completions(plan);

        auto level = plan.empty() ? seastar::log_level::debug : seastar::log_level::info;
        lblogger.log(level, "Prepared plan: {}", plan_summary(plan));
        co_return std::move(plan);
    }

    void set_use_table_aware_balancing(bool use_table_aware_balancing) {
        _use_table_aware_balancing = use_table_aware_balancing;
    }

    void set_initial_scale(double initial_scale) {
        _initial_scale = initial_scale;
    }

    void set_engine(std::optional<sblb::engine_config> cfg, std::unordered_map<sstring, lw_shared_ptr<sblb::persistent_state>>& state) {
        _engine_cfg = std::move(cfg);
        _engine_state = &state;
    }

    const locator::table_load_stats* load_stats_for_table(table_id id) const {
        if (!_table_load_stats) {
            return nullptr;
        }
        auto it = _table_load_stats->tables.find(id);
        return (it != _table_load_stats->tables.end()) ? &it->second : nullptr;
    }

    std::optional<uint64_t> get_tablet_size(host_id host, const range_based_tablet_id& rb_tid, const tablet_info& ti, const tablet_transition_info* trinfo) const {
        if (_table_load_stats) {
            return _table_load_stats->get_tablet_size_in_transition(host, rb_tid, ti, trinfo);
        }
        return std::nullopt;
    }

    // Whether enough time has passed since the tablet's last repair. An interval of 0 turns
    // this trigger off, leaving the tablet to the other triggers; the time since the last
    // repair is never negative, so comparing against 0 would instead select the tablet on
    // every round. A negative value, rejected by the registry but possibly stored by an older
    // version, means the same.
    bool needs_auto_repair_by_time(const locator::global_tablet_id& gid, std::chrono::seconds threshold,
            db_clock::duration diff) {
        if (threshold <= std::chrono::seconds::zero()) {
            lblogger.debug("Skipped time based auto repair for tablet={}: the repair interval is disabled", gid);
            return false;
        }
        // Compared in whole seconds: converting the threshold to db_clock's resolution
        // instead could overflow for a very large value.
        return std::chrono::duration_cast<std::chrono::seconds>(diff) >= threshold;
    }

    // Whether the tablet holds enough unrepaired data to be repaired. Both conditions must
    // hold: the unrepaired data has to be a large enough fraction of the tablet's sstable
    // data, and it has to be worth repairing in absolute terms, so that a nearly empty
    // tablet is not repaired over and over for a few bytes. A tablet that fails the floor
    // simply waits for the time-based trigger, or for a manual repair.
    //
    // The fraction is of the sstable data rather than of the tablet size the balancer uses:
    // that one also counts logstor data, which repair does not classify. A table stored in
    // logstor therefore has nothing for this trigger to measure and is left to the time-based
    // one.
    //
    // Only the table the tablet map belongs to is measured. Tables co-located with it are
    // repaired with it but their unrepaired data is not counted, so writes that go mostly to a
    // co-located table do not bring the repair forward; a known limit.
    //
    // Returns nullopt when the sizes are not known for every replica: a node that predates
    // the TABLET_UNREPAIRED_LOAD_STATS cluster feature, or whose load stats have not arrived
    // yet, leaves the tablet to the time-based trigger rather than being repaired on a guess.
    // Returns the tablet's unrepaired fraction when it is selected, which is what the plan
    // order weighs it by, or nullopt when it is not.
    std::optional<double> needs_auto_repair_by_size(const locator::global_tablet_id& gid, const locator::tablet_map& tmap,
            const auto_repair_settings& settings) {
        if (settings.size_fraction <= 0 || !_table_load_stats) {
            return std::nullopt;
        }
        auto sizes = _table_load_stats->get_avg_unrepaired_tablet_size(tmap, gid);
        if (!sizes) {
            lblogger.debug("Skipped size based auto repair for tablet={}: unrepaired size unknown", gid);
            return std::nullopt;
        }
        if (!sizes->sstables_size) {
            lblogger.debug("Skipped size based auto repair for tablet={}: tablet has no sstable data", gid);
            return std::nullopt;
        }
        if (sizes->unrepaired_size < uint64_t(settings.min_size_in_bytes)) {
            return std::nullopt;
        }
        auto fraction = double(sizes->unrepaired_size) / double(sizes->sstables_size);
        lblogger.trace("Check gid={} unrepaired_size={} sstables_size={} fraction={} threshold_fraction={} min_size={}",
                gid, sizes->unrepaired_size, sizes->sstables_size, fraction, settings.size_fraction, settings.min_size_in_bytes);
        if (fraction < settings.size_fraction) {
            return std::nullopt;
        }
        return fraction;
    }

    future<auto_repair_decision> needs_auto_repair(const locator::global_tablet_id& gid, const locator::tablet_info& info,
            const locator::tablet_map& tmap, const auto_repair_settings& settings,
            db_clock::duration diff, service::auto_repair_stats& stats) {
        if (utils::get_local_injector().enter("tablet_keep_repairing")) {
            lblogger.info("Forced auto-repair for tablet={}", gid);
            co_return auto_repair_decision{.trigger = auto_repair_trigger::forced};
        }
        if (!settings.enabled) {
            co_return auto_repair_decision{};
        }
        auto size = info.replicas.size();
        if (size <= 1) {
            lblogger.debug("Skipped auto repair for tablet={} replicas={}", gid, size);
            co_return auto_repair_decision{};
        }
        lblogger.trace("Check gid={} diff={} last_repair_time={} repair_time_threshold={}",
                gid, diff, info.repair_time, settings.threshold);
        // Every trigger is evaluated on its own and counted on its own, and the tablet is
        // repaired if any of them fires. Evaluating them all, rather than stopping at the
        // first, is what keeps the per-trigger counters meaningful: each one says how often
        // that trigger would have selected the tablet, independently of the others. A new
        // trigger is added by computing it here and joining it to the disjunction below.
        bool time_trigger = needs_auto_repair_by_time(gid, settings.threshold, diff);
        if (time_trigger) {
            stats.needs_repair_by_time_nr++;
        }
        auto size_trigger = needs_auto_repair_by_size(gid, tmap, settings);
        if (size_trigger) {
            stats.needs_repair_by_size_nr++;
        }

        auto_repair_decision decision;
        if (size_trigger) {
            decision.trigger = auto_repair_trigger::size;
            decision.unrepaired_fraction = *size_trigger;
        } else if (time_trigger) {
            decision.trigger = auto_repair_trigger::time;
        }
        if (decision) {
            decision.urgency = auto_repair_urgency(std::chrono::duration_cast<std::chrono::seconds>(diff),
                    settings.threshold, size_trigger, settings.size_fraction);
        }
        stats.needs_repair_nr += bool(decision);
        co_return decision;
    }

    void ensure_node(node_load_map& nodes, host_id host) {
        if (nodes.contains(host)) {
            return;
        }
        const locator::topology& topo = _tm->get_topology();
        auto* node = topo.find_node(host);
        if (!node) {
            on_internal_error(lblogger, format("Node {} not found in topology", host));
        }
        node_load& load = nodes[host];
        load.id = host;
        load.node = node;
        load.shard_count = node->get_shard_count();
        load.excluded = node->is_excluded();
        if (!load.shard_count) {
            throw std::runtime_error(format("Shard count of {} not found in topology", host));
        }
        if (!_db.features().tablet_load_stats_v2) {
            // This way load calculation will hold tablet count.
            load.dusage = disk_usage{_target_tablet_size * load.shard_count, 0};
        } else if (_table_load_stats) {
            if (_table_load_stats->tablet_stats.contains(host) && !_force_capacity_based_balancing) {
                load.dusage = disk_usage{_table_load_stats->tablet_stats.at(host).effective_capacity, 0};
            } else if (_table_load_stats->capacity.contains(host)) {
                load.dusage = disk_usage{_table_load_stats->capacity.at(host), 0};
            }
        }

        load.shards.resize(load.shard_count);
        if (load.dusage) {
            for (auto& sload : load.shards) {
                sload.dusage = disk_usage{ load.dusage->capacity / load.shard_count, 0 };
            }
        }
    }

    future<> consider_scheduled_load() {
        const locator::topology& topo = _tm->get_topology();
        for (auto&& [table, tables] : _tm->tablets().all_table_groups()) {
            if (is_migrating_table(table)) {
                continue;
            }
            const auto& tmap = _tm->tablets().get_tablet_map(table);
            for (auto&& [tid, trinfo]: tmap.transitions()) {
                co_await coroutine::maybe_yield();
                if (is_streaming(&trinfo)) {
                    auto& tinfo = tmap.get_tablet_info(tid);
                    apply_load(get_migration_streaming_info(topo, tinfo, trinfo));
                    if (trinfo.transition == tablet_transition_kind::repair) {
                        apply_repair_count(tinfo.replicas);
                    }
                }
            }
        }
    }

    void apply_repair_count(const tablet_replica_set& replicas) {
        for (auto&& r : replicas) {
            ++_repair_count[r.host];
        }
    }

    // The number of tablet repairs the node may take part in at once, from its
    // tablet_repair_max_shards_percent value. 0 means no limit.
    size_t max_repairs_per_node(const locator::node& node) const {
        namespace ccr = db::cluster_config_registry;
        const auto* opt = ccr::find(ccr::option_name::tablet_repair_max_shards_percent);
        if (!opt || !_cluster_config_manager.is_ready()) {
            return 0;
        }
        auto percent = _cluster_config_manager.resolve_integer_config(*opt, {
            .dc_name = node.dc(),
            .rack_name = node.rack(),
            .node_uuid = node.host_id().uuid(),
        });
        if (percent >= 100) {
            return 0;
        }
        // At least one, so that a node with few shards still repairs.
        return std::max<int64_t>(1, percent * int64_t(node.get_shard_count()) / 100);
    }

    // True if no replica host of the tablet would exceed its tablet_repair_max_shards_percent limit.
    bool can_accept_repair(const tablet_replica_set& replicas, std::unordered_map<host_id, size_t>& limits) const {
        const locator::topology& topo = _tm->get_topology();
        for (auto&& r : replicas) {
            auto [lit, inserted] = limits.try_emplace(r.host, 0);
            if (inserted) {
                if (auto* node = topo.find_node(r.host)) {
                    lit->second = max_repairs_per_node(*node);
                }
            }
            auto it = _repair_count.find(r.host);
            auto count = it != _repair_count.end() ? it->second : 0;
            if (lit->second && count >= lit->second) {
                lblogger.debug("Repair skipped because of the per-node repair limit on {} ({}/{})",
                        r.host, count, lit->second);
                return false;
            }
        }
        return true;
    }

    future<tablet_repair_plan> make_repair_plan(const migration_plan& mplan) {
        lblogger.debug("In make_repair_plan");

        auto ret = tablet_repair_plan();

        if (!_db.features().tablet_repair_scheduler) {
            lblogger.debug("make_repair_plan: The TABLET_REPAIR_SCHEDULER feature is not enabled");
            co_return ret;
        }

        const locator::topology& topo = _tm->get_topology();

        service::auto_repair_stats auto_repair_stats;
        // One sample for all tables, so tablets with equal repair times sort by gid.
        const auto now = db_clock::now();

        utils::chunked_vector<repair_plan> plans;
        auto migration_tablet_ids = co_await mplan.get_migration_tablet_ids();
        for (auto&& [table, tables] : _tm->tablets().all_table_groups()) {
            if (is_migrating_table(table)) {
                continue;
            }
            const auto& tmap = _tm->tablets().get_tablet_map(table);
            // Repair is not supported for strongly consistent tables: raft replicates their writes.
            if (tmap.has_raft_info()) {
                continue;
            }
            co_await coroutine::maybe_yield();
            auto settings = resolve_auto_repair_settings(_db, _cluster_config_manager, table);
            auto skip = utils::get_local_injector().inject_parameter<std::string_view>("tablet_repair_skip_sched");
            auto skip_tablets = skip ? split_string_to_tablet_id(*skip, ',') : std::unordered_set<locator::tablet_id>();
            co_await tmap.for_each_tablet([&] (locator::tablet_id id, const locator::tablet_info& info) -> future<> {
                auto gid = locator::global_tablet_id{table, id};
                if (settings.enabled) {
                    auto_repair_stats.enabled_nr++;
                }
                // Skip tablet that is in transitions.
                auto* tti = tmap.get_tablet_transition_info(id);
                if (tti) {
                    lblogger.debug("Skipped tablet repair for tablet={} which is already in transition={}", gid, tti->transition);
                    co_return;
                }

                // Skip the tablet that is about to be in transition.
                if (migration_tablet_ids.contains(gid)) {
                    co_return;
                }

                // Skip the tablet that has excluded replica node.
                auto& tinfo = tmap.get_tablet_info(id);
                if (tablet_has_excluded_node(topo, tinfo)) {
                    co_return;
                }

                if (skip_tablets.contains(id)) {
                    lblogger.debug("Skipped tablet repair for tablet={} by error injector", gid);
                    co_return;
                }

                // Avoid rescheduling a failed tablet repair in a loop
                // TODO: Allow user to config
                const auto min_reschedule_time = std::chrono::seconds(5);
                if (info.repair_task_info && now - info.repair_task_info->sched_time < min_reschedule_time) {
                    lblogger.debug("Skipped tablet repair for tablet={} which is scheduled too frequently", gid);
                    co_return;
                }

                // Time since the last repair; orders the plans and is printed by the plan dump.
                auto diff = now - info.repair_time;
                auto is_user_request = bool(info.pending_repair_request)
                        || (info.repair_task_info && info.repair_task_info->is_user_repair_request());
                auto_repair_decision decision;
                if (is_user_request) {
                    // This means the user has issued a repair request manually. Select it for repair scheduling.
                } else {
                    decision = co_await needs_auto_repair(gid, info, tmap, settings, diff,
                            auto_repair_stats);
                    if (!decision) {
                        co_return;
                    }
                }
                auto range = tmap.get_token_range(id);
                auto last_token = tmap.get_last_token(id);
                plans.push_back(repair_plan{gid, info, range, last_token, diff, is_user_request, decision});
                ++_stats.for_cluster().repairs_produced;
            });
        }

        _stats.for_cluster().auto_repair_needs_repair_nr = auto_repair_stats.needs_repair_nr;
        _stats.for_cluster().auto_repair_needs_repair_by_time_nr = auto_repair_stats.needs_repair_by_time_nr;
        _stats.for_cluster().auto_repair_needs_repair_by_size_nr = auto_repair_stats.needs_repair_by_size_nr;
        _stats.for_cluster().auto_repair_enabled_nr = auto_repair_stats.enabled_nr;

        // User requests first, then forced repairs, then every other tablet by how far past
        // its own threshold it is - auto_repair_urgency() - and, at equal urgency, by the
        // unrepaired fraction and then by time since the last repair. The fraction is what
        // tells apart size-selected tablets whose urgency reached its cap; it is 0 for a
        // tablet the size trigger did not select.
        //
        // The order matters because only the head of this plan is scheduled: the rest is
        // dropped and rebuilt next round. The size term of the urgency is capped while the
        // time term grows, so neither trigger can keep the other's tablets out of the head
        // forever.
        //
        // TODO: we could add other factors in addition to the repair time when
        // picking which tablet to repair, e.g., higher repair priority
        // specified by user, tablet with higher purgeable tombstone ratio.
        std::sort(plans.begin(), plans.end(), [] (const repair_plan& x, const repair_plan& y) {
            if (x.is_user_request != y.is_user_request) {
                return x.is_user_request > y.is_user_request;
            }
            bool x_forced = x.auto_repair.trigger == auto_repair_trigger::forced;
            bool y_forced = y.auto_repair.trigger == auto_repair_trigger::forced;
            if (x_forced != y_forced) {
                return x_forced > y_forced;
            }
            if (x.auto_repair.urgency != y.auto_repair.urgency) {
                return x.auto_repair.urgency > y.auto_repair.urgency;
            }
            if (x.auto_repair.unrepaired_fraction != y.auto_repair.unrepaired_fraction) {
                return x.auto_repair.unrepaired_fraction > y.auto_repair.unrepaired_fraction;
            }
            if (x.repair_time_diff != y.repair_time_diff) {
                return x.repair_time_diff > y.repair_time_diff;
            }
            // A fixed order among equals keeps the reservation below on the same tablet in every plan.
            return x.gid < y.gid;
        });


        if (utils::get_local_injector().enter("tablet_dump_repair_plan")) {
            lblogger.info("dump_repair_plans=[{}]", fmt::join(plans, ","));
        }

        auto trinfo = tablet_transition_info(locator::tablet_transition_stage::repair,
                locator::tablet_transition_kind::repair, tablet_replica_set(), {}, service::session_id());
        std::unordered_map<host_id, size_t> repair_limits;
        // The first candidate rejected by the per-node limit reserves one repair slot on each of
        // its replica hosts for the rest of the plan, counted like a repair in the plan. Otherwise
        // lower-priority candidates could take the slots one by one as they become free and the
        // candidate would never find a free slot on all its hosts.
        bool reserved = false;
        for (auto& plan : plans) {
            co_await coroutine::maybe_yield();
            if (!can_accept_repair(plan.tinfo.replicas, repair_limits)) {
                if (!std::exchange(reserved, true)) {
                    lblogger.debug("Tablet={} reserves a repair slot on its replica hosts", plan.gid);
                    apply_repair_count(plan.tinfo.replicas);
                }
                continue;
            }
            tablet_migration_streaming_info tmsi;
            tmsi = get_migration_streaming_info(topo, plan.tinfo, trinfo);
            if (can_accept_load(tmsi)) {
                apply_load(tmsi);
                apply_repair_count(plan.tinfo.replicas);
                ret.add(plan.gid, plan.auto_repair);
            }
        }

        if (utils::get_local_injector().enter("tablet_skip_repair_plan")) {
            lblogger.info("Skip repair plan due to error injection=tablet_skip_repair_plan");
            co_return tablet_repair_plan();
        }

        co_return ret;
    }

    // Each tablet counts for at least minimal_size bytes, a missing size for the target size.
    uint64_t get_tablet_group_size(const tablet_map& tmap, table_id table, tablet_id tid, host_id host, uint64_t minimal_size) const {
        if (_force_capacity_based_balancing) {
            return _target_tablet_size;
        }

        uint64_t tablet_group_size = 0;
        auto token_range = tmap.get_token_range(tid);
        auto it = _tm->tablets().all_table_groups().find(table);
        const auto& colocated_tables = it != _tm->tablets().all_table_groups().end() ? it->second : table_group_set{};
        for (auto group_member : colocated_tables) {
            const range_based_tablet_id rb_tid {group_member, token_range};
            auto& member_tmap = _tm->tablets().get_tablet_map(group_member);
            auto& ti = member_tmap.get_tablet_info(tid);
            auto trinfo = member_tmap.get_tablet_transition_info(tid);
            auto tablet_size_opt = get_tablet_size(host, rb_tid, ti, trinfo);
            tablet_group_size += std::max(tablet_size_opt.value_or(_target_tablet_size), minimal_size);
        }
        return tablet_group_size;
    }

    future<migration_plan> make_rack_list_colocation_plan_for_dc(
            const sstring& dc,
            const std::map<sstring, colocation_source_set>& racks,
            const std::unordered_map<sstring, std::unordered_set<utils::UUID>>& requests_for_dc) {
        migration_plan plan;
        const locator::topology& topo = _tm->get_topology();

        node_load_map nodes;
        _tm->for_each_token_owner([&] (const locator::node& node) {
            if (node.get_state() == locator::node::state::normal && !node.is_excluded() && node.dc_rack().dc == dc) {
                ensure_node(nodes, node.host_id());
            }
        });

        auto load_sketch = make_load_sketch();
        co_await load_sketch.populate_dc(dc);

        for (auto& [rack, colocation_sources] : racks) {
            auto dc_rack = locator::endpoint_dc_rack{dc, rack};
            auto nodes_by_load_dst = nodes | std::views::filter([&] (const auto& host_load) {
                auto& [host, load] = host_load;
                auto& node = *load.node;
                return node.dc_rack() == dc_rack;
            }) | std::views::keys | std::ranges::to<std::vector<host_id>>();

            if (nodes_by_load_dst.empty()) {
                auto error = format("No target nodes available for RF change colocation plan in dc {}, rack {}", dc, rack);
                lblogger.warn("{}", error);
                if (auto rack_it = requests_for_dc.find(rack); rack_it != requests_for_dc.end()) {
                    plan.maybe_add_rack_list_request_to_fail(*rack_it->second.begin(), std::move(error));
                }
                continue;
            }

            auto nodes_cmp = nodes_by_load_cmp(nodes);
            auto nodes_dst_cmp = [&] (const host_id& a, const host_id& b) {
                return nodes_cmp(b, a);
            };

            // Ascending load heap of candidate target nodes.
            std::make_heap(nodes_by_load_dst.begin(), nodes_by_load_dst.end(), nodes_dst_cmp);

            const tablet_metadata& tmeta = _tm->tablets();
            for (const colocation_source& source : colocation_sources) {
                co_await coroutine::maybe_yield();
                if (_scheduled_tablets.contains(source.gid)) {
                    lblogger.debug("Skipped colocation of replica {} of tablet={}, another replica of which is about to be colocated", source.replica, source.gid);
                    continue;
                }

                // Pick the least loaded node as target.
                std::pop_heap(nodes_by_load_dst.begin(), nodes_by_load_dst.end(), nodes_dst_cmp);
                auto target = nodes_by_load_dst.back();
                auto& target_info = nodes[target];
                auto push_back_target_node = seastar::defer([&] noexcept {
                    std::push_heap(nodes_by_load_dst.begin(), nodes_by_load_dst.end(), nodes_dst_cmp);
                });

                lblogger.debug("target node: {}, avg_load={}", target, target_info.avg_load);

                auto dst = global_shard_id {target, load_sketch.get_least_loaded_shard(target)};

                lblogger.trace("target shard: {}, tablets={}, load={}", dst.shard,
                            target_info.shards[dst.shard].tablet_count,
                            target_info.shard_load(dst.shard, _target_tablet_size));

                tablet_transition_kind kind = tablet_transition_kind::migration;
                auto& src_tmap = tmeta.get_tablet_map(source.gid.table);
                auto src_tablet_size = get_tablet_group_size(src_tmap, source.gid.table, source.gid.tablet, source.replica.host, _minimal_tablet_size);
                migration_tablet_set source_tablets {
                    .tablet_s = source.gid,     // Ignore the merge co-location.
                    .tablet_set_disk_size = src_tablet_size,
                };
                auto src = source.replica;
                auto mig = get_migration_info(source_tablets, kind, src, dst);
                auto& tmap = tmeta.get_tablet_map(source_tablets.table());
                auto mig_streaming_info = get_migration_streaming_infos(topo, tmap, mig);
                pick(load_sketch, dst.host, dst.shard, source_tablets);
                if (can_accept_load(mig_streaming_info)) {
                    apply_load(mig_streaming_info);
                    lblogger.debug("Adding migration: {}", mig);
                    mark_as_scheduled(mig);
                    for (auto& m : mig) {
                        plan.add(std::move(m));
                    }
                }
                update_node_load_on_migration(nodes, src, dst, source_tablets);
            }
        }
        co_return plan;
    }

    future<migration_plan> make_rack_list_colocation_plan() {
        lblogger.debug("In make_rack_list_colocation_plan");

        migration_plan plan;
        if (!ongoing_rack_list_colocation() || utils::get_local_injector().enter("wait_with_rack_list_colocation")) {
            co_return plan;
        }

        auto colocation_state = co_await find_required_rack_list_colocations(_db, _tm, _sys_ks,
            _topology->paused_rf_change_requests, _scheduled_tablets);

        for (auto& [dc, racks] : colocation_state.dst_dc_rack_to_tablets) {
            auto requests_it = colocation_state.dst_to_requests.find(dc);
            plan.merge(co_await make_rack_list_colocation_plan_for_dc(dc, racks, requests_it != colocation_state.dst_to_requests.end() ? requests_it->second : std::unordered_map<sstring, std::unordered_set<utils::UUID>>{}));
        }

        if (colocation_state.request_to_resume) {
            plan.maybe_add_rack_list_request_to_resume(colocation_state.request_to_resume);
        }
        co_return std::move(plan);
    }

    enum class rf_change_state {
        ready,              // RF change is ready (succeed or failed).
        needs_extending,
        needs_shrinking,
    };

    using process_views = bool_class<struct process_views_tag>;
    struct rf_change_action {
        sstring keyspace;
        rf_change_state state;
        process_views pv = process_views::no;
    };
    using rf_change_actions = std::unordered_map<locator::endpoint_dc_rack, std::vector<rf_change_action>>;
    struct rf_change_preparation {
        rf_change_actions actions;
    };

    // Determines which dc+rack combinations need RF change actions for a given keyspace,
    // by comparing current tablet replicas against the target replication configuration.
    // Scans in priority order: extend tables, extend views, shrink views, shrink tables.
    // Returns the first non-empty set of per-rack actions; colocated tables are skipped.
    // An empty result means all tablets already match the target configuration.
    future<rf_change_preparation> determine_rf_change_actions_per_rack(const sstring& ks_name, const std::vector<schema_ptr>& tables, const std::vector<schema_ptr>& views, const locator::replication_strategy_config_options& next) {
        auto add_entry = [&ks_name] (rf_change_preparation& prep, const sstring& dc, const sstring& rack, rf_change_state state, process_views pv) {
            locator::endpoint_dc_rack key{dc, rack};
            auto& actions = prep.actions[key];
            if (std::none_of(actions.begin(), actions.end(), [&](const rf_change_action& a) { return a.keyspace == ks_name; })) {
                actions.push_back(rf_change_action{.keyspace = ks_name, .state = state, .pv = pv});
            }
        };

        auto next_replication = next | std::views::transform([] (const auto& pair) {
            return std::make_pair(pair.first, std::get<rack_list>(pair.second));
        }) | std::ranges::to<std::unordered_map<sstring, std::vector<sstring>>>();

        auto scan_tables = [&] (const std::vector<schema_ptr>& table_list, rf_change_state target_state, process_views pv) -> future<rf_change_preparation> {
            rf_change_preparation prep;
            for (const auto& table : table_list) {
                if (!_tm->tablets().is_base_table(table->id())) {
                    continue;
                }
                const auto& tmap = _tm->tablets().get_tablet_map(table->id());
                for (const tablet_info& ti : tmap.tablets()) {
                    std::unordered_map<sstring, std::vector<sstring>> dc_to_racks;
                    for (const auto& r : ti.replicas) {
                        const auto& node_dc_rack = _tm->get_topology().get_node(r.host).dc_rack();
                        dc_to_racks[node_dc_rack.dc].push_back(node_dc_rack.rack);
                    }

                    auto diff = (target_state == rf_change_state::needs_extending ?
                        subtract_replication(next_replication, dc_to_racks) : subtract_replication(dc_to_racks, next_replication))
                        | std::views::filter([] (const auto& pair) {
                            return !pair.second.empty();
                        }
                    ) | std::ranges::to<std::unordered_map<sstring, std::vector<sstring>>>();

                    for (const auto& [dc, racks] : diff) {
                        for (const auto& rack : racks) {
                            add_entry(prep, dc, rack, target_state, pv);
                        }
                    }

                    co_await coroutine::maybe_yield();
                }
            }
            co_return prep;
        };

        // Extend base tables.
        if (auto prep = co_await scan_tables(tables, rf_change_state::needs_extending, process_views::no); !prep.actions.empty()) {
            co_return prep;
        }

        if (utils::get_local_injector().enter("determine_rf_change_actions_per_rack_throw")) {
            throw std::runtime_error("determine_rf_change_actions_per_rack_throw injection");
        }

        // Extend views.
        if (auto prep = co_await scan_tables(views, rf_change_state::needs_extending, process_views::yes); !prep.actions.empty()) {
            co_return prep;
        }

        // Shrink views.
        if (auto prep = co_await scan_tables(views, rf_change_state::needs_shrinking, process_views::yes); !prep.actions.empty()) {
            co_return prep;
        }

        // Shrink base tables.
        if (auto prep = co_await scan_tables(tables, rf_change_state::needs_shrinking, process_views::no); !prep.actions.empty()) {
            co_return prep;
        }

        co_return rf_change_preparation{};
    }

    future<rf_change_preparation> prepare_per_rack_rf_change_plan(migration_plan& mplan) {
        lblogger.debug("In prepare_per_rack_rf_change_plan");

        rf_change_preparation res;
        keyspace_rf_change_plan plan;
        if (!ongoing_rf_change()) {
            co_return res;
        }

        for (const auto& request_id : _topology->ongoing_rf_changes) {
            auto req_entry = co_await _sys_ks->get_topology_request_entry(request_id);
            sstring ks_name = *req_entry.new_keyspace_rf_change_ks_name;

            if (!_db.has_keyspace(ks_name)) {
                if (!plan.completion) {
                    plan.completion = rf_change_completion_info{
                        .request_id = request_id,
                        .ks_name = ks_name,
                        .error = format("Keyspace {} not found", ks_name),
                        .saved_ks_props = req_entry.new_keyspace_rf_change_data.value(),
                    };
                }
                continue;
            }
            auto& ks = _db.find_keyspace(ks_name);
            if (!ks.metadata()->next_strategy_options_opt()) {
                on_internal_error(lblogger, format("There is an ongoing rf change request {} for keyspace {}, "
                    "but the keyspace does not have next replication settings", request_id, ks_name));
            }

            auto tables = ks.metadata()->tables();
            auto views = ks.metadata()->views() | std::views::transform([] (const auto& view) { return schema_ptr(view); }) | std::ranges::to<std::vector<schema_ptr>>();
            auto rf_change_prep = co_await determine_rf_change_actions_per_rack(ks_name, tables, views, *ks.metadata()->next_strategy_options_opt());
            if (rf_change_prep.actions.empty()) {
                if (!plan.completion) {
                    plan.completion = rf_change_completion_info{
                        .request_id = request_id,
                        .ks_name = ks_name,
                        .error = req_entry.error,
                        .saved_ks_props = req_entry.new_keyspace_rf_change_data.value()
                    };
                }
                continue;
            }

            // Check if any extending action targets a dc+rack with no available nodes.
            // If so, the RF change can never complete and should be aborted.
            sstring error_msg = "";
            const auto& topo = _tm->get_topology();
            const auto& dc_rack_nodes = topo.get_datacenter_rack_nodes();
            for (const auto& [dc_rack, actions] : rf_change_prep.actions) {
                bool needs_extending = std::ranges::any_of(actions, [] (const rf_change_action& a) {
                    return a.state == rf_change_state::needs_extending;
                });
                if (!needs_extending) {
                    break;
                }
                bool has_live_node = false;
                bool has_down_node = false;
                auto dc_it = dc_rack_nodes.find(dc_rack.dc);
                if (dc_it != dc_rack_nodes.end()) {
                    auto rack_it = dc_it->second.find(dc_rack.rack);
                    if (rack_it != dc_it->second.end()) {
                        for (const auto& node_ref : rack_it->second) {
                            const auto& node = node_ref.get();
                            if (_skiplist.contains(node.host_id())) {
                                has_down_node = true;
                                break;
                            }
                            if (!node.is_excluded()) {
                                has_live_node = true;
                            }
                        }
                    }
                }
                if (has_down_node) {
                    lblogger.warn("RF change for keyspace {} requires extending to {}/{} but there are down nodes there; aborting",
                                  ks_name, dc_rack.dc, dc_rack.rack);
                    error_msg = format("RF change aborted: there are down nodes in required rack {}/{}", dc_rack.dc, dc_rack.rack);
                    break;
                }
                if (!has_live_node) {
                    lblogger.warn("RF change for keyspace {} requires extending to {}/{} but no available nodes exist there; aborting",
                                  ks_name, dc_rack.dc, dc_rack.rack);
                    error_msg = format("RF change aborted: no available nodes in required rack {}/{}", dc_rack.dc, dc_rack.rack);
                    break;
                }
            }

            if (!error_msg.empty()) {
                plan.aborts.push_back(rf_change_abort_info{
                    .request_id = request_id,
                    .ks_name = ks_name,
                    .error = error_msg,
                    .current_replication = ks.metadata()->strategy_options(),
                });
                continue;
            }

            for (auto& [dc_rack, actions] : rf_change_prep.actions) {
                auto& dst = res.actions[dc_rack];
                dst.insert(dst.end(), std::make_move_iterator(actions.begin()), std::make_move_iterator(actions.end()));
            }
        }
        mplan.set_rf_change_plan(std::move(plan));
        co_return res;
    }

    plan_generator make_rf_change_plan(dc_rack_plan_state& state, migration_plan& plan, node_load_map& nodes, std::vector<rf_change_action> actions) {
        lblogger.debug("In make_rf_change_plan");
        const auto& dc = state.dc;
        const auto& rack = *state.rack;

        auto nodes_by_load_dst = nodes | std::views::filter([&] (const auto& host_load) {
            auto& [host, load] = host_load;
            auto& node = *load.node;
            return node.dc_rack().dc == dc && node.dc_rack().rack == rack;
        }) | std::views::keys | std::ranges::to<std::vector<host_id>>();

        bool has_extending = std::ranges::any_of(actions, [] (const rf_change_action& a) {
            return a.state == rf_change_state::needs_extending;
        });
        if (has_extending) {
            // Check that all normal, non-excluded nodes in the target dc/rack are present in the
            // balanced node set. If any such node is missing, extending cannot safely proceed.
            const auto& topo = _tm->get_topology();
            const auto& dc_rack_nodes = topo.get_datacenter_rack_nodes();
            bool missing_node = false;
            auto dc_it = dc_rack_nodes.find(dc);
            if (dc_it != dc_rack_nodes.end()) {
                auto rack_it = dc_it->second.find(rack);
                if (rack_it != dc_it->second.end()) {
                    for (const auto& node_ref : rack_it->second) {
                        const auto& node = node_ref.get();
                        if (node.is_normal() && !node.is_excluded() && !nodes.contains(node.host_id())) {
                            missing_node = true;
                            break;
                        }
                    }
                }
            }
            if (missing_node || nodes_by_load_dst.empty()) {
                lblogger.warn("Not all non-excluded nodes are available for RF change extending plan in dc {}, rack {}", dc, rack);
                // Filter out extending actions since not all nodes are available.
                // Shrinking actions can still proceed without target nodes.
                std::erase_if(actions, [] (const rf_change_action& a) {
                    return a.state == rf_change_state::needs_extending;
                });
                if (actions.empty()) {
                    co_return;
                }
            }
        }

        auto nodes_cmp = nodes_by_load_cmp(nodes);
        auto nodes_dst_cmp = [&] (const host_id& a, const host_id& b) {
            return nodes_cmp(b, a);
        };

        // Ascending load heap of candidate target nodes.
        std::make_heap(nodes_by_load_dst.begin(), nodes_by_load_dst.end(), nodes_dst_cmp);

        const locator::topology& topo = _tm->get_topology();
        locator::endpoint_dc_rack location{dc, rack};

        for (const auto& action : actions) {
            const auto& ks_name = action.keyspace;
            const auto& rf_change_state = action.state;

            auto& ks = _db.find_keyspace(ks_name);
            auto table_list = action.pv
                ? ks.metadata()->views() | std::views::transform([] (const auto& view) { return schema_ptr(view); }) | std::ranges::to<std::vector<schema_ptr>>()
                : ks.metadata()->tables();
            for (const auto& table_or_mv : table_list) {
                const auto& tmap = _tm->tablets().get_tablet_map(table_or_mv->id());
                if (!_tm->tablets().is_base_table(table_or_mv->id())) {
                    continue;
                }
                for (auto tid : tmap.tablet_ids()) {
                    co_await coroutine::maybe_yield();
                    const tablet_info& ti = tmap.get_tablet_info(tid);

                    auto gid = locator::global_tablet_id{table_or_mv->id(), tid};

                    auto it = std::find_if(ti.replicas.begin(), ti.replicas.end(), [&] (const tablet_replica& r) {
                        return topo.get_node(r.host).dc_rack() == location;
                    });

                    auto replica = it != ti.replicas.end() ? std::optional<tablet_replica>{*it} : std::nullopt;

                    auto* tti = tmap.get_tablet_transition_info(tid);
                    bool pending_replica_in_this_rack = false;
                    bool leaving_replica_in_this_rack = false;
                    if (tti) {
                        auto leaving_replica = get_leaving_replica(ti, *tti);
                        leaving_replica_in_this_rack = leaving_replica.has_value() && topo.get_node(leaving_replica->host).dc_rack() == location;
                        pending_replica_in_this_rack = tti->pending_replica.has_value() && topo.get_node(tti->pending_replica->host).dc_rack() == location;
                    }

                    if ((rf_change_state == rf_change_state::needs_extending && (replica && !leaving_replica_in_this_rack)) ||
                            (rf_change_state == rf_change_state::needs_shrinking && (!replica && !pending_replica_in_this_rack))) {
                        continue;
                    }

                    // Skip tablet that is in transitions.
                    if (tti) {
                        lblogger.debug("Skipped rf change extending for tablet={} which is already in transition={} stage={}", gid, tti->transition, tti->stage);
                        continue;
                    }

                    // Skip tablet that is about to be in transition.
                    if (_scheduled_tablets.contains(gid)) {
                        continue;
                    }

                    auto host = replica ? replica->host : ti.replicas.front().host;
                    // With the floor also in an engine scope, the loads which choose the node and
                    // shard of a new replica grow with each replica, so small tablets are spread.
                    auto rf_tablet_size = get_tablet_group_size(tmap, table_or_mv->id(), tid, host, _minimal_tablet_size);
                    migration_tablet_set source_tablets {
                        .tablet_s = gid,     // Ignore the merge co-location.
                        .tablet_set_disk_size = rf_tablet_size,
                    };
                    if (rf_change_state == rf_change_state::needs_extending) {
                        // Pick the least loaded node as target.
                        std::pop_heap(nodes_by_load_dst.begin(), nodes_by_load_dst.end(), nodes_dst_cmp);
                        auto target = nodes_by_load_dst.back();

                        lblogger.debug("target node: {}, avg_load={}", target, nodes[target].avg_load);

                        auto dst = global_shard_id {target, state.load_sketch->get_least_loaded_shard(target)};

                        lblogger.trace("target shard: {}, tablets={}, load={}", dst.shard,
                                    nodes[target].shards[dst.shard].tablet_count,
                                    nodes[target].shard_load(dst.shard, _target_tablet_size));

                        tablet_replica pending_replica{
                            .host = target,
                            .shard = dst.shard,
                        };
                        auto next = ti.replicas;
                        next.push_back(pending_replica);
                        tablet_migration_info mig{
                            .kind = locator::tablet_transition_kind::rebuild_v2,
                            .tablet = gid,
                            .src = std::nullopt,
                            .dst = pending_replica,
                        };
                        auto mig_streaming_info = get_migration_streaming_info(topo, ti, mig);
                        pick(*state.load_sketch, dst.host, dst.shard, source_tablets);
                        bool accepted = can_accept_load(mig_streaming_info);
                        if (accepted) {
                            lblogger.debug("Starting rebuild_v2 transition to {}.{} of tablet {}; new_replica = {}", dc, rack, gid, pending_replica);
                            apply_load(mig_streaming_info);
                            mark_as_scheduled(mig);
                        }
                        increase_node_load(nodes, dst, source_tablets);
                        std::push_heap(nodes_by_load_dst.begin(), nodes_by_load_dst.end(), nodes_dst_cmp);
                        if (accepted) {
                            plan.add(std::move(mig));
                            co_yield stop_iteration::no;
                        }
                    } else {
                        auto next = ti.replicas | std::views::filter([&] (const tablet_replica& r) {
                            return r != *replica;
                        }) |  std::ranges::to<tablet_replica_set>();
                        tablet_migration_info mig{
                            .kind = locator::tablet_transition_kind::rebuild_v2,
                            .tablet = gid,
                            .src = *replica,
                            .dst = std::nullopt,
                        };
                        auto mig_streaming_info = get_migration_streaming_info(topo, ti, mig);
                        // The node being shrunk may be excluded/down and lack complete tablet stats.
                        // Since we're removing a replica (not placing one), accurate load data isn't needed.
                        auto* rep_node = topo.find_node(replica->host);
                        if (state.load_sketch->has_node(replica->host) && !(rep_node && rep_node->is_excluded())) {
                            unload(*state.load_sketch, replica->host, replica->shard, source_tablets);
                        }
                        bool accepted = can_accept_load(mig_streaming_info);
                        if (accepted) {
                            apply_load(mig_streaming_info);
                            mark_as_scheduled(mig);
                        }
                        if (nodes.contains(replica->host)) {
                            // The node load counts the replica at the scope's floor, which may be
                            // below the one of source_tablets.
                            auto node_tablets = source_tablets;
                            node_tablets.tablet_set_disk_size = get_tablet_group_size(tmap, table_or_mv->id(), tid, host, state.minimal_tablet_size);
                            decrease_node_load(nodes, *replica, node_tablets);
                        }
                        if (accepted) {
                            plan.add(std::move(mig));
                            co_yield stop_iteration::no;
                        }
                    }
                }
            }
        }
    }

    // Returns true if a table has replicas of all its sibling tablets co-located.
    // This is used for determining whether merge can be finalized, since co-location
    // is a strict requirement for sibling tablets to be merged.
    future<bool> all_sibling_tablet_replicas_colocated(table_id table, const tablet_map& tmap) {
        bool all_colocated = true;
        co_await tmap.for_each_sibling_tablets([&] (tablet_desc t1, std::optional<tablet_desc> t2_opt) -> future<> {
            // FIXME: introduce variant of for_each_sibling_tablets() that accepts stop_iteration.
            if (!all_colocated) {
                return make_ready_future<>();
            }

            if (!t2_opt) {
                return make_ready_future<>();
            }
            auto t2 = *t2_opt;

            // Use the optimistic replica view (same as the load balancer uses for load accounting)
            // instead of committed ti.replicas. This avoids a false non-co-located window that
            // occurs when the two del_transition commits of a colocated LB migration land in
            // different Raft rounds: after the first commit, ti.replicas diverge temporarily even
            // though both tablets are still heading to the same shard. Using the optimistic view
            // keeps finalize_resize populated throughout the migration and prevents the load
            // balancer from starting cascading migrations in that window.
            auto with_optimistic_replicas = [this](const tablet_desc& t) {
                auto info = *t.info;
                info.replicas = get_replicas_for_tablet_load(*t.info, t.transition);
                return info;
            };

            // Sibling tablets cannot be considered co-located if their tablet info is temporarily unmergeable.
            // It can happen if either has an active repair task, for example.
            all_colocated &= bool(merge_tablet_info(with_optimistic_replicas(t1), with_optimistic_replicas(t2)));
            return make_ready_future<>();
        });
        if (all_colocated) {
            lblogger.info("All sibling tablets are co-located for table {}", table);
        }
        co_return all_colocated;
    }

    plan_generator make_merge_colocation_plan(dc_rack_plan_state& state, migration_plan& plan, node_load_map& nodes) {
        for (auto&& [table, tables] : _tm->tablets().all_table_groups()) {
            if (is_migrating_table(table)) {
                continue;
            }
            const auto& tmap = _tm->tablets().get_tablet_map(table);
            if (!tmap.needs_merge()) {
                continue;
            }

            // Also filter out replicas that don't belong to the DC being worked on.
            auto get_replicas = [this, &nodes] (const tablet_desc& t) {
                auto ret = sorted_replicas_for_tablet_load(*t.info, t.transition);
                const auto [first, last] = std::ranges::remove_if(ret, [&] (tablet_replica r) { return !nodes.contains(r.host); });
                ret.erase(first, last);
                return ret;
            };

            auto migrating = [this, table] (const tablet_desc& t) {
                return bool(t.transition) || _scheduled_tablets.contains(global_tablet_id{table, t.tid});
            };
            auto rack_of = [&topo = _tm->get_topology()] (tablet_replica tr) -> const sstring& {
                return topo.get_rack(tr.host);
            };
            auto cross_rack_migration = [&] (tablet_replica src, tablet_replica dst) {
                return rack_of(src) != rack_of(dst);
            };

            auto first_non_matching_replicas = [&] (tablet_replica_set r1, tablet_replica_set r2) -> std::optional<std::pair<tablet_replica, tablet_replica>> {
                SCYLLA_ASSERT(r1.size() == r2.size());
                // Subtract intersecting (co-located) elements from the replicas set of sibling tablets.
                // Think for example that tablet 0 and 1 have replicas [n2, n4] and [n1, n2] respectively.
                // After subtraction, replica of tablet 1 in n1 will be a candidate for co-location with
                // replica of tablet 0 in n4.
                std::unordered_set<tablet_replica> intersection;
                std::ranges::set_intersection(r1, r2, std::inserter(intersection, intersection.begin()));
                const auto [r1_first, r1_last] = std::ranges::remove_if(r1, [&] (tablet_replica r) { return intersection.contains(r); });
                r1.erase(r1_first, r1_last);
                const auto [r2_first, r2_last] = std::ranges::remove_if(r2, [&] (tablet_replica r) { return intersection.contains(r); });
                r2.erase(r2_first, r2_last);

                // Favor replicas of different tablets that belong to same node. For example:
                // tablet 0 replicas: [n2:s1, n3:s0]
                // tablet 1 replicas: [n1:s0, n2:s0]
                // Replica in n1:s0 cannot follow sibling replica in n2:s1. Otherwise, RF invariant is broken.
                // Instead, tablet 1 in n2:s0 will be co-located with tablet 0 in n2:s1.
                std::unordered_map<host_id, tablet_replica> r1_map;
                std::ranges::transform(r1, std::inserter(r1_map, r1_map.begin()), [] (tablet_replica r) {
                    return std::make_pair(r.host, r);
                });
                for (unsigned i = 0; i < r2.size(); i++) {
                    auto r1_it = r1_map.find(r2[i].host);
                    if (r1_it != r1_map.end()) {
                        return std::make_pair(r1_it->second, r2[i]);
                    }
                }

                // Favor replicas which belong to the same rack. For example:
                //
                //   tablet 0: [n1:rack3, n2:rack1]
                //   tablet 1: [n3:rack2, n4:rack3]
                //
                // We want to move tablet1's n4:rack3 to n1:rack3 first (within rack3), for the following reasons:
                //   1) Minimize cross-rack migrations (they have higher cost)
                //      In particular, this ensures that when RF=#racks, there will be no across-rack migrations.
                //   2) Minimize breaking of pairing: view replica is determined by rack, cross-rack migration breaks it
                //      In particular, this ensures that when RF=#racks, no pairing will be broken.
                //   3) Avoid overloading racks temporarily, which is an availability risk in case the rack goes down.
                //      Otherwise, n3:rack2 would be migrated to n1:rack3, and tablet 1 would have two replicas in rack3.
                //
                std::unordered_map<sstring, tablet_replica> r1_rack_map;
                for (auto&& r : r1) {
                    auto&& rack = rack_of(r);
                    auto i = r1_rack_map.find(rack);
                    if (i == r1_rack_map.end()) {
                        r1_rack_map[rack] = r;
                    }
                }
                for (auto&& r : r2) {
                    auto&& rack = rack_of(r);
                    auto i = r1_rack_map.find(rack);
                    if (i != r1_rack_map.end()) {
                        return std::make_pair(i->second, r);
                    }
                }

                // r1 and r2 don't share replicas, hosts, or racks.
                if (r1.size() > 0) {
                    return std::make_pair(r1[0], r2[0]);
                }

                return std::nullopt;
            };

            auto create_migration_info = [] (global_tablet_id gid, tablet_replica src, tablet_replica dst) {
                auto kind = (src.host != dst.host) ? tablet_transition_kind::migration : tablet_transition_kind::intranode_migration;
                return tablet_migration_info{kind, gid, src, dst};
            };

            auto desc = [&tmap] (tablet_id tid) {
                return tablet_desc{tid, &tmap.get_tablet_info(tid), tmap.get_tablet_transition_info(tid)};
            };
            for (std::optional<tablet_id> tid = tmap.first_tablet(); tid; tid = tmap.next_tablet(*tid)) {
                co_await coroutine::maybe_yield();
                // Be optimistic about migrating tablets, as if they succeeded.
                // Merge finalization will have to recheck that all sibling tablets are co-located.

                auto [t1_tid, t2_tid] = tmap.sibling_tablets(*tid);
                if (t1_tid != *tid || !t2_tid) {
                    continue; // The pair was visited with its left tablet, or the tablet has no sibling and is already colocated.
                }
                auto t1 = desc(t1_tid);
                auto t2 = desc(*t2_tid);

                auto r1 = get_replicas(t1);
                auto r2 = get_replicas(t2);
                if (r1 == r2) {
                    continue;
                }
                auto t1_id = global_tablet_id{table, t1.tid};
                auto t2_id = global_tablet_id{table, t2.tid};

                if (migrating(t1) || migrating(t2)) {
                    continue;
                }
                // During RF change, tablets may have incrementally replicas allocated / deallocated to them.
                // Let's temporarily delay their co-location until their replica sets have the same size.
                if (r1.size() != r2.size()) {
                    lblogger.warn("Replica sets of tablets to be co-located differ in size: ({}: {}), ({}, {})",
                                  t1_id, r1, t2_id, r2);
                    continue;
                }

                // Returns true if moving candidate into dst will violate replication constraint.
                const auto r2_hosts = r2
                    | std::views::transform(std::mem_fn(&locator::tablet_replica::host))
                    | std::ranges::to<std::unordered_set<host_id>>();
                auto check_constraints = [r2_hosts = std::move(r2_hosts)] (tablet_replica src, tablet_replica dst) {
                    // handles intra-node migration.
                    if (src.host == dst.host && src.shard != dst.shard) {
                        return false;
                    }
                    return r2_hosts.contains(dst.host);
                };

                lblogger.debug("Replica sets of tablets being co-located: ({}: {}), ({}, {})", t1_id, r1, t2_id, r2);

                auto ret = first_non_matching_replicas(r1, r2);
                if (!ret) {
                    // this shouldn't happen in practice, since the above call should always produce a pair of
                    // replicas to co-locate, since we only got here if the sibling tablets aren't fully co-located.
                    on_internal_error(lblogger, format("Unable to find replicas to co-locate for sibling tablets ({}: {}), and ({}, {})",
                                      t1_id, r1, t2_id, r2));
                }

                // Emits migration for replica of t2 to co-habit same shard as replica of t1.
                auto src = ret->second;
                auto dst = ret->first;

                if (cross_rack_migration(src, dst)) {
                    // FIXME: This is illegal if table has views, as it breaks base-view pairing.
                    // Can happen when RF!=#racks.
                    state.stats->cross_rack_collocations++;
                    lblogger.debug("Cross-rack co-location migration for {}@{} (rack: {}) to co-habit {}@{} (rack: {})",
                        t2_id, src, rack_of(src), t1_id, dst, rack_of(dst));
                    utils::get_local_injector().inject("forbid_cross_rack_migration_attempt", [&] {
                        on_fatal_internal_error(lblogger, "Cross rack colocation is not allowed, killing the node");
                    });
                }

                // Node which is draining is either being decommissioned or removed.
                // If involved node is excluded, co-locating migration will surely fail, so it's pointless.
                // We should wait until the node is removed.
                // Also, it can fail the removenode request, as failure of this migration is interpreted as
                // draining failure.
                // In case of decommission, draining is more important than co-location, so postponing is good.
                if (nodes.at(dst.host).drained || nodes.at(src.host).drained) {
                    lblogger.debug("Co-locating migration ({}, {}) -> ({}, {}) involves draining nodes, postponing",
                        t2_id, src, t1_id, dst);
                    continue;
                }

                // If migration will violate replication constraint, skip to next pair of replicas of sibling tablets.
                auto skip = check_constraints(src, dst);
                if (skip) {
                    lblogger.debug("Replication constraint check failed, unable to emit migration for replica ({}, {}) to co-habit the replica ({}, {})",
                        t2_id, src, t1_id, dst);
                    continue;
                }

                auto mig = create_migration_info(t2_id, src, dst);
                auto mig_streaming_info = get_migration_streaming_info(_tm->get_topology(), *t2.info, mig);
                if (!can_accept_load(mig_streaming_info)) {
                    // FIXME: we can try another pair of non-colocated replicas of same sibling tablets.
                    lblogger.debug("Load limit reached, unable to emit migration for replica ({}, {}) to co-habit the replica ({}, {})",
                        t2_id, src, t1_id, dst);
                    continue;
                }
                apply_load(mig_streaming_info);

                lblogger.info("Created migration for replica ({}, {}) to co-habit same shard as ({}, {})", t2_id, src, t1_id, dst);
                mark_as_scheduled(mig);
                plan.add(std::move(mig));
                co_yield stop_iteration::no;
            }
        }
    }

    // Returns the schema and tablet-aware replication strategy for a given table.
    // Returns {nullptr, nullptr} if the table has been dropped concurrently (race between
    // the token metadata snapshot and the live schema).
    std::tuple<schema_ptr, const tablet_aware_replication_strategy*> get_schema_and_rs(table_id table) {
        auto t = _db.get_tables_metadata().get_table_if_exists(table);
        if (!t) {
            lblogger.debug("Table {} no longer exists, skipping", table);
            return {nullptr, nullptr};
        }

        auto s = t->schema();
        auto erm = t->get_effective_replication_map();
        auto rs = erm->get_replication_strategy().maybe_as_tablet_aware();
        if (!rs) {
            auto msg = format("Table {}.{} has no tablet_aware_replication_strategy: uses_tablets={}",
                              s->ks_name(), s->cf_name(), erm->get_replication_strategy().uses_tablets());
            on_internal_error(lblogger, msg);
        }

        return {s, rs};
    }

    // Returns the tablet-aware replication strategy for a given table, or nullptr
    // if the table has been dropped concurrently.
    const tablet_aware_replication_strategy* get_rs(table_id id) {
        auto [s, rs] = get_schema_and_rs(id);
        return rs;
    }

    // The bytes of a tablet group which the load stats report on the host. A member without
    // a reported size counts nothing.
    uint64_t get_reported_group_size(const tablet_map& tmap, table_id table, tablet_id tid, host_id host) const {
        if (!_table_load_stats) {
            return 0;
        }
        uint64_t size = 0;
        auto token_range = tmap.get_token_range(tid);
        auto it = _tm->tablets().all_table_groups().find(table);
        const auto& colocated_tables = it != _tm->tablets().all_table_groups().end() ? it->second : table_group_set{};
        for (auto group_member : colocated_tables) {
            if (auto s = _table_load_stats->get_tablet_size(host, range_based_tablet_id{group_member, token_range})) {
                size += *s;
            }
        }
        return size;
    }

    // Adds to state.leaving the bytes on a node's disk which the critical utilization check
    // would miss. The node loads count a transition as done, while its leaving replica keeps
    // its data until cleanup.
    //
    // A replica leaving the node is added while the load stats still report its size, at that
    // size. Once it stops reporting, from the cleanup stage on, the effective capacity misses
    // its data and the node's other files count it instead. The stats are refreshed
    // independently of the stages, so this keys on the stats, not on the stage. When the
    // effective capacity is forced to the raw one, the other files are not seen, and neither
    // is a replica in cleanup.
    //
    // A move between the shards of a node hard-links the sstables. From write_both_read_new on
    // both shards may report the tablet, so the effective capacity counts it twice and the
    // other files once less. The stats do not tell whether both did, so such a move is added
    // at its reported size from write_both_read_new to its end, which errs on the safe side.
    // Stats taken while both shards reported still count the tablet twice after the move
    // ends, until the next refresh. Nothing adds it then.
    void add_leaving(dc_rack_plan_state& state, const tablet_map& tmap, table_id table, const tablet_desc& t) {
        const auto stage = t.transition->stage;
        const bool both_may_report = stage == tablet_transition_stage::write_both_read_new
                || stage == tablet_transition_stage::use_new
                || stage == tablet_transition_stage::cleanup
                || stage == tablet_transition_stage::end_migration;
        const auto& next = t.transition->next;
        for (const auto& r : t.info->replicas) {
            if (std::ranges::contains(next, r)) {
                continue;
            }
            const bool stays_on_node = std::ranges::any_of(next, [&] (const tablet_replica& n) { return n.host == r.host; });
            if (!stays_on_node) {
                state.leaving[r.host] += get_reported_group_size(tmap, table, t.tid, r.host);
            } else if (both_may_report) {
                state.leaving[r.host] += get_reported_group_size(tmap, table, t.tid, r.host);
            }
        }
    }

    // Returns true if the table is under vnodes-to-tablets migration.
    // Such tables have a tablet map but their keyspace RS doesn't use tablets.
    // They should be excluded from load balancing.
    bool is_migrating_table(table_id table) {
        auto t = _db.get_tables_metadata().get_table_if_exists(table);
        if (!t) {
            return false;
        }
        auto& ks = _db.find_keyspace(t->schema()->ks_name());
        return !ks.get_replication_strategy().uses_tablets();
    }

    locator::load_sketch make_load_sketch() {
        locator::load_sketch sketch(_tm, _table_load_stats, _force_capacity_based_balancing ? _target_tablet_size : 0);
        sketch.set_minimal_tablet_size(_minimal_tablet_size);
        sketch.set_force_capacity_based_load(_force_capacity_based_balancing);
        // A node which keeps a table under vnodes-to-tablets migration in vnodes storage
        // reports no tablet sizes for it, and nothing is balanced for such a table. Its
        // missing sizes must not keep the node from balancing, nor block draining a node.
        sketch.set_tables_with_optional_sizes([this] (table_id table) { return is_migrating_table(table); });
        return sketch;
    }

    struct table_sizing {
        size_t current_tablet_count; // Tablet count in group0.
        size_t target_tablet_count; // Tablet count wanted by scheduler.
        sstring target_tablet_count_reason; // Winning rule for target_tablet_count value.
        std::optional<uint64_t> avg_tablet_size; // nullopt when stats not yet available.
        bool pow2_count; // Whether tablet count for the table should be a power of two.
        bool tablet_merges_allowed; // Whether merges are allowed for the table.

        // Tablet count used only when accounting for the _tablets_per_shard_goal.
        // For converging tables this is the steady-state target the table is heading
        // to, not its current (pre-split) count nor the active merge round target.
        // For all other tables it equals target_tablet_count.
        size_t target_tablet_count_for_scaling;

        // Final tablet count.
        // It's target_tablet_count aligned to power of 2 if pow2_count == true.
        size_t target_tablet_count_aligned;

        resize_decision::way_type resize_decision; // Decision which should be emitted to achieve target_tablet_count_aligned.

        bool converging_to_pow2() const {
            auto* m = std::get_if<locator::resize_decision::merge>(&resize_decision);
            return m && !m->selected_left_tablets.empty();
        }
    };

    struct sizing_plan {
        std::unordered_map<table_id, table_sizing> tables;
    };

    struct new_table_info {
        schema_ptr schema;
        const tablet_aware_replication_strategy* rs;
        // Externally-known data size, if available.
        // When set, used instead of load_stats_for_table().
        std::optional<uint64_t> size_in_bytes;
    };

    struct tablet_count_and_reason {
        size_t tablet_count = 0;
        sstring reason;
    };

    tablet_count_and_reason tablet_count_from_min_per_shard_tablet_count(const schema& s,
            const std::unordered_map<sstring, unsigned>& shards_per_dc,
            const std::unordered_map<endpoint_dc_rack, unsigned>& shards_per_rack,
            const tablet_aware_replication_strategy& rs,
            double min_per_shard_tablet_count)
    {
        // Try to use as many tablets so that all shards in the current topology
        // are covered with at least `min_per_shard_tablet_count` tablets on average.

        size_t tablet_count = 0;
        const sstring* winning_dc = nullptr;
        sstring winning_rack;

        for (auto&& [dc, shards_in_dc] : shards_per_dc) {
            auto rf_in_dc = rs.get_replication_factor_data(dc);
            if (!rf_in_dc) {
                continue;
            }
            if (rf_in_dc->is_numeric()) {
                size_t tablets_in_dc = std::ceil((double) (min_per_shard_tablet_count * shards_in_dc) / rf_in_dc->count());
                lblogger.debug("Estimated {} tablets due to min_per_shard_tablet_count={:.3f} for table={}.{} in DC {} ({} shards)",
                               tablets_in_dc, min_per_shard_tablet_count, s.ks_name(), s.cf_name(), dc, shards_in_dc);
                if (tablets_in_dc > tablet_count) {
                    tablet_count = tablets_in_dc;
                    winning_dc = &dc;
                    winning_rack = sstring();
                }
            } else {
                for (auto rack : rf_in_dc->get_rack_list()) {
                    size_t shards = 0;
                    auto dc_rack = endpoint_dc_rack{dc, rack};
                    if (!shards_per_rack.contains(dc_rack)) {
                        lblogger.warn("No shards for rack {}, but table {}.{} replicates there", rack, s.ks_name(), s.cf_name());
                    } else {
                        shards = shards_per_rack.at(dc_rack);
                    }
                    size_t tablets_in_rack = std::ceil(min_per_shard_tablet_count * shards);
                    lblogger.debug("Estimated {} tablets due to min_per_shard_tablet_count={:.3f} for table={}.{} in rack {} ({} shards) in DC {}",
                                   tablets_in_rack, min_per_shard_tablet_count, s.ks_name(), s.cf_name(), rack, shards, dc);
                    if (tablets_in_rack > tablet_count) {
                        tablet_count = tablets_in_rack;
                        winning_dc = &dc;
                        winning_rack = rack;
                    }
                }
            }
        }

        if (!winning_dc) {
            return {};
        }

        if (!winning_rack.empty()) {
            return {tablet_count, format("min_per_shard_tablet_count={:.3f} in DC {} rack {}", min_per_shard_tablet_count, *winning_dc, winning_rack)};
        }

        return {tablet_count, format("min_per_shard_tablet_count={:.3f} in DC {}", min_per_shard_tablet_count, *winning_dc)};
    }

    std::optional<uint64_t> get_avg_tablet_size(const tablet_map& tmap, table_id table, tablet_id tid) const {
        if (!_table_load_stats) {
            return std::nullopt;
        }

        if (_force_capacity_based_balancing) {
            if (auto i = _table_load_stats->tables.find(table); i != _table_load_stats->tables.end()) {
                return i->second.size_in_bytes / tmap.tablet_count();
            }
            return std::nullopt;
        }

        return _table_load_stats->get_avg_tablet_size(tmap, global_tablet_id{table, tid});
    }

    // Produces merge plan.
    // This is not about deciding if we should merge, but how to do a merge.
    // Returns resize_decision::none if we cannot decide how to do a merge, e.g. due to missing tablet stats.
    resize_decision_way make_merge_decision(table_id table, const tablet_map& tmap) const {
        if (tmap.tablet_count() % 2 == 0) {
            return resize_decision::merge{};
        }

        if (!_db.features().arbitrary_tablet_boundaries) {
            on_internal_error(lblogger, format("Odd tablet count found for table {}, but arbitrary_tablet_boundaries feature is disabled", table));
        }

        if (_force_capacity_based_balancing) {
            // We don't have per-tablet stats. Choose at random among even-indexed ids.
            return resize_decision::merge{
                .isolated_tablet = tablet_id((rand_int() % div_ceil(tmap.tablet_count(), 2)) * 2)
            };
        }

        // Choose the largest tablet because that will minimize imbalance post-merge.
        // Choose among even-indexed ids, because only then all other tablets have siblings.
        uint64_t max_size = 0;
        std::optional<tablet_id> max_tid;
        for (size_t i = 0; i < tmap.tablet_count(); i += 2) {
            auto tid = tablet_id(i);
            if (auto tablet_size = get_avg_tablet_size(tmap, table, tid)) {
                lblogger.trace("Tablet {}:{} has average size of {}", table, tid, tablet_size);
                if (!max_tid || *tablet_size > max_size) {
                    max_size = *tablet_size;
                    max_tid = tid;
                }
            } else {
                lblogger.info("Cannot pick isolated replica for merge decision of table {}: stats incomplete for tablet {}", table, tid);
                return resize_decision::none{};
            }
        }

        lblogger.debug("Picked {}.{} as isolated tablet for merge", table, *max_tid);
        return resize_decision::merge{
            .isolated_tablet = max_tid
        };
    }

    future<sizing_plan> make_sizing_plan(std::vector<new_table_info> new_tables = {}) {
        std::unordered_map<table_id, const tablet_aware_replication_strategy*> rs_by_table;
        sizing_plan plan;

        std::unordered_map<sstring, unsigned> shards_per_dc;
        std::unordered_map<endpoint_dc_rack, unsigned> shards_per_rack;
        std::unordered_map<sstring, std::unordered_set<sstring>> racks_per_dc;
        _tm->for_each_token_owner([&] (const node& n) {
            if (n.is_normal() && !n.is_draining()) {
                shards_per_dc[n.dc_rack().dc] += n.get_shard_count();
                shards_per_rack[n.dc_rack()] += n.get_shard_count();
                racks_per_dc[n.dc_rack().dc].insert(n.dc_rack().rack);
            }
        });

        auto get_total_size = [&] (const locator::table_group_set& tables) -> std::optional<size_t> {
            size_t total_size = 0;
            for (auto t : tables) {
                const auto* table_stats = load_stats_for_table(t);
                if (!table_stats) {
                    return std::nullopt;
                }
                total_size += table_stats->size_in_bytes;
            }
            return total_size;
        };

        struct sizing_result {
            tablet_count_and_reason target;
            std::optional<uint64_t> avg_tablet_size;
        };

        // Computes the target tablet count for a table from its sizing inputs.
        //
        // This is the core sizing logic shared by process_table() and the
        // _tablets_per_shard_goal accounting for converging tables. It is a pure
        // computation: it does not write into the plan and does not read the
        // table's live resize_decision from the tmap. Instead, current_tablet_count
        // and cur_decision are passed in explicitly, so callers can ask "what would
        // the target be for this count and decision", e.g. a converging table's
        // steady-state target (target_pow2 with a none decision).
        auto compute_target_tablet_count = [&] (table_id table, const locator::table_group_set& tables, const schema_ptr& s,
                const db::tablet_options& tablet_options, const tablet_aware_replication_strategy* rs,
                size_t tablet_count, const locator::resize_decision& cur_decision,
                std::optional<uint64_t> expected_size_opt) -> sizing_result {
            // for a group of co-located tablets of size g with average tablet size t, the migration unit
            // size is g*t. in order to keep the migration unit size reasonable, we set a lower target tablet size
            // as the group size increases.
            auto target_tablet_size = _target_tablet_size / tables.size();

            tablet_count_and_reason target_tablet_count = {1, ""};
            auto maybe_apply = [&] (tablet_count_and_reason candidate, bool force = false) {
                lblogger.debug("Table {} ({}.{}) wants {} tablets due to {}", table, s->ks_name(), s->cf_name(),
                        candidate.tablet_count, candidate.reason);
                if (candidate.tablet_count > target_tablet_count.tablet_count || force) {
                    target_tablet_count = candidate;
                }
            };

            maybe_apply({rs->get_initial_tablets(), "initial"});

            if (tablet_options.min_tablet_count) {
                maybe_apply({tablet_options.min_tablet_count.value(), "min_tablet_count"});
            }

            if (tablet_options.expected_data_size_in_gb) {
                maybe_apply({(tablet_options.expected_data_size_in_gb.value() << 30) / target_tablet_size,
                        format("expected_data_size_in_gb={}", tablet_options.expected_data_size_in_gb.value())});
            }

            auto min_per_shard_tablet_count = tablet_options.min_per_shard_tablet_count.value_or(
                    // If min_tablet_count is set, initial_scale should not be effective for
                    // compatibility with the deprecated "initial" tablet count.
                    (rs->get_initial_tablets() || tablet_options.min_tablet_count) ? 0 : _initial_scale);
            if (min_per_shard_tablet_count) {
                maybe_apply(tablet_count_from_min_per_shard_tablet_count(*s, shards_per_dc, shards_per_rack, *rs, min_per_shard_tablet_count));
            }

            auto total_size_opt = get_total_size(tables);
            sizing_result result;

            if (expected_size_opt) {
                auto total_size = *expected_size_opt;
                auto tablet_count_from_size = total_size / target_tablet_size;
                maybe_apply({tablet_count_from_size, format("new table with size={}", total_size)});
            } else if (total_size_opt) {
                auto total_size = *total_size_opt;

                // Prefer smaller tablets by rounding up because tables have upward growth tendency.
                auto final_count = div_ceil(total_size, target_tablet_size * tables.size());

                auto avg_tablet_size = total_size / std::max<size_t>(tablet_count * tables.size(), 1);
                auto tablet_count_from_size = tablet_count;

                // Split based on avg_tablet_size, or if the current resize_decision is split, apply hysteresis,
                // so it would get cancelled only when crossing back the half-way point.
                if (avg_tablet_size > target_max_tablet_size(target_tablet_size) ||
                    (cur_decision.is_split() && avg_tablet_size >= target_tablet_size)) {
                    // We want to split, so advertise at least 2x the current count. We should also take into account
                    // desired count which reflects the current table size, which may be higher.
                    // Otherwise, scaling factor due to the per-shard limit may keep it stuck at current count.
                    tablet_count_from_size = std::max(2 * tablet_count, final_count);
                } else {
                    // Consider merge. If the current resize_decision is merge, apply hysteresis,
                    // so it would get cancelled only when crossing back the half-way point.
                    if (avg_tablet_size < target_min_tablet_size(target_tablet_size) ||
                        (cur_decision.is_merge() && avg_tablet_size <= target_tablet_size)) {
                        tablet_count_from_size = std::min(div_ceil(tablet_count, 2), final_count);
                    }
                }

                result.avg_tablet_size = avg_tablet_size;
                maybe_apply({tablet_count_from_size, format("avg_tablet_size={}", avg_tablet_size)});
            } else {
                // When we don't have tablet size info, allow tablet count to increase but not to decrease.
                // Increasing will always bring us closer to the true target count, since tablet_count_from_size
                // can only increase the count above it, but decreasing may go against the true target count
                // if tablet_count_from_size would demand more tablets.
                maybe_apply({tablet_count, "current count"});
            }

            // Apply max_tablet_count cap after all other factors have been considered.
            if (tablet_options.max_tablet_count) {
                if (target_tablet_count.tablet_count > static_cast<size_t>(*tablet_options.max_tablet_count)) {
                    maybe_apply({static_cast<size_t>(*tablet_options.max_tablet_count), "max_tablet_count"}, true);
                }
            }

            if (utils::get_local_injector().enter("tablet_force_tablet_count_increase")) {
                target_tablet_count = {tablet_count * 2, "force_tablet_count_increase"};
            } else if (utils::get_local_injector().enter("tablet_force_tablet_count_decrease")) {
                auto size = std::max(size_t(1), tablet_count / 2);
                target_tablet_count = {size, "force_tablet_count_decrease"};
            }

            result.target = target_tablet_count;
            return result;
        };

        auto process_table = [&] (table_id table, const locator::table_group_set& tables, schema_ptr s, db::tablet_options tablet_options, const tablet_aware_replication_strategy* rs, size_t tablet_count, std::optional<uint64_t> expected_size_opt = std::nullopt) {
            table_sizing& table_plan = plan.tables[table];
            table_plan.current_tablet_count = tablet_count;
            table_plan.pow2_count = tablet_options.pow2_count.value_or(
                    _db.features().arbitrary_tablet_boundaries ? db::tablet_options::default_pow2_count : true);
            table_plan.tablet_merges_allowed = !s->tablet_merges_forbidden();
            if (!table_plan.tablet_merges_allowed) {
                // Block merge decisions for Alternator tablet tables whose
                // stream configuration forbids merges. Tablet merges produce
                // 2 parents per child which is incompatible with the DynamoDB
                // Streams API. If a merge is already in progress on the tmap,
                // suppressing new_resize_decision here causes the existing
                // revocation logic in tables_being_resized to cancel the merge.
                lblogger.debug("Table {} ({}.{}): suppressing new merge decision because tablet merges are forbidden",
                            table, s->ks_name(), s->cf_name());
            }

            rs_by_table[table] = rs;

            locator::resize_decision cur_decision;
            if (_tm->tablets().has_tablet_map(table)) {
                cur_decision = _tm->tablets().get_tablet_map(table).resize_decision();
            }

            auto [target_tablet_count_and_reason, avg_tablet_size] = compute_target_tablet_count(
                    table, tables, s, tablet_options, rs, tablet_count, cur_decision, expected_size_opt);

            table_plan.target_tablet_count = target_tablet_count_and_reason.tablet_count;
            table_plan.target_tablet_count_reason = target_tablet_count_and_reason.reason;
            table_plan.target_tablet_count_for_scaling = target_tablet_count_and_reason.tablet_count;
            if (avg_tablet_size) {
                table_plan.avg_tablet_size = avg_tablet_size;
            }

            lblogger.debug("Table {} ({}.{}) target_tablet_count: {} ({}), pow2_count: {}, opt: {}", table, s->ks_name(), s->cf_name(),
                    table_plan.target_tablet_count, table_plan.target_tablet_count_reason, table_plan.pow2_count, tablet_options.to_map());
        };

        // Produce a sizing plan for tables converging to pow2 layout.
        // Unlike process_table(), the merge decision is a selective merge based on token boundaries, not a full merge based on average tablet size.
        // avg_tablet_size is computed only for urgency ordering in make_resize_plan().
        auto process_converging_table = [&] (table_id table, const locator::table_group_set& tables, schema_ptr s, db::tablet_options tablet_options, const tablet_aware_replication_strategy* rs, const tablet_map& tmap) {
            size_t target_pow2 = tmap.target_pow2_tablet_count();
            if (!std::has_single_bit(target_pow2)) {
                lblogger.error("Table {} ({}.{}) has target_pow2_tablet_count={} which is not a power of two; skipping pow2 convergence",
                        table, s->ks_name(), s->cf_name(), target_pow2);
                return;
            }
            if (target_pow2 >= tmap.tablet_count()) {
                lblogger.error("Table {} ({}.{}) has target_pow2_tablet_count={} which is not less than the current tablet count={}; skipping pow2 convergence",
                        table, s->ks_name(), s->cf_name(), target_pow2, tmap.tablet_count());
                return;
            }
            if (s->tablet_merges_forbidden()) {
                lblogger.debug("Table {} ({}.{}): suppressing pow2 convergence merge decision because tablet merges are forbidden",
                        table, s->ks_name(), s->cf_name());
                return;
            }

            table_sizing& table_plan = plan.tables[table];
            table_plan.current_tablet_count = tmap.tablet_count();
            table_plan.pow2_count = true;

            rs_by_table[table] = rs;

            auto total_size_opt = get_total_size(tables);
            if (total_size_opt) {
                table_plan.avg_tablet_size = *total_size_opt / std::max<size_t>(tmap.tablet_count() * tables.size(), 1);
            }

            auto selected = select_tablets_for_pow2_merge(tmap);
            table_plan.target_tablet_count = tmap.tablet_count() - selected.size();
            table_plan.target_tablet_count_reason = "pow2_convergence";
            table_plan.target_tablet_count_aligned = table_plan.target_tablet_count;
            if (!selected.empty()) {
                table_plan.resize_decision = resize_decision::merge{.selected_left_tablets = std::move(selected)};
            }

            // For the _tablets_per_shard_goal accounting, count the converging table
            // with the steady-state pow2 target it is heading to, not its inflated
            // current tablet count nor the active merge round target.
            auto result = compute_target_tablet_count(
                    table, tables, s, tablet_options, rs, target_pow2, locator::resize_decision{}, std::nullopt);
            table_plan.target_tablet_count_for_scaling = result.target.tablet_count;

            lblogger.debug("Table {} ({}.{}) current_tablet_count: {}, target_tablet_count: {} ({}), target_tablet_count_for_scaling: {}",
                    table, s->ks_name(), s->cf_name(),
                    table_plan.current_tablet_count,
                    table_plan.target_tablet_count,
                    table_plan.target_tablet_count_reason,
                    table_plan.target_tablet_count_for_scaling);
        };

        for (const auto& [table, tables] : _tm->tablets().all_table_groups()) {
            if (is_migrating_table(table)) {
                continue;
            }
            const auto& tmap = _tm->tablets().get_tablet_map(table);
            auto [s, rs] = get_schema_and_rs(table);
            if (s == nullptr || rs == nullptr) {
                continue;
            }

            auto tablet_options = combine_tablet_options(
                    tables | std::views::transform([&] (table_id table) { return _db.get_tables_metadata().get_table_if_exists(table); })
                           | std::views::filter([] (auto t) { return t != nullptr; })
                           | std::views::transform([] (auto t) { return t->schema()->tablet_options(); })
            );

            if (tmap.is_converging_to_pow2()) {
                process_converging_table(table, tables, s, tablet_options, rs, tmap);
            } else {
                process_table(table, tables, s, tablet_options, rs, tmap.tablet_count());
            }
            co_await coroutine::maybe_yield();
        }

        for (const auto& nt : new_tables) {
            process_table(nt.schema->id(), {nt.schema->id()}, nt.schema, nt.schema->tablet_options(), nt.rs, 0, nt.size_in_bytes);
        }

        // Below section ensures we respect the _tablets_per_shard_goal.
        //
        // It will scale down target_tablet_count for all tables so that
        // the average number of tablets per shard in each DC or rack does not exceed _tablets_per_shard_goal.
        //
        // The impact of table's tablet count on average per-shard tablet replica count
        // is different in each rack because replication factors are different in each DC/rack.
        // Numerical RF impacts all racks in a DC. Rack-list RF impacts particular racks.
        //
        // The algorithm works like this:
        // Compute average tablet replica count per-shard in each rack,
        // determine if per-shard goal is exceeded in that rack,
        // compute scale factor by which tablet count should be multiplied so that the goal
        // is not exceeded in that rack.
        // Take the smallest scale factor among all racks, which ensures that no rack is overloaded.
        //
        // We align tablet counts to the nearest power of 2 post-scaling, which
        // means that scaling may not be effective and in the worst case we may overshoot the goal by
        // a factor of 2. This is acceptable since the goal is a soft limit and not a hard constraint.
        // Scaling post-alignment would be problematic. If we scale down all tables fairly, we undershoot the goal
        // by a factor of 2 in the worst case. If we choose a subset of tables to scale down by a factor of 2 then
        // we have a problem of making sure that the choice is stable across scheduler invocations to avoid
        // oscillations of decisions.

        struct scale_info {
            double factor;
            endpoint_dc_rack source;
        };
        std::unordered_map<table_id, scale_info> table_scaling;

        for (auto&& [rack, shard_count] : shards_per_rack) {
            double cur_avg_tablets_per_shard = 0;
            double new_avg_tablets_per_shard = 0;

            for (auto&& [table, table_plan] : plan.tables) {
                auto* rs = rs_by_table[table];
                auto rf = rs->get_replication_factor_data(rack.dc);

                auto get_avg_tablets_per_shard = [&] (size_t tablet_count) -> double {
                    if (!rf) {
                        return 0;
                    }
                    if (rf->is_numeric()) {
                        auto racks_in_dc = racks_per_dc.at(rack.dc).size();
                        return double(tablet_count) * rf->count() / shard_count / racks_in_dc;
                    }
                    if (std::ranges::contains(rf->get_rack_list(), rack.rack)) {
                        return double(tablet_count) / shard_count;
                    }
                    return 0;
                };

                auto cur_tablets_per_shard = get_avg_tablets_per_shard(table_plan.current_tablet_count);
                cur_avg_tablets_per_shard += cur_tablets_per_shard;
                lblogger.debug("cur_avg_tablets_per_shard [dc={}, rack={}, table={}]: {:.3f}", rack.dc, rack.rack, table, cur_tablets_per_shard);

                auto new_tablets_per_shard = get_avg_tablets_per_shard(table_plan.target_tablet_count_for_scaling);
                new_avg_tablets_per_shard += new_tablets_per_shard;
                lblogger.debug("new_avg_tablets_per_shard [dc={}, rack={}, table={}]: {:.3f}", rack.dc, rack.rack, table, new_tablets_per_shard);
            }

            {
                bool overloaded = cur_avg_tablets_per_shard > _tablets_per_shard_goal;
                lblogger.debug("cur_avg_tablets_per_shard[dc={},rack={}]: {:.3f}{}", rack.dc, rack.rack, cur_avg_tablets_per_shard,
                    overloaded ? " (overloaded!)" : "");
            }

            bool overloaded = new_avg_tablets_per_shard > _tablets_per_shard_goal;
            lblogger.debug("new_avg_tablets_per_shard[dc={},rack={}]: {:.3f}{}", rack.dc, rack.rack, new_avg_tablets_per_shard,
                overloaded ? " (overloaded!)" : "");

            if (overloaded) {
                auto scale = scale_info{_tablets_per_shard_goal / new_avg_tablets_per_shard, rack};

                for (auto&& [table, table_plan]: plan.tables) {
                    // Tables converging to powers of two have a fixed merge trajectory;
                    // scaling them would interfere with it.
                    if (table_plan.converging_to_pow2()) {
                        continue;
                    }
                    auto* rs = rs_by_table[table];
                    auto rf = rs->get_replication_factor_data(rack.dc);

                    // If table has no replicas in this rack, scaling it won't help and is harmful to its distribution
                    // in other DCs or racks.
                    if (rf && (rf->is_numeric() || std::ranges::contains(rf->get_rack_list(), rack.rack))) {
                        auto [i, inserted] = table_scaling.try_emplace(table, scale);
                        if (!inserted) {
                            if (scale.factor < i->second.factor) {
                                i->second = std::move(scale);
                            }
                        }
                    }
                }
            }
        }

        for (auto&& [table, scale] : table_scaling) {
            auto& table_plan = plan.tables[table];
            auto new_count = std::max<size_t>(1, table_plan.target_tablet_count * scale.factor);
            lblogger.debug("Scaling down table {} by a factor of {:.3f} due to {}.{}: {} => {}", table, scale.factor,
                           scale.source.dc, scale.source.rack, table_plan.target_tablet_count, new_count);
            table_plan.target_tablet_count = new_count;
            table_plan.target_tablet_count_reason = format("{} scaled by {:.3f} due to {}.{}", table_plan.target_tablet_count_reason,
                                                           scale.factor, scale.source.dc, scale.source.rack);
        }

        // Generate:
        //   table_plan.target_tablet_count_aligned
        //   table_plan.resize_decision

        for (auto&& [table, table_plan] : plan.tables) {
            // Converging tables already have their resize decision and aligned
            // tablet count set by process_converging_table().
            if (table_plan.converging_to_pow2()) {
                continue;
            }

            if (!table_plan.pow2_count) {
                table_plan.target_tablet_count_aligned = table_plan.target_tablet_count;
            } else {
                table_plan.target_tablet_count_aligned = 1u << log2ceil(table_plan.target_tablet_count);
            }

            if (table_plan.target_tablet_count_aligned > table_plan.current_tablet_count) {
                table_plan.resize_decision = locator::resize_decision::split();
            } else if (table_plan.target_tablet_count_aligned < table_plan.current_tablet_count) {
                // Needed to avoid oscillations, because we reduce the count by a factor of 2.
                // FIXME: Once we have a way to split individual tablets, we can achieve exactly the desired tablet count.
                if (table_plan.tablet_merges_allowed && div_ceil(table_plan.current_tablet_count, 2) >= table_plan.target_tablet_count_aligned) {
                    auto& tmap = _tm->tablets().get_tablet_map(table);
                    auto cur_decision = tmap.resize_decision();
                    if (cur_decision.is_merge()) {
                        // Preserve isolated tablet choice if we're already merging
                        table_plan.resize_decision = std::get<resize_decision::merge>(cur_decision.way);
                    } else {
                        table_plan.resize_decision = make_merge_decision(table, tmap);
                    }
                }
            }

            lblogger.debug("Table {}, {} => {} ({}: {}), resize: {}", table,
                           table_plan.current_tablet_count,
                           table_plan.target_tablet_count_aligned,
                           table_plan.target_tablet_count,
                           table_plan.target_tablet_count_reason,
                           table_plan.resize_decision);
        }

        co_return std::move(plan);
    }

    // Selects pairs of adjacent tablets that can be merged without crossing
    // a target pow2 boundary. Returns a vector of left tablet IDs.
    static std::vector<tablet_id> select_tablets_for_pow2_merge(const tablet_map& tmap) {
        size_t tablet_count = tmap.tablet_count();
        size_t target_tablet_count = tmap.target_pow2_tablet_count();
        std::vector<tablet_id> selected;

        if (target_tablet_count == 1) {
            for (size_t i = 0; i + 1 < tablet_count; i += 2) {
                selected.push_back(tablet_id(i));
            }
            return selected;
        }

        // Number of bits to shift an unbiased token to get its pow2 segment index.
        // target_tablet_count is a power of two, so each segment spans 2^shift tokens.
        unsigned shift = 64 - log2ceil(target_tablet_count);

        for (size_t i = 0; i + 1 < tablet_count; ++i) {
            uint64_t left_start = tmap.get_first_token(tablet_id(i)).unbias();
            uint64_t right_end = tmap.get_last_token(tablet_id(i + 1)).unbias();
            // Same segment if they don't cross a pow2 boundary
            if ((left_start >> shift) == (right_end >> shift)) {
                selected.push_back(tablet_id(i));
                ++i; // skip right tablet (non-overlapping pairs)
            }
        }
        return selected;
    }

    future<table_resize_plan> make_resize_plan(const migration_plan& plan) {
        table_resize_plan resize_plan;

        if (!_tm->tablets().balancing_enabled() || !_tm->tablets().resize_enabled()) {
            co_return std::move(resize_plan);
        }

        auto table_sizing_plan = co_await make_sizing_plan();

        cluster_resize_load resize_load;

        for (auto&& [table, table_plan] : table_sizing_plan.tables) {
            auto& tmap = _tm->tablets().get_tablet_map(table);

            // A strongly consistent tablet can't be split or merged yet: that would need
            // its raft group split or merged too.
            if (!table_plan.avg_tablet_size || tmap.has_raft_info()) {
                continue;
            }

            // shard presence of a table across the cluster
            size_t shard_count = std::accumulate(tmap.tablets().begin(), tmap.tablets().end(), size_t(0),
                [] (size_t shard_count, const locator::tablet_info& info) {
                    return shard_count + info.replicas.size();
                });

            resize_decision new_resize_decision;
            new_resize_decision.way = table_plan.resize_decision;

            table_size_desc size_desc {
                .avg_tablet_size = *table_plan.avg_tablet_size,
                .resize_decision = tmap.resize_decision(),
                .new_resize_decision = new_resize_decision,
                .tablet_count = table_plan.current_tablet_count,
                .shard_count = shard_count,
                .reason = table_plan.target_tablet_count_reason,
            };

            resize_load.update(table, std::move(size_desc));
            lblogger.debug("Table {} with tablet_count={} has an average tablet size of {}", table, tmap.tablet_count(),
                    *table_plan.avg_tablet_size);
            co_await coroutine::maybe_yield();
        }

        // Emit new resize decisions

        // The limit of resize requests is determined by the shard presence (count) of tables involved.
        // If tables still have a low tablet count, the concurrency must be high in order to saturate the cluster.
        // If a table covers the entire cluster, and needs split, concurrency will be reduced to 1.

        size_t total_shard_count = std::invoke([this] {
            size_t shard_count = 0;
            _tm->for_each_token_owner([&] (const locator::node& node) {
                shard_count += node.get_shard_count();
            });
            return shard_count;
        });
        size_t resizing_shard_count = std::accumulate(resize_load.tables_being_resized.begin(), resize_load.tables_being_resized.end(), size_t(0),
             [] (size_t shard_count, const auto& table_desc) {
                 return shard_count + table_desc.second.shard_count;
             });
        // Limits the amount of new resize requests to be generated in a single round, as each one is a mutation to group0.
        constexpr size_t max_new_resize_requests = 10;

        auto available_shards = std::max(ssize_t(total_shard_count) - ssize_t(resizing_shard_count), ssize_t(0));

        std::make_heap(resize_load.tables_need_resize.begin(), resize_load.tables_need_resize.end(), resize_load.resize_urgency_cmp());
        while (resize_load.tables_need_resize.size() && resize_plan.size() < max_new_resize_requests) {
            const auto& [table, size_desc] = resize_load.tables_need_resize.front();

            if (resize_plan.size() > 0 && std::cmp_less(available_shards, size_desc.shard_count)) {
                break;
            }

            auto resize_decision = cluster_resize_load::to_resize_decision(size_desc);
            lblogger.info("Emitting resize decision of type {} for table {}, avg_tablet_size={} reason={}",
                          resize_decision.type_name(), table, size_desc.avg_tablet_size, size_desc.reason);
            resize_plan.resize[table] = std::move(resize_decision);
            _stats.for_cluster().resizes_emitted++;

            std::pop_heap(resize_load.tables_need_resize.begin(), resize_load.tables_need_resize.end(), resize_load.resize_urgency_cmp());
            resize_load.tables_need_resize.pop_back();

            available_shards -= size_desc.shard_count;
        }

        // Revoke resize decision if any table no longer needs it
        // Also communicate coordinator if any table is ready for finalizing resizing

        for (const auto& [table, size_desc] : resize_load.tables_being_resized) {
            if (resize_load.table_needs_resize_cancellation(size_desc)) {
                resize_plan.resize[table] = cluster_resize_load::revoke_resize_decision();
                _stats.for_cluster().resizes_revoked++;
                lblogger.info("Revoking resize decision for table {}, avg_tablet_size={} reason={}",
                              table, size_desc.avg_tablet_size, size_desc.reason);
                continue;
            }

            auto& tmap = _tm->tablets().get_tablet_map(table);
            const auto& table_groups = _tm->tablets().all_table_groups();

            auto finalize_decision = [&] {
                if (utils::get_local_injector().enter("tablet_resize_finalization_postpone")) {
                    return;
                }

                _stats.for_cluster().resizes_finalized++;
                resize_plan.finalize_resize.insert(table);
            };

            // If all replicas have completed split work for the current sequence number, it means that
            // load balancer can emit finalize decision, for split to be completed.
            if (tmap.needs_split()) {
                bool all_tables_ready = std::ranges::all_of(table_groups.at(table), [&, seq_num = tmap.resize_decision().sequence_number] (table_id table) {
                    const auto* table_stats = load_stats_for_table(table);
                    return table_stats && table_stats->split_ready_seq_number == seq_num;
                });
                if (all_tables_ready) {
                    finalize_decision();
                    lblogger.info("Finalizing resize decision for table {} as all replicas agree on sequence number {}",
                                  table, tmap.resize_decision().sequence_number);
                }
            // If all sibling tablets are co-located across all DCs, then merge can be finalized.
            } else if (tmap.needs_merge() && co_await all_sibling_tablet_replicas_colocated(table, tmap) && !bypass_merge_completion()) {
                finalize_decision();
                lblogger.info("Finalizing resize decision for table {} as all replicas are co-located", table);
            }
        }

        co_return std::move(resize_plan);
    }

    void apply_load(const tablet_migration_streaming_info& info) {
        for (auto&& replica : info.read_from) {
            _streaming_load[replica].read_load += info.stream_weight;
        }
        for (auto&& replica : info.written_to) {
            _streaming_load[replica].write_load += info.stream_weight;
        }
    }

    void apply_load(const migration_streaming_info_vector& infos) {
        for (auto& info : infos) {
            apply_load(info);
        }
    }

    streaming_shard_load streaming_load(tablet_replica replica) const {
        auto it = _streaming_load.find(replica);
        return it != _streaming_load.end() ? it->second : streaming_shard_load{};
    }

    bool can_accept_load(const tablet_migration_streaming_info& info) const {
        for (auto r : info.read_from) {
            auto load = streaming_load(r).read_load;
            if (load > 0 && load + info.stream_weight > max_read_streaming_load) {
                lblogger.debug("Migration skipped because of read load limit on {} ({})", r, load);
                return false;
            }
        }
        for (auto r : info.written_to) {
            auto load = streaming_load(r).write_load;
            if (load > 0 && load + info.stream_weight > max_write_streaming_load) {
                lblogger.debug("Migration skipped because of write load limit on {} ({})", r, load);
                return false;
            }
        }
        return true;
    }

    // Siblings co-located on one replica may differ on the others, so the load is summed per replica.
    bool can_accept_load(const migration_streaming_info_vector& infos) const {
        std::unordered_map<tablet_replica, streaming_shard_load> added;
        for (auto& info : infos) {
            for (auto&& replica : info.read_from) {
                added[replica].read_load += info.stream_weight;
            }
            for (auto&& replica : info.written_to) {
                added[replica].write_load += info.stream_weight;
            }
        }
        for (auto& [r, add] : added) {
            auto load = streaming_load(r);
            if (add.read_load > 0 && load.read_load > 0 && load.read_load + add.read_load > max_read_streaming_load) {
                lblogger.debug("Migration skipped because of read load limit on {} ({})", r, load.read_load);
                return false;
            }
            if (add.write_load > 0 && load.write_load > 0 && load.write_load + add.write_load > max_write_streaming_load) {
                lblogger.debug("Migration skipped because of write load limit on {} ({})", r, load.write_load);
                return false;
            }
        }
        return true;
    }

    bool in_shuffle_mode() const {
        return utils::get_local_injector().enter("tablet_allocator_shuffle");
    }

    bool is_balanced(load_type min_load, load_type max_load) const {
        if (_force_capacity_based_balancing) {
            return min_load == max_load;
        }

        if (max_load == 0) {
            return true;
        }

        const load_type load_delta = max_load - min_load;
        return (load_delta / max_load) < _size_based_balance_threshold;
    }

    // If cluster cannot agree on tablet merge feature, then merge will not be finalized since
    // not all nodes in the cluster can handle the finalization step.
    bool bypass_merge_completion() const {
        return !_db.features().tablet_merge || utils::get_local_injector().enter("tablet_merge_completion_bypass");
    }

    static std::default_random_engine& rand_engine() {
        static thread_local std::default_random_engine re{std::random_device{}()};
        return re;
    }

    size_t rand_int() const {
        static thread_local std::uniform_int_distribution<size_t> dist;
        return dist(rand_engine());
    }

    shard_id rand_shard(shard_id shard_count) const {
        return rand_int() % shard_count;
    }

    table_id pick_table(const table_candidates_map& candidates) {
        if (!_use_table_aware_balancing) {
            on_internal_error(lblogger, "pick_table() called when table-aware balancing is disabled");
        }
        size_t total = 0;
        for (auto&& [table, tablets] : candidates) {
            total += tablets.size();
        }
        ssize_t candidate_index = rand_int() % total;
        for (auto&& [table, tablets] : candidates) {
            candidate_index -= tablets.size();
            if (candidate_index <= 0 && !tablets.empty()) {
                return table;
            }
        }
        on_internal_error(lblogger, "No candidate table");
    }

    migration_tablet_set peek_candidate(shard_load& shard_info) {
        if (_use_table_aware_balancing) {
            auto table = pick_table(shard_info.candidates);
            return *shard_info.candidates[table].begin();
        }

        return *shard_info.candidates_all_tables.begin();
    }

    // Evaluates impact on load balance of migrating a tablet set of a given table to dst.
    migration_badness evaluate_dst_badness(dc_rack_plan_state& state, node_load_map& nodes, table_id table, tablet_replica dst, uint64_t tablet_set_disk_size) {
        state.stats->candidates_evaluated++;

        auto& node_info = nodes[dst.host];

        // Size of all tablet replicas of the table in bytes.
        uint64_t table_size = state.disk_used_per_table[table];

        if (node_info.drained) {
            // Moving a tablet to a drained node is always bad.
            // We may not have capacity information for the drained node, so we can't evaluate exact badness.
            return migration_badness{0, 0, table_size, table_size};
        }

        double ideal_table_load = double(table_size) / state.total_capacity_storage;

        auto compute_load_and_dst_badness = [&] (uint64_t capacity, uint64_t new_used) {
            double new_load = double(new_used) / capacity;
            // Divide badness by table_size to take into account that moving a tablet of a small table has
            // greater impact on balance of that table than moving a tablet of the same size of a larger table
            return std::make_pair(new_load, (new_load - ideal_table_load) / table_size);
        };

        uint64_t capacity = node_info.shards[dst.shard].dusage->capacity;
        uint64_t new_used = node_info.shards[dst.shard].tablet_sizes_per_table[table] + tablet_set_disk_size;
        auto [new_shard_load, dst_shard_badness] = compute_load_and_dst_badness(capacity, new_used);
        lblogger.trace("Table {} @{} shard balance threshold: {}, dst: {} ({:.4f})", table, dst,
                       ideal_table_load, new_shard_load, dst_shard_badness);

        capacity = node_info.dusage->capacity;
        new_used = node_info.tablet_sizes_per_table[table] + tablet_set_disk_size;
        auto [new_node_load, dst_node_badness] = compute_load_and_dst_badness(capacity, new_used);
        lblogger.trace("Table {} @{} node balance threshold: {}, dst: {} ({:.4f})", table, dst,
                       ideal_table_load, new_node_load, dst_node_badness);

        return migration_badness{0, 0, dst_shard_badness, dst_node_badness};
    }

    // Evaluates impact on load balance of migrating a tablet set of a given table from src.
    migration_badness evaluate_src_badness(dc_rack_plan_state& state, node_load_map& nodes, table_id table, tablet_replica src, uint64_t tablet_set_disk_size) {
        state.stats->candidates_evaluated++;

        auto& node_info = nodes[src.host];

        // Size of all tablet replicas of the table in bytes.
        uint64_t table_size = state.disk_used_per_table[table];

        if (node_info.drained) {
            // Moving a tablet away from a drained node is always good.
            return migration_badness{-1, -1, 0, 0};
        }

        double ideal_table_load = double(table_size) / state.total_capacity_storage;

        auto compute_load_and_src_badness = [&] (uint64_t capacity, uint64_t new_used) {
            // Divide badness by table_size to take into account that moving a tablet of a small table has
            // greater impact on balance of that table than moving a tablet of the same size of a larger table
            double new_load = double(new_used) / capacity;
            return std::make_pair(new_load, (ideal_table_load - new_load) / table_size);
        };

        uint64_t capacity = node_info.shards[src.shard].dusage->capacity;
        uint64_t new_used = node_info.shards[src.shard].tablet_sizes_per_table[table] - tablet_set_disk_size;
        auto [new_shard_load, src_shard_badness] = compute_load_and_src_badness(capacity, new_used);
        lblogger.trace("Table {} @{} shard balance threshold: {}, src: {} ({:.4f})", table, src,
                       ideal_table_load, new_shard_load, src_shard_badness);

        capacity = node_info.dusage->capacity;
        new_used = node_info.tablet_sizes_per_table[table] - tablet_set_disk_size;
        auto [new_node_load, src_node_badness] = compute_load_and_src_badness(capacity, new_used);
        lblogger.trace("Table {} @{} node balance threshold: {}, src: {} ({:.4f})", table, src,
                       ideal_table_load, new_node_load, src_node_badness);

        return migration_badness{src_shard_badness, src_node_badness, 0, 0};
    }

    // Evaluates impact on load balance of migrating a single tablet of a given table from src to dst.
    migration_badness evaluate_candidate(dc_rack_plan_state& state, node_load_map& nodes, table_id table, tablet_replica src, tablet_replica dst, uint64_t tablet_set_disk_size) {
        auto src_badness = evaluate_src_badness(state, nodes, table, src, tablet_set_disk_size);
        auto dst_badness = evaluate_dst_badness(state, nodes, table, dst, tablet_set_disk_size);

        if (src.host == dst.host) {
            src_badness.src_node_badness = 0;
            dst_badness.dst_node_badness = 0;
        }

        return {
            src_badness.src_shard_badness,
            src_badness.src_node_badness,
            dst_badness.dst_shard_badness,
            dst_badness.dst_node_badness
        };
    }

    future<migration_candidate> peek_candidate(dc_rack_plan_state& state, node_load_map& nodes, shard_load& shard_info, tablet_replica src, tablet_replica dst) {
        if (!_use_table_aware_balancing) {
            co_return migration_candidate{peek_candidate(shard_info), src, dst, migration_badness{}};
        }

        if (shard_info.candidates.empty()) {
            on_internal_error(lblogger, format("No candidates for migration on {}", src));
        }

        std::optional<migration_candidate> best_candidate;

        for (auto&& [table, tablets] : shard_info.candidates) {
            if (!tablets.empty()) {
                auto badness = evaluate_candidate(state, nodes, table, src, dst, tablets.begin()->tablet_set_disk_size);
                auto candidate = migration_candidate{*tablets.begin(), src, dst, badness};
                lblogger.trace("Candidate: {}", candidate);
                if (!best_candidate || candidate.badness < best_candidate->badness) {
                    best_candidate = candidate;
                }
            }
        }

        if (!best_candidate) {
            on_internal_error(lblogger, format("No candidates for migration on {}", src));
        }

        lblogger.trace("Best candidate: {}", *best_candidate);
        co_return *best_candidate;
    }

    void erase_candidate(shard_load& shard_info, migration_tablet_set tablets) {
        if (_use_table_aware_balancing) {
            auto table = tablets.table();
            shard_info.candidates[table].erase(tablets);
            if (shard_info.candidates[table].empty()) {
                shard_info.candidates.erase(table);
            }
        } else {
            shard_info.candidates_all_tables.erase(tablets);
        }
    }

    void maybe_erase_colocated_candidate(shard_load& shard_info, const tablet_map& tmap, global_tablet_id tablet) {
        if (!tmap.needs_merge()) {
            return;
        }
        auto siblings = tmap.sibling_tablets(tablet.tablet);
        if (siblings.second) {
            auto left_sibling = global_tablet_id{tablet.table, siblings.first};
            auto right_sibling = global_tablet_id {tablet.table, *siblings.second};
            erase_candidate(shard_info, migration_tablet_set {colocated_tablets {left_sibling, right_sibling}});
        }
    }

    void erase_candidates(node_load_map& nodes, const tablet_map& tmap, const migration_tablet_set& tablets) {
      // FIXME: indentation.
      for (auto tablet : tablets.tablets()) {
        auto& src_tinfo = tmap.get_tablet_info(tablet.tablet);
        for (auto&& r : src_tinfo.replicas) {
            if (nodes.contains(r.host)) {
                lblogger.trace("Erasing tablet {} from {}", tablet, r);
                // Not necessarily all replicas of sibling tablets are co-located, and so we need to
                // remove them from candidate list using global_tablet_id.
                erase_candidate(nodes[r.host].shards[r.shard], migration_tablet_set{tablet});
                maybe_erase_colocated_candidate(nodes[r.host].shards[r.shard], tmap, tablet);
            }
        }
      }
    }

    void add_candidate(shard_load& shard_info, migration_tablet_set tablets) {
        if (_use_table_aware_balancing) {
            shard_info.candidates[tablets.table()].insert(tablets);
        } else {
            shard_info.candidates_all_tables.insert(tablets);
        }
    }

    // Checks whether moving a tablet from src_info to target_info would go against convergence.
    // Returns false if the tablet should not be moved, and true if it may be moved.
    //
    // Moving tablets only when this method returns true ensures that balancing nodes will reach convergence.
    // Otherwise, oscillations of tablet load between nodes across different plan making rounds could happen,
    // where tablets are moved back and forth between nodes and convergence is never reached.
    //
    // The assumption is that the algorithm moves tablets from more loaded nodes to less loaded nodes,
    // so convergence is reached where the node we picked as source has lower or equal load, than the node we
    // picked as the destination will have post-movement.
    bool check_convergence(node_load& src_info, node_load& dst_info, uint64_t tablet_sizes) {
        if (src_info.drained) {
            return true;
        }
        if (dst_info.drained) {
            return false;
        }

        // Allow migrating only from candidate nodes which have higher load than the target.
        if (src_info.avg_load <= dst_info.avg_load) {
            lblogger.trace("Load inversion: src={} (avg_load={}), dst={} (avg_load={})",
                           src_info.id, src_info.avg_load, dst_info.id, dst_info.avg_load);
            return false;
        }

        // Prevent load inversion post-movement which can lead to oscillations.
        if (src_info.avg_load <= *dst_info.get_avg_load(tablet_sizes)) {
            lblogger.trace("Load inversion post-movement: src={} (avg_load={}), dst={} (avg_load={}) tablet_sizes={}",
                           src_info.id, src_info.avg_load, dst_info.id, dst_info.avg_load, tablet_sizes);
            return false;
        }

        return true;
    }

    bool check_convergence(node_load& src_info, node_load& dst_info, const migration_tablet_set& tablet_set) {
        return check_convergence(src_info, dst_info, tablet_set.tablet_set_disk_size);
    }

    // Checks whether moving a tablet from shard A to B (intra-node) would go against convergence.
    // Returns false if the tablet should not be moved, and true if it may be moved.
    // Can be called when node_info.drained.
    bool check_intranode_convergence(const node_load& node_info, shard_id src_shard, shard_id dst_shard,
                                     uint64_t used_size_delta) {
        return node_info.shard_load(src_shard) > node_info.shard_load(dst_shard, int64_t(used_size_delta));
    }

    // Can be called when node_info.drained.
    bool check_intranode_convergence(const node_load& node_info, shard_id src_shard, shard_id dst_shard,
                                    const migration_tablet_set& tablet_set) {
        return check_intranode_convergence(node_info, src_shard, dst_shard, tablet_set.tablet_set_disk_size);
    }

    // Adjusts the load of the source and destination shards in the host where intra-node migration happens.
    void update_node_load_on_migration(node_load& node_load, host_id host, shard_id src, shard_id dst, const migration_tablet_set& tablet_set) {
        auto tablet_count = tablet_set.tablets().size();
        auto tablet_sizes = tablet_set.tablet_set_disk_size;
        auto table = tablet_set.tablets().front().table;

        auto& dst_shard = node_load.shards[dst];
        dst_shard.tablet_count += tablet_count;
        dst_shard.tablet_count_per_table[table] += tablet_count;
        dst_shard.tablet_sizes_per_table[table] += tablet_sizes;
        dst_shard.dusage->used += tablet_sizes;

        auto& src_shard = node_load.shards[src];
        src_shard.tablet_count -= tablet_count;
        src_shard.tablet_count_per_table[table] -= tablet_count;
        src_shard.tablet_sizes_per_table[table] -= tablet_sizes;
        src_shard.dusage->used -= tablet_sizes;
    }

    void increase_node_load(node_load_map& nodes, tablet_replica replica, const migration_tablet_set& tablet_set) {
        auto tablet_count = tablet_set.tablets().size();
        auto tablet_sizes = tablet_set.tablet_set_disk_size;
        auto table = tablet_set.tablets().front().table;

        auto& dst_node = nodes[replica.host];
        auto& dst_shard = dst_node.shards[replica.shard];
        dst_shard.tablet_count += tablet_count;
        dst_shard.tablet_count_per_table[table] += tablet_count;
        dst_shard.tablet_sizes_per_table[table] += tablet_sizes;
        // Like in decrease_node_load(), the node's capacity may be unknown, e.g. when it is
        // a node being drained, whose load is restored after a skipped migration from it.
        if (dst_shard.dusage) {
            dst_shard.dusage->used += tablet_sizes;
        }
        dst_node.tablet_count_per_table[table] += tablet_count;
        dst_node.tablet_sizes_per_table[table] += tablet_sizes;
        dst_node.tablet_count += tablet_count;
        if (dst_node.dusage) {
            dst_node.dusage->used += tablet_sizes;
        }
        dst_node.update();
    }

    void decrease_node_load(node_load_map& nodes, tablet_replica replica, const migration_tablet_set& tablet_set) {
        auto tablet_count = tablet_set.tablets().size();
        auto tablet_sizes = tablet_set.tablet_set_disk_size;
        auto table = tablet_set.tablets().front().table;

        auto& src_node = nodes[replica.host];
        auto& src_shard = src_node.shards[replica.shard];
        src_shard.tablet_count -= tablet_count;
        src_shard.tablet_count_per_table[table] -= tablet_count;
        src_shard.tablet_sizes_per_table[table] -= tablet_sizes;
        if (src_shard.dusage) {
            src_shard.dusage->used -= tablet_sizes;
        }
        src_node.tablet_count_per_table[table] -= tablet_count;
        src_node.tablet_sizes_per_table[table] -= tablet_sizes;
        src_node.tablet_count -= tablet_count;
        if (src_node.dusage) {
            src_node.dusage->used -= tablet_sizes;
        }
        src_node.update();
    }

    // Adjusts the load of the source and destination (host:shard) that were picked for the migration.
    void update_node_load_on_migration(node_load_map& nodes, tablet_replica src, tablet_replica dst, const migration_tablet_set& tablet_set) {
        increase_node_load(nodes, dst, tablet_set);
        decrease_node_load(nodes, src, tablet_set);
    }

    static void unload(locator::load_sketch& sketch, host_id host, shard_id shard, const migration_tablet_set& tablet_set) {
        sketch.unload(host, shard, tablet_set.tablets().size(), tablet_set.tablet_set_disk_size);
    }

    static void pick(locator::load_sketch& sketch, host_id host, shard_id shard, const migration_tablet_set& tablet_set) {
        sketch.pick(host, shard, tablet_set.tablets().size(), tablet_set.tablet_set_disk_size);
    }

    // A candidate may have been scheduled since it was picked as one: by another scope, which
    // holds another replica of the tablet and erases its own candidates only, or by this scope
    // through another replica while the candidate was parked in the skip list of a drained node.
    // A tablet can be in only one transition at a time.
    bool already_scheduled(const migration_tablet_set& tablets) const {
        return std::ranges::any_of(tablets.tablets(), [&] (const global_tablet_id& t) {
            return _scheduled_tablets.contains(t);
        });
    }

    void mark_as_scheduled(const tablet_migration_info& mig) {
        _scheduled_tablets.insert(mig.tablet);
    }

    void mark_as_scheduled(const migration_plan::migrations_vector& migs) {
        for (auto&& mig : migs) {
            mark_as_scheduled(mig);
        }
    }

    plan_generator make_node_plan(dc_rack_plan_state& state, migration_plan& plan, node_load_map& nodes, host_id host, node_load& node_load) {
        const tablet_metadata& tmeta = _tm->tablets();
        bool shuffle = in_shuffle_mode();

        if (node_load.shard_count <= 1) {
            lblogger.debug("Node {} is balanced", host);
            co_return;
        }

        auto& sketch = *state.load_sketch;

        // Keeps candidate source shards in a heap which yields highest-loaded shard first.
        std::vector<shard_id> src_shards;
        src_shards.reserve(node_load.shard_count);
        for (shard_id shard = 0; shard < node_load.shard_count; shard++) {
            src_shards.push_back(shard);
        }
        std::make_heap(src_shards.begin(), src_shards.end(), node_load.shards_by_load_cmp());

        load_type max_load = 0; // Tracks max load among shards which ran out of candidates.

        while (true) {
            co_await coroutine::maybe_yield();

            if (src_shards.empty()) {
                lblogger.debug("Unable to balance node {}: ran out of candidates, max load: {}, avg load: {}",
                               host, max_load, node_load.avg_load);
                break;
            }

            shard_id src, dst;

            // Post-conditions:
            // 1) src and dst are chosen.
            // 2) src_shards.back() == src.
            if (shuffle) {
                src = src_shards[rand_shard(src_shards.size())];
                std::swap(src_shards.back(), src_shards[src]);
                do {
                    dst = rand_shard(node_load.shard_count);
                } while (src == dst); // There are at least two shards here so this converges.
            } else {
                std::pop_heap(src_shards.begin(), src_shards.end(), node_load.shards_by_load_cmp());
                src = src_shards.back();
                dst = sketch.get_least_loaded_shard(host);
            }

            auto push_back = seastar::defer([&] noexcept {
                // When shuffling, src_shards is not a heap.
                if (!shuffle) {
                    std::push_heap(src_shards.begin(), src_shards.end(), node_load.shards_by_load_cmp());
                }
            });

            auto& src_info = node_load.shards[src];

            // Convergence check

            // When in shuffle mode, exit condition is guaranteed by running out of candidates or by load limit.
            auto node_is_balanced = [&] {
                auto min_load = node_load.shard_load(dst);
                auto max_load = node_load.shard_load(src);
                // We can't compute accurate load without disk capacity, so stop balancing this node
                if (!min_load || !max_load) {
                    return true;
                }
                return is_balanced(*min_load, *max_load);
            };
            if (!shuffle && (src == dst || node_is_balanced())) {
                lblogger.debug("Node {} is balanced", host);
                break;
            }

            if (!src_info.has_candidates()) {
                lblogger.debug("No more candidates on shard {} of {}", src, host);
                if (src_info.dusage) {
                    max_load = std::max(max_load, src_info.dusage->get_load());
                }
                src_shards.pop_back();
                push_back.cancel();
                continue;
            }

            auto candidate = co_await peek_candidate(state, nodes, src_info, tablet_replica{host, src}, tablet_replica{host, dst});
            auto tablets = candidate.tablets;
            auto& tmap = tmeta.get_tablet_map(tablets.table());

            if (!shuffle && (src == dst || !check_intranode_convergence(node_load, src, dst, tablets))) {
                lblogger.debug("Node {} is balanced", host);
                break;
            }

            if (already_scheduled(tablets)) {
                lblogger.debug("Candidate {} skipped because it is already scheduled", tablets);
                state.migrating_candidates++;
                erase_candidates(nodes, tmap, tablets);
                continue;
            }

            if (!emit_migration(state, plan, nodes, tablets, tablet_replica{host, src}, tablet_replica{host, dst})) {
                lblogger.debug("Unable to balance {}: load limit reached", host);
                break;
            }
            co_yield stop_iteration::no;
        }
    }

    bool is_strongly_consistent(table_id table) const {
        return _tm->tablets().get_tablet_map(table).has_raft_info();
    }

    // Strongly consistent tablets don't migrate between the shards of a node yet: the
    // raft server of a tablet replica is identified by its host, so both shards would run
    // it. Dropping them from the candidates keeps them in the shards' load, which the
    // other tablets are balanced around.
    void drop_strongly_consistent_candidates(shard_load& shard) {
        std::erase_if(shard.candidates, [this] (const auto& entry) {
            return is_strongly_consistent(entry.first);
        });
        std::erase_if(shard.candidates_all_tables, [this] (const migration_tablet_set& tablets) {
            return is_strongly_consistent(tablets.table());
        });
    }

    // Changes the candidates of `nodes`, which no later plan looks at.
    //
    // The nodes take turns in random order, because a tablet scheduled on one node is
    // no longer a candidate on the others, so the node planned first would get the pick.
    plan_generator make_intranode_plan(dc_rack_plan_state& state, migration_plan& plan, node_load_map& nodes, const std::unordered_set<host_id>& skip_nodes) {
        std::vector<plan_generator> node_plans;
        for (auto&& [host, node_load] : nodes) {
            if (skip_nodes.contains(host)) {
                lblogger.debug("Skipped balancing of node {}", host);
                continue;
            }

            for (auto& shard : node_load.shards) {
                drop_strongly_consistent_candidates(shard);
            }
            node_plans.push_back(make_node_plan(state, plan, nodes, host, node_load));
        }
        std::ranges::shuffle(node_plans, rand_engine());
        auto turns = take_turns(std::move(node_plans));
        while (co_await turns()) {
            co_yield stop_iteration::no;
        }
    }

    struct skip_info {
        std::unordered_set<host_id> viable_targets;
    };

    // Verifies if moving a given tablet from src_info.id to dst_info.id would not violate
    // replication constraints (no increase in replica co-location on nodes, racks).
    // Returns std::nullopt if it does not and the movement is allowed.
    std::optional<skip_info> check_constraints(dc_rack_plan_state& state, node_load_map& nodes,
                                               const locator::tablet_map& tmap,
                                               node_load& src_info,
                                               node_load& dst_info,
                                               global_tablet_id tablet,
                                               bool need_viable_targets)
    {
        int max_rack_load;
        std::unordered_map<sstring, int> rack_load;

        auto rs = get_rs(tablet.table);
        if (rs == nullptr) {
            // Table was dropped concurrently. Skip this tablet.
            return skip_info{};
        }

        auto get_viable_targets = [&] () {
            std::unordered_set<host_id> viable_targets;

            for (auto&& [id, node] : nodes) {
                if (node.dc() != src_info.dc() || node.drained) {
                    continue;
                }
                if (rs->is_rack_based(state.dc) && node.rack() != src_info.rack()) {
                    continue;
                }
                viable_targets.emplace(id);
            }

            for (auto&& r : tmap.get_tablet_info(tablet.tablet).replicas) {
                viable_targets.erase(r.host);
            }

            if (state.rack || rs->is_rack_based(state.dc)) {
                // If state.rack is set, "nodes" contains only nodes from a single rack, and so does viable_targets.
                // Therefore, rack overload constraints cannot possibly exclude any target.
                // Also, if replication factor is rack based, we only move tablets within the rack, and
                // viable targets belong to the same rack as source, and overload also cannot happen.
                return viable_targets;
            }

            for (auto&& r : tmap.get_tablet_info(tablet.tablet).replicas) {
                auto* node = _tm->get_topology().find_node(r.host);
                if (!node) {
                    on_internal_error(lblogger, format("Node {} not found in topology", r.host));
                }
                if (node->dc() == src_info.dc()) {
                    rack_load[node->rack()] += 1;
                }
            }

            // Drop targets which would increase max rack load.

            max_rack_load = std::max_element(rack_load.begin(), rack_load.end(),
                                                  [] (auto& a, auto& b) { return a.second < b.second; })->second;

            for (auto i = viable_targets.begin(); i != viable_targets.end(); ) {
                auto target = *i;
                auto& t_info = nodes[target];
                auto old_i = i++;
                if (src_info.rack() != t_info.rack()) {
                    auto new_rack_load = rack_load[t_info.rack()] + 1;
                    if (new_rack_load > max_rack_load) {
                        viable_targets.erase(old_i);
                    }
                }
            }

            return viable_targets;
        };

        if (!state.rack && dst_info.rack() != src_info.rack()) {
            auto targets = get_viable_targets();
            if (rs->is_rack_based(state.dc)) {
                lblogger.debug("candidate tablet {} skipped because RF is rack-based and it's in a different rack", tablet);
                state.stats->tablets_skipped_rack++;
                return skip_info{std::move(targets)};
            }
            if (!targets.contains(dst_info.id)) {
                auto new_rack_load = rack_load[dst_info.rack()] + 1;
                lblogger.debug("candidate tablet {} skipped because it would increase load on rack {} to {}, max={}",
                               tablet, dst_info.rack(), new_rack_load, max_rack_load);
                state.stats->tablets_skipped_rack++;
                return skip_info{std::move(targets)};
            }
        }

        for (auto&& r : tmap.get_tablet_info(tablet.tablet).replicas) {
            if (r.host == dst_info.id) {
                state.stats->tablets_skipped_node++;
                lblogger.debug("candidate tablet {} skipped because it has a replica on target node", tablet);
                if (need_viable_targets) {
                    return skip_info{get_viable_targets()};
                }
                return skip_info{};
            }
        }

        return std::nullopt;
    }

    // Verifies if moving a given tablet from src_info.id to dst_info.id would not violate
    // replication constraints (no increase in replica co-location on nodes, racks).
    // Returns std::nullopt if it does not and the movement is allowed.
    //
    // The constraints might not be the same for two sibling tablets that have co-located
    // replicas.
    // Example:
    //  nodes   = {A, B, C, D}
    //  tablet1 = {A, B, C}
    //  tablet2 = {A, B, D}
    //  viable target for {tablet1, B} is D.
    //  viable target for {tablet2, B} is C.
    //
    //  When co-located replicas share a viable target, then a migration can be emitted to
    //  preserve co-location.
    //  To allow decommission when co-located replicas don't share a viable target, a skip
    //  info will be returned for each tablet, even though that means breaking this
    //  co-location. Decommission is higher in priority.
    using skip_info_vector = std::vector<std::pair<skip_info, migration_tablet_set>>;
    std::optional<skip_info_vector>
    check_constraints(dc_rack_plan_state& state, node_load_map& nodes,
                      const locator::tablet_map& tmap,
                      node_load& src_info,
                      node_load& dst_info,
                      migration_tablet_set tablet_set,
                      bool need_viable_targets) {
        std::unordered_map<host_id, unsigned> viable_targets_count;
        std::unordered_map<global_tablet_id, skip_info> skip_info_per_tablet;
        std::unordered_set<host_id> shared_viable_targets;
        const size_t tablet_count = tablet_set.tablets().size();

        for (auto tablet : tablet_set.tablets()) {
            auto skip = check_constraints(state, nodes, tmap, src_info, dst_info, tablet, need_viable_targets);
            if (!skip) {
                continue;
            }
            for (const auto& target : skip->viable_targets) {
                // A viable target is considered shared if all candidates share that same viable target.
                if (++viable_targets_count[target] == tablet_count) {
                    shared_viable_targets.insert(target);
                }
            }
            skip_info_per_tablet.emplace(std::make_pair(tablet, std::move(*skip)));
        }
        if (skip_info_per_tablet.empty()) {
            return std::nullopt;
        }
        if (!shared_viable_targets.empty()) {
            return skip_info_vector{std::make_pair(skip_info{std::move(shared_viable_targets)}, std::move(tablet_set))};
        }

        skip_info_vector skip_infos;
        skip_infos.reserve(skip_info_per_tablet.size());
        for (auto&& [tablet, info] : skip_info_per_tablet) {
            skip_infos.push_back(std::make_pair(std::move(info), migration_tablet_set{std::move(tablet)}));
        }
        return skip_infos;
    }

    // Picks best tablet replica to move and its new destination.
    // The destination host is picked among nodes_by_load_dst, with dst being the preferred destination.
    //
    // If drain_skipped is false, the replica is picked among tablets on src.host,
    // with src.shard as the preferred source shard.
    //
    // If drain_skipped is true, the chosen replica is src_node_info.skipped_candidates.back()
    // and src must match its location.
    //
    // Pre-conditions:
    //
    //   src_node_info.id == src.host
    //   target_info.id == dst.host
    //   src_node_info.shard_by_load.back() == src.shard
    //   nodes_by_load_dst.back().id == dst.host
    //
    //   if drain_skipped == true:
    //     src_node_info.skipped_candidates.back().replica = src
    //
    //   if drain_skipped == false:
    //     src_node_info.shards_by_load
    //
    // Invariants:
    //
    //   nodes_by_load_dst[:-1] is a valid heap
    //   src_node_info.shard_by_load[:-1] is a valid heap
    //
    // Post-conditions:
    //
    //   src_node_info.shard_by_load.back() == result.src.shard
    //   nodes_by_load_dst.back().id == result.dst.host
    //   result.tablet is removed from candidate lists in src_node_info.
    //
    future<migration_candidate> pick_candidate(dc_rack_plan_state& state, node_load_map& nodes,
                                               node_load& src_node_info,
                                               node_load& target_info,
                                               tablet_replica src,
                                               tablet_replica dst,
                                               std::vector<host_id>& nodes_by_load_dst,
                                               bool drain_skipped)
    {
        auto get_candidate = [this, drain_skipped, &state, &nodes, &src_node_info] (tablet_replica src, tablet_replica dst)
                -> future<migration_candidate> {
            if (drain_skipped) {
                auto source_tablets = src_node_info.skipped_candidates.back().tablets;
                auto badness = evaluate_candidate(state, nodes, source_tablets.table(), src, dst, source_tablets.tablet_set_disk_size);
                co_return migration_candidate{source_tablets, src, dst, badness};
            } else {
                auto&& src_shard_info = src_node_info.shards[src.shard];
                co_return co_await peek_candidate(state, nodes, src_shard_info, src, dst);
            }
        };

        migration_candidate min_candidate = co_await get_candidate(src, dst);

        // Given src as the source replica, evaluate all destinations.
        // Updates min_candidate with the best candidate, if better is found.
        auto evaluate_targets = [&] (migration_tablet_set tablets, tablet_replica src, migration_badness src_badness) -> future<> {
            migration_badness min_dst_badness;
            std::optional<host_id> min_dst_host;
            std::vector<host_id> best_hosts;

            // First, find the best target nodes in terms of node badness.
            for (auto& new_target : nodes_by_load_dst) {
                co_await coroutine::maybe_yield();
                auto& new_target_info = nodes[new_target];

                // Skip movements which may harm convergence.
                if (!check_convergence(src_node_info, new_target_info, tablets)) {
                    continue;
                }

                auto badness = evaluate_dst_badness(state, nodes, tablets.table(), tablet_replica{new_target, 0}, tablets.tablet_set_disk_size);
                if (!min_dst_host || badness.dst_node_badness < min_dst_badness.dst_node_badness) {
                    min_dst_badness = badness;
                    min_dst_host = new_target;
                    best_hosts.clear();
                }
                if (badness.dst_node_badness == min_dst_badness.dst_node_badness) {
                    best_hosts.push_back(new_target);
                }
            }

            if (!min_dst_host) {
                lblogger.debug("No viable targets for src node {}", src.host);
                co_return;
            }

            std::optional<tablet_replica> min_dst;

            // Find the best shards on best targets.

            std::vector<tablet_replica> best_dsts;
            for (auto host : best_hosts) {
                for (shard_id new_dst_shard = 0; new_dst_shard < nodes[host].shard_count; new_dst_shard++) {
                    co_await coroutine::maybe_yield();
                    auto new_dst = tablet_replica{host, new_dst_shard};

                    auto badness = evaluate_dst_badness(state, nodes, tablets.table(), new_dst, tablets.tablet_set_disk_size);
                    if (!min_dst || badness < min_dst_badness) {
                        min_dst_badness = badness;
                        min_dst = new_dst;
                        best_dsts.clear();
                    }
                    if (badness.dst_shard_badness == min_dst_badness.dst_shard_badness) {
                        best_dsts.push_back(new_dst);
                    }
                }
                if (min_dst && !min_dst_badness.is_bad()) {
                    break;
                }
            }
            if (best_dsts.size() > 1) {
                min_dst = best_dsts[rand_int() % best_dsts.size()];
            }

            if (!min_dst) {
                on_internal_error(lblogger, fmt::format("No destination shards on {}", best_hosts));
            }

            auto candidate = migration_candidate{
                    tablets, src, *min_dst,
                    migration_badness{src_badness.src_shard_badness,
                                      src_badness.src_node_badness,
                                      min_dst_badness.dst_shard_badness,
                                      min_dst_badness.dst_node_badness}
            };

            lblogger.trace("candidate: {}", candidate);

            if (candidate.badness < min_candidate.badness) {
                min_candidate = candidate;
            }
        };

        if (min_candidate.badness.is_bad() && _use_table_aware_balancing) {
            state.stats->bad_first_candidates++;

            // Consider better alternatives.
            if (drain_skipped) {
                auto tablets = src_node_info.skipped_candidates.back().tablets;
                auto badness = evaluate_src_badness(state, nodes, tablets.table(), src, tablets.tablet_set_disk_size);
                co_await evaluate_targets(tablets, src, badness);
            } else {
                // Find a better candidate.
                // Consider different tables. For each table, first find the best source shard.
                // Then find the best target node. Then find the best shard on the target node.
                for (auto [table, tablet_count] : src_node_info.tablet_count_per_table) {
                    if (tablet_count == 0) {
                        lblogger.trace("No src candidates for table {} on node {}", table, src.host);
                        continue;
                    }

                    migration_badness min_src_badness;
                    std::optional<tablet_replica> min_src;
                    std::optional<migration_tablet_set> min_tablet_set;
                    auto check_candidate = [&] (const tablet_replica& new_src, const migration_tablet_set& tablet_set) {
                        auto badness = evaluate_src_badness(state, nodes, table, new_src, tablet_set.tablet_set_disk_size);
                        if (!min_src || badness < min_src_badness) {
                            min_src_badness = badness;
                            min_src = new_src;
                            min_tablet_set = tablet_set;
                        }
                    };
                    for (auto new_src_shard: src_node_info.shards_by_load) {
                        auto new_src = tablet_replica{src.host, new_src_shard};
                        if (src_node_info.shards[new_src_shard].candidates[table].empty()) {
                            lblogger.trace("No src candidates for table {} on shard {}", table, new_src);
                            continue;
                        }
                        co_await coroutine::maybe_yield();
                        if (_force_capacity_based_balancing) {
                            check_candidate(new_src, *src_node_info.shards[new_src_shard].candidates[table].begin());
                        } else {
                            for (const auto& tablet_set: src_node_info.shards[new_src_shard].candidates[table]) {
                                check_candidate(new_src, tablet_set);
                            }
                        }
                    }

                    if (!min_src) {
                        lblogger.debug("No candidates for table {} on {}", table, src.host);
                        continue;
                    }

                    co_await evaluate_targets(*min_tablet_set, *min_src, min_src_badness);
                    if (!min_candidate.badness.is_bad()) {
                        break;
                    }
                }
            }
        }

        lblogger.trace("best candidate: {}", min_candidate);

        if (drain_skipped) {
            src_node_info.skipped_candidates.pop_back();
        } else {
            erase_candidate(src_node_info.shards[min_candidate.src.shard], min_candidate.tablets);
        }

        // Restore invariants.

        if (min_candidate.dst != dst) {
            lblogger.trace("dst changed.");

            if (min_candidate.dst.host != dst.host) {
                auto i = std::find(nodes_by_load_dst.begin(), nodes_by_load_dst.end(), min_candidate.dst.host);
                std::swap(*i, nodes_by_load_dst.back());

                auto nodes_dst_cmp = [cmp = nodes_by_load_cmp(nodes)] (const host_id& a, const host_id& b) {
                    return cmp(b, a);
                };
                std::make_heap(nodes_by_load_dst.begin(), std::prev(nodes_by_load_dst.end()), nodes_dst_cmp);
            }

            if (min_candidate.src.shard != src.shard) {
                lblogger.trace("src changed.");
                auto i = std::find(src_node_info.shards_by_load.begin(), src_node_info.shards_by_load.end(), min_candidate.src.shard);
                std::swap(src_node_info.shards_by_load.back(), *i);
                std::make_heap(src_node_info.shards_by_load.begin(), std::prev(src_node_info.shards_by_load.end()),
                               src_node_info.shards_by_load_cmp());
            }
        }

        co_return min_candidate;
    }

    future<> log_table_load(node_load_map& nodes, table_id table) {
        load_type total_load = 0;
        size_t shard_count = 0;
        load_type max_shard_load = 0;

        for (auto&& [host, node] : nodes) {
            if (node.drained) {
                continue;
            }
            shard_count += node.shard_count;
            load_type this_node_max_shard_load = 0;
            load_type node_load = 0;
            for (shard_id shard = 0; shard < node.shard_count; shard++) {
                co_await coroutine::maybe_yield();
                load_type load = double(node.shards[shard].tablet_count_per_table[table]) * _target_tablet_size
                        / *node.capacity_per_shard();
                total_load += load;
                node_load += load;
                max_shard_load = std::max(max_shard_load, load);
                this_node_max_shard_load = std::max(this_node_max_shard_load, load);
            }
            node_load /= node.shard_count;
            lblogger.debug("Load on host {} for table {}: total={}, max={}", host, table, node_load, this_node_max_shard_load);
        }
        auto avg_load = double(total_load) / shard_count;
        auto overcommit = max_shard_load / avg_load;
        lblogger.debug("Table {} shard overcommit: {}", table, overcommit);
    }

    plan_generator make_internode_plan(dc_rack_plan_state& state, migration_plan& plan, node_load_map& nodes,
                                            const std::unordered_set<host_id>& nodes_to_drain,
                                            host_id target) {
        size_t planned = 0; // Migration groups and drain failures added to the plan so far.

        // Prepare candidate nodes and shards for heap-based balancing.

        // Any given node is either in nodes_by_load or nodes_by_load_dst, but not both.
        // This means that either of the heap needs to be updated when the node's load changes, not both.

        // heap which tracks most-loaded nodes in terms of avg_load.
        // It is used to find source tablet candidates.
        std::vector<host_id> nodes_by_load;
        nodes_by_load.reserve(nodes.size());

        // heap which tracks least-loaded nodes in terms of avg_load.
        // Used to find candidates for target nodes.
        std::vector<host_id> nodes_by_load_dst;
        nodes_by_load_dst.reserve(nodes.size());

        auto nodes_cmp = nodes_by_load_cmp(nodes);
        auto nodes_dst_cmp = [&] (const host_id& a, const host_id& b) {
            return nodes_cmp(b, a);
        };

        for (auto&& [host, node_load] : nodes) {
            if (lblogger.is_enabled(seastar::log_level::debug)) {
                shard_id shard = 0;
                for (auto&& shard_load : node_load.shards) {
                    lblogger.debug("shard {}: load: {}, tablets: {}, candidates: {}, tables: {}", tablet_replica {host, shard},
                                   node_load.shard_load(shard), shard_load.tablet_count,
                                   shard_load.candidate_count(), shard_load.tablet_count_per_table);
                    shard++;
                }
            }

            if (host != target && (nodes_to_drain.empty() || node_load.drained)) {
                nodes_by_load.push_back(host);
                std::make_heap(node_load.shards_by_load.begin(), node_load.shards_by_load.end(),
                               node_load.shards_by_load_cmp());
            } else {
                nodes_by_load_dst.push_back(host);
            }
        }

        std::make_heap(nodes_by_load.begin(), nodes_by_load.end(), nodes_cmp);
        std::make_heap(nodes_by_load_dst.begin(), nodes_by_load_dst.end(), nodes_dst_cmp);

        const tablet_metadata& tmeta = _tm->tablets();
        const locator::topology& topo = _tm->get_topology();
        load_type max_off_candidate_load = 0; // max load among nodes which ran out of candidates.
        auto batch_size = nodes[target].shard_count;
        const size_t max_skipped_migrations = nodes[target].shards.size() * 2;
        size_t skipped_migrations = 0;
        // Migrations which were not included in the plan, but whose load was moved as if they were.
        struct skipped_migration {
            tablet_replica src;
            tablet_replica dst;
            migration_tablet_set tablets;
        };
        std::vector<skipped_migration> skipped;
        auto shuffle = in_shuffle_mode();
        while (planned < batch_size) {
            co_await coroutine::maybe_yield();

            if (nodes_by_load.empty()) {
                lblogger.debug("No more candidate nodes");
                state.stats->stop_no_candidates++;
                break;
            }

            // Pick source node.

            std::pop_heap(nodes_by_load.begin(), nodes_by_load.end(), nodes_cmp);
            auto src_host = nodes_by_load.back();
            auto& src_node_info = nodes[src_host];

            bool drain_skipped = src_node_info.shards_by_load.empty() && src_node_info.drained
                    && !src_node_info.skipped_candidates.empty();

            lblogger.debug("source node: {}, avg_load={:.2f}, skipped={}, drain_skipped={}", src_host,
                           src_node_info.avg_load, src_node_info.skipped_candidates.size(), drain_skipped);

            if (src_node_info.shards_by_load.empty() && !drain_skipped) {
                lblogger.debug("candidate node {} ran out of candidate shards with {} tablets remaining",
                               src_host, src_node_info.tablet_count);
                max_off_candidate_load = std::max(max_off_candidate_load, src_node_info.avg_load);
                nodes_by_load.pop_back();
                continue;
            }

            auto push_back_node_candidate = seastar::defer([&] noexcept {
                std::push_heap(nodes_by_load.begin(), nodes_by_load.end(), nodes_cmp);
            });

            tablet_replica src;

            auto push_back_shard_candidate = seastar::defer([&] noexcept {
                std::push_heap(src_node_info.shards_by_load.begin(), src_node_info.shards_by_load.end(), src_node_info.shards_by_load_cmp());
            });

            if (drain_skipped) {
                push_back_shard_candidate.cancel();
                auto& candidate = src_node_info.skipped_candidates.back();
                src = candidate.replica;
                lblogger.debug("Skipped candidate: tablet={}, replica={}, targets={}", candidate.tablets, src, candidate.viable_targets);

                // When draining, need to narrow down targets to viable targets before choosing the best target.
                nodes_by_load_dst.clear();
                for (auto&& h : candidate.viable_targets) {
                    nodes_by_load_dst.push_back(h);
                }
                std::make_heap(nodes_by_load_dst.begin(), nodes_by_load_dst.end(), nodes_dst_cmp);
            } else {
                // Pick best source shard.

                std::pop_heap(src_node_info.shards_by_load.begin(), src_node_info.shards_by_load.end(),
                              src_node_info.shards_by_load_cmp());
                auto src_shard = src_node_info.shards_by_load.back();
                src = tablet_replica {src_host, src_shard};
                auto&& src_shard_info = src_node_info.shards[src_shard];
                if (!src_shard_info.has_candidates()) {
                    lblogger.debug("shard {} ran out of candidates with {} tablets remaining.", src,
                                   src_shard_info.tablet_count);
                    src_node_info.shards_by_load.pop_back();
                    push_back_shard_candidate.cancel();
                    if (src_node_info.shards_by_load.empty()) {
                        lblogger.debug("candidate node {} ran out of candidate shards with {} tablets remaining, {} skipped.",
                                       src_host, src_node_info.tablet_count, src_node_info.skipped_candidates.size());
                    }
                    continue;
                }
            }

            // Pick best target node.

            if (nodes_by_load_dst.empty()) {
                lblogger.debug("No more target nodes");
                state.stats->stop_no_candidates++;
                break;
            }

            std::pop_heap(nodes_by_load_dst.begin(), nodes_by_load_dst.end(), nodes_dst_cmp);
            target = nodes_by_load_dst.back();
            auto& target_info = nodes[target];
            auto push_back_target_node = seastar::defer([&] noexcept {
                std::push_heap(nodes_by_load_dst.begin(), nodes_by_load_dst.end(), nodes_dst_cmp);
            });

            lblogger.debug("target node: {}, avg_load={}", target, target_info.avg_load);

            // Check convergence conditions.

            // When draining nodes, disable convergence checks so that all tablets are migrated away.
            bool can_check_convergence = !shuffle && nodes_to_drain.empty();
            if (can_check_convergence) {
                // Check if all nodes reached the same avg_load. There are three sets of nodes: target, candidates (nodes_by_load)
                // and off-candidates (removed from nodes_by_load). At any time, the avg_load for target is not greater than
                // that of any candidate, and avg_load of any candidate is not greater than that of any in the off-candidates set.
                // This is ensured by the fact that we remove candidates in the order of avg_load from the heap, and
                // because we prevent load inversion between candidate and target in the next check.
                // So the max avg_load of candidates is that of the current src_node_info, and max avg_load of off-candidates
                // is tracked in max_off_candidate_load. If max_off_candidate_load is equal to target's avg_load,
                // it means that all nodes have equal avg_load. We take the maximum with the current candidate in src_node_info
                // to handle the case of off-candidates being empty. In that case, max_off_candidate_load is 0.
                const load_type max_load = std::max(max_off_candidate_load, src_node_info.avg_load);
                if (is_balanced(target_info.avg_load, max_load)) {
                    lblogger.debug("Balance achieved.");
                    state.stats->stop_balance++;
                    break;
                }
            }

            // Pick best target shard.

            auto dst = global_shard_id {target, state.load_sketch->get_least_loaded_shard(target)};
            lblogger.trace("target shard: {}, tablets={}, load={}", dst.shard,
                           target_info.shards[dst.shard].tablet_count,
                           target_info.shard_load(dst.shard));

            if (lblogger.is_enabled(seastar::log_level::trace)) {
                shard_id shard = 0;
                for (auto&& shard_load : target_info.shards) {
                    lblogger.trace("shard {}: load: {}, tablets: {}, candidates: {}, tables: {}", tablet_replica{dst.host, shard},
                                   target_info.shard_load(shard), shard_load.tablet_count,
                                   shard_load.candidate_count(), shard_load.tablet_count_per_table);
                    shard++;
                }
            }

            // Pick tablet movement.

            // May choose a different source shard than src.shard or different destination host/shard than dst.
            auto candidate = co_await pick_candidate(state, nodes, src_node_info, target_info, src, dst, nodes_by_load_dst,
                                                     drain_skipped);
            auto source_tablets = candidate.tablets;
            src = candidate.src;
            dst = candidate.dst;

            auto& tmap = tmeta.get_tablet_map(source_tablets.table());
            if (can_check_convergence && !check_convergence(src_node_info, target_info, source_tablets)) {
                lblogger.debug("No more candidates. Load would be inverted.");
                state.stats->stop_load_inversion++;
                break;
            }

            if (already_scheduled(source_tablets)) {
                lblogger.debug("Candidate {} skipped because it is already scheduled", source_tablets);
                state.migrating_candidates++;
                erase_candidates(nodes, tmap, source_tablets);
                continue;
            }

            // Check replication strategy constraints.

            // When drain_skipped is true, we already picked movement to a viable target.
            if (!drain_skipped) {
                auto process_skip_info = [&] (migration_tablet_set tablets, skip_info skip) {
                    if (src_node_info.drained && skip.viable_targets.empty()) {
                        auto tablet = tablets.tablets().front();
                        auto replicas = tmap.get_tablet_info(tablet.tablet).replicas;
                        auto reason = fmt::format("Unable to find new replica for tablet {} on {} when draining {}. Consider adding new nodes or reducing replication factor. (nodes {}, replicas {})",
                                    tablet, src, nodes_to_drain, nodes_by_load_dst, replicas);
                        lblogger.warn("{}", reason);
                        plan.add(drain_failure(src_node_info.id, reason));
                        planned++;
                        return;
                    }
                    lblogger.debug("Adding replica {} of candidate {} to skipped list with the viable targets {}", src, candidate, skip.viable_targets);
                    src_node_info.skipped_candidates.emplace_back(src, tablets, std::move(skip.viable_targets));
                };

                auto skip = check_constraints(state, nodes, tmap, src_node_info, nodes[dst.host], source_tablets, src_node_info.drained);
                if (skip) {
                    for (auto&& [skip_info, tablets] : *skip) {
                        process_skip_info(tablets, skip_info);
                    }
                    if (!plan.drain_failures().empty()) {
                        break;
                    }
                    continue;
                }
            }
            if (candidate.badness.is_bad()) {
                state.stats->bad_migrations++;
            }

            if (drain_skipped) {
                state.stats->migrations_from_skiplist++;
            }

            if (src_node_info.req && *src_node_info.req == topology_request::leave && src_node_info.excluded) {
                plan.add(drain_failure(src_node_info.id, "Node was marked as excluded"));
                planned++;
                break;
            }

            tablet_transition_kind kind = (src_node_info.state() == locator::node::state::being_removed
                                           || src_node_info.state() == locator::node::state::left
                                           || (src_node_info.req && *src_node_info.req == topology_request::remove))
                       ? locator::choose_rebuild_transition_kind(_db.features()) : tablet_transition_kind::migration;
            auto mig = get_migration_info(source_tablets, kind, src, dst);
            auto mig_streaming_info = get_migration_streaming_infos(topo, tmap, mig);

            pick(*state.load_sketch, dst.host, dst.shard, source_tablets);

            bool produced = false;
            if (can_accept_load(mig_streaming_info)) {
                apply_load(mig_streaming_info);
                lblogger.debug("Adding migration: {} size: {}", mig, source_tablets.tablet_set_disk_size);
                state.stats->migrations_produced++;
                mark_as_scheduled(mig);
                planned++;
                plan.add(std::move(mig));
                produced = true;

                if (kind == tablet_transition_kind::rebuild || kind == tablet_transition_kind::rebuild_v2) {
                    ++state.stats->rebuilds_produced;
                }
            } else {
                // Shards are overloaded with streaming. Do not include the migration in the plan, but
                // continue as if it was in the hope that we will find a migration which can be executed without
                // violating the load. Next make_plan() invocation will notice that the migration was not executed.
                // We should not just stop here because that can lead to underutilization of the cluster.
                // Just because the next migration is blocked doesn't mean we could not proceed with migrations
                // for other shards which are produced by the planner subsequently.
                skipped_migrations++;
                state.stats->migrations_skipped++;
                if (skipped_migrations >= max_skipped_migrations) {
                    lblogger.debug("Too many migrations skipped, aborting balancing");
                    state.stats->stop_skip_limit++;
                    unload(*state.load_sketch, dst.host, dst.shard, source_tablets);
                    break;
                }
                skipped.push_back({src, dst, source_tablets});
            }

            erase_candidates(nodes, tmap, source_tablets);

            update_node_load_on_migration(nodes, src, dst, source_tablets);
            if (src_node_info.tablet_count == 0) {
                push_back_node_candidate.cancel();
                nodes_by_load.pop_back();
            }

            if (lblogger.is_enabled(seastar::log_level::debug)) {
                co_await log_table_load(nodes, source_tablets.table());
            }

            if (produced) {
                co_yield stop_iteration::no;
            }
        }

        // Undo the load changes of the skipped migrations, so that the plans made after this one,
        // like the intra-node plan, see the true load of each shard. Otherwise a shard which had
        // no streaming capacity for a migration would look less loaded by that migration's tablets,
        // and the intra-node plan could move other tablets to it although it is not less loaded.
        for (auto& s : skipped) {
            update_node_load_on_migration(nodes, s.dst, s.src, s.tablets);
            unload(*state.load_sketch, s.dst.host, s.dst.shard, s.tablets);
        }

        if (planned == batch_size) {
            state.stats->stop_batch_size++;
        }

        if (planned == 0) {
            // Due to replica collocation constraints, it may not be possible to balance the cluster evenly.
            // For example, if nodes have different number of shards. Nodes which have more shards will be
            // replicas for more tablets which rules out more candidates on other nodes with a higher per-shard load.
            //
            // Example:
            //
            //   node1: 1 shard
            //   node2: 1 shard
            //   node3: 7 shard
            //
            // If there are 7 tablets and RF=3, each node must have 1 tablet replica.
            // So node3 will have average load of 1, and node1 and node2 will have
            // average shard load of 7.

            // Show when this is the final plan with no active migrations left to execute,
            // otherwise it may just be a temporary situation due to lack of candidates.
            // The same holds when migrations were skipped: there are valid migrations, they just
            // have no streaming capacity now, which may be taken by other plans made in this round.
            if (state.migrating_candidates == 0 && skipped_migrations == 0) {
                lblogger.info("Not possible to achieve balance in {}", state.location);
                print_node_stats(nodes, only_active::no);
            }
        }
    }

    class sibling_tablets_replicas_processor {
        const tablet_desc _t1;
        const std::optional<tablet_desc> _t2;
        tablet_replica_set _t1_replicas;
        tablet_replica_set _t2_replicas;
        tablet_replica_set::iterator _current_t1;
        tablet_replica_set::iterator _current_t2;
    public:
        sibling_tablets_replicas_processor(const tablet_desc t1, const std::optional<tablet_desc> t2,
                                           tablet_replica_set t1_replicas, tablet_replica_set t2_replicas)
            : _t1(std::move(t1))
            , _t2(std::move(t2))
            , _t1_replicas(std::move(t1_replicas))
            , _t2_replicas(std::move(t2_replicas))
            , _current_t1(_t1_replicas.begin())
            , _current_t2(_t2_replicas.begin()) {
        }

        using tablet_ids = utils::small_vector<tablet_id, 2>;

        // Produces the next replica from sets of sibling tablets. If a given replica has
        // the sibling tablets co-located in it, the ids of both tablets will be returned
        // for that replica.
        // Given replica sets of sibling tablets:
        //  t1 {A, B, C},
        //  t2 {A, C, D},
        // it will yield
        //  {A, {t1, t2}}, {B, {t1}}, {C, {t1, t2}}, {D, {t2}}
        // Invariant: if return value is engaged, size of tablet_ids will be 1 or 2.
        std::optional<std::pair<tablet_replica, tablet_ids>> next_replica() {
            if (_current_t1 == _t1_replicas.end() && _current_t2 == _t2_replicas.end()) {
                return std::nullopt;
            }
            if (_current_t1 == _t1_replicas.end()) {
                return std::make_pair(*_current_t2++, tablet_ids{_t2->tid});
            }
            if (_current_t2 == _t2_replicas.end()) {
                return std::make_pair(*_current_t1++, tablet_ids{_t1.tid});
            }
            // Detect co-located replicas of sibling tablets.
            if (*_current_t1 == *_current_t2) {
                _current_t1++;
                return std::make_pair(*_current_t2++, tablet_ids{_t1.tid, _t2->tid});
            }
            if (*_current_t1 < *_current_t2) {
                return std::make_pair(*_current_t1++, tablet_ids{_t1.tid});
            }
            return std::make_pair(*_current_t2++, tablet_ids{_t2->tid});
        }
    };

    using only_active = bool_class<struct only_active_tag>;

    void print_node_stats(node_load_map& nodes, only_active only_active_) {
        for (auto&& [host, load] : nodes) {
            size_t read = 0;
            size_t write = 0;
            for (shard_id shard = 0; shard < load.shard_count; shard++) {
                auto shard_load = streaming_load(tablet_replica{host, shard});
                read += shard_load.read_load;
                write += shard_load.write_load;
            }
            auto level = !only_active_ || (read + write) > 0 ? seastar::log_level::info : seastar::log_level::debug;
            lblogger.log(level, "Node {}: {}/{} load={:.6f} tablets={} shards={} tablets/shard={:.3f} state={} cap={}"
                                " rd={} wr={}",
                         host, load.dc(), load.rack(), load.avg_load, load.tablet_count, load.shard_count,
                         load.tablets_per_shard(), load.state(), load.dusage->capacity, read, write);
        }
    }

    // check_constraints() for a rack scope, without its stats and logs: the engine calls it
    // for every candidate it grades. In a rack, only a replica on dst excludes dst.
    bool satisfies_constraints(const tablet_map& tmap, host_id dst, global_tablet_id tablet) {
        if (get_rs(tablet.table) == nullptr) {
            return false;
        }
        const auto& replicas = tmap.get_tablet_info(tablet.tablet).replicas;
        return std::ranges::none_of(replicas, [&] (const tablet_replica& r) { return r.host == dst; });
    }

    // The migration of `tablets` from src to dst, between nodes or between the shards of one.
    static migration_vector migration_of(const migration_tablet_set& tablets, tablet_replica src, tablet_replica dst) {
        auto kind = src.host == dst.host ? tablet_transition_kind::intranode_migration : tablet_transition_kind::migration;
        return get_migration_info(tablets, kind, src, dst);
    }

    // Adds the migration of `tablets` from src to dst to the plan, if the streaming limits
    // allow it, and updates the loads.
    bool emit_migration(dc_rack_plan_state& state, migration_plan& plan, node_load_map& nodes,
                        const migration_tablet_set& tablets, tablet_replica src, tablet_replica dst) {
        const bool intranode = src.host == dst.host;
        auto mig = migration_of(tablets, src, dst);
        const auto& tmap = _tm->tablets().get_tablet_map(tablets.table());
        auto mig_streaming_info = get_migration_streaming_infos(_tm->get_topology(), tmap, mig);
        if (!can_accept_load(mig_streaming_info)) {
            state.stats->migrations_skipped++;
            return false;
        }
        apply_load(mig_streaming_info);
        lblogger.debug("Adding migration: {} size: {}", mig, tablets.tablet_set_disk_size);
        state.stats->migrations_produced++;
        if (intranode) {
            state.stats->intranode_migrations_produced++;
        }
        mark_as_scheduled(mig);
        erase_candidates(nodes, tmap, tablets);
        if (intranode) {
            update_node_load_on_migration(nodes[src.host], src.host, src.shard, dst.shard, tablets);
        } else {
            update_node_load_on_migration(nodes, src, dst, tablets);
        }
        // The load sketch floors tablet sizes at _minimal_tablet_size, also in an engine scope.
        auto sketch_tablets = tablets;
        if (state.minimal_tablet_size != _minimal_tablet_size) {
            sketch_tablets.tablet_set_disk_size = 0;
            for (auto tablet : tablets.tablets()) {
                sketch_tablets.tablet_set_disk_size += get_tablet_group_size(tmap, tablet.table, tablet.tablet, src.host, _minimal_tablet_size);
            }
        }
        pick(*state.load_sketch, dst.host, dst.shard, sketch_tablets);
        unload(*state.load_sketch, src.host, src.shard, sketch_tablets);
        plan.add(std::move(mig));
        return true;
    }

    // Plans the inter-node and intra-node migrations of one rack with the pressure engine.
    plan_generator make_engine_plan(dc_rack_plan_state& state, migration_plan& plan, node_load_map& nodes) {
        if (!state.rack) {
            on_internal_error(lblogger, format("The pressure engine planning {}, which is not a rack scope", state.location));
        }
        const tablet_metadata& tmeta = _tm->tablets();

        utils::chunked_vector<migration_tablet_set> handles;
        std::vector<sblb::node_input> input;
        input.reserve(nodes.size());
        for (auto& [host, node] : nodes) {
            if (node.drained || !node.dusage) {
                continue;
            }
            sblb::node_input ni{.id = host, .capacity = node.dusage->capacity, .used = node.dusage->used};
            // The effective capacity leaves out the disk space of other files, such as the
            // commitlog, which the critical utilization counts. When it is forced to the raw
            // capacity, it hides them. When data_file_capacity sets it, the other files count as
            // the raw capacity less the configured one, whatever they take. Either way only the
            // node's own report tells that its disk is above the critical utilization.
            if (_table_load_stats) {
                if (auto it = _table_load_stats->capacity.find(host); it != _table_load_stats->capacity.end()) {
                    ni.other_used = it->second > ni.capacity ? it->second - ni.capacity : 0;
                }
                if (auto it = _table_load_stats->critical_disk_utilization.find(host); it != _table_load_stats->critical_disk_utilization.end()) {
                    ni.critical = it->second;
                }
            }
            // Migrations in flight whose bytes the node loads and the other files miss, see
            // add_leaving().
            if (auto it = state.leaving.find(host); it != state.leaving.end()) {
                ni.sending = it->second;
            }
            ni.shards.reserve(node.shards.size());
            for (shard_id shard = 0; shard < node.shards.size(); shard++) {
                const auto& sl = node.shards[shard];
                const auto streaming = streaming_load(tablet_replica{host, shard});
                sblb::shard_input si{
                    .used = sl.dusage ? sl.dusage->used : 0,
                    .tablet_count = sl.tablet_count,
                    .streaming_read_load = streaming.read_load,
                    .streaming_write_load = streaming.write_load,
                };
                for (const auto& [table, count] : sl.tablet_count_per_table) {
                    if (count) {
                        si.tablet_count_per_table.emplace_back(table, count);
                    }
                }
                for (const auto& [table, sets] : sl.candidates) {
                    // Strongly consistent tablets may not change shard, as in make_intranode_plan().
                    sblb::table_candidates tc{.table = table, .no_intranode_moves = is_strongly_consistent(table)};
                    tc.candidates.reserve(sets.size());
                    for (const auto& ts : sets) {
                        co_await coroutine::maybe_yield();
                        // Already scheduled through another replica. It still counts in the shard's load.
                        if (already_scheduled(ts)) {
                            continue;
                        }
                        auto tablets = ts.tablets();
                        tc.candidates.push_back(sblb::candidate{
                            .handle = uint32_t(handles.size()),
                            .size = ts.tablet_set_disk_size,
                            .count = uint32_t(tablets.size()),
                            .tablets = std::move(tablets),
                        });
                        handles.push_back(ts);
                    }
                    si.candidates.push_back(std::move(tc));
                }
                ni.shards.push_back(std::move(si));
            }
            input.push_back(std::move(ni));
            co_await coroutine::maybe_yield();
        }

        auto cfg = *_engine_cfg;
        cfg.max_read_streaming_load = max_read_streaming_load;
        cfg.max_write_streaming_load = max_write_streaming_load;

        auto constraints = [&] (uint32_t handle, tablet_replica src, tablet_replica dst) {
            const auto& ts = handles[handle];
            const auto& tmap = tmeta.get_tablet_map(ts.table());
            return std::ranges::all_of(ts.tablets(), [&] (global_tablet_id tablet) {
                return satisfies_constraints(tmap, dst.host, tablet);
            });
        };

        // The state is kept alive here, because the map may be cleared while the engine runs.
        auto& state_ptr = (*_engine_state)[state.location];
        if (!state_ptr) {
            state_ptr = make_lw_shared<sblb::persistent_state>();
        }
        auto engine_state = state_ptr;
        auto moves = co_await sblb::make_plan(cfg, *engine_state, std::move(input), constraints);
        state.stats->engine_plans++;

        // The engine accepted the moves together, and half of a swap alone may be
        // unacceptable, so add all of them in one turn, or none if the streaming limits,
        // which the engine also applies, do not take them all.
        auto saved_load = _streaming_load;
        const bool fit = std::ranges::all_of(moves, [&] (const sblb::planned_move& m) {
            const auto& ts = handles[m.handle];
            auto infos = get_migration_streaming_infos(_tm->get_topology(), tmeta.get_tablet_map(ts.table()), migration_of(ts, m.src, m.dst));
            if (!can_accept_load(infos)) {
                return false;
            }
            apply_load(infos);
            return true;
        });
        _streaming_load = std::move(saved_load);
        if (!fit) {
            lblogger.warn("Engine plan of {} migrations in {} rejected by the streaming limits", moves.size(), state.location);
        }
        if (!fit || moves.empty()) {
            state.stats->stop_balance++;
            co_return;
        }
        for (const auto& m : moves) {
            emit_migration(state, plan, nodes, handles[m.handle], m.src, m.dst);
        }
        co_yield stop_iteration::no;
    }

    // Makes the plan for one DC or DC/rack and writes it into plan.
    plan_generator make_plan(migration_plan& plan, dc_name dc, std::optional<sstring> rack, std::vector<rf_change_action> rf_change_actions) {
        if (utils::get_local_injector().enter("tablet_migration_bypass")) {
            co_return;
        }

        dc_rack_plan_state state{
            .dc = dc,
            .rack = rack,
            .location = fmt::format("{}{}", dc, rack ? fmt::format("/{}", *rack) : ""),
            .stats = _stats.for_dc(dc),
        };
        state.load_sketch = make_load_sketch();
        co_await state.load_sketch->populate_dc(dc);

        auto node_filter = [&] (const locator::node& node) {
            return node.dc_rack().dc == dc && (!rack || node.dc_rack().rack == *rack);
        };

        // Causes load balancer to move some tablet even though load is balanced.
        auto shuffle = in_shuffle_mode();

        state.stats->calls++;
        lblogger.debug("Examining DC {} rack {} (shuffle={}, balancing={}, tablets_per_shard_goal={}, force_capacity_based_balancing={})",
                dc, rack, shuffle, _tm->tablets().balancing_enabled(), _tablets_per_shard_goal, _force_capacity_based_balancing);

        const locator::topology& topo = _tm->get_topology();

        // Select subset of nodes to balance.

        node_load_map nodes;
        std::unordered_set<host_id> nodes_to_drain;

        _tm->for_each_token_owner([&] (const locator::node& node) {
            if (!node_filter(node)) {
                return;
            }

            auto drain_node = [&] (topology_request req) {
                lblogger.info("Will drain node {} ({}) from DC {} due to {} request", node.host_id(), node.get_state(), dc, req);
                ensure_node(nodes, node.host_id());
                nodes_to_drain.emplace(node.host_id());
                auto& n = nodes[node.host_id()];
                n.req = req;
                n.drained = true;
            };

            auto req = _topology ? _topology->get_request(raft::server_id(node.host_id().uuid())) : std::nullopt;

            if (node.get_state() == locator::node::state::being_decommissioned) {
                drain_node(topology_request::leave);
            } else if (node.get_state() == locator::node::state::being_removed) {
                drain_node(topology_request::remove);
            } else if (req && (*req == topology_request::leave || *req == topology_request::remove)) {
                drain_node(*req);
            } else if (node.get_state() == locator::node::state::normal) {
                if (node.is_excluded()) {
                    // Excluded nodes should not be chosen as targets for migration.
                    lblogger.debug("Ignoring excluded node {}: state={}", node.host_id(), node.get_state());
                } else {
                    ensure_node(nodes, node.host_id());
                }
            }
        });

        // Apply skiplist only when not draining.
        // It's unsafe to move tablets to non-skip nodes as this can lead to node overload.
        if (nodes_to_drain.empty()) {
            for (auto host_to_skip : _skiplist) {
                if (auto handle = nodes.extract(host_to_skip)) {
                    auto& node = handle.mapped();
                    lblogger.debug("Ignoring dead node {}: state={}", node.id, node.node->get_state());
                }
            }
        }

        // Compute tablet load on nodes.

        for (auto&& [table, tables] : _tm->tablets().all_table_groups()) {
            if (is_migrating_table(table)) {
                continue;
            }
            const auto& tmap = _tm->tablets().get_tablet_map(table);

            co_await tmap.for_each_tablet([&, table = table] (tablet_id tid, const tablet_info& ti) -> future<> {
                auto trinfo = tmap.get_tablet_transition_info(tid);

                // Check if any replica is on a node which has left.
                // When node is replaced we don't rebuild as part of topology request.
                for (auto&& r : ti.replicas) {
                    auto* node = topo.find_node(r.host);
                    if (!node) {
                        on_internal_error(lblogger, format("Replica {} of tablet {} not found in topology",
                                                           r, global_tablet_id{table, tid}));
                    }
                    if (node->left() && node_filter(*node)) {
                        ensure_node(nodes, r.host);
                        nodes_to_drain.insert(r.host);
                        nodes[r.host].drained = true;
                    }
                }

                // We reflect migrations in the load as if they already happened,
                // optimistically assuming that they will succeed.
                for (auto&& replica : get_replicas_for_tablet_load(ti, trinfo)) {
                    if (nodes.contains(replica.host)) {
                        nodes[replica.host].tablet_count += 1;
                        // This invariant is assumed later.
                        if (replica.shard >= nodes[replica.host].shard_count) {
                            auto gtid = global_tablet_id{table, tid};
                            on_internal_error(lblogger, format("Tablet {} replica {} targets non-existent shard", gtid, replica));
                        }
                    }
                }

                return make_ready_future<>();
            });
        }

        // Detect finished drain.

        for (auto i = nodes_to_drain.begin(); i != nodes_to_drain.end();) {
            if (nodes[*i].tablet_count == 0) {
                lblogger.info("Node {} is already drained, ignoring", *i);
                nodes.erase(*i);
                i = nodes_to_drain.erase(i);
            } else {
                ++i;
            }
        }

        // If we don't have nodes to drain, remove nodes which don't have complete tablet sizes
        if (nodes_to_drain.empty()) {
            std::optional<host_id> incomplete_host;
            size_t incomplete_count = 0;

            for (auto nodes_i = nodes.begin(); nodes_i != nodes.end();) {
                host_id host = nodes_i->first;
                if (!state.load_sketch->has_complete_data(host)) {
                    incomplete_host.emplace(host);
                    incomplete_count++;
                    nodes_i = nodes.erase(nodes_i);
                } else {
                    ++nodes_i;
                }
            }

            if (incomplete_host) {
                lblogger.info("Ignoring {} node(s) with incomplete tablet stats, e.g. {}", incomplete_count, *incomplete_host);
            }
        }

        plan.set_has_nodes_to_drain(!nodes_to_drain.empty());

        // Invariant: node.dusage || node.drained
        for (auto& [host, node] : nodes) {
            if (node.drained) {
                continue;
            }
            if (!node.dusage) {
                lblogger.info("Cannot balance because capacity of node {} (or more) is unknown", host);
                co_return;
            }
        }

        // Only excluded nodes are allowed to have incomplete tablet stats
        for (auto& [host, node] : nodes) {
            if (!state.load_sketch->has_complete_data(host)) {
                if (node.drained && node.node->is_excluded()) {
                    state.load_sketch->ignore_incomplete_data(host);
                } else {
                    lblogger.info("Cannot balance because node {} (or more) has incomplete tablet stats", host);
                    co_return;
                }
            }
        }

        // Check if we have destination nodes
        const bool has_dest_nodes = std::ranges::any_of(std::views::values(nodes), [&] (const auto& load) {
            return !load.drained;
        });
        if (!has_dest_nodes) {
            for (auto host : nodes_to_drain) {
                plan.add(drain_failure(host, format("No candidate nodes in {} to drain {}."
                                                    " Consider adding new nodes or reducing replication factor.", state.location, host)));
            }
            lblogger.debug("No candidate nodes");
            state.stats->stop_no_candidates++;
        }

        // We want to saturate the target node so we migrate several tablets in parallel, one for each shard
        // on the target node. This assumes that the target node is well-balanced and that tablet migrations
        // complete at the same time. Both assumptions are not generally true in practice, which we currently ignore.
        // But they will be true typically, because we fill shards starting from least-loaded shards,
        // so we naturally strive towards balance between shards.
        //
        // If target node is not balanced across shards, we will overload some shards. Streaming concurrency
        // will suffer because more loaded shards will not participate, which will under-utilize the node.
        // FIXME: To handle the above, we should rebalance the target node before migrating tablets from other nodes.

        // The engine plans rack scopes without drains or shuffle mode, with table-aware,
        // byte-based balancing and reported tablet sizes. Other cases use the size-based planner.
        const bool use_engine = _engine_cfg && _engine_state && state.rack && nodes_to_drain.empty() && !shuffle
                && _use_table_aware_balancing && !_force_capacity_based_balancing && _db.features().tablet_load_stats_v2;
        // The engine balances tablet counts directly, so it takes the reported sizes. The floor
        // of the size-based planner would make empty tablets look like data.
        state.minimal_tablet_size = use_engine ? 0 : _minimal_tablet_size;

        // Compute per-shard load and candidate tablets.

        for (auto&& [table, tables] : _tm->tablets().all_table_groups()) {
            if (is_migrating_table(table)) {
                continue;
            }
            const auto& tmap = _tm->tablets().get_tablet_map(table);
            uint64_t total_tablet_count = 0;
            uint64_t total_tablet_sizes = 0;

            auto get_replicas = [this] (std::optional<tablet_desc> t) -> tablet_replica_set {
                return t ? sorted_replicas_for_tablet_load(*t->info, t->transition) : tablet_replica_set{};
            };
            auto migrating = [&] (std::optional<tablet_desc> t) {
                return t && (bool(t->transition) || _scheduled_tablets.contains(global_tablet_id{table, t->tid}));
            };

            // If a table is undergoing merge, co-located replicas of sibling tablets will be treated as a single migration candidate,
            // even though each tablet replica will be migrated independently. Next invocation of load balancer is able to exclude both
            // sibling if either haven't finished migration yet. That's to prevent load balancer from incorrectly considering that
            // they're not co-located if only one of them completed migration.
            co_await tmap.for_each_sibling_tablets([&, table = table] (tablet_desc t1, std::optional<tablet_desc> t2) -> future<> {
                if (use_engine) {
                    for (const auto& t : {std::optional<tablet_desc>(t1), t2}) {
                        if (t && t->transition) {
                            add_leaving(state, tmap, table, *t);
                        }
                    }
                }
                auto t1_replicas = get_replicas(t1);
                // If t2 is disengaged, when tablet_count == 1, t2_replicas is empty and so will have no effect
                // when adding t1 replicas as candidates.
                auto t2_replicas = get_replicas(t2);

                sibling_tablets_replicas_processor processor(t1, t2, std::move(t1_replicas), std::move(t2_replicas));

                auto get_table_desc = [&] (tablet_id tid) {
                    return tid == t1.tid ? t1 : t2;
                };

                while (auto next = processor.next_replica()) {
                    auto& [replica, tids] = *next;
                    if (!nodes.contains(replica.host)) {
                        continue;
                    }
                    utils::small_vector<uint64_t, 2> tablet_sizes;
                    uint64_t tablet_sizes_sum = 0;
                    for (auto tid : tids) {
                        auto tablet_group_size = get_tablet_group_size(tmap, table, tid, replica.host, state.minimal_tablet_size);
                        tablet_sizes_sum += tablet_group_size;
                        tablet_sizes.push_back(tablet_group_size);
                    }
                    auto& node_load_info = nodes[replica.host];
                    shard_load& shard_load_info = node_load_info.shards[replica.shard];
                    if (shard_load_info.tablet_count == 0) {
                        node_load_info.shards_by_load.push_back(replica.shard);
                    }
                    shard_load_info.tablet_count += tids.size();
                    if (shard_load_info.dusage) {
                        shard_load_info.dusage->used += tablet_sizes_sum;
                    }
                    shard_load_info.tablet_count_per_table[table] += tids.size();
                    shard_load_info.tablet_sizes_per_table[table] += tablet_sizes_sum;
                    node_load_info.tablet_count_per_table[table] += tids.size();
                    node_load_info.tablet_sizes_per_table[table] += tablet_sizes_sum;
                    if (node_load_info.dusage) {
                        node_load_info.dusage->used += tablet_sizes_sum;
                    }
                    total_tablet_count += tids.size();
                    total_tablet_sizes += tablet_sizes_sum;
                    if (tmap.needs_merge() && tids.size() == 2) {
                        // Exclude both sibling tablets if either hasn't finished migration yet. That's to prevent
                        // the load balancer from un-doing co-location while it's still in progress.
                        // Once both are stable, allow load balancing to act on the co-located pair.
                        // During drain, we similarly wait for both to finish migrating and then add them as
                        // a candidate so drain can migrate the co-located pair together off the draining node.
                        if (!migrating(t1) && !migrating(t2)) {
                            auto candidate = colocated_tablets{global_tablet_id{table, t1.tid}, global_tablet_id{table, t2->tid}};
                            add_candidate(shard_load_info, migration_tablet_set{std::move(candidate), tablet_sizes_sum});
                        } else {
                            state.migrating_candidates++;
                        }
                    } else {
                        if (tids.size() != tablet_sizes.size()) {
                            on_internal_error(lblogger, "Number of co-located tablets and their sizes don't match.");
                        }
                        for (size_t i = 0; i < tids.size(); i++) {
                            if (!migrating(get_table_desc(tids[i]))) { // migrating tablets are not candidates
                                add_candidate(shard_load_info, migration_tablet_set{global_tablet_id{table, tids[i]}, tablet_sizes[i]});
                            } else {
                                state.migrating_candidates++;
                            }
                        }
                    }
                }

                return make_ready_future<>();
            });
            state.disk_used_per_table[table] = total_tablet_sizes;
            state.tablet_count_per_table[table] = total_tablet_count;
        }

        // Compute load imbalance.

        load_type max_load = 0;
        load_type min_load = 0;
        std::optional<host_id> min_load_node = std::nullopt;
        for (auto&& [host, load] : nodes) {
            load.update();
            _stats.for_node(dc, host).load = load.avg_load;

            if (!load.drained) {
                if (!min_load_node || load.avg_load < min_load) {
                    min_load = load.avg_load;
                    min_load_node = host;
                }
                if (load.avg_load > max_load) {
                    max_load = load.avg_load;
                }
                state.total_capacity_shards += load.shard_count;
                state.total_capacity_nodes++;
                state.total_capacity_storage += load.dusage->capacity;
            }
        }

        print_node_stats(nodes, only_active::yes);

        if (use_engine) {
            if (has_dest_nodes && _tm->tablets().balancing_enabled() && !nodes.empty()) {
                auto stage = make_engine_plan(state, plan, nodes);
                while (co_await stage()) {
                    co_yield stop_iteration::no;
                }
            } else {
                state.stats->stop_balance++;
            }
        } else {
            if (has_dest_nodes && (!nodes_to_drain.empty() || (_tm->tablets().balancing_enabled() && (shuffle || !is_balanced(min_load, max_load)))) && !nodes.empty()) {
                host_id target = *min_load_node;
                lblogger.info("target node: {}, avg_load: {}, max: {}", target, min_load, max_load);
                auto stage = make_internode_plan(state, plan, nodes, nodes_to_drain, target);
                while (co_await stage()) {
                    co_yield stop_iteration::no;
                }
            } else {
                state.stats->stop_balance++;
            }

            if (_tm->tablets().balancing_enabled()) {
                auto stage = make_intranode_plan(state, plan, nodes, nodes_to_drain);
                while (co_await stage()) {
                    co_yield stop_iteration::no;
                }
            }
        }

        if (!rf_change_actions.empty() && rack.has_value()) {
            auto stage = make_rf_change_plan(state, plan, nodes, rf_change_actions);
            while (co_await stage()) {
                co_yield stop_iteration::no;
            }
        }

        if (_tm->tablets().balancing_enabled() && _tm->tablets().resize_enabled() && plan.empty() && !ongoing_rack_list_colocation()) {
            auto stage = make_merge_colocation_plan(state, plan, nodes);
            while (co_await stage()) {
                co_yield stop_iteration::no;
            }
            auto colocations = plan.tablet_migration_count();
            auto level = colocations > 0 ? seastar::log_level::info : seastar::log_level::debug;
            lblogger.log(level, "Prepared {} migrations for co-locating sibling tablets in {}", colocations, state.location);
        }

        co_await utils::clear_gently(nodes);
    }
};

class tablet_allocator_impl : public tablet_allocator::impl
                            , public service::migration_listener::empty_listener {
    service::migration_notifier& _migration_notifier;
    replica::database& _db;
    sharded<db::cluster_config_manager>& _cluster_config_manager;
    load_balancer_stats_manager _load_balancer_stats;
    scheduling_group _background;
    bool _stopped = false;
    bool _use_tablet_aware_balancing = true;
    locator::load_stats_ptr _load_stats;
    // Persistent state of the pressure engine, per plan-making scope. Reset on
    // leadership loss and when the engine is deselected.
    std::unordered_map<sstring, lw_shared_ptr<sblb::persistent_state>> _engine_state;
    bool _warned_engine_needs_rack_list = false;
    bool _warned_engine_option_out_of_range = false;
private:
    std::optional<sblb::engine_config> engine_config_from_db_config() {
        const auto& cfg = _db.get_config();
        if (cfg.tablet_load_balancer_algorithm() != "pressure") {
            _warned_engine_needs_rack_list = false;
            _engine_state.clear();
            return std::nullopt;
        }
        // The engine needs every scope to be a rack, which enforce_rack_list guarantees.
        // It needs a restart, so warn once.
        if (!cfg.enforce_rack_list()) {
            if (!_warned_engine_needs_rack_list) {
                lblogger.warn("tablet_load_balancer_algorithm 'pressure' needs enforce_rack_list, using 'size-based'");
                _warned_engine_needs_rack_list = true;
            }
            _engine_state.clear();
            return std::nullopt;
        }
        // scylla.yaml values are not validated, so keep the defaults for those out of range,
        // and warn once.
        sblb::engine_config ec;
        bool out_of_range = false;
        if (const auto u_high = cfg.tablet_load_balancer_safety_threshold(); u_high > 0 && u_high <= 1) {
            ec.u_high = u_high;
        } else {
            out_of_range = true;
        }
        ec.critical = cfg.critical_disk_utilization_level();
        if (const auto disk_high = cfg.tablet_load_balancer_utilization_tolerance(); disk_high > 0 && disk_high < 1) {
            ec.disk_high = disk_high;
        } else {
            out_of_range = true;
        }
        if (out_of_range && !_warned_engine_option_out_of_range) {
            lblogger.warn("tablet_load_balancer_safety_threshold {} must be in (0, 1] and tablet_load_balancer_utilization_tolerance {} in (0, 1),"
                    " using the defaults for those out of range",
                    cfg.tablet_load_balancer_safety_threshold(), cfg.tablet_load_balancer_utilization_tolerance());
            _warned_engine_option_out_of_range = true;
        }
        return ec;
    }

    load_balancer make_load_balancer(token_metadata_ptr tm,
            service::topology* topology,
            db::system_keyspace* sys_ks,
            locator::load_stats_ptr table_load_stats,
            std::unordered_set<host_id> skiplist) {
        load_balancer lb(_db, _cluster_config_manager.local(), tm, topology, sys_ks, std::move(table_load_stats), _load_balancer_stats,
            _db.get_config().target_tablet_size_in_bytes(),
            _db.get_config().tablets_per_shard_goal(),
            std::move(skiplist));
        lb.set_use_table_aware_balancing(_use_tablet_aware_balancing);
        lb.set_initial_scale(_db.get_config().tablets_initial_scale_factor());
        lb.set_engine(engine_config_from_db_config(), _engine_state);
        return lb;
    }
public:
    tablet_allocator_impl(tablet_allocator::config cfg, service::migration_notifier& mn, replica::database& db,
            sharded<db::cluster_config_manager>& cluster_config_manager)
            : _migration_notifier(mn)
            , _db(db)
            , _cluster_config_manager(cluster_config_manager)
            , _load_balancer_stats("load_balancer")
            , _background(cfg.background_sg)
    {
        _migration_notifier.register_listener(this);
    }

    tablet_allocator_impl(tablet_allocator_impl&&) = delete; // "this" captured.

    ~tablet_allocator_impl() {
        SCYLLA_ASSERT(_stopped);
    }

    future<> stop() {
        co_await _migration_notifier.unregister_listener(this);
        _stopped = true;
    }

    future<migration_plan> balance_tablets(token_metadata_ptr tm, service::topology* topology, db::system_keyspace* sys_ks, locator::load_stats_ptr table_load_stats, std::unordered_set<host_id> skiplist) {
        auto lb = make_load_balancer(tm, topology, sys_ks, table_load_stats ? table_load_stats : _load_stats, std::move(skiplist));
        co_await coroutine::switch_to(_background);
        co_return co_await lb.make_plan();
    }

    void set_load_stats(locator::load_stats_ptr load_stats) {
        _load_stats = std::move(load_stats);
    }

    locator::load_stats_ptr get_load_stats() {
        return _load_stats;
    }

    void set_use_tablet_aware_balancing(bool use_tablet_aware_balancing) {
        _use_tablet_aware_balancing = use_tablet_aware_balancing;
    }

    // Allocates new tablets for a table which is not co-located with another table.
    tablet_map allocate_tablets_for_new_base_table(const tablet_aware_replication_strategy* tablet_rs, const schema& s) {
        auto tm = _db.get_shared_token_metadata().get();
        auto lb = make_load_balancer(tm, nullptr, nullptr, nullptr, {});
        auto plan = lb.make_sizing_plan({{s.shared_from_this(), tablet_rs}}).get();
        auto& table_plan = plan.tables[s.id()];
        auto tablet_count = table_plan.target_tablet_count_aligned;
        auto map = tablet_rs->allocate_tablets_for_new_table(s.shared_from_this(), tm, tablet_count).get();
        return map;
    }

    // Computes per-table target pow2 counts for tables being migrated from
    // vnodes to tablets.
    future<target_pow2_per_table_map> compute_migration_target_pow2s(
            const tablet_aware_replication_strategy* rs,
            const size_per_table_map& size_per_table) {
        target_pow2_per_table_map target_pow2s;
        auto tm_ptr = _db.get_shared_token_metadata().get();
        auto lb = make_load_balancer(tm_ptr, nullptr, nullptr, nullptr, {});

        std::vector<load_balancer::new_table_info> new_tables;
        for (const auto& [tid, size] : size_per_table) {
            auto s = _db.find_column_family(tid).schema();
            new_tables.push_back({s, rs, size});
        }

        auto plan = co_await lb.make_sizing_plan(std::move(new_tables));

        auto is_pow2 = [] (size_t n) { return n > 0 && std::has_single_bit(n); };

        for (const auto& [tid, size] : size_per_table) {
            auto it = plan.tables.find(tid);
            if (it != plan.tables.end()) {
                auto target = it->second.target_tablet_count_aligned;
                if (!is_pow2(target)) {
                    throw std::runtime_error(format("Invalid target tablet count {} for table {}; must be a power of two", target, tid));
                }
                target_pow2s[tid] = target;
            }
        }

        co_return target_pow2s;
    }

    // Allocate tablets for multiple new tables, which may be co-located with each other, or co-located with an existing base table.
    void allocate_tablets_for_new_tables(const keyspace_metadata& ksm, const std::vector<schema_ptr>& cfms, utils::chunked_vector<mutation>& muts, api::timestamp_type ts) {
        utils::get_local_injector().inject("pause_in_allocate_tablets_for_new_table", utils::wait_for_message(std::chrono::minutes(5))).get();
        locator::replication_strategy_params params(ksm.strategy_options(), ksm.initial_tablets(), ksm.consistency_option());
        auto tm = _db.get_shared_token_metadata().get();
        auto rs = abstract_replication_strategy::create_replication_strategy(ksm.strategy_name(), params, tm->get_topology());
        if (auto&& tablet_rs = rs->maybe_as_tablet_aware()) {
            std::unordered_map<table_id, schema_ptr> new_cfms_map;
            for (auto s : cfms) {
                new_cfms_map[s->id()] = s;
            }

            // Group the new tables by co-location groups.
            // The key is the base table id, which may be a new table or an existing table.
            const bool colocated_tablets_enabled = _db.features().colocated_tablets;
            std::unordered_map<table_id, std::vector<schema_ptr>> table_groups;
            std::unordered_set<table_id> colocated_tables;
            for (auto s : cfms) {
                std::optional<table_id> base_id;
                if (colocated_tablets_enabled) {
                    base_id = _db.get_base_table_for_tablet_colocation(*s, new_cfms_map);
                    if (base_id) {
                        if (colocated_tables.contains(*base_id) || tm->tablets().get_base_table(*base_id) != *base_id) {
                            on_internal_error(lblogger, 
                                format("Trying to set co-located table {} with base table {} but it's not a base table.", 
                                    s->id(), *base_id));
                        }
                        colocated_tables.insert(s->id());
                    }
                }
                table_groups[base_id.value_or(s->id())].push_back(s);
            }

            // allocate tablets for each co-location group.
            // if the base is a new table, allocate new tablets for it.
            // for the other tables in the group, create a co-located tablet map.
            for (const auto& [base_id, group_schemas] : table_groups) {

                auto create_colocated_tablet_maps = [&] (const tablet_map& base_map) {
                    for (auto sp : group_schemas) {
                        const auto& s = *sp;
                        if (s.id() != base_id) {
                            lblogger.debug("Creating tablets for {}.{} id={} with base={}", s.ks_name(), s.cf_name(), s.id(), base_id);
                            muts.emplace_back(colocated_tablet_map_to_mutation(s.id(), s.ks_name(), s.cf_name(), base_id, ts));
                            _db.get_notifier().before_allocate_tablet_map_in_notification(base_map, s, muts, ts);
                        }
                    }
                };

                if (tm->tablets().has_tablet_map(base_id)) {
                    const auto& base_map = tm->tablets().get_tablet_map(base_id);
                    create_colocated_tablet_maps(base_map);
                } else {
                    const auto& s = *new_cfms_map[base_id];
                    lblogger.debug("Creating tablets for {}.{} id={}", s.ks_name(), s.cf_name(), s.id());
                    auto base_map = allocate_tablets_for_new_base_table(tablet_rs, s);
                    tablet_map_to_mutations(base_map, s.id(), s.ks_name(), s.cf_name(), ts, _db.features(), [&] (mutation m) {
                        muts.emplace_back(std::move(m));
                        return make_ready_future<>();
                    }).get();
                    _db.get_notifier().before_allocate_tablet_map_in_notification(base_map, s, muts, ts);

                    create_colocated_tablet_maps(base_map);
                }
            }
        }
    }

    void on_before_create_column_families(const keyspace_metadata& ksm, const std::vector<schema_ptr>& cfms, utils::chunked_vector<mutation>& muts, api::timestamp_type ts) override {
        allocate_tablets_for_new_tables(ksm, cfms, muts, ts);
    }

    void on_before_create_column_family(const keyspace_metadata& ksm, const schema& s, utils::chunked_vector<mutation>& muts, api::timestamp_type ts) override {
        allocate_tablets_for_new_tables(ksm, {s.shared_from_this()}, muts, ts);
    }

    void on_before_drop_column_family(const schema& s, utils::chunked_vector<mutation>& muts, api::timestamp_type ts) override {
        keyspace& ks = _db.find_keyspace(s.ks_name());
        auto&& rs = ks.get_replication_strategy();
        auto tm = _db.get_shared_token_metadata().get();
        // A table of a vnode keyspace has a tablet map too while the keyspace is being
        // migrated to tablets, and the map has to go with the table either way.
        if (rs.uses_tablets() || tm->tablets().has_tablet_map(s.id())) {
            lblogger.debug("Dropping tablets for {}.{} id={}", s.ks_name(), s.cf_name(), s.id());
            muts.emplace_back(make_drop_tablet_map_mutation(s.id(), ts));
        }
    }

    void on_before_drop_keyspace(const sstring& keyspace_name, utils::chunked_vector<mutation>& muts, api::timestamp_type ts) override {
        keyspace& ks = _db.find_keyspace(keyspace_name);
        auto&& rs = ks.get_replication_strategy();
        if (rs.uses_tablets()) {
            lblogger.debug("Dropping tablets for keyspace {}", keyspace_name);
            auto tm = _db.get_shared_token_metadata().get();
            for (auto&& [name, s] : ks.metadata()->cf_meta_data()) {
                muts.emplace_back(make_drop_tablet_map_mutation(s->id(), ts));
            }
        }
    }

    void on_leadership_lost() {
        _load_balancer_stats.unregister();
        _load_stats = {};
        _engine_state.clear();
    }

    load_balancer_stats_manager& stats() {
        return _load_balancer_stats;
    }
private:
    // The splitting of tablets today is completely based on the power-of-two constraint.
    // A tablet of id X is split into 2 new tablets, which new ids are (x << 1) and
    // (x << 1) + 1.
    // So a tablet of id 0 is remapped into ids 0 and 1. Another of id 1 is remapped
    // into ids 2 and 3, and so on.
    future<tablet_map> split_tablets(token_metadata_ptr tm, table_id table) {
        auto& tablets = tm->tablets().get_tablet_map(table);

        tablet_map new_tablets(tablets.tablet_count() * 2, tablets.has_raft_info(), tablet_map::initialized_later());

        for (tablet_id tid : tablets.tablet_ids()) {
            co_await coroutine::maybe_yield();

            tablet_id new_left_tid = tablet_id(tid.value() << 1);
            tablet_id new_right_tid = tablet_id(new_left_tid.value() + 1);

            auto& tablet_info = tablets.get_tablet_info(tid);

            new_tablets.emplace_tablet(new_left_tid, tablets.get_split_token(tid), tablet_info);
            new_tablets.emplace_tablet(new_right_tid, tablets.get_last_token(tid), tablet_info);
        }

        lblogger.info("Split tablets for table {}, increasing tablet count from {} to {}",
                      table, tablets.tablet_count(), new_tablets.tablet_count());
        co_return std::move(new_tablets);
    }

    future<tablet_map> merge_tablets(token_metadata_ptr tm, table_id table) {
        auto& tablets = tm->tablets().get_tablet_map(table);

        auto& merge_plan = std::get<resize_decision::merge>(tablets.resize_decision().way);
        size_t new_count = merge_plan.selected_left_tablets.empty()
            ? div_ceil(tablets.tablet_count(), 2)
            : tablets.tablet_count() - merge_plan.selected_left_tablets.size();

        tablet_map new_tablets(new_count, tablets.has_raft_info(), tablet_map::initialized_later());

        std::optional<tablet_id> new_tid = new_tablets.first_tablet();
        co_await tablets.for_each_sibling_tablets([&] (tablet_desc left, std::optional<tablet_desc> right) {
            if (!new_tid) {
                on_internal_error(lblogger, "Invalid merge, more sibling sets than new tablets.");
            }

            if (!right) {
                new_tablets.emplace_tablet(*new_tid, tablets.get_last_token(left.tid), *left.info);
                new_tid = new_tablets.next_tablet(*new_tid);
                return make_ready_future<>();
            }

            tablet_id old_left_tid = left.tid;
            tablet_id old_right_tid = right->tid;

            auto& left_tablet_info = *left.info;
            auto& right_tablet_info = *right->info;

            auto sorted = [] (tablet_replica_set set) {
                std::ranges::sort(set, std::less<tablet_replica>());
                return set;
            };
            auto left_tablet_replicas = sorted(left_tablet_info.replicas);
            auto right_tablet_replicas = sorted(right_tablet_info.replicas);
            if (left_tablet_replicas != right_tablet_replicas) {
                throw std::runtime_error(format("Sibling tablets {} (r: {}) and {} (r: {}) are not colocated.",
                                                old_left_tid, left_tablet_replicas, old_right_tid, right_tablet_replicas));
            }
            auto merged_tablet_info = locator::merge_tablet_info(left_tablet_info, right_tablet_info);
            if (!merged_tablet_info) {
                throw std::runtime_error(format("Unable to merge tablet info of sibling tablets {} (r: {}) and {} (r: {}).",
                                                old_left_tid, left_tablet_replicas, old_right_tid, right_tablet_replicas));
            }
            lblogger.debug("Got merged_tablet_info with sstables_repaired_at={}", merged_tablet_info->sstables_repaired_at);

            new_tablets.emplace_tablet(*new_tid, tablets.get_last_token(old_right_tid), *merged_tablet_info);
            new_tid = new_tablets.next_tablet(*new_tid);
            return make_ready_future<>();
        });

        if (new_tid) {
            on_internal_error(lblogger, "Invalid merge, more new tablets than sibling sets.");
        }

        lblogger.info("Merge tablets for table {}, decreasing tablet count from {} to {}",
                      table, tablets.tablet_count(), new_tablets.tablet_count());

        if (tablets.is_converging_to_pow2()) {
            auto target_pow2 = tablets.target_pow2_tablet_count();
            new_tablets.set_target_pow2_tablet_count(target_pow2);
            if (new_tablets.tablet_count() == target_pow2 && new_tablets.get_layout() == locator::tablet_layout::pow_of_2) {
                lblogger.info("Table {} reached pow2 layout with {} tablets, clearing pow2 target", table, new_tablets.tablet_count());
                new_tablets.set_target_pow2_tablet_count(0);
            }
        }

        co_return std::move(new_tablets);
    }
public:
    future<tablet_map> resize_tablets(token_metadata_ptr tm, table_id table) {
        auto& tmap = tm->tablets().get_tablet_map(table);
        if (tmap.needs_split()) {
            return split_tablets(std::move(tm), table);
        } else if (tmap.needs_merge()) {
            return merge_tablets(std::move(tm), table);
        }
        throw std::logic_error(format("Table {} cannot be resized", table));
    }

    // FIXME: Handle materialized views.
};

future<std::unordered_set<locator::global_tablet_id>> migration_plan::get_migration_tablet_ids() const {
    std::unordered_set<locator::global_tablet_id> tablets;
    for (auto& m : _migrations) {
        co_await coroutine::maybe_yield();
        tablets.insert(m.tablet);
    }
    for (auto& [gid, _] : _repair_plan._repairs) {
        co_await coroutine::maybe_yield();
        tablets.insert(gid);
    }
    co_return tablets;
}

tablet_allocator::tablet_allocator(config cfg, service::migration_notifier& mn, replica::database& db,
        sharded<db::cluster_config_manager>& cluster_config_manager)
    : _impl(std::make_unique<tablet_allocator_impl>(std::move(cfg), mn, db, cluster_config_manager)) {
}

future<> tablet_allocator::stop() {
    return impl().stop();
}

future<migration_plan> tablet_allocator::balance_tablets(locator::token_metadata_ptr tm, service::topology* topology, db::system_keyspace* sys_ks, locator::load_stats_ptr load_stats, std::unordered_set<host_id> skiplist) {
    return impl().balance_tablets(std::move(tm), topology, sys_ks, std::move(load_stats), std::move(skiplist));
}

void tablet_allocator::set_load_stats(locator::load_stats_ptr load_stats) {
    impl().set_load_stats(std::move(load_stats));
}

locator::load_stats_ptr tablet_allocator::get_load_stats() {
    return impl().get_load_stats();
}

void tablet_allocator::set_use_table_aware_balancing(bool use_tablet_aware_balancing) {
    impl().set_use_tablet_aware_balancing(use_tablet_aware_balancing);
}

future<locator::tablet_map> tablet_allocator::resize_tablets(locator::token_metadata_ptr tm, table_id table) {
    return impl().resize_tablets(std::move(tm), table);
}

future<target_pow2_per_table_map> tablet_allocator::compute_migration_target_pow2s(
        const locator::tablet_aware_replication_strategy* rs,
        const size_per_table_map& size_per_table) {
    return impl().compute_migration_target_pow2s(rs, size_per_table);
}

tablet_allocator_impl& tablet_allocator::impl() {
    return static_cast<tablet_allocator_impl&>(*_impl);
}

void tablet_allocator::on_leadership_lost() {
    impl().on_leadership_lost();
}

load_balancer_stats_manager& tablet_allocator::stats() {
    return impl().stats();
}

const locator::network_topology_strategy* validate_keyspace_for_migration(
        replica::database& db, const sstring& ks_name, const topology& topo) {
    if (!db.has_keyspace(ks_name)) {
        throw std::runtime_error(fmt::format("Keyspace '{}' does not exist", ks_name));
    }
    auto& ks = db.find_keyspace(ks_name);
    if (ks.uses_tablets()) {
        throw std::runtime_error(fmt::format("Keyspace '{}' already uses tablets", ks_name));
    }
    if (ks.metadata()->cf_meta_data().empty()) {
        throw std::runtime_error(fmt::format("Keyspace '{}' has no tables to migrate."
                " To use tablets, recreate the keyspace with tablets enabled", ks_name));
    }
    for (const auto& [node_id, replica_state] : topo.normal_nodes) {
        if (replica_state.intended_storage_mode) {
            throw std::runtime_error(fmt::format(
                    "Another migration is in progress (node '{}' has intended storage mode '{}')"
                    " - cannot prepare tablets migration for keyspace '{}'",
                    node_id, *replica_state.intended_storage_mode, ks_name));
        }
        // A seeded vnodes is expected before anything is marked. A tablets is not:
        // finalization clears both modes together and a node only publishes while
        // its row records an intent, so a switch with nothing to switch for means
        // one of those invariants broke.
        if (replica_state.current_storage_mode == storage_mode::tablets) {
            on_internal_error(lblogger, fmt::format(
                    "Node '{}' has no intended storage mode but still records current storage mode '{}'",
                    node_id, *replica_state.current_storage_mode));
        }
    }
    const auto* nts = dynamic_cast<const locator::network_topology_strategy*>(&ks.get_replication_strategy());
    if (!nts) {
        throw std::runtime_error(fmt::format(
                "Keyspace '{}' uses a replication strategy that does not support tablets."
                " Please convert to NetworkTopologyStrategy first.", ks_name));
    }
    return nts;
}

// Validates that a keyspace's replication factors will be valid once it
// migrates from vnodes to tablets.
//
// Tablet-based keyspaces must not have an RF larger than the number of
// token-owning nodes in a datacenter: allocating tablets for new tables fails
// otherwise. Vnode-based keyspaces allow it, so the migration rejects such
// keyspaces up front.
//
// Additionally, tablet-based keyspaces must be RF-rack-valid if:
// - they have materialized views, or
// - the rf_rack_valid_keyspaces config option is enabled.
// Nodes refuse to start otherwise, so the migration rejects such
// keyspaces up front. A keyspace which doesn't have to be RF-rack-valid is
// accepted either way, and rf_rack_valid::no is returned if it won't be, for the
// caller to warn about.
//
// Finally, the migration cannot run at all if the enforce_rack_list config
// option enabled. The option causes nodes to refuse to start if a tablet-based
// keyspace has a numeric replication factor. Vnode-based keyspaces only have
// numeric replication factors, which the migration carries to the tablets world.
// FIXME: Convert numeric RFs to rack lists on migration finalization if
// enforce_rack_list is enabled.
rf_rack_valid validate_rf_for_tablets_migration(const replica::database& db,
        const locator::token_metadata_ptr& tmptr,
        const locator::network_topology_strategy& nts,
        const sstring& ks_name) {
    const auto& ks = db.find_keyspace(ks_name);

    if (db.get_config().enforce_rack_list()) {
        throw std::runtime_error(fmt::format(
                "Cannot migrate keyspace {} to tablets: the enforce_rack_list option is enabled, but the migrated"
                " keyspace would keep its numeric replication factors. Disable enforce_rack_list, migrate, convert"
                " the replication factors to rack lists with ALTER KEYSPACE, then enable it again.", ks_name));
    }

    // Check that RF <= #nodes.
    // (copied from `natural_endpoints_tracker::check_enough_endpoints()`)
    auto dc_token_owners = tmptr->get_datacenter_token_owners();
    for (const auto& dc : nts.get_datacenters()) {
        auto it = dc_token_owners.find(dc);
        auto node_count = it != dc_token_owners.end() ? it->second.size() : size_t(0);
        auto rf = nts.get_replication_factor(dc);
        if (rf > node_count) {
            throw std::runtime_error(fmt::format(
                    "Cannot migrate keyspace {} to tablets: datacenter {} doesn't have enough token-owning nodes"
                    " for replication_factor={}", ks_name, dc, rf));
        }
    }

    // Check the keyspace as it will look after the migration: the same
    // replication options, but with tablets.
    locator::replication_strategy_params params(nts.get_config_options(), 0, std::nullopt);
    auto tablet_rs = locator::abstract_replication_strategy::create_replication_strategy(
            ks.metadata()->strategy_name(), params, tmptr->get_topology());
    try {
        locator::assert_rf_rack_valid_keyspace(ks_name, tmptr, *tablet_rs);
    } catch (const std::invalid_argument& e) {
        if (db.enforce_rf_rack_validity_for_keyspace(ks)) {
            throw std::runtime_error(fmt::format("Cannot migrate keyspace {} to tablets: {}", ks_name, e.what()));
        }
        // e.what() states that RF-rack-validity is required, which doesn't
        // hold here, so it isn't passed on.
        return rf_rack_valid::no;
    }
    return rf_rack_valid::yes;
}

// Validates that the materialized views of a keyspace can be migrated from
// vnodes to tablets.
//
// Views whose partition key consists of exactly the base table's partition
// key columns, in the same order, are migrated as tables co-located with
// their base table, sharing the base table's tablet map. Other views,
// including the backing views of global secondary indexes, get a tablet map
// of their own, derived from the vnodes the same way as the base table's.
//
// Views must be fully built on all normal nodes. The migration
// doesn't hand over in-progress builds: once the keyspace uses tablets, the
// node-local view builder ignores it, and the view building coordinator only
// builds views it has build tasks for. Those tasks are created by CREATE
// MATERIALIZED VIEW on a tablets keyspace, so a view created under vnodes
// never gets any. A partially built view would never be completed, and the
// tablet bookkeeping would treat it as unbuilt, because not all of its
// entries in system.view_build_status_v2 are SUCCESS.
//
// Co-located tables don't support the 'repair' tombstone_gc mode, but views
// using it are accepted: finalizing the migration switches them to 'timeout'.
//
// Throws std::runtime_error if any view cannot be migrated.
future<> validate_keyspace_views_for_tablets_migration(
        replica::database& db,
        db::system_keyspace& sys_ks,
        const topology& topology,
        const sstring& ks_name) {
    auto& ks = db.find_keyspace(ks_name);
    auto views = ks.metadata()->views();
    if (views.empty()) {
        co_return;
    }

    auto build_statuses = co_await sys_ks.get_view_build_status_map();

    for (const auto& view : views) {
        auto it = build_statuses.find({view->ks_name(), view->cf_name()});
        for (const auto& server_id : topology.normal_nodes | std::views::keys) {
            auto host_id = locator::host_id{server_id.uuid()};
            bool built = it != build_statuses.end()
                    && it->second.contains(host_id)
                    && it->second.at(host_id) == db::view::build_status::SUCCESS;
            if (!built) {
                throw std::runtime_error(fmt::format(
                        "Cannot migrate keyspace {} to tablets: materialized view {}.{} is not built on node {}."
                        " Wait for the view build to finish and retry.",
                        ks_name, ks_name, view->cf_name(), host_id));
            }
        }
    }
}

// Build a tablet_map from vnode token boundaries.
//
// Each vnode token becomes a tablet boundary, giving one tablet per
// vnode range. If the last vnode token is not MAX_TOKEN, an additional
// tablet is created to cover the wrap-around range
// (last_vnode_token, MAX_TOKEN].
// Tablets inherit their replica hosts from their corresponding vnode.
// Shards are picked per node so that the aggregate token range owned by
// each shard is as even as possible, since vnode-derived tablets differ
// widely in size and counting them alone would misrepresent the load.
//
// However, this direct 1:1 mapping is not sufficient in terms of
// performance because vnode token ranges vary in size, producing
// unevenly sized tablets that are harder to balance across the cluster.
// When the TABLET_POW2_CONVERGENCE feature is enabled, we additionally
// inject artificial power-of-two boundary tokens into the tablet map,
// a process referred to as "pre-splitting". These tokens define the
// target uniform tablet layout and subdivide the vnode-based tablets
// into smaller tablets. After migration, selective merges remove the
// vnode boundaries, gradually converging the tablet map toward the
// power-of-two layout without needing any additional splits.
//
// Here is an illustrative example:
//
// Before (4 vnodes, uneven):
//
//   V4               V1       V2        V3                V4
//   |----------------|------|-----------|-----------------|
//
// Power-of-two boundaries (P=4, evenly spaced):
//
//  min           P1            P2            P3          max
//   |------------|-------------|-------------|------------|
//
// After set_union (7 tablets):
//
//   0            P1 V1      V2 P2       V3   P3          max
//   |------------|--|-------|--|--------|----|------------|
//
// Post-migration merges eliminate V1, V2, V3 boundaries by merging
// tablets with IDs (1, 2, 3) and (4, 5):
//
//  min           P1            P2            P3          max
//   |------------|-------------|-------------|------------|
future<locator::tablet_map> build_tablet_map_for_migration(
        const locator::static_effective_replication_map_ptr& erm,
        size_t target_pow2) {
    const auto& tm = erm->get_token_metadata_ptr();
    const auto& sorted_tokens = tm->sorted_tokens();

    // Construct token boundaries: union of vnode tokens + optional pow2 boundaries.
    // target_pow2 == 0 means no pow2 convergence target and only wrap-around pre-split.
    utils::chunked_vector<dht::raw_token> last_tokens;
    auto presplit_pow2 = std::max<size_t>(target_pow2, 1);
    auto log2count = std::bit_width(presplit_pow2) - 1;
    last_tokens.reserve(sorted_tokens.size() + presplit_pow2);

    auto vnode_view = sorted_tokens
        | std::views::transform([] (const auto& t) { return dht::raw_token(t); });
    auto pow2_view = std::views::iota(size_t{0}, presplit_pow2)
        | std::views::transform([&] (size_t i) { return dht::raw_token(dht::last_token_of_compaction_group(log2count, i)); });

    std::ranges::set_union(vnode_view, pow2_view, std::back_inserter(last_tokens));

    if (last_tokens.empty() || last_tokens.back() != dht::raw_token(dht::last_token())) {
        on_internal_error(lblogger, "build_migrating_tablet_map: token list does not end with the maximum token");
    }

    // Construct tablet map and assign replicas.
    locator::tablet_map tmap(std::move(last_tokens));
    auto tablet_count = tmap.tablet_count();

    struct tablet_desc {
        locator::tablet_id id;
        dht::token vnode_token;
        uint64_t token_range_size;
    };
    utils::chunked_vector<tablet_desc> tablets;
    tablets.reserve(tablet_count);

    size_t vnode_idx = 0;
    // unbias() maps tokens monotonically onto [0, 2^64), so the distance between
    // consecutive tablet boundaries is the size of the range a tablet owns.
    // unbias(minimum_token()) is 0, the lower bound of the first tablet.
    uint64_t prev_boundary = dht::minimum_token().unbias();
    for (size_t i = 0; i < tablet_count; ++i) {
        auto tablet_last = tmap.get_last_token(locator::tablet_id(i));
        while (vnode_idx < sorted_tokens.size() && dht::raw_token(sorted_tokens[vnode_idx]) < dht::raw_token(tablet_last)) {
            ++vnode_idx;
        }
        auto vnode_token = (vnode_idx < sorted_tokens.size())
            ? sorted_tokens[vnode_idx]
            : sorted_tokens[0]; // wrap-around vnode
        auto boundary = tablet_last.unbias();
        tablets.push_back(tablet_desc{locator::tablet_id(i), vnode_token, boundary - prev_boundary});
        prev_boundary = boundary;
        co_await coroutine::maybe_yield();
    }

    // Aggregate token range assigned to each shard of a node, kept as a min-heap
    // ordered by (range, shard). A tablet is placed on at most one shard per node,
    // so the per-shard sums add up to the size of the ring at most, which uint64_t
    // holds exactly.
    using shard_range = std::pair<uint64_t, shard_id>;
    std::unordered_map<locator::host_id, std::vector<shard_range>> shard_load;
    tm->for_each_token_owner([&] (const locator::node& node) {
        auto shard_count = node.get_shard_count();
        if (!shard_count) {
            throw std::runtime_error(fmt::format("Shard count not known for node {}", node.host_id()));
        }
        std::vector<shard_range> shards;
        shards.reserve(shard_count);
        for (shard_id shard = 0; shard < shard_count; ++shard) {
            shards.emplace_back(0, shard);
        }
        std::ranges::make_heap(shards, std::greater<>{});
        shard_load.emplace(node.host_id(), std::move(shards));
    });

    std::ranges::sort(tablets, std::ranges::greater(), &tablet_desc::token_range_size);

    for (const auto& tablet : tablets) {
        locator::tablet_replica_set tablet_replicas;
        for (auto host : erm->get_natural_replicas(tablet.vnode_token, true)) {
            auto& shards = shard_load.at(host);
            std::ranges::pop_heap(shards, std::greater<>{});
            auto& [range, shard] = shards.back();
            range += tablet.token_range_size;
            tablet_replicas.push_back(locator::tablet_replica{host, shard});
            std::ranges::push_heap(shards, std::greater<>{});
        }
        tmap.set_tablet(tablet.id, locator::tablet_info(std::move(tablet_replicas)));
        co_await coroutine::maybe_yield();
    }

    if (target_pow2 && tablet_count != target_pow2) {
        tmap.set_target_pow2_tablet_count(target_pow2);
    }

    co_return tmap;
}

}

auto fmt::formatter<service::tablet_migration_info>::format(const service::tablet_migration_info& mig, fmt::format_context& ctx) const
        -> decltype(ctx.out()) {
    return fmt::format_to(ctx.out(), "{{tablet: {}, src: {}, dst: {}}}", mig.tablet, mig.src, mig.dst);
}
