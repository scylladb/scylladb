/*
 * Copyright (C) 2023-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "locator/abstract_replication_strategy.hh"
#include "replica/database_fwd.hh"
#include "locator/tablets.hh"
#include "locator/abstract_replication_strategy.hh"
#include "tablet_allocator_fwd.hh"
#include "locator/token_metadata_fwd.hh"
#include <chrono>
#include <optional>
#include <seastar/core/metrics.hh>
#include <seastar/core/sharded.hh>
#include <seastar/util/bool_class.hh>

namespace db {
class system_keyspace;
class cluster_config_manager;
}

namespace gms {
class feature_service;
}

namespace locator {
class tablet_aware_replication_strategy;
class network_topology_strategy;
}

namespace service {

class topology;

struct auto_repair_stats {
    // Number of tablets with auto repair enabled
    size_t enabled_nr = 0;
    // Number of tabelts with auto repair enabled that currently needs repair.
    size_t needs_repair_nr = 0;
    // Of those, the ones each trigger selected. A tablet selected by more than one trigger
    // is counted by each, so these do not sum to needs_repair_nr.
    size_t needs_repair_by_time_nr = 0;
    size_t needs_repair_by_size_nr = 0;
};

struct auto_repair_settings {
    bool enabled;
    std::chrono::seconds threshold;
    // The size-based trigger: the fraction of a tablet that has to be unrepaired before
    // it is repaired ahead of its interval, and the floor in bytes below which that
    // fraction is not consulted at all. A fraction of 0 leaves the trigger off, so only
    // the interval applies. These initializers are not the effective default, which comes
    // from the registry; they only stand where resolve_auto_repair_settings() leaves them
    // alone because the trigger could not fire anyway.
    double size_fraction = 0;
    int64_t min_size_in_bytes = 0;
};

// The effective auto repair settings for a table: the auto_repair_enabled and
// auto_repair_threshold_in_seconds cluster config options resolved through the table -> keyspace
// -> cluster chain, or, for an option no scope sets, the node's yaml defaults
// (auto_repair_enabled_default, auto_repair_threshold_default_in_seconds).
//
// Also what a replica consults to tell whether anything reads the unrepaired sizes of a table.
auto_repair_settings resolve_auto_repair_settings(const replica::database& db, const db::cluster_config_manager& cluster_config_manager,
        table_id table);

// How far past its own threshold a tablet is, which is what orders the repair plan: the larger
// of the time since the last repair over the repair interval and the unrepaired fraction over
// the size threshold. A term whose trigger is disabled, or whose measurement is missing, is 0.
//
// Reaching 1 on either term is what selects a tablet; ordering the selected ones by the larger
// term is what keeps either trigger from holding the other back indefinitely. The size term is
// bounded by 1/size_fraction and capped at max_auto_repair_size_urgency, while the time term
// grows every round, so a time-selected tablet overtakes each size-selected one once more
// intervals than that tablet's ratio have passed since its own last repair.
//
// The cap is what makes that bound hold for any fraction: without it, a fraction of 0.01 would
// keep a wholly unrepaired tablet ahead of every tablet less than 100 intervals past its last
// repair. It equals the bound at the default fraction of 0.1, which it therefore leaves as it
// is. With a smaller fraction several size-selected tablets can sit at the cap; the plan
// orders tablets of equal urgency by their unrepaired fraction, so those are still repaired
// most unrepaired first.
inline constexpr double max_auto_repair_size_urgency = 10;
double auto_repair_urgency(std::chrono::seconds time_since_repair, std::chrono::seconds interval,
        std::optional<double> unrepaired_fraction, double size_fraction);

struct load_balancer_dc_stats {
    uint64_t calls = 0;
    uint64_t migrations_produced = 0;
    uint64_t migrations_from_skiplist = 0;
    uint64_t candidates_evaluated = 0;
    uint64_t bad_first_candidates = 0;
    uint64_t bad_migrations = 0;
    uint64_t intranode_migrations_produced = 0;
    uint64_t migrations_skipped = 0;
    uint64_t tablets_skipped_node = 0;
    uint64_t tablets_skipped_rack = 0;
    uint64_t stop_balance = 0;
    uint64_t stop_load_inversion = 0;
    uint64_t stop_no_candidates = 0;
    uint64_t stop_skip_limit = 0;
    uint64_t stop_batch_size = 0;
    uint64_t cross_rack_collocations = 0;
    uint64_t rebuilds_produced = 0;

    load_balancer_dc_stats operator-(const load_balancer_dc_stats& other) const {
        return {
            calls - other.calls,
            migrations_produced - other.migrations_produced,
            migrations_from_skiplist - other.migrations_from_skiplist,
            candidates_evaluated - other.candidates_evaluated,
            bad_first_candidates - other.bad_first_candidates,
            bad_migrations - other.bad_migrations,
            intranode_migrations_produced - other.intranode_migrations_produced,
            migrations_skipped - other.migrations_skipped,
            tablets_skipped_node - other.tablets_skipped_node,
            tablets_skipped_rack - other.tablets_skipped_rack,
            stop_balance - other.stop_balance,
            stop_load_inversion - other.stop_load_inversion,
            stop_no_candidates - other.stop_no_candidates,
            stop_skip_limit - other.stop_skip_limit,
            stop_batch_size - other.stop_batch_size,
            cross_rack_collocations - other.cross_rack_collocations,
            rebuilds_produced - other.rebuilds_produced,
        };
    }
};

class drain_failure {
    locator::host_id _node;
    sstring _reason;
public:
    drain_failure(locator::host_id node, sstring reason)
        : _node(node)
        , _reason(std::move(reason))
    { }

    const locator::host_id& node() const { return _node; }
    const sstring& reason() const { return _reason; }
};

struct load_balancer_node_stats {
    double load = 0;
};

struct load_balancer_cluster_stats {
    uint64_t resizes_emitted = 0;
    uint64_t resizes_revoked = 0;
    uint64_t resizes_finalized = 0;
    uint64_t auto_repair_needs_repair_nr = 0;
    uint64_t auto_repair_needs_repair_by_time_nr = 0;
    uint64_t auto_repair_needs_repair_by_size_nr = 0;
    uint64_t auto_repair_enabled_nr = 0;

    uint64_t repairs_produced = 0;
};

using dc_name = sstring;

class load_balancer_stats_manager {
    using host_id = locator::host_id;

    sstring group_name;
    std::unordered_map<dc_name, lw_shared_ptr<load_balancer_dc_stats>> _dc_stats;
    std::unordered_map<host_id, std::unique_ptr<load_balancer_node_stats>> _node_stats;
    load_balancer_cluster_stats _cluster_stats;
    seastar::metrics::label dc_label{"target_dc"};
    seastar::metrics::label node_label{"target_node"};
    seastar::metrics::metric_groups _metrics;

    void setup_metrics(const dc_name& dc, load_balancer_dc_stats& stats);
    void setup_metrics(const dc_name& dc, host_id node, load_balancer_node_stats& stats);
    void setup_metrics(load_balancer_cluster_stats& stats);
public:
    load_balancer_stats_manager(sstring group_name);

    const lw_shared_ptr<load_balancer_dc_stats>& for_dc(const dc_name& dc);
    load_balancer_node_stats& for_node(const dc_name& dc, host_id node);
    load_balancer_cluster_stats& for_cluster();

    void unregister();
};

using tablet_migration_info = locator::tablet_migration_info;
using size_per_table_map = std::unordered_map<table_id, uint64_t>;
using target_pow2_per_table_map = std::unordered_map<table_id, size_t>;

/// Represents intention to emit resize (split or merge) request for a
/// table, and finalize or revoke the request previously initiated.
struct table_resize_plan {
    std::unordered_map<table_id, locator::resize_decision> resize;
    std::unordered_set<table_id> finalize_resize;

    size_t size() const { return resize.size() + finalize_resize.size(); }

    void merge(table_resize_plan&& other) {
        for (auto&& [id, other_resize] : other.resize) {
            if (!resize.contains(id) || other_resize.sequence_number > resize[id].sequence_number) {
                resize[id] = std::move(other_resize);
            }
        }

        finalize_resize.merge(std::move(other.finalize_resize));
    }
};

// Which auto repair trigger selected a tablet. A tablet that both triggers selected counts
// as selected by size, the trigger with the more specific thing to say about why; the plan
// order itself comes from auto_repair_decision::urgency, which takes both into account.
enum class auto_repair_trigger : uint8_t {
    none,
    // The tablet_keep_repairing error injection, which selects a tablet whatever the
    // triggers say. It has a kind of its own so that a plan dump does not attribute an
    // injected repair to a trigger that did not fire.
    forced,
    time,
    size,
};

// The outcome of evaluating the auto repair triggers for one tablet.
struct auto_repair_decision {
    auto_repair_trigger trigger = auto_repair_trigger::none;
    // How much of the tablet is unrepaired, set only when the size trigger selected it.
    double unrepaired_fraction = 0;
    // auto_repair_urgency() of the tablet, which orders the repair plan. 0 for a forced
    // repair, which is ordered ahead of the rest regardless.
    double urgency = 0;

    explicit operator bool() const { return trigger != auto_repair_trigger::none; }
};

struct tablet_repair_plan {
    // The tablets to repair, each with what selected it; trigger none for a user request.
    std::unordered_map<locator::global_tablet_id, auto_repair_decision> _repairs;

    const std::unordered_map<locator::global_tablet_id, auto_repair_decision>& repairs() const {
        return _repairs;
    }

    size_t size() const { return _repairs.size(); };

    void merge(tablet_repair_plan&& other) {
        for (auto& r : other._repairs) {
            _repairs.insert(r);
        }
    }

    void add(const locator::global_tablet_id& gid, const auto_repair_decision& decision) {
        _repairs.emplace(gid, decision);
    }
};

struct rack_list_colocation_failure {
    utils::UUID request_id;
    sstring error;
};

struct tablet_rack_list_colocation_plan {
    utils::UUID _request_to_resume;
    std::optional<rack_list_colocation_failure> _request_to_fail;

    const utils::UUID& request_to_resume() const noexcept {
        return _request_to_resume;
    }

    const std::optional<rack_list_colocation_failure>& request_to_fail() const noexcept {
        return _request_to_fail;
    }

    size_t size() const { return (_request_to_resume ? 1 : 0) + (_request_to_fail ? 1 : 0); };

    void merge(tablet_rack_list_colocation_plan&& other) {
        _request_to_resume = _request_to_resume ? _request_to_resume : other._request_to_resume;
        if (!_request_to_fail) {
            _request_to_fail = std::move(other._request_to_fail);
        }
    }

    void maybe_add_request_to_resume(const utils::UUID& id) {
        if (!_request_to_resume) {
            _request_to_resume = id;
        }
    }

    void maybe_add_request_to_fail(const utils::UUID& id, sstring error) {
        if (!_request_to_fail) {
            _request_to_fail = rack_list_colocation_failure{id, std::move(error)};
        }
    }
};

struct restore_completion_info {
    utils::UUID request_id;
    table_id table;
    sstring error;
};

struct rf_change_completion_info {
    utils::UUID request_id;
    sstring ks_name;
    sstring error;
    std::unordered_map<sstring, sstring> saved_ks_props;
};

struct rf_change_abort_info {
    utils::UUID request_id;
    sstring ks_name;
    sstring error;
    locator::replication_strategy_config_options current_replication;
};

struct keyspace_rf_change_plan {
    std::optional<rf_change_completion_info> completion;
    std::vector<rf_change_abort_info> aborts;

    size_t size() const { return (completion ? 1 : 0) + aborts.size(); };

    void merge(keyspace_rf_change_plan&& other) {
        if (!completion) {
            completion = std::move(other.completion);
        }
        std::move(other.aborts.begin(), other.aborts.end(), std::back_inserter(aborts));
    }
};

class migration_plan {
public:
    using migrations_vector = utils::chunked_vector<tablet_migration_info>;
private:
    migrations_vector _migrations;
    table_resize_plan _resize_plan;
    tablet_repair_plan _repair_plan;
    tablet_rack_list_colocation_plan _rack_list_colocation_plan;
    keyspace_rf_change_plan _rf_change_plan;
    std::vector<restore_completion_info> _restore_completions;
    bool _has_nodes_to_drain = false;
    std::vector<drain_failure> _drain_failures;
public:
    /// Returns true iff there are decommissioning nodes which own some tablet replicas.
    bool has_nodes_to_drain() const { return _has_nodes_to_drain; }
    bool requires_schema_changes() const { return _rf_change_plan.size() > 0; }

    const migrations_vector& migrations() const { return _migrations; }
    bool empty() const { return !size(); }
    size_t size() const { return _migrations.size()
                               + _resize_plan.size()
                               + _repair_plan.size()
                               + _rack_list_colocation_plan.size()
                               + _drain_failures.size()
                               + _rf_change_plan.size()
                               + _restore_completions.size();
                        }
    size_t tablet_migration_count() const { return _migrations.size(); }
    size_t resize_decision_count() const { return _resize_plan.size(); }
    size_t tablet_repair_count() const { return _repair_plan.size(); }
    size_t tablet_rack_list_colocation_count() const { return _rack_list_colocation_plan.size(); }
    size_t keyspace_rf_change_count() const { return _rf_change_plan.size(); }
    const std::vector<drain_failure>& drain_failures() const { return _drain_failures; }

    void add(tablet_migration_info info) {
        _migrations.emplace_back(std::move(info));
    }

    void add(migrations_vector migrations) {
        for (auto&& mig : migrations) {
            add(std::move(mig));
        }
    }

    void add(drain_failure failure) {
        _drain_failures.emplace_back(std::move(failure));
    }

    void merge(migration_plan&& other) {
        std::move(other._migrations.begin(), other._migrations.end(), std::back_inserter(_migrations));
        std::move(other._drain_failures.begin(), other._drain_failures.end(), std::back_inserter(_drain_failures));
        std::move(other._restore_completions.begin(), other._restore_completions.end(), std::back_inserter(_restore_completions));
        _has_nodes_to_drain |= other._has_nodes_to_drain;
        _resize_plan.merge(std::move(other._resize_plan));
        _repair_plan.merge(std::move(other._repair_plan));
        _rack_list_colocation_plan.merge(std::move(other._rack_list_colocation_plan));
        _rf_change_plan.merge(std::move(other._rf_change_plan));
    }

    void set_has_nodes_to_drain(bool b) {
        _has_nodes_to_drain = b;
    }

    const table_resize_plan& resize_plan() const { return _resize_plan; }

    void merge_resize_plan(table_resize_plan resize_plan) {
        _resize_plan.merge(std::move(resize_plan));
    }

    const tablet_repair_plan& repair_plan() const { return _repair_plan; }

    void set_repair_plan(tablet_repair_plan repair) {
        _repair_plan = std::move(repair);
    }

    const tablet_rack_list_colocation_plan& rack_list_colocation_plan() const { return _rack_list_colocation_plan; }

    void set_rack_list_colocation_plan(tablet_rack_list_colocation_plan rack_list_colocation_plan) {
        _rack_list_colocation_plan = std::move(rack_list_colocation_plan);
    }

    const keyspace_rf_change_plan& rf_change_plan() const { return _rf_change_plan; }

    void set_rf_change_plan(keyspace_rf_change_plan rf_change_plan) {
        _rf_change_plan = std::move(rf_change_plan);
    }

    const std::vector<restore_completion_info>& restore_completions() const { return _restore_completions; }

    void add_restore_completion(restore_completion_info info) {
        _restore_completions.emplace_back(std::move(info));
    }

    void maybe_add_rack_list_request_to_resume(const utils::UUID& id) {
        _rack_list_colocation_plan.maybe_add_request_to_resume(id);
    }

    void maybe_add_rack_list_request_to_fail(const utils::UUID& id, sstring error) {
        _rack_list_colocation_plan.maybe_add_request_to_fail(id, std::move(error));
    }

    future<std::unordered_set<locator::global_tablet_id>> get_migration_tablet_ids() const;
};

class migration_notifier;

class tablet_allocator {
public:
    struct config {
        scheduling_group background_sg;
    };
    class impl {
    public:
        virtual ~impl() = default;
    };
private:
    std::unique_ptr<impl> _impl;
    tablet_allocator_impl& impl();
public:
    tablet_allocator(config cfg, service::migration_notifier& mn, replica::database& db,
            sharded<db::cluster_config_manager>& cluster_config_manager);
public:
    future<> stop();

    /// Returns a tablet migration plan that aims to achieve better load balance in the whole cluster.
    /// The plan is computed based on information in the given token_metadata snapshot
    /// and thus should be executed and reflected, at least as pending tablet transitions, in token_metadata
    /// before this is called again.
    ///
    /// For any given global_tablet_id there is at most one tablet_migration_info in the returned plan.
    ///
    /// To achieve full balance, do:
    ///
    ///    while (true) {
    ///        auto plan = co_await balance_tablets(get_token_metadata());
    ///        if (plan.empty()) {
    ///            break;
    ///        }
    ///        co_await execute(plan);
    ///    }
    ///
    /// It is ok to invoke the algorithm with already active tablet migrations. The algorithm will take them into account
    /// when balancing the load as if they already succeeded. This means that applying a series of migration plans
    /// produced by this function will give the same result regardless of whether applying means they are fully executed or
    /// only initiated by creating corresponding transitions in tablet metadata.
    ///
    /// The algorithm takes care of limiting the streaming load on the system, also by taking active migrations into account.
    ///
    future<migration_plan> balance_tablets(locator::token_metadata_ptr, service::topology*, db::system_keyspace*, locator::load_stats_ptr = {}, std::unordered_set<locator::host_id> = {});

    void set_load_stats(locator::load_stats_ptr);

    locator::load_stats_ptr get_load_stats();

    load_balancer_stats_manager& stats();

    void set_use_table_aware_balancing(bool);

    future<locator::tablet_map> resize_tablets(locator::token_metadata_ptr, table_id);

    /// Computes target power-of-two tablet counts for tables being migrated from
    /// vnodes to tablets.
    ///
    /// Uses make_sizing_plan() to determine target pow2 counts per table based on
    /// per-table size estimates and replication strategy.
    ///
    /// size_per_table holds the size of the data in each tablet map, keyed by
    /// the table that owns the map. For a base table with co-located tables,
    /// that is the total size of the whole co-location group.
    future<target_pow2_per_table_map> compute_migration_target_pow2s(
        const locator::tablet_aware_replication_strategy* rs,
        const size_per_table_map& size_per_table);

    /// Should be called when the node is no longer a leader.
    void on_leadership_lost();
};

/// Checks that the keyspace can be migrated from vnodes to tablets and returns its
/// replication strategy. Throws a message meant for the operator otherwise. Both the API
/// path and the topology coordinator ask this: the first so that a mistake is reported to
/// the caller directly, the second because the state can change before it picks the
/// request up.
const locator::network_topology_strategy* validate_keyspace_for_migration(
        replica::database& db, const sstring& ks_name, const topology& topo);

using rf_rack_valid = bool_class<class rf_rack_valid_tag>;

/// Checks that the replication factors of the keyspace remain valid once it uses
/// tablets. Returns rf_rack_valid::no if the keyspace will not be RF-rack-valid but is
/// allowed not to be, which the caller may warn about. Throws like
/// validate_keyspace_for_migration().
rf_rack_valid validate_rf_for_tablets_migration(const replica::database& db,
        const locator::token_metadata_ptr& tmptr,
        const locator::network_topology_strategy& nts,
        const sstring& ks_name);

/// Checks that every materialized view of the keyspace is built on every normal node.
/// Throws like validate_keyspace_for_migration().
future<> validate_keyspace_views_for_tablets_migration(
        replica::database& db,
        db::system_keyspace& sys_ks,
        const topology& topology,
        const sstring& ks_name);

/// Checks that the CDC log tables of the keyspace can be migrated.
/// Throws like validate_keyspace_for_migration().
void validate_keyspace_cdc_for_tablets_migration(
        const replica::database& db,
        const gms::feature_service& features,
        const topology& topology,
        const sstring& ks_name);

/// Builds the initial tablet map of a table being migrated from vnodes to tablets: one
/// tablet per vnode range, replicated like that vnode, additionally split at the
/// boundaries of `target_pow2` evenly spaced tablets when `target_pow2` is not 0.
/// Depends on nothing but its arguments, so it can be driven with a synthetic topology.
future<locator::tablet_map> build_tablet_map_for_migration(
        const locator::static_effective_replication_map_ptr& erm,
        size_t target_pow2 = 0);

future<bool> requires_rack_list_colocation(
        replica::database& db,
        locator::token_metadata_ptr tmptr,
        db::system_keyspace* sys_ks,
        utils::UUID request_id);

bool rf_count_per_dc_equals(const locator::replication_strategy_config_options& current, const locator::replication_strategy_config_options& next);
std::unordered_map<sstring, std::vector<sstring>> subtract_replication(const std::unordered_map<sstring, std::vector<sstring>>& left, const std::unordered_map<sstring, std::vector<sstring>>& right);

}

// Prints why an auto repair was selected: the trigger, and what the plan order weighed it by.
template <>
struct fmt::formatter<service::auto_repair_decision> : fmt::formatter<string_view> {
    auto format(const service::auto_repair_decision&, fmt::format_context& ctx) const -> decltype(ctx.out());
};

template <>
struct fmt::formatter<service::tablet_migration_info> : fmt::formatter<string_view> {
    auto format(const service::tablet_migration_info&, fmt::format_context& ctx) const -> decltype(ctx.out());
};
