/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/pitr/base_scheduler.hh"

#include <algorithm>
#include <ranges>

#include <fmt/ranges.h>
#include <seastar/core/coroutine.hh>
#include <seastar/core/metrics.hh>
#include <seastar/core/sleep.hh>
#include <seastar/coroutine/maybe_yield.hh>

#include "cql3/query_processor.hh"
#include "data_dictionary/data_dictionary.hh"
#include "db/cluster_config_registry.hh"
#include "db/pitr/base.hh"
#include "db/pitr/base_cut.hh"
#include "db/pitr/pitr.hh"
#include "db/snapshot-ctl.hh"
#include "db/snapshot_types.hh"
#include "db/system_distributed_keyspace.hh"
#include "db/system_keyspace.hh"
#include "db_clock.hh"
#include "gms/feature_service.hh"
#include "gms/gossiper.hh"
#include "locator/token_metadata.hh"
#include "replica/database.hh"
#include "schema/schema.hh"
#include "service/migration_manager.hh"
#include "service/raft/raft_group0.hh"
#include "service/raft/raft_group0_client.hh"
#include "service/storage_proxy.hh"
#include "utils/error_injection.hh"
#include "utils/log.hh"

namespace db::pitr {

static logging::logger blogger("pitr_base");

namespace reg = db::cluster_config_registry;

// The tables of one base are backed up or fail together, and a base of very
// many tables takes long. The next base follows immediately.
static constexpr size_t MAX_TABLES_IN_BASE = 256;

static constexpr auto MIN_RETRY_DELAY = std::chrono::seconds(5);
static constexpr auto MAX_RETRY_DELAY = std::chrono::minutes(5);

// How often to look for snapshots that were not deleted.
static constexpr auto CLEANUP_INTERVAL = std::chrono::minutes(10);

// How often to compare the encryption of the nodes, when nothing tells that it
// may have changed. For example, someone may have replaced a key file.
static constexpr auto COMPARISON_INTERVAL = std::chrono::hours(1);

static api::timestamp_type to_writetime(db_clock::time_point t) {
    return std::chrono::duration_cast<std::chrono::microseconds>(t.time_since_epoch()).count();
}

// How often to check if a table needs a base, when nothing tells that it does.
static lowres_clock::duration check_interval() {
    const auto ms = utils::get_local_injector().inject_parameter<int64_t>("pitr_base_check_interval_ms");
    return ms ? std::chrono::milliseconds(*ms) : std::chrono::seconds(10);
}

static auto table_names(const utils::chunked_vector<open_period>& tables) {
    return tables | std::views::transform([] (const open_period& t) { return fmt::format("{}.{}", t.keyspace_name, t.table_name); });
}

// The time that the table was last backed up without the commitlog, or nullopt
// if it never was in this period.
static std::optional<api::timestamp_type> base_time(const open_period& t) {
    if (t.period.last_base) {
        return t.period.last_base;
    }
    // A table that was empty is like one with a base that has nothing.
    return t.period.starts_empty && !t.period.older_writes_until ? std::make_optional(t.period.first_time()) : std::nullopt;
}

utils::chunked_vector<open_period> choose_tables_for_base(utils::chunked_vector<open_period> tables, api::timestamp_type now, std::chrono::seconds interval) {
    const api::timestamp_type interval_us = std::chrono::microseconds(interval).count();
    const auto age_is_at_least = [&] (const open_period& t, api::timestamp_type age) {
        const auto time = base_time(t);
        return !time || now - *time >= age;
    };
    const bool interval_passed = std::ranges::any_of(tables, [&] (const open_period& t) { return base_time(t) && age_is_at_least(t, interval_us); });
    const auto not_chosen = std::ranges::remove_if(tables, [&] (const open_period& t) {
        // Tables that got their first bases at different times get the next ones
        // together, because each base is a snapshot, a topology operation.
        return base_time(t) && !(interval_passed && age_is_at_least(t, interval_us / 2));
    });
    tables.erase(not_chosen.begin(), not_chosen.end());
    // Those without a base first, then the oldest base first.
    std::ranges::sort(tables, {}, [] (const open_period& t) { return std::pair(base_time(t), t.table); });
    return tables;
}

base_scheduler::base_scheduler(cql3::query_processor& qp, service::migration_manager& mm, service::raft_group0& group0, snapshot_ctl& snapshots,
        cluster_config_manager& ccm, const locator::shared_token_metadata& stm, const gms::gossiper& gossiper)
    : _qp(qp)
    , _mm(mm)
    , _group0(group0)
    , _snapshots(snapshots)
    , _ccm(ccm)
    , _stm(stm)
    , _gossiper(gossiper)
    , _changed_periods{db::system_keyspace::continuous_backup_periods()}
    , _max_tables(MAX_TABLES_IN_BASE)
{
}

future<> base_scheduler::start_scheduling() {
    register_metrics();
    _mm.get_notifier().register_listener(this);
    const auto on_option_change = [this] (const reg::option&, const cluster_config_manager::lookup_context&, std::optional<sstring>) {
        wake_up();
        return make_ready_future<>();
    };
    _enabled_callback = _ccm.register_config_callback(sstring(reg::option_name::continuous_backup_enabled), on_option_change);
    _interval_callback = _ccm.register_config_callback(sstring(reg::option_name::continuous_backup_snapshot_interval_seconds), on_option_change);
    // For example, after a TRUNCATE.
    _changed_periods.start(_group0.client(), [this] {
        _compare_again = true;
        wake_up();
    });
    _leadership_observer.emplace(_group0.observe_leadership([this] (bool is_leader) {
        _is_leader = is_leader;
        // The previous leader may have left a snapshot.
        _new_leader = is_leader;
        _next_cleanup = {};
        if (!is_leader && _round_as) {
            _round_as->request_abort();
        }
        wake_up();
    }));
    _fiber = fiber();
    return make_ready_future<>();
}

future<> base_scheduler::stop() {
    if (this_shard_id() != 0) {
        co_return;
    }
    _changed_periods.stop();
    _leadership_observer.reset();
    _as.request_abort();
    if (_round_as) {
        _round_as->request_abort();
    }
    wake_up();
    co_await std::exchange(_fiber, make_ready_future<>());
    co_await _enabled_callback.stop();
    co_await _interval_callback.stop();
    co_await _mm.get_notifier().unregister_listener(this);
    _metrics.clear();
}

void base_scheduler::on_update_column_family(const sstring& ks_name, const sstring& cf_name, bool columns_changed) {
    _compare_again = true;
    wake_up();
}

void base_scheduler::wake_up() noexcept {
    _wake_up = true;
    _changed.broadcast();
}

future<> base_scheduler::fiber() {
    while (true) {
        const auto something_changed = [this] { return _as.abort_requested() || (_is_leader && _wake_up); };
        if (_is_leader) {
            auto deadline = lowres_clock::now() + check_interval();
            if (_next_attempt > lowres_clock::now()) {
                deadline = std::min(deadline, _next_attempt);
            }
            try {
                co_await _changed.when(deadline, something_changed);
            } catch (const condition_variable_timed_out&) {
            }
        } else {
            _open_periods.clear();
            _changed_periods.forget();
            _oldest_base.reset();
            _encryption_differences = {};
            _compared_nodes.clear();
            co_await _changed.when(something_changed);
        }
        if (_as.abort_requested()) {
            co_return;
        }
        if (!_is_leader) {
            continue;
        }
        _wake_up = false;
        auto& as = _round_as.emplace();
        std::exception_ptr error;
        try {
            co_await round(as);
        } catch (...) {
            error = std::current_exception();
        }
        if (error && !as.abort_requested()) {
            on_failure(std::move(error));
        } else if (error) {
            // This wasn't because of the tables. This node isn't the leader any
            // more, and if it is again one day, it begins anew.
            _failed.clear();
            _max_tables = MAX_TABLES_IN_BASE;
        }
        _snapshot_taken = false;
        _round_as.reset();
    }
}

future<utils::chunked_vector<open_period>> base_scheduler::find_tables() {
    auto changes = _changed_periods.take();
    std::exception_ptr error;
    try {
        co_await update_open_periods(_qp, changes, _open_periods);
    } catch (...) {
        error = std::current_exception();
        _changed_periods.put_back(std::move(changes));
    }
    if (error) {
        co_await coroutine::return_exception_ptr(std::move(error));
    }
    utils::chunked_vector<open_period> tables;
    for (const auto& [table, period] : _open_periods) {
        tables.push_back({.keyspace_name = table.keyspace_name, .table_name = table.table_name, .table = table.table, .period = period});
        co_await coroutine::maybe_yield();
    }
    // A table that is being restored doesn't have all its data yet.
    const auto ready = tables_to_cut(_snapshots.db().local(), _ccm, tables | std::views::transform(&open_period::table) | std::ranges::to<std::unordered_set>())
            | std::ranges::to<std::unordered_set>();
    const auto not_ready = std::ranges::remove_if(tables, [&] (const open_period& t) { return !ready.contains(t.table); });
    tables.erase(not_ready.begin(), not_ready.end());
    _oldest_base.reset();
    if (!tables.empty()) {
        const auto& oldest = *std::ranges::min_element(tables, {}, [] (const open_period& t) { return base_time(t).value_or(t.period.first_time()); });
        _oldest_base = base_time(oldest).value_or(oldest.period.first_time());
    }
    co_return tables;
}

future<> base_scheduler::correct_starts(utils::chunked_vector<open_period>& tables, abort_source& as) {
    const auto now = api::new_timestamp();
    const auto is_early = [&] (const open_period& t) { return !t.period.real_start && t.period.start - now > max_early_start; };
    if (std::ranges::none_of(tables, is_early)) {
        co_return;
    }
    blogger.warn("The timestamps of schema changes are in the future, so either the clock of some node was ahead and was corrected, or the clock of "
            "this node is behind. Tables whose continuous backup began meanwhile can be restored to the times since then, but what was written with "
            "a clock that was ahead has later timestamps");
    while (true) {
        try {
            service::group0_batch mc(co_await _mm.start_group0_operation(std::nullopt, &as));
            utils::chunked_vector<mutation> mutations;
            for (const auto& t : tables) {
                if (is_early(t)) {
                    co_await record_real_start(_qp, t, now, mutations, mc.write_timestamp());
                }
            }
            if (!mutations.empty()) {
                mc.add_mutations(std::move(mutations));
                auto [muts, guard] = co_await std::move(mc).extract();
                co_await _mm.announce(std::move(muts), std::move(guard), "Correct when continuous backup of tables began", std::nullopt, &as);
            }
            break;
        } catch (const service::group0_concurrent_modification&) {
            blogger.debug("Concurrent change of group0 while correcting when continuous backup of tables began, trying again");
        } catch (...) {
            // The snapshots should not wait for this.
            as.check();
            blogger.info("Failed to correct when continuous backup of tables began, will try again: {}", std::current_exception());
            co_return;
        }
    }
    for (auto& t : tables) {
        if (is_early(t)) {
            t.period.real_start = now;
        }
    }
}

future<> base_scheduler::round(abort_source& as) {
    if (!_qp.db().features().point_in_time_recovery) {
        co_return;
    }
    // Also for the metrics, if this waits for a node that is down.
    auto tables = co_await find_tables();
    co_await correct_starts(tables, as);
    co_await compare_encryption(tables);
    if (_new_leader) {
        if (lowres_clock::now() < _next_attempt) {
            co_return;
        }
        co_await continue_base(as);
        _new_leader = false;
        _next_delay = {};
        _last_warning.reset();
        tables = co_await find_tables();
    }
    if (lowres_clock::now() >= _next_cleanup) {
        try {
            co_await delete_old_snapshots(as);
            _next_cleanup = lowres_clock::now() + CLEANUP_INTERVAL;
        } catch (...) {
            // This is normal, for example, if the snapshot is still being taken.
            blogger.debug("Failed to look for old snapshots and delete them, will try again: {}", std::current_exception());
        }
        as.check();
    }
    if (std::erase_if(_failed, [&] (const auto& f) { return !std::ranges::contains(tables, f.first, &open_period::table); }) && _failed.empty() && _next_attempt > lowres_clock::now()) {
        // For example, they were all dropped.
        blogger.info("The tables whose last snapshot failed don't need it any more. Not waiting before the snapshot of other tables");
        _next_attempt = {};
        _next_delay = {};
    }

    tables = choose_tables_for_base(std::move(tables), to_writetime(db_clock::now()), interval());
    if (tables.empty() || lowres_clock::now() < _next_attempt) {
        co_return;
    }
    check_nodes();
    // Tables whose last base failed are after the others.
    std::ranges::sort(tables, {}, [&] (const open_period& t) {
        const auto it = _failed.find(t.table);
        return std::tuple(it == _failed.end() ? 0 : it->second, base_time(t), t.table);
    });
    if (tables.size() > _max_tables) {
        tables.erase(tables.begin() + _max_tables, tables.end());
    }
    const auto ids = tables | std::views::transform(&open_period::table) | std::ranges::to<utils::chunked_vector<table_id>>();
    // If this fails, include fewer tables in the next base, and prefer others. So
    // if a table fails every time, soon only this table has no bases.
    _max_tables = std::max<size_t>(1, ids.size() / 2);
    ++_attempts;
    for (auto id : ids) {
        _failed[id] = _attempts;
    }
    _snapshot_taken = true;
    std::exception_ptr error;
    try {
        co_await take_base(tables, as);
    } catch (...) {
        error = std::current_exception();
    }
    if (error) {
        as.check();
        // If a table was dropped meanwhile, this is normal, and the others
        // should not wait. This can't repeat forever, because each time there is
        // one table less.
        bool all_open = true;
        for (const auto& t : tables) {
            all_open = all_open && co_await is_open(_qp, t);
        }
        if (all_open) {
            std::rethrow_exception(std::move(error));
        }
        blogger.info("Failed to take a snapshot of tables with continuous backup, one of which was dropped, truncated or doesn't have continuous "
                "backup any more. Trying again without it. The error: {}", error);
    }
    for (auto id : ids) {
        _failed.erase(id);
    }
    if (error) {
        _max_tables = MAX_TABLES_IN_BASE;
        wake_up();
        co_return;
    }
    _max_tables = std::min(MAX_TABLES_IN_BASE, ids.size() * 2);
    ++_bases;
    _next_delay = {};
    _last_warning.reset();
    // There may be more tables that need a base.
    wake_up();
}

future<> base_scheduler::compare_encryption(const utils::chunked_vector<open_period>& tables) {
    std::unordered_map<locator::host_id, int32_t> nodes;
    _stm.get()->get_topology().for_each_node([&] (const locator::node& node) {
        if (const auto state = _gossiper.get_endpoint_state_ptr(node.host_id()); state && node.is_member() && _gossiper.is_alive(node.host_id())) {
            nodes.emplace(node.host_id(), state->get_heart_beat_state().get_generation().value());
        }
    });
    const auto since = lowres_clock::now() - _last_comparison;
    if (nodes == _compared_nodes && since < (_compare_again ? check_interval() : COMPARISON_INTERVAL)) {
        co_return;
    }
    _last_comparison = lowres_clock::now();
    _compare_again = false;
    try {
        auto differences = co_await find_encryption_differences(_qp, tables);
        const bool nodes_changed = nodes != _compared_nodes;
        _compared_nodes = std::move(nodes);
        _compare_again |= differences.failed;
        if (!differences.count && differences.incomplete && _encryption_differences.count) {
            // Maybe only because the node that was different is down now.
            co_return;
        }
        if (differences.description != _encryption_differences.description) {
            if (differences.count) {
                // Maybe there is only another table with the same problem.
                const bool warn = nodes_changed || differences.count != _encryption_differences.count;
                blogger.log(warn ? log_level::warn : log_level::info, "The nodes don't encrypt the tables with continuous backup in the same way, "
                        "so what some nodes back up may be impossible to restore, or may not be encrypted. {}", differences.description);
            } else {
                blogger.info("All the nodes encrypt the tables with continuous backup in the same way now");
            }
        }
        _encryption_differences = std::move(differences);
    } catch (...) {
        blogger.info("Failed to compare the encryption of the nodes, will try again: {}", std::current_exception());
        _compare_again = true;
    }
}

void base_scheduler::on_failure(std::exception_ptr error) {
    ++_errors;
    // Each snapshot flushes the memtables of its tables, so even if they always
    // fail, don't take them more often than if they succeed.
    const auto max_delay = _snapshot_taken ? std::max<lowres_clock::duration>(MAX_RETRY_DELAY, interval()) : MAX_RETRY_DELAY;
    _next_delay = std::clamp<lowres_clock::duration>(_next_delay * 2, std::min<lowres_clock::duration>(MIN_RETRY_DELAY, check_interval()), max_delay);
    _next_attempt = lowres_clock::now() + _next_delay;
    // Don't fill the log with the same warning while a node is down.
    const bool warn = !_last_warning || lowres_clock::now() - *_last_warning >= interval();
    if (warn) {
        _last_warning = lowres_clock::now();
    }
    blogger.log(warn ? log_level::warn : log_level::info, "Failed to take a snapshot of the tables with continuous backup, will try again. "
            "The backup is still complete, but until there is a new snapshot, a restore needs to write again more of the commitlog. The error: {}", error);
}

void base_scheduler::check_nodes() const {
    std::vector<sstring> down;
    _stm.get()->get_topology().for_each_node([&] (const locator::node& node) {
        if (node.is_member() && !node.is_excluded() && !_gossiper.is_alive(node.host_id())) {
            down.push_back(fmt::format("{}", node.host_id()));
        }
    });
    if (!down.empty()) {
        throw std::runtime_error(fmt::format("These nodes are down: {}. A node that will not return should be removed or replaced, "
                "or marked as permanently down with \"nodetool excludenode\"", fmt::join(down, ", ")));
    }
}

future<> base_scheduler::take_base(utils::chunked_vector<open_period> tables, abort_source& as) {
    const auto tag = make_base_name(db_clock::now());
    blogger.info("Taking the snapshot {} of {} tables with continuous backup", tag, tables.size());
    blogger.debug("The snapshot {} is of {}", tag, fmt::join(table_names(tables), ", "));
    std::unordered_multimap<sstring, sstring> names;
    for (const auto& t : tables) {
        names.emplace(t.keyspace_name, t.table_name);
    }
    std::exception_ptr error;
    try {
        co_await _snapshots.sp().local().snapshot_keyspace(std::move(names), tag, {}, &as);
        const auto with_base = co_await finish_base(tag, as);
        for (const auto& t : tables) {
            // If this isn't the period that it had, this is normal.
            if (!with_base.contains(t.table) && co_await is_open(_qp, t)) {
                throw std::runtime_error(fmt::format("The snapshot {} of {}.{} doesn't have the positions in the commitlog", tag, t.keyspace_name, t.table_name));
            }
        }
    } catch (...) {
        error = std::current_exception();
    }
    // If this node isn't the leader any more, the new leader does this.
    as.check();
    try {
        co_await delete_snapshot(tag, as);
    } catch (...) {
        blogger.warn("Failed to delete the snapshot {}, will try again: {}", tag, std::current_exception());
        _next_cleanup = {};
    }
    if (error) {
        std::rethrow_exception(std::move(error));
    }
    blogger.info("Backed up the snapshot {}", tag);
}

future<> base_scheduler::continue_base(abort_source& as) {
    // The previous leader may have asked for a snapshot that wasn't taken yet.
    // Its request is in group0, so the snapshot will be taken.
    co_await _snapshots.sp().local().wait_for_snapshots([] (const sstring& tag) { return is_base_name(tag); }, as);
    snapshot_table_helper sth(_qp);
    std::optional<sstring> last;
    for (const auto& tag : co_await sth.get_snapshot_tags()) {
        // The names sort by time. Usually there is only one.
        if (is_base_name(tag) && (!last || tag > *last) && co_await sth.find_committed_snapshot_name(tag)) {
            last = tag;
        }
    }
    if (!last) {
        co_return;
    }
    // Each node uploads its own part, so if one of them is down, wait for it. A
    // new snapshot would wait for it too.
    check_nodes();
    blogger.info("Continuing to back up the snapshot {}, which the previous leader took", *last);
    try {
        if ((co_await finish_base(*last, as)).empty()) {
            blogger.info("None of the tables of the snapshot {} needs it any more", *last);
            co_return;
        }
        ++_bases;
        blogger.info("Backed up the snapshot {}", *last);
    } catch (...) {
        as.check();
        ++_errors;
        // For example, a node that had a part of it was removed.
        blogger.warn("Failed to back up the snapshot {} of the previous leader. Deleting it, and a new one will be taken. The error: {}",
                *last, std::current_exception());
    }
    // delete_old_snapshots() deletes it.
}

future<std::unordered_set<table_id>> base_scheduler::finish_base(const sstring& tag, abort_source& as) {
    snapshot_table_helper sth(_qp);
    const auto name = co_await sth.find_committed_snapshot_name(tag);
    if (!name) {
        throw std::runtime_error(fmt::format("The snapshot {} doesn't exist", tag));
    }
    const auto tables = co_await read_tables(*name);
    co_await utils::get_local_injector().inject("pitr_base_pause_before_upload", utils::wait_for_message(std::chrono::minutes(5), &as));
    co_await upload(tag, *name, tables, as);
    co_await utils::get_local_injector().inject("pitr_base_pause_after_upload", utils::wait_for_message(std::chrono::minutes(5), &as));
    co_await record(tag, tables, as);
    co_return tables | std::views::transform([] (const table_in_snapshot& t) { return t.table.table; }) | std::ranges::to<std::unordered_set>();
}

future<utils::chunked_vector<base_scheduler::table_in_snapshot>> base_scheduler::read_tables(const sstring& snapshot_name) const {
    snapshot_table_helper sth(_qp);
    auto periods = co_await read_open_periods(_qp);
    utils::chunked_vector<table_in_snapshot> ret;
    for (const auto& t : co_await sth.get_snapshot_tables(snapshot_name)) {
        const auto cut = co_await sth.get_snapshot_cut(snapshot_name, t.keyspace_name, t.table_name);
        if (!cut || !cut->can_be_base()) {
            continue;
        }
        const auto period = std::ranges::find_if(periods, [&] (const open_period& p) { return p.table == t.table_id && p.period.start == cut->period_start; });
        if (period == periods.end()) {
            continue;
        }
        const auto time = std::ranges::max(cut->nodes | std::views::values | std::views::transform(&snapshot_node_cut::cut_time));
        // The nodes' clocks may differ, but the snapshot was taken after the
        // period began.
        ret.push_back({*period, std::max(to_writetime(time), period->period.first_time())});
    }
    co_return ret;
}

future<> base_scheduler::upload(const sstring& tag, const sstring& snapshot_name, const utils::chunked_vector<table_in_snapshot>& tables, abort_source& as) {
    if (const auto name = utils::get_local_injector().inject_parameter<std::string_view>("pitr_base_fail_table");
            name && std::ranges::contains(tables, *name, [] (const table_in_snapshot& t) -> const sstring& { return t.table.table_name; })) {
        throw std::runtime_error("Error injected by pitr_base_fail_table");
    }
    const auto location = co_await read_location(_qp);
    if (!location) {
        throw std::runtime_error("continuous_backup_location is not set");
    }
    std::unordered_map<sstring, snapshot_dc_location> locations;
    for (const auto& dc : _stm.get()->get_topology().get_datacenters()) {
        locations.emplace(dc, snapshot_dc_location{.endpoint = location->endpoint, .bucket = location->bucket, .prefix = location->prefix});
    }
    snapshot_table_helper sth(_qp);
    // The upload fails if one of the tables is dropped. Trying again continues
    // from the same place, without that table, so this is better than to begin
    // with a new snapshot.
    constexpr int max_attempts = 5;
    for (int attempt = 1; ; ++attempt) {
        std::unordered_multimap<sstring, sstring> names;
        for (const auto& t : tables) {
            if (_qp.db().try_find_table(t.table.table)) {
                names.emplace(t.table.keyspace_name, t.table.table_name);
            }
        }
        if (names.empty()) {
            co_return;
        }
        // If the backup already ended, trying to continue it is an error.
        for (const auto& done : co_await sth.get_snapshot_remote_locations(snapshot_name)) {
            const auto it = locations.find(done.datacenter);
            if (it != locations.end() && it->second == done.location && done.state >= snapshot_state::remote_and_local) {
                locations.erase(it);
            }
        }
        if (locations.empty()) {
            co_return;
        }
        std::exception_ptr error;
        try {
            // Delete each file as soon as it is uploaded: a snapshot takes disk
            // space for files that compaction already replaced.
            const auto id = co_await _snapshots.start_global_backup(locations, std::move(names), tag, true);
            co_await _snapshots.wait_for_task(id, as);
            co_return;
        } catch (...) {
            error = std::current_exception();
        }
        if (as.abort_requested() || attempt == max_attempts) {
            std::rethrow_exception(std::move(error));
        }
        blogger.info("Failed to back up the snapshot {}, will try again: {}", tag, error);
        co_await sleep_abortable(std::chrono::milliseconds(500) * (1 << attempt), as);
    }
}

future<> base_scheduler::record(const sstring& tag, const utils::chunked_vector<table_in_snapshot>& tables, abort_source& as) {
    while (true) {
        try {
            service::group0_batch mc(co_await _mm.start_group0_operation(std::nullopt, &as));
            utils::chunked_vector<mutation> mutations;
            for (const auto& t : tables) {
                // Does nothing if the period ended after read_tables().
                co_await record_base(_qp, t.table, t.time, mutations, mc.write_timestamp());
            }
            if (mutations.empty()) {
                break;
            }
            mc.add_mutations(std::move(mutations));
            auto [muts, guard] = co_await std::move(mc).extract();
            co_await _mm.announce(std::move(muts), std::move(guard), fmt::format("Record the snapshot {} for point-in-time recovery", tag), std::nullopt, &as);
            break;
        } catch (const service::group0_concurrent_modification&) {
            blogger.debug("Concurrent change of group0 while recording the snapshot {}, trying again", tag);
        }
    }
}

future<> base_scheduler::delete_old_snapshots(abort_source& as) {
    snapshot_table_helper sth(_qp);
    for (const auto& tag : co_await sth.get_snapshot_tags()) {
        if (is_base_name(tag)) {
            blogger.info("Deleting the snapshot {}, which wasn't deleted when it was no longer needed", tag);
            co_await delete_snapshot(tag, as);
        }
    }
}

future<> base_scheduler::delete_snapshot(const sstring& tag, abort_source& as) {
    snapshot_table_helper sth(_qp);
    if ((co_await sth.get_snapshot_attempts(tag)).empty()) {
        // It failed, and left nothing.
        co_return;
    }
    const auto id = co_await _snapshots.clear_cluster_snapshot(tag);
    co_await _snapshots.wait_for_task(id, as);
}

std::chrono::seconds base_scheduler::interval() const {
    if (const auto seconds = utils::get_local_injector().inject_parameter<int64_t>("pitr_base_interval_seconds")) {
        return std::chrono::seconds(*seconds);
    }
    static const auto& opt = *reg::find(reg::option_name::continuous_backup_snapshot_interval_seconds);
    return std::chrono::seconds(_ccm.resolve_integer_config(opt, {}));
}

void base_scheduler::register_metrics() {
    namespace sm = seastar::metrics;
    _metrics.add_group("pitr", {
        sm::make_counter("snapshots", _bases,
                sm::description("Number of snapshots of tables with continuous backup that this node took, and all the nodes uploaded, because a "
                        "point-in-time restore starts from a snapshot. Only the group0 leader does this")),
        sm::make_counter("snapshot_errors", _errors,
                sm::description("Number of such snapshots that failed. They are retried")),
        sm::make_gauge("oldest_snapshot_age_seconds", [this] {
            // The clock of another node may be ahead of ours.
            return _oldest_base ? std::max(0.0, std::chrono::duration<double>(std::chrono::microseconds(to_writetime(db_clock::now()) - *_oldest_base)).count()) : 0;
        }, sm::description("On the group0 leader, how long ago the last such snapshot was taken, of the table for which this is the longest. "
                        "0 on the other nodes")),
        sm::make_gauge("encryption_differences", [this] { return _encryption_differences.count; },
                sm::description("On the group0 leader, how many encryption keys of tables with continuous backup are in a local file that isn't the same "
                        "on all the nodes, and 1 more if the nodes don't have the same user_info_encryption. Then a part of the backup may be "
                        "impossible to restore, or not encrypted. The log says what is different. 0 on the other nodes")),
    });
}

}
