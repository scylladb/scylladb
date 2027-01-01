/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/pitr/backup_period.hh"

#include <fmt/format.h>
#include <seastar/core/coroutine.hh>
#include <seastar/coroutine/maybe_yield.hh>

#include "alternator/executor_util.hh"
#include "cql3/query_processor.hh"
#include "cql3/statements/cluster_config_read.hh"
#include "cql3/untyped_result_set.hh"
#include "data_dictionary/data_dictionary.hh"
#include "data_dictionary/keyspace_metadata.hh"
#include "db/cluster_config_registry.hh"
#include "db/pitr/pitr.hh"
#include "db/pitr/schema_history.hh"
#include "db/schema_tables.hh"
#include "db/system_keyspace.hh"
#include "gms/feature_service.hh"
#include "schema/schema.hh"
#include "service/client_state.hh"
#include "service/query_state.hh"
#include "utils/log.hh"

// Defined in replica/distributed_loader.cc.
bool is_internal_keyspace(std::string_view name);

namespace db::pitr {

static logging::logger plogger("pitr_periods");

namespace reg = db::cluster_config_registry;

static enabled_option option_in(const std::map<sstring, sstring>& configs) {
    auto it = configs.find(sstring(reg::option_name::continuous_backup_enabled));
    return it != configs.end() ? std::make_optional(it->second == "true") : std::nullopt;
}

static future<enabled_option> stored_cluster_option(cql3::query_processor& qp) {
    co_return option_in(co_await cql3::statements::read_configs_column(qp,
            fmt::format("SELECT configs FROM system_schema.{} WHERE cluster_name = ?", db::schema_tables::SCYLLA_CLUSTERS),
            {sstring(db::schema_tables::CLUSTER_CONFIG_SINGLETON_KEY)}));
}

static future<enabled_option> stored_table_option(cql3::query_processor& qp, const schema& s) {
    co_return option_in(co_await cql3::statements::read_configs_column(qp,
            fmt::format("SELECT configs FROM system_schema.{} WHERE keyspace_name = ? AND table_name = ?", db::schema_tables::SCYLLA_TABLES),
            {sstring(s.ks_name()), sstring(s.cf_name())}));
}

// Whether the table has continuous backup, with these options.
static bool is_backed_up(cql3::query_processor& qp, const data_dictionary::keyspace_metadata& ks, const schema& s,
        enabled_option table_option, enabled_option cluster_option) {
    const bool enabled = table_option.or_else([&] { return option_in(ks.config_options()); })
            .or_else([&] { return cluster_option; })
            .value_or(false);
    return enabled && !unsupported_reason(ks, s);
}

static data_value optional_time(std::optional<api::timestamp_type> t) {
    return t ? data_value(*t) : data_value::make_null(long_type);
}

// Replaces the period of this table that has the same start, if there is one.
static future<> add_period_mutation(cql3::query_processor& qp, const schema& s, const backup_period& p, int32_t ttl,
        utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) {
    static thread_local service::client_state cs(service::client_state::internal_tag{});
    service::query_state state(cs, empty_service_permit());
    auto muts = co_await qp.get_mutations_internal(
            fmt::format("INSERT INTO system.{} (keyspace_name, table_name, start_writetime, end_writetime, table_id, location, starts_empty, "
                    "first_base_writetime, last_base_writetime, loading, older_writes_until, drop_writetime, real_start_writetime, last_change_writetime) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) USING TTL ?", db::system_keyspace::CONTINUOUS_BACKUP_PERIODS),
            state, timestamp, {
                s.ks_name(), s.cf_name(), p.start, optional_time(p.end), s.id().uuid(),
                p.location ? data_value(*p.location) : data_value::make_null(utf8_type), p.starts_empty,
                optional_time(p.first_base), optional_time(p.last_base), p.loading, optional_time(p.older_writes_until), optional_time(p.dropped), optional_time(p.real_start),
                p.last_change, ttl,
            });
    for (auto& m : muts) {
        mutations.push_back(std::move(m));
    }
}

// Sets the last_change of this open period, in which the command changes nothing
// else. If it does, it also sets this to the same value, so it doesn't matter
// which of the two mutations wins.
static future<> add_last_change_mutation(cql3::query_processor& qp, const schema& s, const backup_period& p,
        utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) {
    static thread_local service::client_state cs(service::client_state::internal_tag{});
    service::query_state state(cs, empty_service_permit());
    auto muts = co_await qp.get_mutations_internal(
            fmt::format("UPDATE system.{} SET last_change_writetime = ? WHERE keyspace_name = ? AND table_name = ? AND start_writetime = ?",
                    db::system_keyspace::CONTINUOUS_BACKUP_PERIODS),
            state, timestamp, {timestamp, s.ks_name(), s.cf_name(), p.start});
    for (auto& m : muts) {
        mutations.push_back(std::move(m));
    }
}

// If this timestamp of a group0 command, which is being made now, is ahead of our
// clock, returns the time by our clock. See backup_period::real_start.
static std::optional<api::timestamp_type> real_time(api::timestamp_type timestamp) {
    const auto now = api::new_timestamp();
    return timestamp - now > max_early_start ? std::make_optional(now) : std::nullopt;
}

// Begins a period like `p`, but at `timestamp`, and in the current location.
static future<> begin_period(cql3::query_processor& qp, const schema& s, backup_period p, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) {
    p.start = timestamp;
    p.last_change = timestamp;
    p.real_start = real_time(timestamp);
    if (p.real_start) {
        if (p.older_writes_until) {
            // It began after this. Maybe our clock is behind.
            p.real_start = std::min(std::max(*p.real_start, *p.older_writes_until), timestamp);
        }
        plogger.warn("The timestamp of the schema change that begins the backup of {}.{} is {} seconds ahead of this node's clock, so either the "
                "clock of some node was ahead, or the clock of this node is behind", s.ks_name(), s.cf_name(), (timestamp - *p.real_start) / 1'000'000);
    }
    p.location = co_await read_location_text(qp);
    co_await add_period_mutation(qp, s, p, 0, mutations, timestamp);
}

// Returns nullopt if no period needed to end, and otherwise the retention period
// of the table, in seconds. After it, the table can't be restored to a time
// before `timestamp`, so nothing about it needs to be kept.
static future<std::optional<int32_t>> end_period(cql3::query_processor& qp, const data_dictionary::keyspace_metadata& ks, const schema& s,
        utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp, bool dropped = false) {
    const auto periods = co_await read_backup_periods(qp, s);
    if (periods.empty() || periods.back().end) {
        co_return std::nullopt;
    }
    auto p = periods.back();
    p.end = timestamp;
    p.last_change = timestamp;
    if (dropped) {
        p.dropped = timestamp;
    }
    const int32_t retention = (co_await read_table_settings(qp, ks, s)).retention_seconds;
    co_await add_period_mutation(qp, s, p, retention, mutations, timestamp);
    co_return retention;
}

static future<> record_change(cql3::query_processor& qp, const data_dictionary::keyspace_metadata& ks, const schema& s, bool before, bool after,
        utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) {
    if (!before && after) {
        co_await begin_period(qp, s, {.starts_empty = false}, mutations, timestamp);
    } else if (before && !after) {
        co_await end_period(qp, ks, s, mutations, timestamp);
    }
}

static backup_period parse_period(const cql3::untyped_result_set_row& row) {
    return {
        .start = row.get_as<int64_t>("start_writetime"),
        .end = row.get_opt<int64_t>("end_writetime"),
        .location = row.get_opt<sstring>("location"),
        .starts_empty = row.get_as<bool>("starts_empty"),
        .older_writes_until = row.get_opt<int64_t>("older_writes_until"),
        .first_base = row.get_opt<int64_t>("first_base_writetime"),
        .last_base = row.get_opt<int64_t>("last_base_writetime"),
        .loading = row.get_as<bool>("loading"),
        .dropped = row.get_opt<int64_t>("drop_writetime"),
        .real_start = row.get_opt<int64_t>("real_start_writetime"),
        .last_change = row.get_as<int64_t>("last_change_writetime"),
        .ttl = row.get_opt<int32_t>("ttl"),
    };
}

// The rows, with what parse_period() needs.
static sstring select_periods(std::string_view where = "") {
    return fmt::format("SELECT keyspace_name, table_name, start_writetime, end_writetime, table_id, location, starts_empty, first_base_writetime, last_base_writetime, "
            "loading, older_writes_until, drop_writetime, real_start_writetime, last_change_writetime, TTL(table_id) AS ttl FROM system.{} {}", db::system_keyspace::CONTINUOUS_BACKUP_PERIODS, where);
}

// Adds the period to the last history, or begins another one if it is of another
// table. The rows should be added in the order of the table.
static void add_to_histories(auto& histories, const cql3::untyped_result_set_row& row) {
    const auto table = table_id(row.get_as<utils::UUID>("table_id"));
    // After a table is dropped, a new one may have the same ID.
    if (histories.empty() || histories.back().table != table || histories.back().dropped()) {
        histories.push_back({.keyspace_name = row.get_as<sstring>("keyspace_name"), .table_name = row.get_as<sstring>("table_name"), .table = table});
    }
    histories.back().periods.push_back(parse_period(row));
}

future<std::vector<backup_history>> read_backup_histories(cql3::query_processor& qp, const sstring& keyspace_name, const sstring& table_name) {
    const auto rows = co_await qp.execute_internal(select_periods("WHERE keyspace_name = ? AND table_name = ?"),
            {keyspace_name, table_name}, cql3::query_processor::cache_internal::yes);
    std::vector<backup_history> ret;
    for (const auto& row : *rows) {
        add_to_histories(ret, row);
    }
    co_return ret;
}

future<utils::chunked_vector<backup_history>> read_all_backup_histories(cql3::query_processor& qp) {
    utils::chunked_vector<backup_history> ret;
    co_await qp.query_internal(select_periods(), [&] (const cql3::untyped_result_set_row& row) {
        add_to_histories(ret, row);
        return make_ready_future<stop_iteration>(stop_iteration::no);
    });
    co_return ret;
}

future<> for_each_changed_history(cql3::query_processor& qp, const changed_keyspaces::changes& changes, std::function<void(backup_history)> f) {
    // Doesn't keep more than one history.
    std::vector<backup_history> last;
    const auto add = [&] (const cql3::untyped_result_set_row& row) {
        add_to_histories(last, row);
        if (last.size() > 1) {
            f(std::move(last.front()));
            last.erase(last.begin());
        }
        return make_ready_future<stop_iteration>(stop_iteration::no);
    };
    if (changes.all) {
        co_await qp.query_internal(select_periods(), add);
    }
    for (const auto& keyspace : changes.keyspaces) {
        co_await qp.query_internal(select_periods("WHERE keyspace_name = ?"), db::consistency_level::ONE, {keyspace}, 1000, add);
    }
    if (!last.empty()) {
        f(std::move(last.front()));
    }
}

future<> update_open_periods(cql3::query_processor& qp, const changed_keyspaces::changes& changes, std::map<table_key, backup_period>& periods) {
    if (changes.all) {
        periods.clear();
    }
    for (const auto& keyspace : changes.keyspaces) {
        auto it = periods.lower_bound({.keyspace_name = keyspace});
        while (it != periods.end() && it->first.keyspace_name == keyspace) {
            it = periods.erase(it);
            co_await coroutine::maybe_yield();
        }
    }
    co_await for_each_changed_history(qp, changes, [&] (backup_history h) {
        if (!h.periods.back().end && qp.db().try_find_table(h.table)) {
            periods.insert_or_assign({h.keyspace_name, h.table_name, h.table}, std::move(h.periods.back()));
        }
    });
}

bool disabling_gives_up_backup(std::string_view keyspace_name) {
    return alternator::is_alternator_keyspace(keyspace_name);
}

future<std::vector<backup_period>> read_backup_periods(cql3::query_processor& qp, const schema& s) {
    auto histories = co_await read_backup_histories(qp, s.ks_name(), s.cf_name());
    if (histories.empty() || histories.back().table != s.id() || histories.back().dropped()) {
        co_return std::vector<backup_period>();
    }
    co_return std::move(histories.back().periods);
}

future<utils::chunked_vector<open_period>> read_open_periods(cql3::query_processor& qp) {
    utils::chunked_vector<open_period> ret;
    // The rows of each table are from the oldest, and only the last period can
    // be open.
    std::optional<open_period> last;
    const auto add_last = [&] {
        if (last && !last->period.end && qp.db().try_find_table(last->table)) {
            ret.push_back(std::move(*last));
        }
        last.reset();
    };
    co_await qp.query_internal(select_periods(), [&] (const cql3::untyped_result_set_row& row) {
        open_period p{
            .keyspace_name = row.get_as<sstring>("keyspace_name"),
            .table_name = row.get_as<sstring>("table_name"),
            .table = table_id(row.get_as<utils::UUID>("table_id")),
            .period = parse_period(row),
        };
        if (last && last->table != p.table) {
            add_last();
        }
        last = std::move(p);
        return make_ready_future<stop_iteration>(stop_iteration::no);
    });
    add_last();
    co_return ret;
}

// The current state of the period, or nullopt if it ended.
static future<std::optional<backup_period>> find_open(cql3::query_processor& qp, const open_period& p) {
    const auto t = qp.db().try_find_table(p.table);
    if (!t) {
        co_return std::nullopt;
    }
    const auto periods = co_await read_backup_periods(qp, *t->schema());
    if (periods.empty() || periods.back().end || periods.back().start != p.period.start) {
        co_return std::nullopt;
    }
    co_return periods.back();
}

future<bool> is_open(cql3::query_processor& qp, const open_period& p) {
    co_return (co_await find_open(qp, p)).has_value();
}

std::vector<restorable_range> find_restorable_ranges(std::span<const backup_period> periods, bool until_disabled) {
    std::vector<restorable_range> ret;
    size_t first = 0;
    if (until_disabled && !periods.empty()) {
        const auto& last = periods.back();
        if (last.end && last.end != last.dropped) {
            return ret;
        }
        // Skip the periods from before the last time that it was enabled.
        first = periods.size() - 1;
        while (first > 0 && periods[first - 1].end == periods[first].start) {
            --first;
        }
    }
    for (; first < periods.size(); ++first) {
        const auto& p = periods[first];
        const auto earliest = p.starts_empty ? std::optional(p.first_time()) : p.first_base;
        // The next one may have really begun before this one ended.
        const auto next = first + 1 < periods.size() ? periods[first + 1].first_time() : api::max_timestamp;
        const auto latest = p.end.transform([&] (api::timestamp_type end) { return std::min(end, next) - 1; });
        if (earliest && (!latest || *earliest <= *latest)) {
            ret.push_back({.period = p, .earliest = *earliest, .latest = latest});
        }
    }
    return ret;
}

std::vector<restorable_range> find_restorable_ranges(const backup_history& history) {
    return find_restorable_ranges(history.periods, disabling_gives_up_backup(history.keyspace_name));
}

future<> record_create_table(cql3::query_processor& qp, const data_dictionary::keyspace_metadata& ks, const schema& s, enabled_option table_option,
        new_table_data data, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) {
    if (qp.db().features().point_in_time_recovery && is_backed_up(qp, ks, s, table_option, co_await stored_cluster_option(qp))) {
        co_await begin_period(qp, s, {
            .starts_empty = data != new_table_data::other,
            .older_writes_until = data == new_table_data::reused_id ? std::make_optional(real_time(timestamp).value_or(timestamp)) : std::nullopt,
        }, mutations, timestamp);
    }
}

future<> record_alter_table(cql3::query_processor& qp, const data_dictionary::keyspace_metadata& ks, const schema& old_schema, const schema& new_schema,
        std::optional<enabled_option> table_option, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) {
    if (!qp.db().features().point_in_time_recovery) {
        co_return;
    }
    const auto cluster_option = co_await stored_cluster_option(qp);
    const auto old_option = co_await stored_table_option(qp, old_schema);
    co_await record_change(qp, ks, old_schema, is_backed_up(qp, ks, old_schema, old_option, cluster_option),
            is_backed_up(qp, ks, new_schema, table_option.value_or(old_option), cluster_option), mutations, timestamp);
}

future<> record_alter_keyspace(cql3::query_processor& qp, const data_dictionary::keyspace_metadata& old_ks, const data_dictionary::keyspace_metadata& new_ks,
        utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) {
    if (!qp.db().features().point_in_time_recovery) {
        co_return;
    }
    const auto cluster_option = co_await stored_cluster_option(qp);
    for (const auto& [name, s] : old_ks.cf_meta_data()) {
        const auto table_option = co_await stored_table_option(qp, *s);
        co_await record_change(qp, old_ks, *s, is_backed_up(qp, old_ks, *s, table_option, cluster_option),
                is_backed_up(qp, new_ks, *s, table_option, cluster_option), mutations, timestamp);
    }
}

future<> record_alter_cluster(cql3::query_processor& qp, enabled_option cluster_option, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) {
    if (!qp.db().features().point_in_time_recovery) {
        co_return;
    }
    const auto old_option = co_await stored_cluster_option(qp);
    if (old_option.value_or(false) == cluster_option.value_or(false)) {
        co_return;
    }
    for (const auto& ks : qp.db().get_keyspaces()) {
        const auto metadata = ks.metadata();
        if (is_internal_keyspace(metadata->name()) || option_in(metadata->config_options())) {
            // It can't have continuous backup, or doesn't use the cluster's
            // option.
            continue;
        }
        for (const auto& [name, s] : metadata->cf_meta_data()) {
            const auto table_option = co_await stored_table_option(qp, *s);
            co_await record_change(qp, *metadata, *s, is_backed_up(qp, *metadata, *s, table_option, old_option),
                    is_backed_up(qp, *metadata, *s, table_option, cluster_option), mutations, timestamp);
        }
    }
}

// Ends the period of the table, if it has one, and begins another, like `next`.
static future<> begin_another_period(cql3::query_processor& qp, table_id table, backup_period next, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) {
    if (!qp.db().features().point_in_time_recovery) {
        co_return;
    }
    const auto t = qp.db().try_find_table(table);
    if (!t) {
        co_return;
    }
    const auto s = t->schema();
    if (co_await end_period(qp, *qp.db().find_keyspace(s->ks_name()).metadata(), *s, mutations, timestamp)) {
        co_await begin_period(qp, *s, next, mutations, timestamp);
    }
}

future<> record_truncate_table(cql3::query_processor& qp, table_id table, api::timestamp_type requested, db_clock::time_point request_clock,
        utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) {
    // Writes that were made after the request are not older than this.
    const auto by_clock = std::chrono::duration_cast<std::chrono::microseconds>(request_clock.time_since_epoch()).count();
    if (by_clock > 0 && requested - by_clock > max_early_start) {
        requested = by_clock;
    }
    return begin_another_period(qp, table, {.starts_empty = true, .older_writes_until = requested}, mutations, timestamp);
}

future<> record_loaded_sstables(cql3::query_processor& qp, table_id table, bool done, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) {
    return begin_another_period(qp, table, {.starts_empty = false, .loading = !done}, mutations, timestamp);
}

future<> record_base(cql3::query_processor& qp, const open_period& p, api::timestamp_type time, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) {
    auto period = co_await find_open(qp, p);
    if (!period) {
        co_return;
    }
    if (!period->first_base) {
        period->first_base = time;
        period->last_change = timestamp;
    }
    period->last_base = std::max(period->last_base.value_or(time), time);
    // It exists, or it wouldn't have a period.
    const auto s = qp.db().try_find_table(p.table)->schema();
    co_await add_period_mutation(qp, *s, *period, 0, mutations, timestamp);
}

future<> record_real_start(cql3::query_processor& qp, const open_period& p, api::timestamp_type now, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) {
    auto period = co_await find_open(qp, p);
    if (period && !period->real_start) {
        period->real_start = std::max(now, period->older_writes_until.value_or(now));
        period->last_change = timestamp;
        co_await add_period_mutation(qp, *qp.db().try_find_table(p.table)->schema(), *period, 0, mutations, timestamp);
    }
}

// How long to keep the schema that the table `s` has now, which the command
// changes, in seconds, or nullopt if no restore can need it.
static future<std::optional<int32_t>> schema_retention(cql3::query_processor& qp, const schema& s) {
    const auto periods = co_await read_backup_periods(qp, s);
    // If continuous backup was disabled, this is the schema from before that,
    // unless it was already changed since then.
    if (periods.empty() || (periods.back().end && disabling_gives_up_backup(s.ks_name()))) {
        co_return std::nullopt;
    }
    co_return (co_await read_table_settings(qp, *qp.db().find_keyspace(s.ks_name()).metadata(), s)).retention_seconds;
}

future<> record_schema_change(cql3::query_processor& qp, const schema& s, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) {
    if (!qp.db().features().point_in_time_recovery || is_table_definition_saved(s, mutations, timestamp)) {
        co_return;
    }
    if (const auto retention = co_await schema_retention(qp, s)) {
        co_await save_table_definition(qp, s, *retention, mutations, timestamp);
        const auto periods = co_await read_backup_periods(qp, s);
        if (!periods.back().end) {
            co_await add_last_change_mutation(qp, s, periods.back(), mutations, timestamp);
        }
    }
}

future<> record_drop_table(cql3::query_processor& qp, const schema& s, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) {
    if (!qp.db().features().point_in_time_recovery) {
        co_return;
    }
    const auto retention = co_await schema_retention(qp, s);
    if (!retention) {
        co_return;
    }
    if (!is_table_definition_saved(s, mutations, timestamp)) {
        co_await save_table_definition(qp, s, *retention, mutations, timestamp);
    }
    if (!co_await end_period(qp, *qp.db().find_keyspace(s.ks_name()).metadata(), s, mutations, timestamp, true)) {
        // Its last period ended earlier, when continuous backup was disabled. It
        // still expires at the same time.
        auto last = (co_await read_backup_periods(qp, s)).back();
        last.dropped = timestamp;
        last.last_change = timestamp;
        co_await add_period_mutation(qp, s, last, std::max(last.ttl.value_or(1), 1), mutations, timestamp);
    }
}

}
