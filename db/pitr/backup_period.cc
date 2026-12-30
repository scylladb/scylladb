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

#include "cql3/query_processor.hh"
#include "cql3/statements/cluster_config_read.hh"
#include "cql3/untyped_result_set.hh"
#include "data_dictionary/data_dictionary.hh"
#include "data_dictionary/keyspace_metadata.hh"
#include "db/cluster_config_registry.hh"
#include "db/pitr/pitr.hh"
#include "db/schema_tables.hh"
#include "db/system_keyspace.hh"
#include "gms/feature_service.hh"
#include "schema/schema.hh"
#include "service/client_state.hh"
#include "service/query_state.hh"

// Defined in replica/distributed_loader.cc.
bool is_internal_keyspace(std::string_view name);

namespace db::pitr {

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

// Replaces the period of this table that has the same start, if there is one.
static future<> add_period_mutation(cql3::query_processor& qp, const schema& s, const backup_period& p, int32_t ttl,
        utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) {
    static thread_local service::client_state cs(service::client_state::internal_tag{});
    service::query_state state(cs, empty_service_permit());
    auto muts = co_await qp.get_mutations_internal(
            fmt::format("INSERT INTO system.{} (keyspace_name, table_name, start_writetime, end_writetime, table_id, starts_empty) "
                    "VALUES (?, ?, ?, ?, ?, ?) USING TTL ?", db::system_keyspace::CONTINUOUS_BACKUP_PERIODS),
            state, timestamp, {
                s.ks_name(), s.cf_name(), p.start,
                p.end ? data_value(*p.end) : data_value::make_null(long_type),
                s.id().uuid(), p.starts_empty, ttl,
            });
    for (auto& m : muts) {
        mutations.push_back(std::move(m));
    }
}

static future<> begin_period(cql3::query_processor& qp, const schema& s, bool starts_empty, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) {
    return add_period_mutation(qp, s, {.start = timestamp, .starts_empty = starts_empty}, 0, mutations, timestamp);
}

// Returns false if no period needed to end.
static future<bool> end_period(cql3::query_processor& qp, const data_dictionary::keyspace_metadata& ks, const schema& s,
        utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) {
    const auto periods = co_await read_backup_periods(qp, s);
    if (periods.empty() || periods.back().end) {
        co_return false;
    }
    auto p = periods.back();
    p.end = timestamp;
    // After the retention period, the table can't be restored to a time in this
    // period, so the row isn't needed.
    const auto retention = (co_await read_table_settings(qp, ks, s)).retention_seconds;
    co_await add_period_mutation(qp, s, p, retention, mutations, timestamp);
    co_return true;
}

static future<> record_change(cql3::query_processor& qp, const data_dictionary::keyspace_metadata& ks, const schema& s, bool before, bool after,
        utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) {
    if (!before && after) {
        co_await begin_period(qp, s, false, mutations, timestamp);
    } else if (before && !after) {
        co_await end_period(qp, ks, s, mutations, timestamp);
    }
}

future<std::vector<backup_period>> read_backup_periods(cql3::query_processor& qp, const schema& s) {
    const auto rows = co_await qp.execute_internal(
            fmt::format("SELECT * FROM system.{} WHERE keyspace_name = ? AND table_name = ?", db::system_keyspace::CONTINUOUS_BACKUP_PERIODS),
            {s.ks_name(), s.cf_name()}, cql3::query_processor::cache_internal::yes);
    std::vector<backup_period> ret;
    for (const auto& row : *rows) {
        if (table_id(row.get_as<utils::UUID>("table_id")) != s.id()) {
            // Another table that had the same name.
            continue;
        }
        ret.push_back({
            .start = row.get_as<int64_t>("start_writetime"),
            .end = row.get_opt<int64_t>("end_writetime"),
            .starts_empty = row.get_as<bool>("starts_empty"),
        });
    }
    co_return ret;
}

std::optional<restorable_range> find_restorable_range(std::span<const backup_period> periods) {
    if (periods.empty() || periods.back().end) {
        return std::nullopt;
    }
    // Skip the periods that began with a TRUNCATE.
    auto p = periods.rbegin();
    while (!p->starts_empty) {
        const auto start = p->start;
        if (++p == periods.rend() || p->end != start) {
            return std::nullopt;
        }
    }
    return restorable_range{.earliest = p->start, .truncated_at = p->end};
}

future<> record_create_table(cql3::query_processor& qp, const data_dictionary::keyspace_metadata& ks, const schema& s, enabled_option table_option,
        bool starts_empty, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) {
    if (qp.db().features().point_in_time_recovery && is_backed_up(qp, ks, s, table_option, co_await stored_cluster_option(qp))) {
        co_await begin_period(qp, s, starts_empty, mutations, timestamp);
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

future<> record_truncate_table(cql3::query_processor& qp, table_id table, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) {
    if (!qp.db().features().point_in_time_recovery) {
        co_return;
    }
    const auto t = qp.db().try_find_table(table);
    if (!t) {
        co_return;
    }
    const auto s = t->schema();
    if (co_await end_period(qp, *qp.db().find_keyspace(s->ks_name()).metadata(), *s, mutations, timestamp)) {
        co_await begin_period(qp, *s, false, mutations, timestamp);
    }
}

void record_drop_table(const schema& table, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) {
    const auto s = db::system_keyspace::continuous_backup_periods();
    mutation m(s, partition_key::from_single_value(*s, utf8_type->decompose(table.ks_name())));
    m.partition().apply_delete(*s, clustering_key_prefix::from_single_value(*s, utf8_type->decompose(table.cf_name())), tombstone(timestamp, gc_clock::now()));
    mutations.push_back(std::move(m));
}

}
