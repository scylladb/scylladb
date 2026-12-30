/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

// The DynamoDB API to point-in-time recovery (PITR), which DynamoDB calls
// "continuous backups": UpdateContinuousBackups and DescribeContinuousBackups.
// A table's PITR settings are the cluster config options
// continuous_backup_enabled and continuous_backup_retention_seconds, which
// UpdateContinuousBackups sets at TABLE scope. See
// docs/dev/point-in-time-recovery.md.

#include <cmath>

#include <seastar/core/coroutine.hh>

#include "alternator/executor.hh"
#include "alternator/executor_util.hh"
#include "cql3/query_processor.hh"
#include "data_dictionary/data_dictionary.hh"
#include "data_dictionary/keyspace_metadata.hh"
#include "db/cluster_config_registry.hh"
#include "db/pitr/backup_period.hh"
#include "db/pitr/pitr.hh"
#include "db/pitr/restore_mark.hh"
#include "db/schema_tables.hh"
#include "db/system_keyspace.hh"
#include "exceptions/exceptions.hh"
#include "gms/feature_service.hh"
#include "service/migration_manager.hh"
#include "service/raft/raft_group0_client.hh"
#include "service/storage_proxy.hh"
#include "utils/log.hh"
#include "utils/rjson.hh"

static logging::logger cblogger("alternator_continuous_backups");

namespace alternator {

static constexpr int64_t seconds_per_day = 24 * 60 * 60;
// The range of RecoveryPeriodInDays that DynamoDB allows.
static constexpr int64_t min_recovery_period_in_days = 1;
static constexpr int64_t max_recovery_period_in_days = 35;

// Unlike most operations, which return ResourceNotFoundException when the
// given table doesn't exist, the continuous backup operations return
// TableNotFoundException, so the usual get_table() can't be used.
static schema_ptr find_table_for_continuous_backups(service::storage_proxy& proxy, const std::string& table_name) {
    const sstring ks_name = fmt::format("{}{}", executor::KEYSPACE_NAME_PREFIX, table_name);
    try {
        auto schema = proxy.data_dictionary().find_schema(ks_name, table_name);
        if (db::pitr::is_being_restored(*schema)) {
            throw api_error::table_not_found(fmt::format("Table {} is being restored", table_name));
        }
        return schema;
    } catch (data_dictionary::no_such_column_family&) {
        // DynamoDB returns a validation error, not TableNotFoundException,
        // when the table name is invalid.
        validate_table_name(table_name);
        throw api_error::table_not_found(fmt::format("Table {} not found", table_name));
    }
}

// The ContinuousBackupsDescription that both operations return.
static future<rjson::value> describe_continuous_backups_of(cql3::query_processor& qp, const data_dictionary::database& dd, const schema& s) {
    const auto ks = dd.find_keyspace(s.ks_name()).metadata();
    const auto settings = co_await db::pitr::read_table_settings(qp, *ks, s);
    const char* status = settings.enabled ? "ENABLED" : "DISABLED";
    rjson::value pitr = rjson::empty_object();
    rjson::add(pitr, "PointInTimeRecoveryStatus", rjson::from_string(status));
    if (settings.enabled) {
        // A retention that isn't a whole number of days (it can be set in CQL)
        // is rounded down: a restore is possible at least that far back.
        rjson::add(pitr, "RecoveryPeriodInDays", std::max(min_recovery_period_in_days, settings.retention_seconds / seconds_per_day));
        // FIXME: EarliestRestorableDateTime and LatestRestorableDateTime,
        // once there is something to restore from.
    }
    rjson::value desc = rjson::empty_object();
    // Scylla has no on-demand backups yet, so the only continuous backups it
    // has are those of PITR.
    rjson::add(desc, "ContinuousBackupsStatus", rjson::from_string(status));
    rjson::add(desc, "PointInTimeRecoveryDescription", std::move(pitr));
    co_return desc;
}

future<executor::request_return_type> executor::describe_continuous_backups(client_state& client_state, service_permit permit, rjson::value request, std::unique_ptr<audit::audit_info_alternator>& audit_info) {
    _stats.api_operations.describe_continuous_backups++;
    std::string table_name = get_table_name(request);
    sstring ks_name = seastar::format("{}{}", executor::KEYSPACE_NAME_PREFIX, table_name);
    maybe_audit(audit_info, audit::statement_category::QUERY, ks_name, table_name, "DescribeContinuousBackups", request);
    schema_ptr schema = find_table_for_continuous_backups(_proxy, table_name);
    rjson::value response = rjson::empty_object();
    rjson::add(response, "ContinuousBackupsDescription",
            co_await describe_continuous_backups_of(_system_keyspace.query_processor(), _proxy.data_dictionary(), *schema));
    co_return rjson::print(std::move(response));
}

future<executor::request_return_type> executor::update_continuous_backups(client_state& client_state, service_permit permit, rjson::value request, std::unique_ptr<audit::audit_info_alternator>& audit_info) {
    _stats.api_operations.update_continuous_backups++;
    namespace reg = db::cluster_config_registry;
    const auto& enabled_option = *reg::find(reg::option_name::continuous_backup_enabled);
    const auto& retention_option = *reg::find(reg::option_name::continuous_backup_retention_seconds);
    // All the options of point-in-time recovery are gated by the same feature.
    if (!reg::is_supported(enabled_option, _proxy.features())) {
        co_return api_error::unknown_operation("UpdateContinuousBackups not yet supported. Upgrade all nodes to a version that supports it.");
    }

    std::string table_name = get_table_name(request);
    sstring ks_name = seastar::format("{}{}", executor::KEYSPACE_NAME_PREFIX, table_name);
    maybe_audit(audit_info, audit::statement_category::DDL, ks_name, table_name, "UpdateContinuousBackups", request);

    // As in DynamoDB, a missing member is a ValidationException, and a member
    // of the wrong type a SerializationException.
    const rjson::value* spec = rjson::find(request, "PointInTimeRecoverySpecification");
    if (!spec) {
        co_return api_error::validation("UpdateContinuousBackups requires PointInTimeRecoverySpecification");
    }
    if (!spec->IsObject()) {
        co_return api_error::serialization("PointInTimeRecoverySpecification must be an object");
    }
    const rjson::value* v = rjson::find(*spec, "PointInTimeRecoveryEnabled");
    if (!v) {
        co_return api_error::validation("PointInTimeRecoverySpecification requires PointInTimeRecoveryEnabled");
    }
    if (!v->IsBool()) {
        co_return api_error::serialization("PointInTimeRecoveryEnabled must be a boolean");
    }
    const bool enable = v->GetBool();
    std::optional<int64_t> recovery_period_in_days;
    v = rjson::find(*spec, "RecoveryPeriodInDays");
    if (v) {
        if (!v->IsNumber()) {
            co_return api_error::serialization("RecoveryPeriodInDays must be an integer");
        }
        // DynamoDB accepts a number with a fraction, such as 7.5.
        const double days = v->IsInt64() ? v->GetInt64() : std::trunc(v->GetDouble());
        if (!(days >= min_recovery_period_in_days && days <= max_recovery_period_in_days)) {
            co_return api_error::validation(fmt::format("RecoveryPeriodInDays must be between {} and {}",
                    min_recovery_period_in_days, max_recovery_period_in_days));
        }
        recovery_period_in_days = int64_t(days);
    }

    schema_ptr schema = find_table_for_continuous_backups(_proxy, table_name);
    get_stats_from_schema(_proxy, *schema)->api_operations.update_continuous_backups++;
    co_await verify_permission(_enforce_authorization, _warn_authorization, client_state, schema, auth::permission::ALTER, _stats);
    // A user who may change the table, such as the one who created it, may not
    // necessarily use the cluster's object storage to back it up.
    if (enable || recovery_period_in_days) {
        co_await verify_object_storage_permission(_enforce_authorization, _warn_authorization, client_state, auth::permission::MODIFY, _stats);
    }

    co_await container().invoke_on(0, [&enabled_option, &retention_option, enable, recovery_period_in_days,
            ks_name = schema->ks_name(), cf_name = schema->cf_name()] (executor& e) -> future<> {
        auto& mm = e._mm;
        auto& qp = e._system_keyspace.query_processor();
        size_t retries = mm.get_concurrent_ddl_retries();
        for (;;) {
            auto group0_guard = co_await mm.start_group0_operation(std::nullopt, &e._stop_as);
            // Check the table as it is now, under the group0 guard: it may have
            // been dropped, or the location removed, since the request began.
            const auto dd = e._proxy.data_dictionary();
            schema_ptr s;
            try {
                s = dd.find_schema(ks_name, cf_name);
            } catch (data_dictionary::no_such_column_family&) {
                throw api_error::table_not_found(fmt::format("Table {} not found", cf_name));
            }
            const auto ks = dd.find_keyspace(ks_name).metadata();
            // Without RecoveryPeriodInDays, enabling a table that has PITR
            // keeps its retention, and enabling one that doesn't removes the
            // table's own retention, so it gets its keyspace's or the cluster's
            // (35 days by default), as DynamoDB resets it to 35 days. Disabling
            // keeps the retention.
            std::map<sstring, std::optional<sstring>> updates;
            updates.emplace(sstring(enabled_option.name), enable ? "true" : "false");
            if (recovery_period_in_days) {
                updates.emplace(sstring(retention_option.name), fmt::to_string(*recovery_period_in_days * seconds_per_day));
                if (auto warning = co_await db::pitr::long_retention_warning(qp, updates)) {
                    throw api_error::validation(fmt::format("RecoveryPeriodInDays is too high: {}", *warning));
                }
            } else if (enable && !(co_await db::pitr::read_table_settings(qp, *ks, *s)).enabled) {
                updates.emplace(sstring(retention_option.name), std::nullopt);
            }
            if (enable) {
                if (auto reason = db::pitr::unsupported_reason(*ks, *s)) {
                    throw api_error::validation(fmt::format("Point-in-time recovery cannot be enabled for table {}: {}", cf_name, *reason));
                }
                try {
                    co_await db::pitr::check_location_for_enabling(qp);
                } catch (const exceptions::configuration_exception& ex) {
                    throw api_error::continuous_backups_unavailable(ex.what());
                }
            }
            utils::chunked_vector<mutation> m;
            m.push_back(db::schema_tables::make_scylla_table_configs_mutation(ks_name, cf_name, updates, group0_guard.write_timestamp()));
            co_await db::pitr::record_alter_table(qp, *ks, *s, *s, enable, m, group0_guard.write_timestamp());
            try {
                co_await mm.announce(std::move(m), std::move(group0_guard),
                        fmt::format("alternator-executor: update continuous backups of {} table", cf_name), std::nullopt, &e._stop_as);
                co_return;
            } catch (const service::group0_concurrent_modification&) {
                cblogger.info("Failed to update continuous backups of table {} due to concurrent schema modifications. {}.",
                        cf_name, retries ? "Retrying" : "Number of retries exceeded, giving up");
                if (retries--) {
                    continue;
                }
                throw;
            }
        }
    });

    rjson::value response = rjson::empty_object();
    rjson::add(response, "ContinuousBackupsDescription",
            co_await describe_continuous_backups_of(_system_keyspace.query_processor(), _proxy.data_dictionary(), *schema));
    co_return rjson::print(std::move(response));
}

} // namespace alternator
