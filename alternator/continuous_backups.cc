/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

// The DynamoDB API to point-in-time recovery (PITR), which DynamoDB calls
// "continuous backups": UpdateContinuousBackups, DescribeContinuousBackups and
// RestoreTableToPointInTime, and also RestoreTableFromBackup, which restores a
// table that was deleted (see backups.hh).
// A table's PITR settings are the cluster config options
// continuous_backup_enabled and continuous_backup_retention_seconds, which
// UpdateContinuousBackups sets at TABLE scope. See
// docs/dev/point-in-time-recovery.md.

#include <cmath>

#include <seastar/core/coroutine.hh>

#include "alternator/backups.hh"
#include "alternator/executor.hh"
#include "alternator/executor_util.hh"
#include "alternator/restore.hh"
#include "alternator/ttl_tag.hh"
#include "auth/permission.hh"
#include "auth/resource.hh"
#include "auth/service.hh"
#include "cql3/query_processor.hh"
#include "cql3/untyped_result_set.hh"
#include "cql3/util.hh"
#include "data_dictionary/data_dictionary.hh"
#include "data_dictionary/keyspace_metadata.hh"
#include "db/cluster_config_registry.hh"
#include "db/pitr/backup_period.hh"
#include "db/pitr/local_keys.hh"
#include "db/pitr/pitr.hh"
#include "db/pitr/restore.hh"
#include "db/pitr/restore_mark.hh"
#include "db/schema_tables.hh"
#include "db/system_keyspace.hh"
#include "db/tags/utils.hh"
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

// Changes a time that is before the beginning of the table's backup, but in the
// same second, to the beginning of the backup. EarliestRestorableDateTime is
// this whole second, and some clients can send only whole seconds.
//
// `histories` are of all the tables that had the requested name.
static api::timestamp_type adjust_restore_timestamp(const std::vector<db::pitr::backup_history>& histories, api::timestamp_type t) {
    for (const auto& h : histories) {
        const auto ranges = db::pitr::find_restorable_ranges(h);
        if (ranges.empty() || (h.periods.back().end && t >= *h.periods.back().end)) {
            continue;
        }
        return t < ranges.front().earliest && t / 1'000'000 == ranges.front().earliest / 1'000'000 ? ranges.front().earliest : t;
    }
    return t;
}

// Whether there was a table with this history that was dropped, and can be
// restored.
static bool can_restore_dropped_table(const std::vector<db::pitr::backup_history>& histories) {
    return std::ranges::any_of(histories, [] (const db::pitr::backup_history& h) {
        return h.dropped() && !db::pitr::find_restorable_ranges(h).empty();
    });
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
        if (const auto times = co_await db::pitr::find_restorable_times(qp, s, settings)) {
            // As in DynamoDB, the latest has whole milliseconds, and the
            // earliest is a whole second (see adjust_restore_timestamp()).
            rjson::add(pitr, "EarliestRestorableDateTime", rjson::value(seconds_since_epoch(times->earliest / 1'000'000 * 1'000'000)));
            rjson::add(pitr, "LatestRestorableDateTime", rjson::value(seconds_since_epoch(times->latest)));
        }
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
    if (enable) {
        // The response has no place for a warning, but this also writes it to
        // the log.
        const auto ks = _proxy.data_dictionary().find_keyspace(schema->ks_name()).metadata();
        co_await db::pitr::local_keys_warning(_system_keyspace.query_processor(), *ks, nullptr, *schema, true);
    }

    rjson::value response = rjson::empty_object();
    rjson::add(response, "ContinuousBackupsDescription",
            co_await describe_continuous_backups_of(_system_keyspace.query_processor(), _proxy.data_dictionary(), *schema));
    co_return rjson::print(std::move(response));
}

// The table given in SourceTableName or SourceTableArn.
static std::string get_restore_source(const rjson::value& request) {
    const rjson::value* name = rjson::find(request, "SourceTableName");
    const rjson::value* arn = rjson::find(request, "SourceTableArn");
    if (bool(name) == bool(arn)) {
        throw api_error::validation("RestoreTableToPointInTime requires exactly one of SourceTableName and SourceTableArn");
    }
    if (name) {
        return get_string_attribute(request, "SourceTableName");
    }
    try {
        return std::string(parse_arn(get_string_attribute(request, "SourceTableArn"), "SourceTableArn", "table", "").table_name);
    } catch (const api_error& e) {
        // Not the AccessDeniedException of other operations.
        throw api_error::validation(e._msg);
    }
}

// The write timestamp given in RestoreDateTime, or nullopt for
// UseLatestRestorableTime.
static std::optional<api::timestamp_type> get_restore_timestamp(const rjson::value& request) {
    const bool use_latest = get_bool_attribute(request, "UseLatestRestorableTime", false);
    const rjson::value* time = rjson::find(request, "RestoreDateTime");
    if (use_latest == bool(time)) {
        throw api_error::validation("RestoreTableToPointInTime requires exactly one of RestoreDateTime and UseLatestRestorableTime");
    }
    if (use_latest) {
        return std::nullopt;
    }
    if (!time->IsNumber()) {
        throw api_error::serialization("RestoreDateTime must be a number");
    }
    const double seconds = time->GetDouble();
    // Avoid an overflow. The exact range is checked later.
    if (!(seconds >= 0 && seconds < 1e11)) {
        throw api_error::invalid_restore_time(fmt::format("RestoreDateTime {} is not a valid time", seconds));
    }
    return std::llround(seconds * 1e6);
}

std::vector<index_metadata> make_vector_indexes(const rjson::value& indexes) {
    std::vector<index_metadata> ret;
    if (const auto* vector_indexes = rjson::find(indexes, "VectorIndexes")) {
        for (const rjson::value& index : vector_indexes->GetArray()) {
            index_options_map options;
            for (const auto& option : index["Options"].GetObject()) {
                options.emplace(rjson::to_sstring(option.name), rjson::to_sstring(option.value));
            }
            ret.emplace_back(rjson::to_sstring(index["IndexName"]), options, index_metadata_kind::custom, index_metadata::is_local_index(false));
        }
    }
    return ret;
}

std::vector<sstring> index_view_names(std::string_view table_name, const rjson::value& indexes) {
    std::vector<sstring> names;
    if (const auto* gsis = rjson::find(indexes, "GlobalSecondaryIndexes")) {
        for (const rjson::value& gsi : gsis->GetArray()) {
            names.push_back(view_name(table_name, rjson::to_string_view(gsi["IndexName"])));
        }
    }
    if (const auto* lsis = rjson::find(indexes, "LocalSecondaryIndexes")) {
        for (const rjson::value& lsi : lsis->GetArray()) {
            names.push_back(lsi_name(table_name, rjson::to_string_view(lsi["IndexName"])));
        }
    }
    return names;
}

// The tags of the new table when the table `source` is restored. As in DynamoDB,
// a restore copies neither the user's tags nor the TTL setting. But tags with
// the "system:" prefix configure the table, so they are copied, also the two
// that the user can set.
static std::map<sstring, sstring> tags_for_restored_table(const schema& source) {
    std::map<sstring, sstring> ret;
    if (const auto* tags = db::get_tags_of_table(source.shared_from_this())) {
        for (const auto& [key, value] : *tags) {
            if (key.starts_with("system:") && key != TTL_TAG_KEY) {
                ret.emplace(key, value);
            }
        }
    }
    set_table_creation_time(ret, db_clock::now());
    return ret;
}

// Changes the description of a table's indexes, returned by
// describe_indexes(), as asked by GlobalSecondaryIndexOverride or
// LocalSecondaryIndexOverride: only the listed indexes are restored. As in
// DynamoDB, they can be renamed and get another throughput, but otherwise must
// be the same as existing indexes.
static void override_indexes(const rjson::value& request, const char* parameter, rjson::value& indexes, const char* kind) {
    const rjson::value* overrides = rjson::find(request, parameter);
    if (!overrides) {
        return;
    }
    if (!overrides->IsArray()) {
        throw api_error::serialization(fmt::format("{} must be an array", parameter));
    }
    rjson::value restored = rjson::empty_array();
    for (const rjson::value& index : overrides->GetArray()) {
        if (!index.IsObject()) {
            throw api_error::serialization(fmt::format("{} must have only objects", parameter));
        }
        const auto name = get_string_attribute(index, "IndexName");
        const rjson::value* key_schema = rjson::find(index, "KeySchema");
        const auto& existing = indexes[kind];
        // Prefer the index with this name, as two indexes may have the same
        // keys.
        const rjson::value* match = nullptr;
        for (const rjson::value& candidate : existing.GetArray()) {
            if (key_schema && candidate["KeySchema"] == *key_schema && (!match || rjson::to_string_view(candidate["IndexName"]) == name)) {
                match = &candidate;
            }
        }
        if (!match) {
            throw api_error::validation(fmt::format("{}: index {} does not match an index of the source table", parameter, name));
        }
        rjson::value copy = rjson::copy(*match);
        rjson::replace_with_string_name(copy, "IndexName", rjson::from_string(name));
        if (kind == std::string_view("GlobalSecondaryIndexes")) {
            for (const char* throughput : {"ProvisionedThroughput", "WarmThroughput"}) {
                if (const rjson::value* value = rjson::find(index, throughput)) {
                    rjson::replace_with_string_name(copy, throughput, rjson::copy(*value));
                }
            }
        }
        rjson::push_back(restored, std::move(copy));
    }
    rjson::replace_with_string_name(indexes, kind, std::move(restored));
}

// Whether two optional JSON lists have the same elements, in any order.
static bool same_elements(const rjson::value* a, const rjson::value* b) {
    if (!a || !b) {
        const rjson::value* list = a ? a : b;
        return !list || (list->IsArray() && list->Empty());
    }
    return a->IsArray() && b->IsArray() && a->Size() == b->Size() && std::is_permutation(a->Begin(), a->End(), b->Begin());
}

// Whether the two descriptions, as CreateTable gets them, are of the same vector
// index. Any new parameter of a vector index should be compared here too.
static bool same_vector_index(const rjson::value& a, const rjson::value& b) {
    for (const char* member : {"IndexName", "VectorAttribute", "Dimensions", "DistanceFunction"}) {
        const rjson::value* x = rjson::find(a, member);
        const rjson::value* y = rjson::find(b, member);
        if (!x || !y || *x != *y) {
            return false;
        }
    }
    const rjson::value* x = rjson::find(a, "Projection");
    const rjson::value* y = rjson::find(b, "Projection");
    if (!x || !y || !x->IsObject() || !y->IsObject()) {
        return false;
    }
    const rjson::value* x_type = rjson::find(*x, "ProjectionType");
    const rjson::value* y_type = rjson::find(*y, "ProjectionType");
    return x_type && y_type && *x_type == *y_type
            && same_elements(rjson::find(*x, "NonKeyAttributes"), rjson::find(*y, "NonKeyAttributes"))
            && same_elements(rjson::find(a, "SearchSchema"), rjson::find(b, "SearchSchema"));
}

// Like override_indexes(), but for VectorIndexOverride. As in DynamoDB, vector
// indexes can't be renamed.
static void override_vector_indexes(const rjson::value& overrides, rjson::value& indexes) {
    const rjson::value* vector_overrides = rjson::find(overrides, "VectorIndexOverride");
    if (!vector_overrides) {
        return;
    }
    if (!vector_overrides->IsArray()) {
        throw api_error::serialization("VectorIndexOverride must be an array");
    }
    const auto existing = make_vector_indexes(indexes);
    rjson::value restored = rjson::empty_array();
    for (const rjson::value& index : vector_overrides->GetArray()) {
        if (!index.IsObject()) {
            throw api_error::serialization("VectorIndexOverride must have only objects");
        }
        const auto name = get_string_attribute(index, "IndexName");
        const auto match = std::ranges::find_if(existing, [&] (const index_metadata& im) {
            std::unordered_map<std::string, std::string> attribute_types;
            return same_vector_index(describe_vector_index(im, attribute_types), index);
        });
        if (match == existing.end()) {
            throw api_error::validation(fmt::format("VectorIndexOverride: index {} does not match an index of the source table", name));
        }
        rjson::push_back(restored, rjson::copy(indexes["VectorIndexes"][std::distance(existing.begin(), match)]));
    }
    rjson::replace_with_string_name(indexes, "VectorIndexes", std::move(restored));
}

// Verifies the names of the indexes that the new table will have, as CreateTable
// does.
static void validate_index_names(std::string_view table_name, const rjson::value& indexes) {
    // Checks the length and the characters of each name.
    index_view_names(table_name, indexes);
    std::set<std::string_view> names;
    for (const char* kind : {"GlobalSecondaryIndexes", "LocalSecondaryIndexes", "VectorIndexes"}) {
        for (const rjson::value& index : indexes[kind].GetArray()) {
            const auto name = rjson::to_string_view(index["IndexName"]);
            if (!names.insert(name).second) {
                throw api_error::validation(fmt::format("Duplicate IndexName '{}'", name));
            }
        }
    }
    if (!indexes["VectorIndexes"].Empty()) {
        // Vector indexes use the table's CDC log.
        validate_cdc_log_name_length(table_name);
    }
}

// Throws again the current exception, which db::pitr::plan_restore() or
// db::pitr::start_restore() threw, as DynamoDB's error if it has one.
[[noreturn]] static void throw_as_api_error() {
    try {
        throw;
    } catch (const db::pitr::invalid_restore_time_exception& ex) {
        throw api_error::invalid_restore_time(ex.what());
    } catch (const db::pitr::backup_unavailable_exception& ex) {
        throw api_error::point_in_time_recovery_unavailable(ex.what());
    } catch (const exceptions::invalid_request_exception& ex) {
        throw api_error::validation(ex.what());
    }
}

future<db::pitr::restore_plan> plan_restore(service::storage_proxy& proxy, cql3::query_processor& qp, const std::string& source_name,
        std::optional<api::timestamp_type> restore_timestamp, abort_source& as, const std::optional<sstring>& base_name) {
    const sstring source_ks_name = executor::KEYSPACE_NAME_PREFIX + source_name;
    const auto histories = co_await db::pitr::read_backup_histories(qp, source_ks_name, source_name);
    if (!can_restore_dropped_table(histories)) {
        // Check that the table exists.
        find_table_for_continuous_backups(proxy, source_name);
    }
    if (restore_timestamp) {
        restore_timestamp = adjust_restore_timestamp(histories, *restore_timestamp);
    }
    try {
        co_return co_await db::pitr::plan_restore(qp, source_ks_name, source_name, restore_timestamp, as, base_name);
    } catch (...) {
        throw_as_api_error();
    }
}

future<started_restore> start_restore(service::storage_proxy& proxy, gms::gossiper& gossiper, cql3::query_processor& qp, const std::string& source_name,
        const std::string& target_name, const std::optional<db::pitr::restore_plan>& plan, const rjson::value& overrides, service::group0_batch& mc) {
    if (target_name.starts_with(executor::INTERNAL_TABLE_PREFIX)) {
        throw api_error::validation(fmt::format("Prefix {} is reserved for accessing internal tables", executor::INTERNAL_TABLE_PREFIX));
    }
    const auto db = proxy.data_dictionary();
    const std::string ks_name = executor::KEYSPACE_NAME_PREFIX + target_name;
    const sstring source_ks_name = executor::KEYSPACE_NAME_PREFIX + source_name;
    const bool may_be_dropped = can_restore_dropped_table(co_await db::pitr::read_backup_histories(qp, source_ks_name, source_name));
    const auto existing_source = may_be_dropped ? nullptr : find_table_for_continuous_backups(proxy, source_name);
    if (const auto target = db.try_find_table(ks_name, target_name)) {
        if (db::pitr::is_being_restored(*target->schema())) {
            throw api_error::table_in_use(fmt::format("Table is in the process of being restored: {}", target_name));
        }
        throw api_error::table_already_exists(fmt::format("Table already exists: {}", target_name));
    }
    if (may_be_dropped && !plan) {
        // Only the plan can tell which table is restored.
        throw db::pitr::restore_plan_needed();
    }
    db::pitr::table_definition source;
    if (plan) {
        try {
            source = co_await db::pitr::find_last_definition(qp, source_ks_name, source_name, *plan);
        } catch (...) {
            throw_as_api_error();
        }
    } else {
        source = {
            .schema = existing_source,
            .views = db.find_column_family(existing_source).views(),
            .replication = db.find_keyspace(source_ks_name).metadata()->strategy_options(),
        };
    }
    auto indexes = describe_indexes(*source.schema, source.views);
    auto tags = tags_for_restored_table(*source.schema);
    override_billing_mode(overrides, tags, indexes);
    override_indexes(overrides, "GlobalSecondaryIndexOverride", indexes, "GlobalSecondaryIndexes");
    override_indexes(overrides, "LocalSecondaryIndexOverride", indexes, "LocalSecondaryIndexes");
    override_vector_indexes(overrides, indexes);
    validate_index_names(target_name, indexes);
    normalize_index_throughput(tags, indexes);
    auto view_names = index_view_names(target_name, indexes);
    // The source has PITR, so it uses tablets, and so should the new table,
    // whatever is the default for new tables. The replication is also the
    // source's, which ALTER KEYSPACE may have changed.
    const db::pitr::alternator_target target{
        .keyspace = make_keyspace_for_new_table(proxy, gossiper, ks_name, target_name, tags, db::tablets_mode_t::mode::enabled,
                !view_names.empty(), !indexes["VectorIndexes"].Empty(), mc.write_timestamp(), &source.replication),
        .tags = std::move(tags),
        .indexes = std::move(indexes),
    };
    try {
        auto restore = co_await db::pitr::start_restore(qp, source_ks_name, source_name, ks_name, target_name, plan, mc, &target);
        co_return started_restore{.restore = std::move(restore), .index_views = std::move(view_names)};
    } catch (...) {
        throw_as_api_error();
    }
}

struct executor::restore_params {
    std::string source_name;
    // nullopt for the latest possible time.
    std::optional<api::timestamp_type> restore_timestamp;
    std::string target_name;
    // What may be wrong with the restored data, if the caller knows something.
    std::optional<sstring> warning;
};

// The name of the new table, for an operation that restores a table.
static std::string get_restore_target(const rjson::value& request) {
    auto table_name = get_string_attribute(request, "TargetTableName");
    validate_table_name(table_name, "TargetTableName");
    return table_name;
}

static void check_sse_override(const rjson::value& request) {
    if (const rjson::value* sse = rjson::find(request, "SSESpecificationOverride"); sse && sse->IsObject() && get_bool_attribute(*sse, "Enabled", false)) {
        throw api_error::validation("SSESpecificationOverride: configuring encryption-at-rest is not yet supported.");
    }
}

future<executor::request_return_type> executor::restore_table_to_point_in_time(client_state& client_state, tracing::trace_state_ptr trace_state, service_permit permit, rjson::value request, std::unique_ptr<audit::audit_info_alternator>& audit_info) {
    _stats.api_operations.restore_table_to_point_in_time++;
    if (!_proxy.features().point_in_time_recovery) {
        co_return api_error::unknown_operation("RestoreTableToPointInTime not yet supported. Upgrade all nodes to a version that supports it.");
    }
    const auto table_name = get_restore_target(request);
    maybe_audit(audit_info, audit::statement_category::DDL, KEYSPACE_NAME_PREFIX + table_name, table_name, "RestoreTableToPointInTime", request);
    tracing::add_alternator_table_name(trace_state, table_name);

    const auto source_name = get_restore_source(request);
    const auto restore_timestamp = get_restore_timestamp(request);
    check_sse_override(request);

    co_await verify_create_permission(_enforce_authorization, _warn_authorization, client_state, _stats);
    // Whoever may read the object storage may read all the backups in it, so
    // there is no check of the permissions on the source table.
    co_await verify_object_storage_permission(_enforce_authorization, _warn_authorization, client_state, auth::permission::SELECT, _stats);
    // A source that was deleted has no statistics.
    if (const auto source = _proxy.data_dictionary().try_find_table(KEYSPACE_NAME_PREFIX + source_name, source_name)) {
        get_stats_from_schema(_proxy, *source->schema())->api_operations.restore_table_to_point_in_time++;
    }

    co_return co_await restore_table(client_state, std::move(trace_state), std::move(permit), request,
            {.source_name = source_name, .restore_timestamp = restore_timestamp, .target_name = table_name});
}

future<executor::request_return_type> executor::restore_table(client_state& client_state, tracing::trace_state_ptr trace_state, service_permit permit, const rjson::value& request, restore_params params) {
    const auto& table_name = params.target_name;
    const std::string ks_name = KEYSPACE_NAME_PREFIX + table_name;

    co_await container().invoke_on(0, [&request, &params, &table_name, &ks_name, cs = client_state.move_to_other_shard()] (executor& e) -> future<> {
        auto& mm = e._mm;
        auto& qp = e._system_keyspace.query_processor();
        const auto& source_name = params.source_name;
        size_t retries = mm.get_concurrent_ddl_retries();
        std::optional<db::pitr::restore_plan> plan;
        for (;;) {
            service::group0_batch mc(co_await mm.start_group0_operation(std::nullopt, &e._stop_as));
            started_restore started;
            bool plan_needed = false;
            try {
                started = co_await start_restore(e._proxy, e._gossiper, qp, source_name, table_name, plan, request, mc);
            } catch (const db::pitr::restore_plan_needed&) {
                if (!retries--) {
                    throw;
                }
                plan_needed = true;
            }
            if (plan_needed) {
                // Not with the guard: this reads the object storage.
                { auto release = std::move(mc); }
                plan = co_await plan_restore(e._proxy, qp, source_name, params.restore_timestamp, e._stop_as);
                if (params.warning) {
                    plan->warnings.push_back(*params.warning);
                }
                continue;
            }
            // As in CreateTable, whoever creates the table may use it. This
            // includes the indexes, which will be created later.
            if (cs.get().user()) {
                std::vector<sstring> names{table_name};
                names.append_range(started.index_views);
                for (const auto& name : names) {
                    co_await auth::grant_applicable_permissions(*cs.get().get_auth_service(), *cs.get().user(), auth::make_data_resource(ks_name, name), mc);
                }
            }
            auto [mutations, guard] = co_await std::move(mc).extract();
            try {
                co_await mm.announce(std::move(mutations), std::move(guard), fmt::format("alternator-executor: restore {} table from {}", table_name, source_name),
                        std::nullopt, &e._stop_as);
                break;
            } catch (const service::group0_concurrent_modification&) {
                cblogger.info("Failed to start restoring table {} due to concurrent schema modifications. {}.",
                        table_name, retries ? "Retrying" : "Number of retries exceeded, giving up");
                if (retries--) {
                    continue;
                }
                throw;
            }
        }
        co_await wait_for_schema_agreement_after_ddl(mm, e._proxy.local_db());
    });

    rjson::value response = rjson::empty_object();
    if (const auto target = _proxy.data_dictionary().try_find_table(ks_name, table_name)) {
        auto description = co_await describe_existing_table(target->schema(), client_state, trace_state, permit);
        if (auto* error = std::get_if<api_error>(&description)) {
            co_return std::move(*error);
        }
        rjson::add(response, "TableDescription", std::move(std::get<rjson::value>(description)));
    } else {
        // The restore started, but already failed or was aborted, and this
        // deleted the table. The user will find this out like for any other
        // restore that fails: DescribeTable will not find the table.
        rjson::value description = rjson::empty_object();
        rjson::add(description, "TableName", rjson::from_string(table_name));
        rjson::add(description, "TableStatus", "CREATING");
        rjson::add(description, "TableArn", generate_arn_for_table(ks_name, table_name));
        rjson::add(response, "TableDescription", std::move(description));
    }
    co_return rjson::print(std::move(response));
}

future<executor::request_return_type> executor::restore_table_from_backup(client_state& client_state, tracing::trace_state_ptr trace_state, service_permit permit, rjson::value request, std::unique_ptr<audit::audit_info_alternator>& audit_info) {
    _stats.api_operations.restore_table_from_backup++;
    if (!_proxy.features().point_in_time_recovery) {
        co_return api_error::unknown_operation("RestoreTableFromBackup not yet supported. Upgrade all nodes to a version that supports it.");
    }
    const auto table_name = get_restore_target(request);
    maybe_audit(audit_info, audit::statement_category::DDL, KEYSPACE_NAME_PREFIX + table_name, table_name, "RestoreTableFromBackup", request);
    tracing::add_alternator_table_name(trace_state, table_name);
    const auto arn = get_string_attribute(request, "BackupArn");
    check_sse_override(request);

    // The same as in RestoreTableToPointInTime, and for the same reasons.
    co_await verify_create_permission(_enforce_authorization, _warn_authorization, client_state, _stats);
    co_await verify_object_storage_permission(_enforce_authorization, _warn_authorization, client_state, auth::permission::SELECT, _stats);

    const auto backup = co_await find_system_backup(_system_keyspace.query_processor(), arn);
    // Only one table had this name at this time, so the time is enough to choose
    // the table of this backup, also if other tables had the same name later.
    restore_params params{.source_name = backup.table_name(), .restore_timestamp = backup.last_restorable, .target_name = table_name};
    if (!backup.is_complete()) {
        params.warning = "sstables were loaded into the table (for example by nodetool refresh) shortly before it was deleted, and no snapshot of it was "
                "backed up after that. The restored table is missing data from these sstables, and anything that was written after they were loaded";
    }
    co_return co_await restore_table(client_state, std::move(trace_state), std::move(permit), request, std::move(params));
}

} // namespace alternator
