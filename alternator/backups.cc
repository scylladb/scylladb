/*
 * Copyright (C) 2027-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

// ListBackups, DescribeBackup, and how RestoreTableFromBackup finds a backup. See
// backups.hh about which backups there are.

#include "alternator/backups.hh"

#include <algorithm>
#include <charconv>
#include <cmath>
#include <ranges>
#include <unordered_map>
#include <vector>

#include <seastar/core/coroutine.hh>
#include <seastar/coroutine/maybe_yield.hh>

#include "alternator/executor.hh"
#include "alternator/executor_util.hh"
#include "alternator/restore.hh"
#include "alternator/ttl_tag.hh"
#include "cql3/query_processor.hh"
#include "db/pitr/restore.hh"
#include "db/system_keyspace.hh"
#include "db/tags/utils.hh"
#include "exceptions/exceptions.hh"
#include "gms/feature_service.hh"
#include "service/storage_proxy.hh"
#include "utils/rjson.hh"

namespace alternator {

static sstring keyspace_of(std::string_view table_name) {
    return fmt::format("{}{}", executor::KEYSPACE_NAME_PREFIX, table_name);
}

static constexpr std::string_view backup_infix = "/backup/";

// What a backup's ARN identifies it by. ListBackups returns the backups in this
// order.
struct backup_position {
    api::timestamp_type deleted;
    sstring table_name;

    auto operator<=>(const backup_position&) const = default;
};

// The ARN has the same format as in DynamoDB: the time in milliseconds, with 14
// digits, and 8 more digits. Ours are the rest of the time, in microseconds, so
// that the ARN has the exact time.
std::string system_backup::arn() const {
    return fmt::format("{}{}{:014}-{:08}", rjson::to_string_view(generate_arn_for_table(history.keyspace_name, history.table_name)), backup_infix,
            deleted / 1000, deleted % 1000);
}

static bool parse_digits(std::string_view s, size_t size, int64_t& value) {
    return s.size() == size && std::ranges::all_of(s, [] (char c) { return c >= '0' && c <= '9'; })
            && std::from_chars(s.data(), s.data() + s.size(), value).ec == std::errc();
}

static backup_position parse_backup_arn(std::string_view arn, std::string_view parameter) {
    const auto invalid = [&] { return api_error::validation(fmt::format("{}: Invalid Backup ARN: {}", parameter, arn)); };
    arn_parts parts;
    try {
        parts = parse_arn(arn, parameter, "Backup", backup_infix);
        validate_table_name(parts.table_name);
    } catch (const api_error&) {
        // DynamoDB has the same error for everything that isn't an ARN of a
        // backup, unlike other ARNs.
        throw invalid();
    }
    const auto id = parts.postfix.substr(backup_infix.size());
    const auto dash = id.find('-');
    int64_t milliseconds;
    int64_t microseconds;
    // Each backup has only one ARN, the one that arn() returns.
    if (dash == id.npos || !parse_digits(id.substr(0, dash), 14, milliseconds) || !parse_digits(id.substr(dash + 1), 8, microseconds)
            || microseconds >= 1000 || parts.keyspace_name != keyspace_of(parts.table_name)) {
        throw invalid();
    }
    return {.deleted = milliseconds * 1000 + microseconds, .table_name = sstring(parts.table_name)};
}

// The backup of a table with this history, if it was deleted and has one.
static std::optional<system_backup> make_system_backup(db::pitr::backup_history history) {
    // In the keyspace of an Alternator table, other tables can only be created
    // with CQL.
    if (!history.dropped() || history.keyspace_name != keyspace_of(history.table_name)) {
        return std::nullopt;
    }
    const auto ranges = db::pitr::find_restorable_ranges(history);
    if (ranges.empty()) {
        return std::nullopt;
    }
    const auto deleted = *history.periods.back().dropped;
    return system_backup{.history = std::move(history), .deleted = deleted, .last_restorable = *ranges.back().latest, .ttl = ranges.back().period.ttl};
}

static future<std::vector<db::pitr::backup_history>> read_histories(cql3::query_processor& qp, const sstring& table_name) {
    return db::pitr::read_backup_histories(qp, keyspace_of(table_name), table_name);
}

future<system_backup> find_system_backup(cql3::query_processor& qp, std::string_view arn) {
    const auto position = parse_backup_arn(arn, "BackupArn");
    for (const auto& history : co_await read_histories(qp, position.table_name)) {
        if (auto backup = make_system_backup(history); backup && backup->deleted == position.deleted) {
            co_return std::move(*backup);
        }
    }
    throw api_error::backup_not_found(fmt::format("Backup not found: {}", arn));
}

future<std::optional<system_backup>> find_restored_backup(cql3::query_processor& qp, const db::pitr::restore& restore) {
    for (const auto& history : co_await read_histories(qp, restore.source_table_name)) {
        if (auto backup = make_system_backup(history); backup && backup->history.table == restore.source_table
                && backup->last_restorable == restore.restore_timestamp) {
            co_return backup;
        }
    }
    co_return std::nullopt;
}

// Adds the members that ListBackups and DescribeBackup both return about a
// backup. BackupSizeBytes is missing, because we don't know the size.
static void describe_backup_details(rjson::value& description, const system_backup& backup) {
    rjson::add(description, "BackupArn", rjson::from_string(backup.arn()));
    rjson::add(description, "BackupName", rjson::from_string(fmt::format("{}$DeletedTableBackup", backup.table_name())));
    rjson::add(description, "BackupStatus", "AVAILABLE");
    rjson::add(description, "BackupType", "SYSTEM");
    rjson::add(description, "BackupCreationDateTime", rjson::value(seconds_since_epoch(backup.deleted)));
    if (backup.ttl) {
        // In whole seconds, like the TTL.
        rjson::add(description, "BackupExpiryDateTime", rjson::value(seconds_since_epoch(api::new_timestamp() / 1'000'000 * 1'000'000) + *backup.ttl));
    }
}

static void describe_backup_table(rjson::value& description, const system_backup& backup) {
    rjson::add(description, "TableName", rjson::from_string(backup.table_name()));
    rjson::add(description, "TableId", rjson::from_string(backup.history.table.to_sstring()));
    rjson::add(description, "TableArn", generate_arn_for_table(backup.history.keyspace_name, backup.table_name()));
}

// An optional time, in the milliseconds that BackupCreationDateTime has.
static std::optional<int64_t> get_time_bound(const rjson::value& request, const char* parameter) {
    const rjson::value* time = rjson::find(request, parameter);
    if (!time) {
        return std::nullopt;
    }
    if (!time->IsNumber()) {
        throw api_error::serialization(fmt::format("{} must be a number", parameter));
    }
    const double seconds = time->GetDouble();
    // The upper limit, in the year 5138, only avoids an overflow.
    if (!(seconds >= 0 && seconds < 1e11)) {
        throw api_error::validation(fmt::format("{} {} is not a valid time", parameter, seconds));
    }
    return std::llround(seconds * 1000);
}

static constexpr int max_backups_in_page = 100;

static size_t get_backups_limit(const rjson::value& request) {
    const rjson::value* limit = rjson::find(request, "Limit");
    if (!limit) {
        return max_backups_in_page;
    }
    if (!limit->IsNumber()) {
        throw api_error::serialization("Limit must be an integer");
    }
    // DynamoDB accepts a number with a fraction, such as 1.5.
    const double value = std::trunc(limit->GetDouble());
    if (!(value >= 1 && value <= max_backups_in_page)) {
        throw api_error::validation(fmt::format("Limit must be between 1 and {}", max_backups_in_page));
    }
    return value;
}

// Whether ListBackups was asked for backups of the type SYSTEM. There are none
// of the other types.
static bool wants_system_backups(const rjson::value& request) {
    const auto type = get_string_attribute(request, "BackupType", "USER");
    if (type != "USER" && type != "SYSTEM" && type != "AWS_BACKUP" && type != "ALL") {
        throw api_error::validation(fmt::format("BackupType {} is not one of ALL, AWS_BACKUP, USER, SYSTEM", type));
    }
    return type == "SYSTEM" || type == "ALL";
}

future<executor::request_return_type> executor::list_backups(client_state& client_state, service_permit permit, rjson::value request, std::unique_ptr<audit::audit_info_alternator>& audit_info) {
    _stats.api_operations.list_backups++;
    if (!_proxy.features().point_in_time_recovery) {
        co_return api_error::unknown_operation("ListBackups not yet supported. Upgrade all nodes to a version that supports it.");
    }
    const auto table_name = find_table_name(request);
    maybe_audit(audit_info, audit::statement_category::QUERY, table_name ? keyspace_of(*table_name) : sstring(), table_name.value_or(""), "ListBackups", request);
    if (table_name) {
        validate_table_name(*table_name);
    }
    const auto limit = get_backups_limit(request);
    const auto lower_bound = get_time_bound(request, "TimeRangeLowerBound");
    const auto upper_bound = get_time_bound(request, "TimeRangeUpperBound");
    if (lower_bound && upper_bound && *lower_bound > *upper_bound) {
        co_return api_error::validation("TimeRangeLowerBound must be less than or equal to TimeRangeUpperBound");
    }
    std::optional<backup_position> start;
    if (rjson::find(request, "ExclusiveStartBackupArn")) {
        start = parse_backup_arn(get_string_attribute(request, "ExclusiveStartBackupArn"), "ExclusiveStartBackupArn");
    }

    // A heap of the first backups that were found until now, with the last of
    // them on top: as many as the response can have, and one more, which shows
    // that there are more. So also if many tables were deleted, this is small.
    std::vector<std::pair<backup_position, system_backup>> backups;
    const auto by_position = [] (const auto& a, const auto& b) { return a.first < b.first; };
    const auto add = [&] (db::pitr::backup_history& history) {
        auto backup = make_system_backup(std::move(history));
        if (!backup) {
            return;
        }
        backup_position position{.deleted = backup->deleted, .table_name = backup->table_name()};
        const auto time = backup->deleted / 1000;
        if ((!start || position > *start) && (!lower_bound || time >= *lower_bound) && (!upper_bound || time <= *upper_bound)) {
            backups.emplace_back(std::move(position), std::move(*backup));
            std::ranges::push_heap(backups, by_position);
            if (backups.size() > limit + 1) {
                std::ranges::pop_heap(backups, by_position);
                backups.pop_back();
            }
        }
    };
    if (wants_system_backups(request)) {
        auto& qp = _system_keyspace.query_processor();
        if (table_name) {
            auto histories = co_await read_histories(qp, *table_name);
            std::ranges::for_each(histories, add);
        } else {
            auto histories = co_await db::pitr::read_all_backup_histories(qp);
            for (auto& history : histories) {
                add(history);
                co_await coroutine::maybe_yield();
            }
        }
    }
    std::ranges::sort_heap(backups, by_position);
    const auto count = std::min(limit, backups.size());

    rjson::value summaries = rjson::empty_array();
    for (const auto& [position, backup] : backups | std::views::take(count)) {
        rjson::value summary = rjson::empty_object();
        describe_backup_table(summary, backup);
        describe_backup_details(summary, backup);
        rjson::push_back(summaries, std::move(summary));
    }
    rjson::value response = rjson::empty_object();
    rjson::add(response, "BackupSummaries", std::move(summaries));
    if (count < backups.size()) {
        rjson::add(response, "LastEvaluatedBackupArn", rjson::from_string(backups[count - 1].second.arn()));
    }
    co_return rjson::print(std::move(response));
}

static rjson::value describe_throughput(const std::map<sstring, sstring>* tags) {
    // In PAY_PER_REQUEST billing mode, these are 0.
    const auto [rcu, wcu] = get_provisioned_throughput(tags).value_or(std::make_pair(0, 0));
    rjson::value throughput = rjson::empty_object();
    rjson::add(throughput, "ReadCapacityUnits", rcu);
    rjson::add(throughput, "WriteCapacityUnits", wcu);
    return throughput;
}

// The SourceTableFeatureDetails of a backup of this table. As in DynamoDB,
// features that the table didn't have are missing.
static rjson::value describe_table_features(const db::pitr::table_definition& table, const std::map<sstring, sstring>* tags) {
    rjson::value features = rjson::empty_object();
    rjson::value indexes = describe_indexes(*table.schema, table.views);
    for (const char* kind : {"LocalSecondaryIndexes", "GlobalSecondaryIndexes"}) {
        if (indexes[kind].Empty()) {
            continue;
        }
        for (rjson::value& index : indexes[kind].GetArray()) {
            // Not a member of this description.
            rjson::remove_member(index, "WarmThroughput");
            if (kind == std::string_view("GlobalSecondaryIndexes") && !rjson::find(index, "ProvisionedThroughput")) {
                rjson::add(index, "ProvisionedThroughput", describe_throughput(nullptr));
            }
        }
        rjson::add_with_string_name(features, kind, std::move(indexes[kind]));
    }
    rjson::value vector_indexes = rjson::empty_array();
    for (const index_metadata& im : make_vector_indexes(indexes)) {
        std::unordered_map<std::string, std::string> attribute_types;
        rjson::push_back(vector_indexes, describe_vector_index(im, attribute_types));
    }
    if (!vector_indexes.Empty()) {
        rjson::add(features, "VectorIndexes", std::move(vector_indexes));
    }
    if (auto stream = describe_stream_specification(*table.schema)) {
        rjson::add(features, "StreamDescription", std::move(*stream));
    }
    if (tags) {
        if (const auto ttl = tags->find(TTL_TAG_KEY); ttl != tags->end()) {
            rjson::value description = rjson::empty_object();
            rjson::add(description, "TimeToLiveStatus", "ENABLED");
            rjson::add(description, "AttributeName", rjson::from_string(ttl->second));
            rjson::add(features, "TimeToLiveDescription", std::move(description));
        }
    }
    return features;
}

future<executor::request_return_type> executor::describe_backup(client_state& client_state, service_permit permit, rjson::value request, std::unique_ptr<audit::audit_info_alternator>& audit_info) {
    _stats.api_operations.describe_backup++;
    if (!_proxy.features().point_in_time_recovery) {
        co_return api_error::unknown_operation("DescribeBackup not yet supported. Upgrade all nodes to a version that supports it.");
    }
    const auto arn = get_string_attribute(request, "BackupArn");
    const auto table_name = parse_backup_arn(arn, "BackupArn").table_name;
    maybe_audit(audit_info, audit::statement_category::QUERY, keyspace_of(table_name), table_name, "DescribeBackup", request);

    auto& qp = _system_keyspace.query_processor();
    const auto backup = co_await find_system_backup(qp, arn);
    db::pitr::table_definition table;
    // Its retention period may end after find_system_backup() found it.
    const auto expired = [&] { return api_error::backup_not_found(fmt::format("Backup not found: {}", arn)); };
    try {
        table = co_await db::pitr::find_last_definition(qp, backup.history.keyspace_name, table_name, db::pitr::restore_plan{
            .source_table = backup.history.table,
            .until = backup.last_restorable,
            .period_start = db::pitr::find_restorable_ranges(backup.history).back().period.start,
            .after = std::nullopt,
            .from_base = std::nullopt,
            .warnings = {},
        });
    } catch (const db::pitr::restore_plan_needed&) {
        throw expired();
    } catch (const exceptions::invalid_request_exception&) {
        throw expired();
    }
    const auto* tags = db::get_tags_of_table(table.schema);

    rjson::value details = rjson::empty_object();
    describe_backup_details(details, backup);
    // ItemCount and TableSizeBytes are missing, because we don't know them.
    rjson::value source = rjson::empty_object();
    describe_backup_table(source, backup);
    describe_key_schema(source, *table.schema, nullptr, tags);
    rjson::add(source, "TableCreationDateTime", rjson::value(get_table_creation_time(*table.schema)));
    rjson::add(source, "ProvisionedThroughput", describe_throughput(tags));
    rjson::add(source, "BillingMode", rjson::from_string(get_provisioned_throughput(tags) ? "PROVISIONED" : "PAY_PER_REQUEST"));
    rjson::value description = rjson::empty_object();
    rjson::add(description, "BackupDetails", std::move(details));
    rjson::add(description, "SourceTableDetails", std::move(source));
    rjson::add(description, "SourceTableFeatureDetails", describe_table_features(table, tags));
    rjson::value response = rjson::empty_object();
    rjson::add(response, "BackupDescription", std::move(description));
    co_return rjson::print(std::move(response));
}

}
