/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "continuous_backup.hh"

#include <chrono>
#include <optional>
#include <string>

#include <boost/regex.hpp>
#include <fmt/format.h>

#include "api/api.hh"
#include "api/api-doc/storage_service.json.hh"
#include "cql3/query_processor.hh"
#include "db/pitr/archiver.hh"
#include "db/pitr/pitr.hh"
#include "db/pitr/restore.hh"
#include "exceptions/exceptions.hh"
#include "types/types.hh"
#include "utils/log.hh"
#include "utils/rjson.hh"

extern logging::logger apilog;

namespace api {

namespace ss = httpd::storage_service_json;
using namespace json;
using namespace seastar::httpd;

void set_continuous_backup(routes& r, sharded<db::pitr::archiver>& archiver) {
    ss::continuous_backup_sync.set(r, [&archiver] (std::unique_ptr<http::request>) -> future<json_return_type> {
        co_await archiver.local().sync_node();
        co_return json_void();
    });
}

// The number of microseconds that the digits after the decimal point mean. More
// than 6 digits are rounded down.
static int64_t parse_fraction(std::string digits) {
    digits.resize(6, '0');
    return std::stoll(digits);
}

// Parses the parameter point_in_time to a write timestamp, or to nullopt for
// "latest".
static std::optional<api::timestamp_type> parse_point_in_time(const std::string& s) {
    if (s == "latest") {
        return std::nullopt;
    }
    // A number of milliseconds or microseconds, by mistake, has more digits.
    static const boost::regex seconds_re("(\\d{1,11})(\\.(\\d+))?");
    // Require the time zone. By the standard, a time without it is a local time,
    // but nobody can tell which time zone the caller meant.
    // timestamp_from_string() accepts an hour like 25, so check it here.
    static const boost::regex date_re("(\\d{4}-\\d{2}-\\d{2}[Tt](?:[01]\\d|2[0-3]):[0-5]\\d(:[0-5]\\d)?)(\\.(\\d+))?([Zz]|[+-](?:[01]\\d|2[0-3]):?[0-5]\\d)");
    boost::smatch m;
    if (boost::regex_match(s, m, seconds_re)) {
        return std::stoll(m[1].str()) * 1'000'000 + parse_fraction(m[3].str());
    }
    if (boost::regex_match(s, m, date_re) && (m[2].matched || !m[3].matched)) {
        try {
            return timestamp_from_string(m[1].str() + m[5].str()) * 1000 + parse_fraction(m[4].str());
        } catch (const marshal_exception&) {
            // Such as the 32nd day of a month.
        }
    }
    throw bad_param_exception(fmt::format("Invalid point_in_time '{}': it should be a number of seconds since 1970, an ISO 8601 date and time "
            "with a time zone, such as 2026-12-31T10:00:00Z, or latest", s));
}

// The body may have the location of the backup. For now it can only be that of
// this cluster, so it isn't needed.
static future<> check_backup_location(http::request& req, cql3::query_processor& qp) {
    auto content = co_await rjson::read_entire_stream(*req.content_stream);
    if (std::ranges::all_of(content, &temporary_buffer<char>::empty)) {
        co_return;
    }
    rjson::value locations;
    try {
        locations = rjson::parse(std::move(content));
    } catch (const rjson::error& e) {
        throw bad_param_exception(fmt::format("backup locations (in body) are not valid JSON: {}", e.what()));
    }
    if (!locations.IsArray()) {
        throw bad_param_exception("backup locations (in body) must be a JSON array");
    }
    const auto expected = co_await db::pitr::read_location_option(qp);
    for (const auto& location : locations.GetArray()) {
        auto member = [&] (const char* name) {
            const auto* value = location.IsObject() ? rjson::find(location, name) : nullptr;
            return value && value->IsString() ? rjson::to_string_view(*value) : std::string_view();
        };
        if (!expected || member("endpoint") != expected->endpoint || member("bucket") != expected->bucket || member("prefix") != expected->prefix) {
            throw bad_param_exception("With point_in_time, the backup location (in body) can only be continuous_backup_location, and can be omitted");
        }
    }
}

future<table_id> restore_to_point_in_time(http::request& req, sharded<db::pitr::restorer>& restorer, cql3::query_processor& qp) {
    const auto keyspace = req.get_query_param("keyspace");
    const auto table = req.get_query_param("table");
    const auto or_same = [&] (const char* name, const sstring& same) {
        const auto value = req.get_query_param(name);
        return value.empty() ? same : value;
    };
    const auto source_keyspace = or_same("source_keyspace", keyspace);
    const auto source_table = or_same("source_table", table);
    const auto point_in_time = parse_point_in_time(std::string(req.get_query_param("point_in_time")));
    std::optional<sstring> base_name;
    if (auto snapshot = req.get_query_param("snapshot"); !snapshot.empty()) {
        base_name = std::move(snapshot);
    }
    if (const auto repair = req.get_query_param("repair"); !repair.empty() && repair != "full") {
        throw bad_param_exception("With point_in_time, the restored table is always repaired");
    }
    co_await check_backup_location(req, qp);
    apilog.info("Restore of {}.{} to a point in time called: source={}.{} point_in_time={} snapshot={}", keyspace, table, source_keyspace, source_table,
            req.get_query_param("point_in_time"), base_name.value_or("(automatic)"));
    try {
        co_return co_await restorer.invoke_on(0, [&] (db::pitr::restorer& r) -> future<table_id> {
            co_return (co_await r.start(source_keyspace, source_table, keyspace, table, point_in_time, base_name)).table;
        });
    } catch (const exceptions::request_validation_exception& e) {
        throw bad_param_exception(e.what());
    }
}

void unset_continuous_backup(routes& r) {
    ss::continuous_backup_sync.unset(r);
}

}
