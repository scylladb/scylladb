/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "alternator/export_service.hh"

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <limits>
#include <stdexcept>
#include <utility>

#include <seastar/core/coroutine.hh>
#include <seastar/core/format.hh>

#include "alternator/error.hh"
#include "alternator/executor.hh"
#include "cql3/query_processor.hh"
#include "cql3/untyped_result_set.hh"
#include "db/system_keyspace.hh"
#include "mutation/mutation.hh"
#include "service/client_state.hh"
#include "service/query_state.hh"
#include "service/raft/raft_group0_client.hh"
#include "utils/chain_abort_source.hh"
#include "utils/chunked_vector.hh"
#include "utils/error_injection.hh"
#include "utils/log.hh"
#include "utils/UUID_gen.hh"

namespace alternator {

static logging::logger elogger("alternator-export-service");

// The variant bits of a UUID, in its least significant half.
static constexpr uint64_t uuid_variant_bits = static_cast<uint64_t>(1) << 63;

// How long an export is described after it ended, as DynamoDB lists the completed exports of the past
// 90 days.
static constexpr auto export_retention = std::chrono::days(90);
static_assert(std::chrono::seconds(export_retention).count() <= std::numeric_limits<int32_t>::max(), "a TTL is an int32_t");

// The maximum number of rows in system.alternator_exports, for all Alternator tables together. This system table is in
// group0. Thus a node that joins the cluster gets a copy of its rows from another node. The copy has two size limits:
// - The other node reads all rows with one query. The result can use at most 10% of the memory of a shard.
// - The new node writes all rows of one Alternator table as one entry of the schema commitlog. By default, an entry can
//   have at most 64 MB.
// If the rows do not fit in these limits, the new node cannot join the cluster.
//
// 5000 rows with the longest parameters use about 30 MB. The system table keeps a row for 90 days after the export
// ends. Thus a cluster with two exports per hour has about 4320 rows, which is less than the maximum.
static constexpr int64_t max_exports = 5000;

// How many times a change of group0 is tried, as the DDL operations do (concurrent_ddl_retries).
static constexpr unsigned max_group0_attempts = 10;

// The export id with the accept time `millis` and the 32 bits `random`.
static export_id export_id_of(std::chrono::milliseconds millis, uint32_t random) {
    return export_id(utils::UUID_gen::get_time_UUID(millis, static_cast<int64_t>(uuid_variant_bits | random)));
}

export_id make_export_id(db_clock::time_point accepted_at) {
    // The low 32 bits of a random UUID are random.
    return export_id_of(accepted_at.time_since_epoch(), static_cast<uint32_t>(utils::make_random_uuid().get_least_significant_bits()));
}

sstring export_id_to_string(export_id id) {
    auto millis = utils::UUID_gen::unix_timestamp(id.uuid()).count();
    return seastar::format("{:014d}-{:08x}", millis, static_cast<uint32_t>(id.uuid().get_least_significant_bits()));
}

std::optional<export_id> export_id_from_string(std::string_view export_id) {
    static constexpr size_t digit_count = 14;
    static constexpr size_t hex_digit_count = 8;
    if (export_id.size() != digit_count + 1 + hex_digit_count || export_id[digit_count] != '-') {
        return std::nullopt;
    }
    // True if std::from_chars() reads all of `text` as a number of `base`. For an unsigned type, it accepts no sign.
    auto read = [] (std::string_view text, auto& value, int base) {
        auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value, base);
        return error == std::errc() && end == text.data() + text.size();
    };
    uint64_t millis = 0;
    uint32_t random = 0;
    // DynamoDB answers an id with upper-case hex digits with ExportNotFoundException, so such an id has
    // a valid shape. It gives the same export_id as the lower-case string. DescribeExport then compares
    // the ARN text, which is different, and answers ExportNotFoundException.
    if (!read(export_id.substr(0, digit_count), millis, 10) || !read(export_id.substr(digit_count + 1), random, 16)
            || !utils::UUID_gen::is_valid_unix_timestamp(std::chrono::milliseconds(millis))) {
        return std::nullopt;
    }
    return export_id_of(std::chrono::milliseconds(millis), random);
}

static constexpr std::array<std::pair<export_status, std::string_view>, 4> export_status_names{{
        {export_status::in_progress, "IN_PROGRESS"},
        {export_status::aborting, "ABORTING"},
        {export_status::completed, "COMPLETED"},
        {export_status::failed, "FAILED"},
}};

std::string_view export_status_to_string(export_status status) {
    auto it = std::ranges::find(export_status_names, status, &std::pair<export_status, std::string_view>::first);
    if (it == export_status_names.end()) {
        on_internal_error(elogger, fmt::format("export status {} has no name", static_cast<int>(status)));
    }
    return it->second;
}

export_status export_status_from_string(std::string_view name) {
    auto it = std::ranges::find(export_status_names, name, &std::pair<export_status, std::string_view>::second);
    return it == export_status_names.end() ? export_status::unknown : it->first;
}

// The query state of the statements on the export tables. The timeout of the client state applies
// only to a statement that reads, and these statements do not read.
static service::query_state& export_query_state() {
    static thread_local service::query_state qs(service::client_state::for_internal_calls(), empty_service_permit());
    return qs;
}

// The TTL of the row of the export `e`. The row of an export that did not end has no TTL: it is the
// only record of work that can still need a cleanup. The row of an ended export expires 90 days after
// the export ended. A TTL of 0 means no expiry, so the shortest TTL is 1 second.
static int32_t export_ttl(const export_entry& e) {
    if (!e.has_ended()) {
        return 0;
    }
    auto left = e.completed_at.value_or(e.accepted_at) + export_retention - db_clock::now();
    return static_cast<int32_t>(std::max<int64_t>(std::chrono::duration_cast<std::chrono::seconds>(left).count(), 1));
}

sstring export_keyspace_name(std::string_view table_name) {
    return seastar::format("{}{}", executor::KEYSPACE_NAME_PREFIX, table_name);
}

static future<mutation> make_export_mutation(cql3::query_processor& qp, const export_entry& e, api::timestamp_type ts) {
    static const sstring req = format("INSERT INTO {}.{} (table_name, export_id, client_token, request, table_id, dc, "
            "export_status, phase, backup_bucket, backup_prefix, backup_endpoint, tablet_count, export_time, accepted_at, "
            "completed_at, export_manifest, item_count, billed_size_bytes, failure_code, failure_message) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) USING TTL ?", db::system_keyspace::NAME, db::system_keyspace::ALTERNATOR_EXPORTS);
    auto muts = co_await qp.get_mutations_internal(req, export_query_state(), ts, {
            e.table_name, e.id.uuid(), e.client_token, e.request, e.table_id.uuid(), e.dc, sstring(export_status_to_string(e.status)), e.phase,
            e.backup_bucket, e.backup_prefix, e.backup_endpoint, data_value(e.tablet_count),
            e.export_time, e.accepted_at, data_value(e.completed_at), data_value(e.export_manifest), data_value(e.item_count),
            data_value(e.billed_size_bytes), data_value(e.failure_code), data_value(e.failure_message),
            export_ttl(e)});
    if (muts.size() != 1) {
        on_internal_error(elogger, fmt::format("expected 1 mutation got {}", muts.size()));
    }
    co_return std::move(muts[0]);
}

// The statement that writes an export row writes all of the columns below. A row without one of them
// did not come from this statement, for example a row that an operator wrote by CQL. The reads ignore
// such a row.
static bool is_complete_export_row(const cql3::untyped_result_set_row& row) {
    return std::ranges::all_of(std::array{"client_token", "request", "table_id", "dc", "export_status", "phase",
            "backup_bucket", "backup_prefix", "backup_endpoint", "export_time", "accepted_at"},
            [&row] (const char* column) { return row.has(column); });
}

static export_entry export_entry_from_row(const cql3::untyped_result_set_row& row) {
    return export_entry{
        .table_name = row.get_as<sstring>("table_name"),
        .id = export_id(row.get_as<utils::UUID>("export_id")),
        .client_token = row.get_as<sstring>("client_token"),
        .request = row.get_as<sstring>("request"),
        .table_id = ::table_id(row.get_as<utils::UUID>("table_id")),
        .dc = row.get_as<sstring>("dc"),
        .status = export_status_from_string(row.get_as<sstring>("export_status")),
        .phase = row.get_as<sstring>("phase"),
        .backup_bucket = row.get_as<sstring>("backup_bucket"),
        .backup_prefix = row.get_as<sstring>("backup_prefix"),
        .backup_endpoint = row.get_as<sstring>("backup_endpoint"),
        .tablet_count = row.get_opt<int32_t>("tablet_count"),
        .export_time = row.get_as<db_clock::time_point>("export_time"),
        .accepted_at = row.get_as<db_clock::time_point>("accepted_at"),
        .completed_at = row.get_opt<db_clock::time_point>("completed_at"),
        .export_manifest = row.get_opt<sstring>("export_manifest"),
        .item_count = row.get_opt<int64_t>("item_count"),
        .billed_size_bytes = row.get_opt<int64_t>("billed_size_bytes"),
        .failure_code = row.get_opt<sstring>("failure_code"),
        .failure_message = row.get_opt<sstring>("failure_message"),
    };
}

// The token row of the export `e`. The default TTL of the table makes it expire 8 hours after the
// request. Then a new request can use the token again.
static future<mutation> make_client_token_mutation(cql3::query_processor& qp, const export_entry& e, api::timestamp_type ts) {
    static const sstring req = format("INSERT INTO {}.{} (client_token, export_id, request) VALUES (?, ?, ?)",
            db::system_keyspace::NAME, db::system_keyspace::ALTERNATOR_EXPORT_CLIENT_TOKENS);
    auto muts = co_await qp.get_mutations_internal(req, export_query_state(), ts,
            {e.client_token, e.id.uuid(), e.request});
    if (muts.size() != 1) {
        on_internal_error(elogger, fmt::format("expected 1 mutation got {}", muts.size()));
    }
    co_return std::move(muts[0]);
}

// Runs `make_mutations` under a group0 guard, and applies the mutations that it returns as one group0
// command. Under the guard, the local group0 state is up to date, so the check of the state and the
// change are atomic. Retries on a concurrent change of group0. Returns false if `make_mutations`
// returned nothing, and applies nothing then. All attempts together end at `deadline`, with a
// raft_operation_timeout_error. If other changes come first max_group0_attempts times, fails with a
// std::runtime_error. Runs on shard 0.
static future<bool> group0_update(service::raft_group0_client& client, abort_source& as, lowres_clock::time_point deadline, std::string_view description,
        noncopyable_function<future<std::optional<utils::chunked_vector<mutation>>>(api::timestamp_type)> make_mutations) {
    for (unsigned attempt = 1; attempt <= max_group0_attempts; ++attempt) {
        service::group0_batch batch(co_await client.start_operation(as, service::raft_timeout{.value = deadline}));
        std::optional<utils::chunked_vector<mutation>> mutations = co_await make_mutations(batch.write_timestamp());
        if (!mutations) {
            co_return false;
        }
        batch.add_mutations(std::move(*mutations), description);
        try {
            co_await std::move(batch).commit(client, as, service::raft_timeout{.value = deadline});
            co_return true;
        } catch (const service::group0_concurrent_modification&) {
            elogger.debug("{}: concurrent modification of group0, attempt {} of {}", description, attempt, max_group0_attempts);
        }
    }
    throw std::runtime_error(fmt::format("{}: other changes of group0 came first {} times. Send the request again", description, max_group0_attempts));
}

export_service::export_service(cql3::query_processor& qp, service::raft_group0_client& group0_client)
    : _qp(qp)
    , _group0_client(group0_client)
{}

future<> export_service::stop() {
    _as.request_abort();
    co_await _gate.close();
}

future<std::optional<export_client_token_entry>> export_service::accept(export_entry entry, abort_source& stop_as, lowres_clock::time_point deadline) {
    if (this_shard_id() != 0) {
        on_internal_error(elogger, "export_service::accept() runs on shard 0, as group0 commands do");
    }
    auto holder = _gate.hold();
    // The Alternator server stops before this service, and it waits for its requests. So stop_as, and not
    // only _as, ends the wait for group0.
    abort_source as;
    const auto service_sub = utils::chain_abort_source(as, _as);
    const auto stop_sub = utils::chain_abort_source(as, stop_as);
    std::optional<export_client_token_entry> earlier;
    co_await group0_update(_group0_client, as, deadline, fmt::format("record Alternator export {}", export_id_to_string(entry.id)),
            [this, &entry, &earlier] (api::timestamp_type ts) -> future<std::optional<utils::chunked_vector<mutation>>> {
        if ((earlier = co_await get_client_token(entry.client_token))) {
            co_return std::nullopt;
        }
        // The request found the table before the guard. Since then, the table can have been deleted and created again.
        auto table = _qp.db().try_find_table(entry.keyspace_name(), entry.table_name);
        if (!table || table->schema()->id() != entry.table_id) {
            throw api_error::table_not_found(fmt::format("Table {} was deleted during the request", entry.table_name));
        }
        // An export id has 32 random bits, so two requests in one millisecond can get the same id.
        if (co_await get_export(entry.table_name, entry.id)) {
            throw std::runtime_error(fmt::format("Export id {} is in use. Send the request again", export_id_to_string(entry.id)));
        }
        if (co_await count_exports() >= max_exports) {
            throw api_error::limit_exceeded(fmt::format("The cluster has {} exports, and it cannot have more. Alternator keeps an export for {} days after it ends",
                    max_exports, export_retention.count()));
        }
        utils::chunked_vector<mutation> mutations;
        mutations.emplace_back(co_await make_export_mutation(_qp, entry, ts));
        mutations.emplace_back(co_await make_client_token_mutation(_qp, entry, ts));
        // Tests stop requests of two nodes here, so that group0 refuses one of the two commands.
        co_await utils::get_local_injector().inject("alternator_export_before_commit", utils::wait_for_message(std::chrono::minutes(5)));
        co_return mutations;
    });
    co_return earlier;
}

future<std::optional<export_entry>> export_service::get_export(std::string_view table_name, export_id id) {
    static const sstring req = format("SELECT * FROM {}.{} WHERE table_name = ? AND export_id = ?",
            db::system_keyspace::NAME, db::system_keyspace::ALTERNATOR_EXPORTS);
    auto rs = co_await _qp.execute_internal(req, {sstring(table_name), id.uuid()}, cql3::query_processor::cache_internal::yes);
    if (rs->empty() || !is_complete_export_row(rs->one())) {
        co_return std::nullopt;
    }
    co_return export_entry_from_row(rs->one());
}

future<int64_t> export_service::count_exports() {
    static const sstring req = format("SELECT count(*) AS exports FROM {}.{}", db::system_keyspace::NAME, db::system_keyspace::ALTERNATOR_EXPORTS);
    auto rs = co_await _qp.execute_internal(req, cql3::query_processor::cache_internal::yes);
    co_return rs->one().get_as<int64_t>("exports");
}

// Calls `f` for each complete export row that the statement `req` selects with the values `values`, until `f`
// returns stop_iteration::yes. The coroutine owns `values`, because query_internal() does not copy them.
static future<> read_exports(cql3::query_processor& qp, const sstring& req, query_data_vector values, int32_t page_size,
        noncopyable_function<stop_iteration(export_entry)> f) {
    co_await qp.query_internal(req, db::consistency_level::ONE, values, page_size, [&f] (const cql3::untyped_result_set::row& row) {
        return make_ready_future<stop_iteration>(is_complete_export_row(row) ? f(export_entry_from_row(row)) : stop_iteration::no);
    });
}

future<> export_service::for_each_export(std::string_view table_name, std::optional<export_id> from,
        noncopyable_function<stop_iteration(export_entry)> f) {
    // ListExports needs at most 26 exports of a table.
    static constexpr int32_t page_size = 100;
    static const sstring req = format("SELECT * FROM {}.{} WHERE table_name = ? ORDER BY export_id DESC",
            db::system_keyspace::NAME, db::system_keyspace::ALTERNATOR_EXPORTS);
    static const sstring req_from = format("SELECT * FROM {}.{} WHERE table_name = ? AND export_id <= ? ORDER BY export_id DESC",
            db::system_keyspace::NAME, db::system_keyspace::ALTERNATOR_EXPORTS);
    if (!from) {
        return read_exports(_qp, req, {sstring(table_name)}, page_size, std::move(f));
    }
    // The order of time UUIDs with the same time is not the order of their ExportArns. So include all exports with
    // the time of `from`.
    auto last = utils::UUID_gen::max_time_UUID(utils::UUID_gen::unix_timestamp(from->uuid()));
    return read_exports(_qp, req_from, {sstring(table_name), last}, page_size, std::move(f));
}

future<> export_service::for_each_export(noncopyable_function<stop_iteration(export_entry)> f) {
    static const sstring req = format("SELECT * FROM {}.{}", db::system_keyspace::NAME, db::system_keyspace::ALTERNATOR_EXPORTS);
    return read_exports(_qp, req, {}, cql3::query_processor::default_internal_page_size, std::move(f));
}

future<std::optional<export_client_token_entry>> export_service::get_client_token(std::string_view client_token) {
    static const sstring req = format("SELECT * FROM {}.{} WHERE client_token = ?", db::system_keyspace::NAME, db::system_keyspace::ALTERNATOR_EXPORT_CLIENT_TOKENS);
    auto rs = co_await _qp.execute_internal(req, {sstring(client_token)}, cql3::query_processor::cache_internal::yes);
    if (rs->empty() || !rs->one().has("export_id") || !rs->one().has("request")) {
        co_return std::nullopt;
    }
    auto& row = rs->one();
    co_return export_client_token_entry{
        .id = export_id(row.get_as<utils::UUID>("export_id")),
        .request = row.get_as<sstring>("request"),
    };
}

} // namespace alternator
