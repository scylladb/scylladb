/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "alternator/export_service.hh"

#include <algorithm>
#include <charconv>

#include <seastar/core/coroutine.hh>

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
#include "utils/log.hh"
#include "utils/UUID_gen.hh"

namespace alternator {

static logging::logger elogger("alternator-export-service");

// The variant bits of a UUID, in its least significant half.
static constexpr uint64_t uuid_variant_bits = uint64_t(1) << 63;

static uint32_t random_bits() {
    return uint32_t(utils::make_random_uuid().get_least_significant_bits());
}

export_id make_export_id(db_clock::time_point accepted_at) {
    auto millis = std::chrono::duration_cast<std::chrono::milliseconds>(accepted_at.time_since_epoch());
    return export_id(utils::UUID_gen::get_time_UUID(millis, int64_t(uuid_variant_bits | random_bits())));
}

sstring export_id_to_string(export_id id) {
    auto millis = utils::UUID_gen::unix_timestamp(id.uuid()).count();
    return fmt::format("{:014d}-{:08x}", millis, uint32_t(id.uuid().get_least_significant_bits()));
}

std::optional<export_id> export_id_from_string(std::string_view export_id) {
    static constexpr size_t digit_count = 14;
    static constexpr size_t hex_digit_count = 8;
    if (export_id.size() != digit_count + 1 + hex_digit_count || export_id[digit_count] != '-') {
        return std::nullopt;
    }
    auto is_digit = [] (char c) { return c >= '0' && c <= '9'; };
    // DynamoDB answers an id with upper-case hex digits with ExportNotFoundException, so such an id has
    // a valid shape. It gives the same export_id as the lower-case string. DescribeExport then compares
    // the ARN text, which is different, and answers ExportNotFoundException.
    auto is_hex_digit = [] (char c) { return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F'); };
    auto millis_part = export_id.substr(0, digit_count);
    auto random_part = export_id.substr(digit_count + 1);
    if (!std::ranges::all_of(millis_part, is_digit) || !std::ranges::all_of(random_part, is_hex_digit)) {
        return std::nullopt;
    }
    int64_t millis = 0;
    uint32_t random = 0;
    std::from_chars(millis_part.data(), millis_part.data() + millis_part.size(), millis);
    std::from_chars(random_part.data(), random_part.data() + random_part.size(), random, 16);
    if (!utils::UUID_gen::is_valid_unix_timestamp(std::chrono::milliseconds(millis))) {
        return std::nullopt;
    }
    return alternator::export_id(utils::UUID_gen::get_time_UUID(std::chrono::milliseconds(millis), int64_t(uuid_variant_bits | random)));
}

// The query state of the statements on the export tables. The timeout of the client state applies
// only to a statement that reads, and these statements do not read.
static service::query_state& export_query_state() {
    static thread_local service::query_state qs(service::client_state::for_internal_calls(), empty_service_permit());
    return qs;
}

// How long an export is described after it ended, as DynamoDB lists the completed exports of the past
// 90 days.
static constexpr auto export_retention = std::chrono::days(90);

// The TTL of the row of the export `e`. The row of an export that did not end has no TTL: it is the
// only record of work that can still need a cleanup. The row of an ended export expires 90 days after
// the export ended. A TTL of 0 means no expiry, so the shortest TTL is 1 second.
static int32_t export_ttl(const export_entry& e) {
    if (!e.has_ended()) {
        return 0;
    }
    auto left = e.completed_at.value_or(e.accepted_at) + export_retention - db_clock::now();
    return int32_t(std::max<int64_t>(std::chrono::duration_cast<std::chrono::seconds>(left).count(), 1));
}

sstring export_keyspace_name(std::string_view table_name) {
    return fmt::format("{}{}", executor::KEYSPACE_NAME_PREFIX, table_name);
}

static future<mutation> make_export_mutation(cql3::query_processor& qp, const export_entry& e, api::timestamp_type ts) {
    static const sstring req = format("INSERT INTO {}.{} (table_name, export_id, client_token, request, table_id, dc, "
            "export_status, phase, backup_bucket, backup_prefix, backup_endpoint, tablet_count, export_time, accepted_at, "
            "completed_at, export_manifest, item_count, billed_size_bytes, failure_code, failure_message) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) USING TTL ?", db::system_keyspace::NAME, db::system_keyspace::ALTERNATOR_EXPORTS);
    auto muts = co_await qp.get_mutations_internal(req, export_query_state(), ts, {
            e.table_name, e.export_id.uuid(), e.client_token, e.request, e.table_id.uuid(), e.dc, e.export_status, e.phase,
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
            [&] (const char* column) { return row.has(column); });
}

static export_entry export_entry_from_row(const cql3::untyped_result_set_row& row) {
    return export_entry{
        .table_name = row.get_as<sstring>("table_name"),
        .export_id = alternator::export_id(row.get_as<utils::UUID>("export_id")),
        .client_token = row.get_as<sstring>("client_token"),
        .request = row.get_as<sstring>("request"),
        .table_id = ::table_id(row.get_as<utils::UUID>("table_id")),
        .dc = row.get_as<sstring>("dc"),
        .export_status = row.get_as<sstring>("export_status"),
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
            {e.client_token, e.export_id.uuid(), e.request});
    if (muts.size() != 1) {
        on_internal_error(elogger, fmt::format("expected 1 mutation got {}", muts.size()));
    }
    co_return std::move(muts[0]);
}

// Runs `make_mutations` under a group0 guard, and applies the mutations that it returns as one group0
// command. Under the guard, the local group0 state is up to date, so the check of the state and the
// change are atomic. Retries on a concurrent change of group0. Returns false if `make_mutations`
// returned nothing, and applies nothing then. Runs on shard 0.
template <typename Func>
static future<bool> group0_update(service::raft_group0_client& client, abort_source& as, std::string_view description, Func make_mutations) {
    while (true) {
        service::group0_batch batch(co_await client.start_operation(as, service::raft_timeout{}));
        std::optional<utils::chunked_vector<mutation>> mutations = co_await make_mutations(batch.write_timestamp());
        if (!mutations) {
            co_return false;
        }
        batch.add_mutations(std::move(*mutations), description);
        try {
            co_await std::move(batch).commit(client, as, service::raft_timeout{});
            co_return true;
        } catch (const service::group0_concurrent_modification&) {
            elogger.debug("{}: concurrent modification of group0, retrying", description);
        }
    }
}

export_service::export_service(cql3::query_processor& qp, service::raft_group0_client& group0_client)
    : _qp(qp)
    , _group0_client(group0_client)
{}

future<> export_service::stop() {
    _as.request_abort();
    co_await _gate.close();
}

future<export_service::accept_result> export_service::accept(export_entry entry, abort_source& stop_as) {
    if (this_shard_id() != 0) {
        on_internal_error(elogger, "export_service::accept() runs on shard 0, as group0 commands do");
    }
    auto holder = _gate.hold();
    // The Alternator server stops before this service, and it waits for its requests. So stop_as, and not
    // only _as, ends the wait for group0.
    abort_source as;
    const auto service_sub = utils::chain_abort_source(as, _as);
    const auto stop_sub = utils::chain_abort_source(as, stop_as);
    std::optional<accept_result> earlier;
    co_await group0_update(_group0_client, as, fmt::format("record Alternator export {}", export_id_to_string(entry.export_id)),
            [&] (api::timestamp_type ts) -> future<std::optional<utils::chunked_vector<mutation>>> {
        if (auto token = co_await get_client_token(entry.client_token)) {
            earlier = accept_result{.export_id = token->export_id, .request = token->request, .created = false};
            co_return std::nullopt;
        }
        // An export id has 32 random bits, so two requests in one millisecond can get the same id.
        if (co_await get_export(entry.table_name, entry.export_id)) {
            throw std::runtime_error(fmt::format("Export id {} is in use. Send the request again", export_id_to_string(entry.export_id)));
        }
        utils::chunked_vector<mutation> mutations;
        mutations.emplace_back(co_await make_export_mutation(_qp, entry, ts));
        mutations.emplace_back(co_await make_client_token_mutation(_qp, entry, ts));
        co_return mutations;
    });
    if (earlier) {
        co_return std::move(*earlier);
    }
    co_return accept_result{.export_id = entry.export_id, .request = entry.request, .created = true};
}

future<std::optional<export_entry>> export_service::get_export(std::string_view table_name, alternator::export_id id) {
    static const sstring req = format("SELECT * FROM {}.{} WHERE table_name = ? AND export_id = ?",
            db::system_keyspace::NAME, db::system_keyspace::ALTERNATOR_EXPORTS);
    auto rs = co_await _qp.execute_internal(req, {sstring(table_name), id.uuid()}, cql3::query_processor::cache_internal::yes);
    if (rs->empty() || !is_complete_export_row(rs->one())) {
        co_return std::nullopt;
    }
    co_return export_entry_from_row(rs->one());
}

// Calls `f` for each complete export row that the statement `req` selects with the values `values`. The
// coroutine owns `values`, because query_internal() does not copy them.
static future<> read_exports(cql3::query_processor& qp, const sstring& req, query_data_vector values, noncopyable_function<void(export_entry)> f) {
    co_await qp.query_internal(req, db::consistency_level::ONE, values, cql3::query_processor::default_internal_page_size,
            [&f] (const cql3::untyped_result_set::row& row) {
        if (is_complete_export_row(row)) {
            f(export_entry_from_row(row));
        }
        return make_ready_future<stop_iteration>(stop_iteration::no);
    });
}

future<> export_service::for_each_export(std::string_view table_name, noncopyable_function<void(export_entry)> f) {
    static const sstring req = format("SELECT * FROM {}.{} WHERE table_name = ?",
            db::system_keyspace::NAME, db::system_keyspace::ALTERNATOR_EXPORTS);
    return read_exports(_qp, req, {sstring(table_name)}, std::move(f));
}

future<> export_service::for_each_export(noncopyable_function<void(export_entry)> f) {
    static const sstring req = format("SELECT * FROM {}.{}", db::system_keyspace::NAME, db::system_keyspace::ALTERNATOR_EXPORTS);
    return read_exports(_qp, req, {}, std::move(f));
}

future<std::optional<export_client_token_entry>> export_service::get_client_token(const sstring& client_token) {
    static const sstring req = format("SELECT * FROM {}.{} WHERE client_token = ?", db::system_keyspace::NAME, db::system_keyspace::ALTERNATOR_EXPORT_CLIENT_TOKENS);
    auto rs = co_await _qp.execute_internal(req, {client_token}, cql3::query_processor::cache_internal::yes);
    if (rs->empty() || !rs->one().has("export_id") || !rs->one().has("request")) {
        co_return std::nullopt;
    }
    auto& row = rs->one();
    co_return export_client_token_entry{
        .client_token = row.get_as<sstring>("client_token"),
        .export_id = alternator::export_id(row.get_as<utils::UUID>("export_id")),
        .request = row.get_as<sstring>("request"),
    };
}

} // namespace alternator
