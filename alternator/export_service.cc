/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "alternator/export_service.hh"
#include "alternator/export_types.hh"

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <deque>
#include <limits>
#include <random>
#include <stdexcept>
#include <unordered_set>
#include <utility>

#include <fmt/chrono.h>
#include <fmt/ranges.h>
#include <seastar/core/coroutine.hh>
#include <seastar/core/format.hh>
#include <seastar/core/metrics.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/thread.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/core/loop.hh>
#include <seastar/coroutine/parallel_for_each.hh>
#include <seastar/coroutine/switch_to.hh>
#include <seastar/util/closeable.hh>
#include <seastar/util/defer.hh>

#include "alternator/error.hh"
#include "alternator/executor.hh"
#include "alternator/export.hh"
#include "alternator/serialization.hh"
#include "cql3/query_processor.hh"
#include "cql3/untyped_result_set.hh"
#include "data_dictionary/storage_options.hh"
#include "db/cluster_config_manager.hh"
#include "db/cluster_config_registry.hh"
#include "db/object_storage_endpoint_param.hh"
#include "db/snapshot-ctl.hh"
#include "db/snapshot/cluster_backup.hh"
#include "db/snapshot_types.hh"
#include "db/system_distributed_keyspace.hh"
#include "db/system_keyspace.hh"
#include "gms/gossiper.hh"
#include "idl/alternator_export.dist.hh"
#include "idl/snapshot_backup.dist.hh"
#include "locator/tablets.hh"
#include "message/messaging_service.hh"
#include "mutation/mutation.hh"
#include "mutation/mutation_compactor.hh"
#include "readers/combined.hh"
#include "replica/database.hh"
#include "service/client_state.hh"
#include "service/migration_manager.hh"
#include "service/query_state.hh"
#include "service/raft/raft_group0.hh"
#include "service/raft/raft_group0_client.hh"
#include "service/storage_proxy.hh"
#include "service/topology_coordinator.hh"
#include "service/topology_state_machine.hh"
#include "sstables/object_storage_client.hh"
#include "sstables/open_info.hh"
#include "sstables/sstables.hh"
#include "sstables/sstables_manager.hh"
#include "sstables/storage.hh"
#include "tasks/task_handler.hh"
#include "tasks/task_manager.hh"
#include "tasks/virtual_task_hint.hh"
#include "tombstone_gc.hh"
#include "utils/base64.hh"
#include "utils/chain_abort_source.hh"
#include "utils/chunked_vector.hh"
#include "repair/incremental.hh"
#include "utils/error_injection.hh"
#include "utils/exponential_backoff_retry.hh"
#include "utils/hash.hh"
#include "utils/exceptions.hh"
#include "utils/memory_data_sink.hh"
#include "utils/hashers.hh"
#include "utils/lister.hh"
#include "utils/log.hh"
#include "utils/rjson.hh"
#include "utils/s3/aws_error.hh"
#include "utils/s3/client.hh"
#include "utils/UUID_gen.hh"

namespace alternator {

static logging::logger elogger("alternator-export-service");

// The variant bits of a UUID, in its least significant half.
static constexpr uint64_t uuid_variant_bits = static_cast<uint64_t>(1) << 63;

// How long an export is described after it ended or its cleanup completed. DynamoDB lists the completed
// exports of the past 90 days.
static constexpr auto export_retention = std::chrono::days(90);
static_assert(std::chrono::seconds(export_retention).count() <= std::numeric_limits<int32_t>::max(), "a TTL is an int32_t");

// The maximum number of rows in system.alternator_exports, for all Alternator tables together. This system table is in
// group0. Thus a node that joins the cluster gets a copy of its rows from another node. The copy has two size limits:
// - The other node reads all rows with one query. The result can use at most 10% of the memory of a shard.
// - The new node writes all rows of one Alternator table as one entry of the schema commitlog. By default, an entry can
//   have at most 64 MB.
// If the rows do not fit in these limits, the new node cannot join the cluster.
//
// 5000 rows with the longest parameters use about 36 MB. The system table keeps a row for 90 days after the export
// ends. Thus a cluster with two exports per hour has about 4320 rows, which is less than the maximum.
static constexpr int64_t max_exports = 5000;

// How many times a change of group0 is tried, as the DDL operations do (concurrent_ddl_retries).
static constexpr unsigned max_group0_attempts = 10;

static uint32_t random_bits() {
    return static_cast<uint32_t>(utils::make_random_uuid().get_least_significant_bits());
}

// The export id with the accept time `millis` and the 32 bits `random`.
static export_id export_id_of(std::chrono::milliseconds millis, uint32_t random) {
    return export_id(utils::UUID_gen::get_time_UUID(millis, static_cast<int64_t>(uuid_variant_bits | random)));
}

export_id make_export_id(db_clock::time_point accepted_at) {
    return export_id_of(accepted_at.time_since_epoch(), random_bits());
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

sstring make_export_arn(const export_entry& exp) {
    return fmt::format("{}{}{}", rjson::to_string_view(generate_arn_for_table(exp.keyspace_name(), exp.table_name)),
            export_infix, export_id_to_string(exp.id));
}

// The query state of the statements on the export tables. The timeout of the client state applies
// only to a statement that reads, and these statements do not read.
static service::query_state& export_query_state() {
    static thread_local service::query_state qs(service::client_state::for_internal_calls(), empty_service_permit());
    return qs;
}

// The TTL of the row of the export `e`. The write that ends the export starts the 90 days. If the export
// ends with a pending cleanup, the write that completes the cleanup starts them. Before that, the row has
// no TTL (0 means no expiry): it is the only record of work that still needs a cleanup.
static int32_t export_ttl(const export_entry& e) {
    const bool expires = e.has_ended() && !e.cleanup_pending();
    return expires ? static_cast<int32_t>(std::chrono::seconds(export_retention).count()) : 0;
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
sstring export_s3_key_prefix(std::string_view s3_prefix, export_id export_id) {
    // Do not add a second '/' if the prefix ends with one.
    return s3_prefix.empty() || s3_prefix.ends_with('/')
            ? fmt::format("{}AWSDynamoDB/{}/", s3_prefix, export_id_to_string(export_id))
            : fmt::format("{}/AWSDynamoDB/{}/", s3_prefix, export_id_to_string(export_id));
}

sstring export_backup_prefix(std::string_view backup_prefix, export_id export_id) {
    while (backup_prefix.ends_with('/')) {
        backup_prefix.remove_suffix(1);
    }
    return backup_prefix.empty() ? export_id_to_string(export_id) : sstring(fmt::format("{}/{}", backup_prefix, export_id_to_string(export_id)));
}

// A time limit of an export: `value`. Tests make it shorter with the error injection `injection`.
static std::chrono::seconds time_limit(std::string_view injection, std::chrono::seconds value) {
    return utils::get_local_injector().inject_parameter<uint32_t>(injection)
            .transform([] (uint32_t s) { return std::chrono::seconds(s); }).value_or(value);
}
// The failure rules of an export. If a node that an export needs is absent for this long, or a step of
// the export keeps failing for this long, the export fails.
static std::chrono::seconds failure_timeout() {
    return time_limit("alternator_export_failure_timeout_seconds", std::chrono::minutes(15));
}
// The first quick_cleanup_rounds rounds of a cleanup that keeps failing are quick_cleanup_period() apart.
// The later rounds are cleanup_retry_period() apart. A failed backup gets its last round this long after its
// uploads stopped, see prepare_cleanup().
static constexpr unsigned quick_cleanup_rounds = 3;
static std::chrono::seconds quick_cleanup_period() {
    return time_limit("alternator_export_quick_cleanup_period_seconds", std::chrono::seconds(30));
}
static std::chrono::seconds cleanup_retry_period() {
    return time_limit("alternator_export_cleanup_retry_period_seconds", std::chrono::hours(1));
}
// A conversion of a tablet that makes no progress for this long is stalled, for example in an S3 request
// that S3 does not answer. Such a request does not end by itself.
static std::chrono::seconds conversion_stall_timeout() {
    return time_limit("alternator_export_conversion_stall_timeout_seconds", failure_timeout());
}
// The time limit of the S3 requests: `limit`, or failure_timeout() without a limit. Tests make it shorter
// without a change of failure_timeout().
static std::chrono::seconds s3_time_limit(std::optional<std::chrono::seconds> limit = std::nullopt) {
    return time_limit("alternator_export_s3_deadline_seconds", limit.value_or(failure_timeout()));
}
// The abort of work of an export that passed its time limit. It is an abort_requested_exception,
// because code that waits for an abort source expects one.
class export_timed_out : public abort_requested_exception {
    const char* _what;
public:
    explicit export_timed_out(const char* what) noexcept : _what(what) {}
    const char* what() const noexcept override {
        return _what;
    }
};
static constexpr const char* s3_timed_out = "S3 did not answer within the time limit";
// An abort source that `as` aborts, and that a timer also aborts after s3_time_limit(limit).
class s3_deadline {
    const std::chrono::seconds _timeout;
    abort_source _as;
    optimized_optional<abort_source::subscription> _sub;
    timer<lowres_clock> _timer{[this] { _as.request_abort_ex(export_timed_out(s3_timed_out)); }};
public:
    explicit s3_deadline(abort_source& as, std::optional<std::chrono::seconds> limit = std::nullopt)
        : _timeout(s3_time_limit(limit))
        , _sub(utils::chain_abort_source(_as, as))
    {
        restart();
    }
    abort_source& as() noexcept { return _as; }
    // Starts the time limit again, for work that makes progress.
    void restart() { _timer.rearm(lowres_clock::now() + _timeout); }
};
// Runs the S3 requests of `func` with the abort source of an s3_deadline. If S3 does not answer a request,
// the request then fails.
template <typename Func>
static std::invoke_result_t<Func, abort_source&> with_s3_deadline(abort_source& as, Func func,
        std::optional<std::chrono::seconds> limit = std::nullopt) {
    s3_deadline deadline(as, limit);
    co_return co_await func(deadline.as());
}


// The first 1000 bytes of a failure message, without a part of a UTF-8 character at the end. The message can hold the
// text of an S3 error, which has no limit. The size of an export row, and so max_exports, depends on this.
static std::string limit_failure_message(std::string_view message) {
    size_t size = std::min<size_t>(message.size(), 1000);
    if (size < message.size()) {
        while (size > 0 && (static_cast<unsigned char>(message[size]) & 0xC0) == 0x80) {
            --size;
        }
    }
    return std::string(message.substr(0, size));
}

// An error of an export that a retry cannot correct. It fails the export, with a DynamoDB
// FailureCode.
class export_failure : public std::runtime_error {
    sstring _code;
public:
    export_failure(sstring code, std::string_view message) : std::runtime_error(limit_failure_message(message)), _code(std::move(code)) {}
    const sstring& code() const noexcept { return _code; }
};

// The table of the export. Throws the failure TableNotFoundException if the table was dropped.
static lw_shared_ptr<replica::table> get_existing_table(replica::database& db, const export_entry& exp) {
    auto table = db.get_tables_metadata().get_table_if_exists(exp.table_id);
    if (!table) {
        throw export_failure("TableNotFoundException", "The table was deleted during the export");
    }
    return table;
}

// Translates an S3 error that a retry cannot correct to an export_failure. s3::client maps "not
// found" errors (NoSuchBucket, NoSuchKey, HTTP 404) to ENOENT, and 401, 403 and AccessDenied to EACCES.
static std::exception_ptr classify_s3_error(std::exception_ptr ep) {
    // A multipart upload with no uploaded part nests the error of a part in its own error.
    const auto* e = try_catch_nested<storage_io_error>(ep);
    if (!e) {
        return ep;
    }
    // As DynamoDB does for S3NoSuchBucket and S3AccessDenied, the code is "S3" and the error code
    // of S3. Only NoSuchBucket names a missing bucket. A missing object, such as an SSTable of the
    // backup, gets NoSuchKey, or HTTP 404 without a type for a HEAD request, which has no body.
    if (e->code().value() == ENOENT) {
        auto cause = e->cause();
        const auto* s3_error = cause ? try_catch<aws::aws_exception>(cause) : nullptr;
        // NoSuchUpload: a multipart upload of the export is gone, for example because a lifecycle rule
        // of the bucket aborted it. A new upload can succeed.
        if (s3_error && s3_error->error().get_error_type() == aws::aws_error_type::NO_SUCH_UPLOAD) {
            return ep;
        }
        if (s3_error && s3_error->error().get_error_type() == aws::aws_error_type::NO_SUCH_BUCKET) {
            return std::make_exception_ptr(export_failure("S3NoSuchBucket",
                    fmt::format("The specified bucket does not exist: {}", e->what())));
        }
        return std::make_exception_ptr(export_failure("S3NoSuchKey",
                fmt::format("An object that the export reads does not exist: {}", e->what())));
    }
    if (e->code().value() == EACCES) {
        return std::make_exception_ptr(export_failure("S3AccessDenied",
                fmt::format("Access to the bucket was denied: {}", e->what())));
    }
    return ep;
}

// The target of an export, from its stored request.
struct export_target {
    sstring table_arn;
    sstring bucket;
    // Empty if the request had no S3Prefix.
    sstring prefix;
};

static export_target get_export_target(const export_entry& exp) {
    // The request was validated when it was accepted.
    auto request = rjson::parse(exp.request);
    const rjson::value* prefix = rjson::find(request, "S3Prefix");
    return export_target{
        .table_arn = sstring(rjson::to_string_view(rjson::get(request, "TableArn"))),
        .bucket = sstring(rjson::to_string_view(rjson::get(request, "S3Bucket"))),
        .prefix = prefix ? sstring(rjson::to_string_view(*prefix)) : sstring(),
    };
}

// The descriptor of the SSTable of a row of the snapshot catalog, with the id of the SSTable.
static sstables::entry_descriptor parse_snapshot_sstable(const db::snapshot_sstable_entry& e, const sstring& ks, const sstring& cf) {
    auto desc = sstables::parse_path(std::filesystem::path(std::string_view(e.toc_name)), ks, cf);
    if (!desc) {
        throw std::runtime_error(fmt::format("Cannot parse the name {} of SSTable {}: {}", e.toc_name, e.sstable_id, desc.error()));
    }
    desc->sid = e.sstable_id;
    return std::move(*desc);
}

// The S3 client of an export, and the name of its endpoint. `client` calls back into
// `endpoint_client` (for the clients of other shards), so `endpoint_client` is kept alive while
// `client` is used.
struct export_s3_client {
    sstring endpoint;
    shared_ptr<sstables::object_storage_client> endpoint_client;
    shared_ptr<s3::client> client;
};

std::expected<sstring, sstring> export_s3_endpoint(replica::database& db) {
    auto endpoints = db.get_user_sstables_manager().endpoints(db::object_storage_endpoint_param::s3_type);
    if (endpoints.size() != 1) {
        return std::unexpected(fmt::format("Export to S3 needs exactly one S3 endpoint in object_storage_endpoints, found {}", endpoints.size()));
    }
    return endpoints.front();
}

// The client of the S3 endpoint of the exports, for the export bucket and for the backup bucket.
// The request checks the endpoint too, but the configuration can change while the export runs.
static export_s3_client get_export_s3_client(replica::database& db) {
    auto endpoint = export_s3_endpoint(db);
    if (!endpoint) {
        throw export_failure("S3EndpointNotConfigured", endpoint.error());
    }
    auto endpoint_client = db.get_user_sstables_manager().get_endpoint_client(*endpoint);
    auto client = sstables::get_s3_client(endpoint_client);
    if (!client) {
        on_internal_error(elogger, fmt::format("object storage endpoint {} is not an S3 endpoint", *endpoint));
    }
    return export_s3_client{.endpoint = std::move(*endpoint), .endpoint_client = std::move(endpoint_client), .client = std::move(client)};
}

// s3::client addresses objects as "/bucket/key".
static sstring s3_object_name(std::string_view bucket, std::string_view key) {
    return fmt::format("/{}/{}", bucket, key);
}

// The snapshot tag of an export, and the location of its backup: a prefix of its own in the backup
// bucket, on `endpoint`. A backup in place, of a table in object storage, is in the bucket and under
// the prefix of the table.
static sstring backup_tag(const export_entry& exp) {
    return export_id_to_string(exp.id);
}
static bool is_backup_in_place(const export_entry& exp) {
    return !exp.backup_endpoint.empty();
}
static db::snapshot_dc_location backup_location(const export_entry& exp, const sstring& endpoint) {
    return db::snapshot_dc_location{
        .endpoint = is_backup_in_place(exp) ? exp.backup_endpoint : endpoint,
        .bucket = exp.backup_bucket,
        .prefix = is_backup_in_place(exp) ? exp.backup_prefix : export_backup_prefix(exp.backup_prefix, exp.id),
    };
}

// Writes `<name>.json` and `<name>.md5`, the base64 MD5 of the former, as DynamoDB does for the
// manifests. Returns the key of the .json object.
static future<sstring> put_manifest(s3::client& client, std::string_view bucket, std::string_view key_prefix,
        std::string_view name, memory_data_sink_buffers content, abort_source& as) {
    sstring json_key = fmt::format("{}{}.json", key_prefix, name);
    auto md5_key = fmt::format("{}{}.md5", key_prefix, name);
    md5_hasher hasher;
    for (const auto& buf : content.buffers()) {
        hasher.update(buf.get(), buf.size());
        co_await coroutine::maybe_yield();
    }
    auto md5_content = base64_encode(hasher.finalize());
    co_await client.put_object(s3_object_name(bucket, json_key), std::move(content), s3::object_metadata{}, &as);
    co_await client.put_object(s3_object_name(bucket, md5_key), temporary_buffer<char>(md5_content.data(), md5_content.size()), s3::object_metadata{}, &as);
    co_return json_key;
}

// The manifests give times in ISO 8601 UTC with milliseconds, e.g. "2020-11-04T07:28:34.028Z".
static sstring format_manifest_time(db_clock::time_point tp) {
    // %T of a time point in milliseconds prints the milliseconds.
    return fmt::format("{:%FT%T}Z", std::chrono::sys_time<std::chrono::milliseconds>(tp.time_since_epoch()));
}

// A row of system_distributed.alternator_export_files: the data file of a tablet. The rows are written
// and read at QUORUM, or at ONE in a cluster of one node, see db::effective_cl(). The rows do not expire:
// the cleanup of the ended export deletes them, and a row that stays is a trace of a failure.
struct export_file_row {
    // The tablet of the snapshot, by its last token.
    int64_t last_token;
    // The S3 key of the data file, without the bucket.
    sstring data_file_key;
    // The ETag of the data file, without quotes.
    sstring etag;
    // The MD5 of the data file, in base64.
    sstring md5;
    int64_t item_count;
    int64_t size_bytes;
};

// A conversion writes all of these columns. The readers ignore a row without one of them, for example a
// row that an operator wrote by CQL.
static bool is_complete_file_row(const cql3::untyped_result_set_row& row) {
    return row.has("etag") && row.has("md5") && row.has("item_count") && row.has("size_bytes");
}

static future<> insert_export_file(cql3::query_processor& qp, export_id export_id,
        const export_file_row& row) {
    using sdks = db::system_distributed_keyspace;
    static const sstring query = format("INSERT INTO {}.{} (export_id, last_token, data_file_key, etag, item_count, md5, size_bytes) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)", sdks::NAME, sdks::ALTERNATOR_EXPORT_FILES);
    co_await qp.execute_internal(query, db::effective_cl(qp, db::consistency_level::QUORUM), db::internal_distributed_query_state(),
            {export_id.uuid(), row.last_token, row.data_file_key, row.etag, row.item_count, row.md5, row.size_bytes},
            cql3::query_processor::cache_internal::yes).discard_result();
}

static future<utils::chunked_vector<export_file_row>> get_export_files(cql3::query_processor& qp, export_id export_id) {
    using sdks = db::system_distributed_keyspace;
    static const sstring query = format("SELECT * FROM {}.{} WHERE export_id = ?", sdks::NAME, sdks::ALTERNATOR_EXPORT_FILES);
    utils::chunked_vector<export_file_row> rows;
    co_await qp.query_internal(query, db::effective_cl(qp, db::consistency_level::QUORUM), {export_id.uuid()}, 1000, [&rows] (const cql3::untyped_result_set_row& row) {
        if (is_complete_file_row(row)) {
            rows.push_back(export_file_row{
                .last_token = row.get_as<int64_t>("last_token"),
                .data_file_key = row.get_as<sstring>("data_file_key"),
                .etag = row.get_as<sstring>("etag"),
                .md5 = row.get_as<sstring>("md5"),
                .item_count = row.get_as<int64_t>("item_count"),
                .size_bytes = row.get_as<int64_t>("size_bytes"),
            });
        }
        return make_ready_future<stop_iteration>(stop_iteration::no);
    }, db::internal_distributed_query_state());
    co_return rows;
}

// The tablets, by their last token, that have a data file, in the order of the tokens.
static future<utils::chunked_vector<int64_t>> get_converted_tablets(cql3::query_processor& qp, export_id export_id) {
    using sdks = db::system_distributed_keyspace;
    static const sstring query = format("SELECT last_token, etag, md5, item_count, size_bytes FROM {}.{} WHERE export_id = ?",
            sdks::NAME, sdks::ALTERNATOR_EXPORT_FILES);
    utils::chunked_vector<int64_t> tokens;
    co_await qp.query_internal(query, db::effective_cl(qp, db::consistency_level::QUORUM), {export_id.uuid()}, 1000, [&tokens] (const cql3::untyped_result_set_row& row) {
        // The rows come in the order of last_token. A tablet that two shards converted has two rows.
        if (is_complete_file_row(row)) {
            if (const auto token = row.get_as<int64_t>("last_token"); tokens.empty() || tokens.back() != token) {
                tokens.push_back(token);
            }
        }
        return make_ready_future<stop_iteration>(stop_iteration::no);
    }, db::internal_distributed_query_state());
    co_return tokens;
}

// Deletes the row of one data file.
static future<> delete_export_file(cql3::query_processor& qp, export_id export_id, int64_t last_token, const sstring& data_file_key) {
    using sdks = db::system_distributed_keyspace;
    static const sstring query = format("DELETE FROM {}.{} WHERE export_id = ? AND last_token = ? AND data_file_key = ?",
            sdks::NAME, sdks::ALTERNATOR_EXPORT_FILES);
    co_await qp.execute_internal(query, db::effective_cl(qp, db::consistency_level::QUORUM), db::internal_distributed_query_state(),
            {export_id.uuid(), last_token, data_file_key}, cql3::query_processor::cache_internal::yes).discard_result();
}

static future<> delete_export_files(cql3::query_processor& qp, export_id export_id) {
    // Tests refuse the deletion, as the replicas refuse it without a quorum.
    utils::get_local_injector().inject("alternator_export_files_deletion_fail", [] {
        throw std::runtime_error("Injected failure of the deletion of the rows of the data files");
    });
    using sdks = db::system_distributed_keyspace;
    static const sstring query = format("DELETE FROM {}.{} WHERE export_id = ?", sdks::NAME, sdks::ALTERNATOR_EXPORT_FILES);
    co_await qp.execute_internal(query, db::effective_cl(qp, db::consistency_level::QUORUM), db::internal_distributed_query_state(), {export_id.uuid()},
            cql3::query_processor::cache_internal::yes).discard_result();
}

// Runs `make_mutations` under a group0 guard, and applies the mutations that it returns as one group0
// command. Under the guard, the local group0 state is up to date, so the check of the state and the
// change are atomic. Retries on a concurrent change of group0. Returns false if `make_mutations`
// returned nothing, and applies nothing then. With a `deadline`, all attempts together end then, with a
// raft_operation_timeout_error. If other changes come first max_group0_attempts times, fails with a
// std::runtime_error. Runs on shard 0.
static future<bool> group0_update(service::raft_group0_client& client, abort_source& as, std::optional<lowres_clock::time_point> deadline, std::string_view description,
        noncopyable_function<future<std::optional<utils::chunked_vector<mutation>>>(api::timestamp_type)> make_mutations) {
    const auto timeout = deadline.transform([] (lowres_clock::time_point t) { return service::raft_timeout{.value = t}; });
    for (unsigned attempt = 1; attempt <= max_group0_attempts; ++attempt) {
        service::group0_batch batch(co_await client.start_operation(as, timeout));
        std::optional<utils::chunked_vector<mutation>> mutations = co_await make_mutations(batch.write_timestamp());
        if (!mutations) {
            co_return false;
        }
        batch.add_mutations(std::move(*mutations), description);
        try {
            co_await std::move(batch).commit(client, as, timeout);
            co_return true;
        } catch (const service::group0_concurrent_modification&) {
            elogger.debug("{}: concurrent modification of group0, attempt {} of {}", description, attempt, max_group0_attempts);
        }
    }
    throw std::runtime_error(fmt::format("{}: other changes of group0 came first {} times. Send the request again", description, max_group0_attempts));
}

// Whether the node `host` can take part in an export: it is up, and it is a member of the cluster.
static bool is_present(const gms::gossiper& gossiper, const locator::topology& topology, locator::host_id host) {
    const auto* node = topology.find_node(host);
    return node && node->is_member() && gossiper.is_alive(host);
}

// Writes the items of the rows that it consumes to the data file of an export. It consumes the
// output of a compactor for a query, so a row that it gets is the merge of the row in all SSTables:
// the newest write of each cell wins, and tombstones remove older data. Runs in a seastar thread,
// because it waits for the pipeline.
class item_writer {
    const schema& _schema;
    export_pipeline_interface& _pipeline;
    int64_t& _item_count;
    abort_source& _as;
    // The attributes of the partition key of the current partition.
    rjson::value _key_attributes;
    // The column of the attributes that are not key columns.
    const column_id _attrs_column_id;

    // Adds the attribute of the key column `column` with the value `value` to `item`.
    static void add_key_attribute(rjson::value& item, const column_definition& column, bytes_view value) {
        rjson::value attribute = rjson::empty_object();
        rjson::add_with_string_name(attribute, type_to_string(column.type), json_key_column_value(value, column));
        rjson::add_with_string_name(item, column.name_as_text(), std::move(attribute));
    }

    // The request refuses a table that is not an Alternator table. If such a table gets here, a failed export
    // is better than a crash of the node.
    static column_id attrs_column_id(const schema& s) {
        const auto* column = s.get_column_definition(to_bytes(executor::ATTRS_COLUMN_NAME));
        if (!column) {
            throw export_failure("TableNotFoundException", fmt::format("The table {}.{} is not an Alternator table", s.ks_name(), s.cf_name()));
        }
        return column->id;
    }

public:
    item_writer(const schema& s, export_pipeline_interface& pipeline, int64_t& item_count, abort_source& as)
        : _schema(s), _pipeline(pipeline), _item_count(item_count), _as(as), _key_attributes(rjson::empty_object())
        , _attrs_column_id(attrs_column_id(s))
    {}

    void consume_new_partition(const dht::decorated_key& dk) {
        _key_attributes = rjson::empty_object();
        auto components = dk.key().explode(_schema);
        for (const auto& column : _schema.partition_key_columns()) {
            add_key_attribute(_key_attributes, column, components[column.id]);
        }
    }

    void consume(tombstone) {}

    // Alternator tables have no static columns.
    stop_iteration consume(static_row&&, tombstone, bool) {
        return stop_iteration::no;
    }

    // The same item as describe_single_item() makes from a row of a query result. Keep the two in step.
    stop_iteration consume(clustering_row&& cr, row_tombstone, bool is_alive) {
        if (!is_alive) {
            return stop_iteration::no;
        }
        _as.check();
        rjson::value item = rjson::copy(_key_attributes);
        auto column = _schema.clustering_key_columns().begin();
        for (const managed_bytes_view component : cr.key().components(_schema)) {
            component.with_linearized([&] (bytes_view value) { add_key_attribute(item, *column, value); });
            ++column;
        }
        cr.cells().for_each_cell([&] (column_id id, const atomic_cell_or_collection& cell) {
            const column_definition& column = _schema.regular_column_at(id);
            if (id == _attrs_column_id) {
                // The attributes that are not key columns: a map of their names to their values,
                // in the serialization of Alternator.
                const collection_mutation_view attributes = cell.as_collection_mutation();
                for (auto it = attributes.begin(); it != attributes.end(); ++it) {
                    const auto& [name, value] = *it;
                    if (!value.is_live()) {
                        continue;
                    }
                    name.with_linearized([&] (bytes_view name) {
                        value.value().with_linearized([&] (bytes_view value) {
                            rjson::add_with_string_name(item, to_string_view(name), deserialize_item(value));
                        });
                    });
                }
            } else if (column.is_atomic()) {
                // A key attribute of an index, kept in a column of its own.
                const atomic_cell_view value = cell.as_atomic_cell(column);
                if (value.is_live()) {
                    value.value().with_linearized([&] (bytes_view value) { add_key_attribute(item, column, value); });
                }
            }
        });
        rjson::value wrapper = rjson::empty_object();
        rjson::add(wrapper, "Item", std::move(item));
        _pipeline.process(wrapper).get();
        ++_item_count;
        seastar::thread::maybe_yield();
        return stop_iteration::no;
    }

    stop_iteration consume(range_tombstone_change&&) {
        return stop_iteration::no;
    }

    stop_iteration consume_end_of_partition() {
        return stop_iteration::no;
    }

    void consume_end_of_stream() {}
};

// Gives the fragments of a read to `Consumer`, and counts them in `count`. The count shows the progress
// of a read that writes no item, for example a read of tombstones only.
template <typename Consumer>
class counting_consumer {
    Consumer _consumer;
    uint64_t& _count;
public:
    counting_consumer(Consumer consumer, uint64_t& count)
        : _consumer(std::move(consumer))
        , _count(count)
    {}
    void consume_new_partition(const dht::decorated_key& dk) {
        ++_count;
        _consumer.consume_new_partition(dk);
    }
    template <typename Fragment>
    auto consume(Fragment&& fragment) {
        ++_count;
        return _consumer.consume(std::forward<Fragment>(fragment));
    }
    auto consume_end_of_partition() {
        return _consumer.consume_end_of_partition();
    }
    auto consume_end_of_stream() {
        return _consumer.consume_end_of_stream();
    }
};

// Writes the items of the merged content of `sstables` in `range` to `pipeline`. Counts them in
// `item_count`, and counts the fragments that it reads in `fragment_count`.
static future<> write_items(schema_ptr schema, reader_permit permit, const std::vector<sstables::shared_sstable>& sstables,
        const dht::partition_range& range, gc_clock::time_point query_time, export_pipeline_interface& pipeline, int64_t& item_count,
        uint64_t& fragment_count, abort_source& as, scheduling_group sg) {
    seastar::thread_attributes attr;
    attr.sched_group = sg;
    co_await seastar::async(std::move(attr), [&] {
        std::vector<mutation_reader> readers;
        readers.reserve(sstables.size());
        try {
            for (const auto& sst : sstables) {
                readers.push_back(sst->make_reader(schema, permit, range, schema->full_slice(), {},
                        streamed_mutation::forwarding::no, mutation_reader::forwarding::no));
            }
        } catch (...) {
            for (auto& r : readers) {
                r.close().get();
            }
            throw;
        }
        auto reader = make_combined_reader(schema, permit, std::move(readers), streamed_mutation::forwarding::no, mutation_reader::forwarding::no);
        auto close_reader = deferred_close(reader);
        reader.consume_in_thread(counting_consumer(compact_for_query<item_writer>(*schema, query_time, schema->full_slice(), query::max_rows,
                query::max_partitions, tombstone_gc_state::no_gc(), item_writer(*schema, pipeline, item_count, as)), fragment_count));
    });
}

// The parts of a data file have the smallest size that S3 accepts, so that the parts in memory stay
// small. One upload has at most 10,000 parts. A data file that can be larger than 9,000 parts goes to
// S3 in pieces (see s3_target_config), as the data of an SSTable on S3 does. The estimate assumes that
// a data file, which is gzip-compressed JSON, is at most twice as large as the SSTables of the tablet.
static std::optional<unsigned> data_file_max_parts_per_piece(uint64_t sstables_size) {
    // Tests write a data file in pieces of a few parts.
    if (auto parts = utils::get_local_injector().inject_parameter<uint32_t>("alternator_export_data_file_parts_per_piece")) {
        return *parts;
    }
    constexpr uint64_t max_parts = 9000;
    if (2 * sstables_size <= max_parts * s3::minimum_part_size) {
        return std::nullopt;
    }
    return s3::maximum_parts_in_piece;
}

class export_task_module : public tasks::task_manager::module {
public:
    explicit export_task_module(tasks::task_manager& tm) noexcept
        : tasks::task_manager::module(tm, "alternator_exports")
    {}
};

// Each export is a virtual task of the task manager, with the export id as its task id. An export
// runs on the request DC, and its state is in group0, so any node describes it, and aborts it.
class export_virtual_task : public tasks::task_manager::virtual_task::impl {
    export_service& _es;
public:
    export_virtual_task(tasks::task_manager::module_ptr module, export_service& es)
        : tasks::task_manager::virtual_task::impl(std::move(module))
        , _es(es)
    {}
    virtual tasks::task_manager::task_group get_group() const noexcept override {
        return tasks::task_manager::task_group::alternator_export_group;
    }
    virtual future<std::optional<tasks::virtual_task_hint>> contains(tasks::task_id task_id) const override {
        if (!task_id.uuid().is_timestamp() || !co_await _es.find_export(export_id(task_id.uuid()))) {
            co_return std::nullopt;
        }
        co_return tasks::virtual_task_hint{};
    }
    virtual future<tasks::is_abortable> is_abortable(tasks::virtual_task_hint) const override {
        return make_ready_future<tasks::is_abortable>(tasks::is_abortable::yes);
    }
    virtual future<std::optional<tasks::task_status>> get_status(tasks::task_id id, tasks::virtual_task_hint) override {
        auto exp = co_await _es.find_export(export_id(id.uuid()));
        if (!exp) {
            co_return std::nullopt;
        }
        auto stats = make_stats(*exp);
        sstring error;
        if (exp->failure_code) {
            error = fmt::format("{}: {}", *exp->failure_code, exp->failure_message.value_or(""));
        }
        co_return tasks::task_status{
            .task_id = stats.task_id,
            .type = stats.type,
            .kind = stats.kind,
            .scope = stats.scope,
            .state = stats.state,
            .is_abortable = tasks::is_abortable(exp->status == export_status::in_progress),
            .start_time = stats.start_time,
            .end_time = stats.end_time,
            .error = error,
            .parent_id = tasks::task_id::create_null_id(),
            .sequence_number = stats.sequence_number,
            .shard = stats.shard,
            .keyspace = stats.keyspace,
            .table = stats.table,
            .entity = stats.entity,
            .progress_units = "tablets",
            .progress = co_await get_progress(*exp),
            .children = {},
        };
    }
    virtual future<std::optional<tasks::task_status>> wait(tasks::task_id id, tasks::virtual_task_hint hint) override {
        auto exp = co_await _es.find_export(export_id(id.uuid()));
        while (exp && !exp->has_ended()) {
            co_await sleep_abortable(std::chrono::seconds(1), _es._as);
            // A read of one row: the key of the export does not change.
            exp = co_await _es.get_export(exp->table_name, exp->id);
        }
        if (!exp) {
            co_return std::nullopt;
        }
        co_return co_await get_status(id, hint);
    }
    // A failure of the abort, for example of its group0 change, reaches the caller.
    virtual future<> abort(tasks::task_id id, tasks::virtual_task_hint) noexcept override {
        return _es.abort(export_id(id.uuid()));
    }
    virtual future<std::vector<tasks::task_stats>> get_stats() override {
        auto oldest = db_clock::now() - get_task_manager().get_user_task_ttl();
        std::vector<tasks::task_stats> ret;
        co_await _es.for_each_export([&] (export_entry exp) {
            // A completed export sets completed_at at the end of its conversion, before its finalization.
            if (!exp.has_ended() || !exp.completed_at || *exp.completed_at >= oldest) {
                ret.push_back(make_stats(exp));
            }
            return stop_iteration::no;
        });
        co_return ret;
    }
private:
    static tasks::task_manager::task_state get_state(const export_entry& exp) {
        if (exp.status == export_status::completed) {
            return tasks::task_manager::task_state::done;
        }
        if (exp.status == export_status::failed) {
            return tasks::task_manager::task_state::failed;
        }
        return tasks::task_manager::task_state::running;
    }
    tasks::task_stats make_stats(const export_entry& exp) const {
        return tasks::task_stats{
            .task_id = tasks::task_id{exp.id.uuid()},
            .type = "alternator_export",
            .kind = tasks::task_kind::cluster,
            .scope = "table",
            .state = get_state(exp),
            .sequence_number = 0,
            .keyspace = exp.keyspace_name(),
            .table = exp.table_name,
            .entity = make_export_arn(exp),
            .shard = 0,
            .start_time = exp.accepted_at,
            .end_time = exp.has_ended() ? exp.completed_at.value_or(db_clock::time_point{}) : db_clock::time_point{},
        };
    }
    // The tablets of the snapshot that have a data file, of all tablets of the snapshot.
    future<tasks::task_manager::task::progress> get_progress(const export_entry& exp) const {
        if (!exp.tablet_count) {
            co_return tasks::task_manager::task::progress{};
        }
        const auto total = double(*exp.tablet_count);
        // The cleanup of a completed export deletes the rows of the data files.
        if (exp.status == export_status::completed) {
            co_return tasks::task_manager::task::progress{.completed = total, .total = total};
        }
        auto converted = co_await get_converted_tablets(_es._qp, exp.id);
        co_return tasks::task_manager::task::progress{.completed = double(converted.size()), .total = total};
    }
};

export_service::export_service(sharded<service::storage_proxy>& proxy, cql3::query_processor& qp, sharded<db::snapshot_ctl>& snap_ctl,
        sharded<db::cluster_config_manager>& cluster_config, netw::messaging_service& ms, gms::gossiper& gossiper,
        service::raft_group0& group0, service::topology_state_machine& topology_state_machine,
        service::endpoint_lifecycle_notifier& lifecycle_notifier, sharded<service::migration_manager>& mm, tasks::task_manager& tm)
    : _proxy(proxy)
    , _qp(qp)
    , _snap_ctl(snap_ctl)
    , _cluster_config(cluster_config)
    , _ms(ms)
    , _gossiper(gossiper)
    , _group0(group0)
    , _topology_state_machine(topology_state_machine)
    , _lifecycle_notifier(lifecycle_notifier)
    , _mm(mm)
    , _tm(tm)
    , _task_module(make_shared<export_task_module>(tm))
{
    namespace sm = seastar::metrics;
    _metrics.add_group("alternator", {
        sm::make_counter("export_tablets_converted", _stats.tablets_converted,
                sm::description("The number of tablets that this shard converted for Alternator exports to S3")),
        sm::make_counter("export_conversion_failures", _stats.conversion_failures,
                sm::description("The number of conversions of tablets of Alternator exports to S3 that failed on this shard")),
        sm::make_counter("export_conversions_stalled", _stats.conversions_stalled,
                sm::description("The number of conversions of tablets of Alternator exports to S3 that this shard stopped, because they made no progress")),
        sm::make_counter("export_items", _stats.items_exported,
                sm::description("The number of items that this shard wrote to the data files of Alternator exports to S3")),
        sm::make_counter("export_bytes", _stats.bytes_exported,
                sm::description("The size of the data files of Alternator exports to S3 that this shard uploaded, in bytes")),
        sm::make_gauge("export_conversions_running", [this] { return _conversions.size(); },
                sm::description("The number of conversions of tablets of Alternator exports to S3 that run or wait on this shard")),
    });
    // The requests and the coordinator of the exports run on shard 0.
    if (this_shard_id() == 0) {
        _metrics.add_group("alternator", {
            sm::make_counter("exports_started", _stats.exports_started,
                    sm::description("The number of Alternator exports to S3 that the requests of this node started. A request that S3 refused counts only in exports_failed")),
            sm::make_counter("exports_completed", _stats.exports_completed,
                    sm::description("The number of Alternator exports to S3 that this node coordinated to completion")),
            sm::make_counter("exports_failed", _stats.exports_failed,
                    sm::description("The number of Alternator exports to S3 that ended FAILED on this node: a request that S3 refused, or an export that this node coordinated")),
        });
    }
}

export_service::~export_service() = default;

future<> export_service::start() {
    _tm.register_module(_task_module->get_name(), _task_module);
    ser::alternator_export_rpc_verbs::register_alternator_export_convert_tablet(&_ms, [this] (raft::term_t term, export_key key, uint32_t shard,
            sstring snapshot_name, int64_t tablet_id, int64_t first_token, int64_t last_token, std::vector<sstring> racks) {
        return container().invoke_on(shard % this_smp_shard_count(), [=, key = std::move(key), snapshot_name = std::move(snapshot_name),
                racks = std::move(racks)] (export_service& es) mutable {
            return es.convert_tablet(term, std::move(key), std::move(snapshot_name), tablet_id, first_token, last_token, std::move(racks));
        });
    });
    ser::alternator_export_rpc_verbs::register_alternator_export_run_step(&_ms, [this] (raft::term_t term, export_key key, export_step step) {
        return container().invoke_on(0, [=, key = std::move(key)] (export_service& es) mutable {
            return es.run_step(term, std::move(key), step);
        });
    });
    ser::alternator_export_rpc_verbs::register_alternator_export_stop_work(&_ms, [this] (raft::term_t term, export_id export_id, bool steps) -> future<> {
        auto holder = _gate.hold();
        co_await check_term(term, _as);
        co_await container().invoke_on_all([=] (export_service& es) {
            return es.stop_work(export_id, steps);
        });
        if (steps) {
            // A backup whose node stopped, or lost its connection to this node, did not stop its uploads here.
            co_await _snap_ctl.local().stop_backups_of_snapshot(export_id_to_string(export_id));
        }
    });
    if (this_shard_id() == 0) {
        _task_module->make_virtual_task<export_virtual_task>(*this);
        _lifecycle_notifier.register_subscriber(this);
        auto& hooks = _topology_state_machine.alternator_exports;
        hooks.coordinator = [this] (raft::server& raft, raft::term_t term, abort_source& leader_as) {
            return coordinate(raft, term, leader_as);
        };
        hooks.event.broadcast();
        _snapshot_cleaner = clear_ended_snapshots();
    }
    return make_ready_future<>();
}

future<> export_service::stop() {
    if (this_shard_id() == 0) {
        _topology_state_machine.alternator_exports.coordinator = nullptr;
        co_await _lifecycle_notifier.unregister_subscriber(this);
    }
    // The abort also stops the coordinator, the conversions and the steps. unregister() waits for the
    // running handlers.
    _as.request_abort();
    co_await ser::alternator_export_rpc_verbs::unregister(&_ms);
    co_await std::exchange(_snapshot_cleaner, make_ready_future<>());
    co_await _gate.close();
    co_await _task_module->stop();
}

void export_service::on_up(const gms::inet_address&, locator::host_id) {
    _event.broadcast();
}

void export_service::on_down(const gms::inet_address&, locator::host_id) {
    _event.broadcast();
}

// The cache of the cluster configuration follows ALTER CLUSTER in the background. A refresh loads the
// values that this node stores.
future<export_service::backup_config> export_service::get_backup_config() {
    using namespace db::cluster_config_registry;
    auto& cc = _cluster_config.local();
    co_await cc.refresh();
    co_return backup_config{
        .bucket = cc.resolve_text_config(*find(option_name::alternator_export_backup_bucket), {}),
        .prefix = cc.resolve_text_config(*find(option_name::alternator_export_backup_prefix), {}),
    };
}

// An export reads alternator_export_keep_backup when it ends, and again in each later round of its
// cleanup: it can run for hours, and an operator can change the option meanwhile.
future<bool> export_service::keep_backup() {
    using namespace db::cluster_config_registry;
    auto& cc = _cluster_config.local();
    co_await cc.refresh();
    co_return cc.resolve_boolean_config(*find(option_name::alternator_export_keep_backup), {});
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
    using namespace db::cluster_config_registry;
    // The limit as this node stores it, as in get_backup_config().
    co_await _cluster_config.local().refresh();
    const int64_t max_concurrent_exports = _cluster_config.local().resolve_integer_config(*find(option_name::alternator_max_concurrent_exports), {});
    co_await group0_update(_group0.client(), as, deadline, fmt::format("record Alternator export {}", export_id_to_string(entry.id)),
            [this, &entry, &earlier, max_concurrent_exports] (api::timestamp_type ts) -> future<std::optional<utils::chunked_vector<mutation>>> {
        if ((earlier = co_await get_client_token(entry.client_token))) {
            co_return std::nullopt;
        }
        // The request found the table before the guard. Since then, the table can have been deleted and created again.
        auto table = _qp.db().try_find_table(entry.keyspace_name(), entry.table_name);
        if (!table || table->schema()->id() != entry.table_id) {
            throw api_error::table_not_found(fmt::format("Table {} was deleted during the request", entry.table_name));
        }
        // An export id has 32 random bits, so two requests in one millisecond can get the same id.
        // The snapshot tag, the S3 keys, the verbs and alternator_export_files use the id without the
        // table. Thus the id must be unique among the exports of all tables.
        int64_t active_exports = 0;
        bool id_in_use = false;
        co_await for_each_export([&] (export_entry e) {
            active_exports += e.is_active();
            id_in_use |= e.id == entry.id;
            return stop_iteration::no;
        });
        if (id_in_use) {
            throw std::runtime_error(fmt::format("Export id {} is in use. Send the request again", export_id_to_string(entry.id)));
        }
        if (entry.is_active() && active_exports >= max_concurrent_exports) {
            throw api_error::limit_exceeded(fmt::format("There are already {} exports in progress, and the limit "
                    "(alternator_max_concurrent_exports) is {}", active_exports, max_concurrent_exports));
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
    if (!earlier) {
        ++(entry.is_active() ? _stats.exports_started : _stats.exports_failed);
    }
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

future<std::optional<export_entry>> export_service::find_export(export_id id) {
    static const sstring req = format("SELECT * FROM {}.{} WHERE export_id = ? ALLOW FILTERING",
            db::system_keyspace::NAME, db::system_keyspace::ALTERNATOR_EXPORTS);
    std::optional<export_entry> found;
    co_await read_exports(_qp, req, {id.uuid()}, cql3::query_processor::default_internal_page_size, [&found] (export_entry e) {
        found = std::move(e);
        return stop_iteration::yes;
    });
    co_return found;
}

future<> export_service::abort(export_id export_id) {
    if (this_shard_id() != 0) {
        co_return co_await container().invoke_on(0, [export_id] (export_service& es) {
            return es.abort(export_id);
        });
    }
    auto holder = _gate.hold();
    auto exp = co_await find_export(export_id);
    if (!exp) {
        co_return;
    }
    bool ended = false;
    bool aborted = co_await update_export(exp->table_name, export_id, fmt::format("abort Alternator export {}", export_id),
            _as, [&ended] (export_entry& e) {
        if (e.status != export_status::in_progress) {
            ended = e.has_ended();
            return false;
        }
        e.status = export_status::aborting;
        e.failure_code = "ExportAborted";
        e.failure_message = "An operator aborted the export through the task manager";
        return true;
    });
    if (ended) {
        throw tasks::task_not_abortable(tasks::task_id{export_id.uuid()});
    }
    if (aborted) {
        elogger.info("Export {}: aborted through the task manager", export_id);
    }
}

future<bool> export_service::update_export(std::string_view table_name, export_id id, std::string description, abort_source& as,
        noncopyable_function<bool(export_entry&)> change) {
    co_return co_await group0_update(_group0.client(), as, std::nullopt, description,
            [&] (api::timestamp_type ts) -> future<std::optional<utils::chunked_vector<mutation>>> {
        auto e = co_await get_export(table_name, id);
        if (!e || !change(*e)) {
            co_return std::nullopt;
        }
        utils::chunked_vector<mutation> mutations;
        mutations.emplace_back(co_await make_export_mutation(_qp, *e, ts));
        co_return mutations;
    });
}

future<std::optional<export_service::failure>> export_service::check_locations(const export_entry& entry, abort_source& as,
        std::optional<std::chrono::seconds> limit) {
    auto& db = _proxy.local().local_db();
    std::exception_ptr ep;
    try {
        auto s3 = get_export_s3_client(db);
        auto target = get_export_target(entry);
        struct location {
            sstring bucket;
            sstring prefix;
            // The data file of a large tablet goes to the export directory in tagged pieces (see
            // data_file_max_parts_per_piece()), so the probe there also tags its object.
            bool tagged;
        };
        std::vector<location> locations{{target.bucket, export_s3_key_prefix(target.prefix, entry.id), true}};
        // A backup in place writes only to the storage of the table.
        if (!is_backup_in_place(entry)) {
            locations.push_back({entry.backup_bucket, export_backup_prefix(entry.backup_prefix, entry.id) + "/", false});
        }
        co_await with_s3_deadline(as, [&] (abort_source& bounded_as) -> future<> {
            co_await coroutine::parallel_for_each(locations, [&] (const location& location) -> future<> {
                // A listing of one page of one object.
                co_await with_closeable(abstract_lister::make<s3::client::bucket_lister>(s3.client, location.bucket, location.prefix,
                        [] (const std::filesystem::path&, const directory_entry&) { return true; }, 1, 1, &bounded_as),
                        [] (abstract_lister& lister) { return lister.get().discard_result(); });
                // Each probe has its own object, so two probes of one export never use the same key.
                const auto probe = s3_object_name(location.bucket, fmt::format("{}_probe-{:08x}", location.prefix, random_bits()));
                co_await s3.client->put_object(probe, temporary_buffer<char>(), s3::object_metadata{}, &bounded_as);
                // The HEAD needs s3:GetObject, which the conversion and the finalization need. The tag needs
                // s3:PutObjectTagging, which a tagged upload of a piece needs too. The probe object is deleted
                // also when one of them fails.
                std::exception_ptr probe_error;
                try {
                    co_await s3.client->get_object_size(probe, &bounded_as);
                    if (location.tagged) {
                        co_await s3.client->put_object_tagging(probe, {{"kind", "piece"}}, &bounded_as);
                    }
                } catch (...) {
                    probe_error = std::current_exception();
                }
                co_await s3.client->delete_object(probe, &bounded_as);
                if (probe_error) {
                    std::rethrow_exception(probe_error);
                }
            });
        }, limit);
    } catch (...) {
        ep = classify_s3_error(std::current_exception());
    }
    if (!ep) {
        co_return std::nullopt;
    }
    if (const auto* f = try_catch<export_failure>(ep)) {
        co_return failure{.code = f->code(), .message = f->what()};
    }
    // Another error of S3, such as a timeout, fails the request, and the client tries it again.
    std::rethrow_exception(ep);
}

future<> export_service::write_started(const export_entry& entry, abort_source& as, std::chrono::seconds limit) {
    try {
        auto s3 = get_export_s3_client(_proxy.local().local_db());
        auto target = get_export_target(entry);
        co_await with_s3_deadline(as, [&] (abort_source& bounded_as) {
            return s3.client->put_object(s3_object_name(target.bucket, export_s3_key_prefix(target.prefix, entry.id) + "_started"),
                    temporary_buffer<char>(), s3::object_metadata{}, &bounded_as);
        }, limit);
    } catch (...) {
        elogger.warn("Export {}: cannot write _started, the finalization writes it: {}", entry.id, std::current_exception());
    }
}

future<> export_service::check_term(raft::term_t term, abort_source& as) {
    co_await _mm.local().get_group0_barrier().trigger(as);
    const auto current = co_await container().invoke_on(0, [] (export_service& es) {
        return es._group0.group0_server().get_current_term();
    });
    if (current != term) {
        throw std::runtime_error(fmt::format("The Raft term of the coordinator is {}, and the current term is {}", term, current));
    }
}

future<std::optional<export_service::failure>> export_service::convert_tablet(raft::term_t term, export_key key, sstring snapshot_name,
        int64_t tablet_id, int64_t first_token, int64_t last_token, std::vector<sstring> racks) {
    auto holder = _gate.hold();
    const auto export_id = key.id;
    auto& db = _proxy.local().local_db();
    co_await coroutine::switch_to(db.get_export_import_scheduling_group());

    auto& conv = _conversions.emplace_back(export_id);
    auto conv_it = std::prev(_conversions.end());
    auto remove_conversion = defer([this, conv_it] () noexcept {
        _conversions.erase(conv_it);
        _work_ended.broadcast();
    });
    auto stop_sub = utils::chain_abort_source(conv.as, _as);
    abort_source& as = conv.as;

    try {
        // Each shard converts one tablet at a time, of all exports.
        auto slot = co_await get_units(_conversion_slots, 1, as);
        // The export, after a group0 read barrier. A node that is cut off from the cluster has an old
        // group0 state, and the barrier does not complete there. So such a node does not start a
        // conversion, and does not start the completion of an upload, with an old state.
        auto read_export = [&] () -> future<std::optional<export_entry>> {
            co_await _mm.local().get_group0_barrier().trigger(as);
            co_return co_await get_export(key.table_name, export_id);
        };
        // The conversion can wait for its slot for long. Then a new coordinator can have sent the tablet to
        // another shard.
        co_await check_term(term, as);
        auto exp = co_await get_export(key.table_name, export_id);
        if (!exp || !exp->is_in_phase(export_phase::conversion)) {
            throw std::runtime_error(fmt::format("Export {} is not in its conversion phase on this node", export_id));
        }
        const auto table = get_existing_table(db, *exp);
        const auto schema = table->schema();
        auto s3 = get_export_s3_client(db);
        auto target = get_export_target(*exp);

        // The progress of the conversion: the loaded SSTables and the fragments that it read. If one
        // whole period of conversion_stall_timeout() passes without progress, the watchdog aborts the
        // conversion, and the coordinator converts the tablet again.
        uint64_t progress = 0;
        uint64_t checked_progress = 0;
        timer<lowres_clock> watchdog([&] {
            if (progress != checked_progress) {
                checked_progress = progress;
                return;
            }
            if (!as.abort_requested()) {
                ++_stats.conversions_stalled;
                elogger.warn("Export {}: the conversion of tablet {} made no progress for {} seconds, it stops, and the coordinator tries "
                        "it again", export_id, last_token, conversion_stall_timeout().count());
                as.request_abort_ex(export_timed_out("The conversion made no progress within the time limit"));
            }
        });
        watchdog.arm_periodic(conversion_stall_timeout());

        // The backed-up SSTables of the tablet. The backup uploads each unrepaired SSTable of every
        // replica, and each repaired SSTable of one replica only. The others stay "local".
        db::snapshot_table_helper sth(_qp);
        utils::chunked_vector<db::snapshot_sstable_entry> entries;
        co_await coroutine::parallel_for_each(racks, [&] (const sstring& rack) -> future<> {
            for (auto& e : co_await sth.get_snapshot_sstables(snapshot_name, schema->ks_name(), schema->cf_name(), exp->dc, rack,
                    db::consistency_level::QUORUM, dht::token::from_int64(first_token), dht::token::from_int64(last_token))) {
                if (int64_t(e.tablet_id) == tablet_id && e.state >= db::snapshot_state::remote_and_local) {
                    entries.push_back(std::move(e));
                }
            }
        });

        // Read the SSTables directly from the backup. A backup in place has them in the layout of the
        // table, as the table itself reads them.
        auto& sst_man = db.get_user_sstables_manager();
        const auto location = backup_location(*exp, s3.endpoint);
        const bool in_place = is_backup_in_place(*exp);
        auto erm = table->get_effective_replication_map();
        std::vector<sstables::shared_sstable> sstables(entries.size());
        co_await coroutine::parallel_for_each(std::views::iota(size_t(0), entries.size()), [&] (size_t i) -> future<> {
            const auto& e = entries[i];
            const auto desc = parse_snapshot_sstable(e, schema->ks_name(), schema->cf_name());
            auto options = in_place ? table->get_storage_options()
                    : data_dictionary::make_object_storage_options(s3.endpoint, std::string(db::object_storage_endpoint_param::s3_type),
                            location.bucket, fmt::format("{}/{}", db::snapshot::sstables_location(location.prefix), e.sstable_id), nullptr,
                            data_dictionary::storage_options::object_storage_layout::foreign);
            // The abort of the conversion ends a stalled read of the backup. The storage keeps a pointer
            // to `as`, and an SSTable can outlive the conversion. This is safe: the reads end with the
            // conversion, and the destruction of an SSTable that is not marked for deletion does not
            // use the abort source.
            std::get<data_dictionary::storage_options::object_storage>(options.value).abort_source = &as;
            auto storage = sst_man.attach_table_storage(*schema, std::move(options));
            auto sst = sst_man.make_sstable(schema, std::move(storage), desc.generation, e.sstable_id, sstables::sstable_state::normal,
                    desc.version, desc.format);
            co_await sst->load(erm->get_sharder(*schema), sstables::sstable_open_config{.load_bloom_filter = false});
            sstables[i] = std::move(sst);
            ++progress;
        });
        const uint64_t sstables_size = std::ranges::fold_left(sstables | std::views::transform([] (const auto& sst) { return sst->data_size(); }),
                uint64_t(0), std::plus{});

        // Tests stop the conversion here.
        co_await utils::get_local_injector().inject("alternator_export_conversion_pause", utils::wait_for_message(std::chrono::minutes(5), &as));
        // Each attempt to convert the tablet writes an object of its own: a late attempt cannot
        // overwrite the data file of another attempt. The finalization keeps one data file of each
        // tablet.
        auto data_file_key = fmt::format("{}data/{:016x}-{:08x}.json.gz", export_s3_key_prefix(target.prefix, export_id), uint64_t(last_token), random_bits());
        elogger.debug("Export {}: converting tablet {} ({} SSTables, {} bytes) to s3://{}/{}", export_id, last_token, sstables.size(),
                sstables_size, target.bucket, data_file_key);
        auto pipeline = co_await create_sink_pipeline(s3_target_config{s3.client, s3_object_name(target.bucket, data_file_key), &as,
                data_file_max_parts_per_piece(sstables_size)}, gzip_compression{});
        int64_t item_count = 0;
        // The conversion runs in a maintenance group, so this is the semaphore of the maintenance reads.
        // The permit only tracks the memory: each shard runs one conversion at a time, so the read
        // does not wait for admission.
        auto permit = db.get_reader_concurrency_semaphore().make_tracking_only_permit(schema, "alternator_export", db::no_timeout, {});
        // The token range of the tablet, as it was at the time of the snapshot.
        auto range = dht::to_partition_range(dht::token_range::make(
                dht::token_range::bound(dht::token::from_int64(first_token), true),
                dht::token_range::bound(dht::token::from_int64(last_token), true)));
        // Each attempt uses the same query time, the accept time of the export. So each complete
        // conversion of the tablet holds the same items.
        const auto query_time = gc_clock::from_time_t(db_clock::to_time_t(exp->accepted_at));
        auto written = co_await coroutine::as_future(write_items(schema, permit, sstables, range, query_time, *pipeline, item_count,
                progress, as, db.get_export_import_scheduling_group()));
        // The export may have failed in the meantime, or the finalization may have started. Then the
        // upload must not complete.
        auto is_current = [&] () -> future<> {
            auto now = co_await read_export();
            if (!now || !now->is_in_phase(export_phase::conversion)) {
                throw std::runtime_error(fmt::format("Export {}: the conversion phase ended", export_id));
            }
        };
        if (!written.failed()) {
            written = co_await coroutine::as_future(is_current());
        }
        if (written.failed()) {
            // flush_and_close() is mandatory. With the abort, it aborts the multipart upload.
            auto ep = written.get_exception();
            as.request_abort();
            auto closed = co_await coroutine::as_future(pipeline->flush_and_close());
            closed.ignore_ready_future();
            std::rethrow_exception(ep);
        }
        // S3 can complete an upload that it received also after an abort of the request. So from here on,
        // stop_work() does not abort this conversion: it waits for it. The time limit of
        // the S3 requests bounds the wait, so the watchdog stops here. This does not call start_completion(),
        // which throws after an abort: flush_and_close() must run also then.
        watchdog.cancel();
        conv.completing = true;
        timer<lowres_clock> deadline([&as] {
            if (!as.abort_requested()) {
                as.request_abort_ex(export_timed_out(s3_timed_out));
            }
        });
        deadline.arm(s3_time_limit());
        auto flushed = co_await coroutine::as_future(pipeline->flush_and_close());
        deadline.cancel();
        if (flushed.failed()) {
            std::rethrow_exception(classify_s3_error(flushed.get_exception()));
        }
        auto uploaded = flushed.get();
        export_file_row row{
            .last_token = last_token,
            .data_file_key = std::move(data_file_key),
            .etag = std::move(uploaded.etag),
            .md5 = std::move(uploaded.md5),
            .item_count = item_count,
            .size_bytes = int64_t(uploaded.size_in_bytes),
        };
        // The check again, so that the finalization gets no new data file after it listed them. The
        // finalization deletes the object of a data file that it does not keep.
        co_await is_current();
        co_await insert_export_file(_qp, export_id, row);
        ++_stats.tablets_converted;
        _stats.items_exported += item_count;
        _stats.bytes_exported += uploaded.size_in_bytes;
        elogger.debug("Export {}: converted tablet {}, {} items", export_id, last_token, item_count);
        co_return std::nullopt;
    } catch (...) {
        ++_stats.conversion_failures;
        auto ep = classify_s3_error(std::current_exception());
        const auto* f = try_catch<export_failure>(ep);
        if (!f) {
            elogger.info("Export {}: the conversion of tablet {} failed, the coordinator will try it again: {}", export_id, last_token, ep);
            std::rethrow_exception(ep);
        }
        elogger.warn("Export {}: the conversion of tablet {} failed: {}", export_id, last_token, f->what());
        co_return failure{.code = f->code(), .message = f->what()};
    }
}

static bool is_cleanup(export_step step) {
    return step == export_step::cleanup || step == export_step::partial_cleanup;
}

future<> export_service::stop_work(export_id export_id, bool steps) {
    auto holder = _gate.hold();
    auto matches = [&] (const work& w) {
        return w.export_id == export_id;
    };
    auto is_stopped_step = [&] (const auto& s) {
        return steps && s.first.first == export_id && !is_cleanup(s.first.second);
    };
    for (auto& c : _conversions | std::views::filter(matches)) {
        c.stop();
    }
    for (auto& s : _steps | std::views::filter(is_stopped_step)) {
        s.second.stop();
    }
    co_await _work_ended.wait([&] {
        return std::ranges::none_of(_conversions, matches) && std::ranges::none_of(_steps, is_stopped_step);
    });
}

future<> export_service::clear_snapshot(const export_key& key) {
    auto holder = _gate.hold();
    const auto tag = export_id_to_string(key.id);
    // This node can be back after an absence, with uploads that the end of the export did not stop.
    co_await _snap_ctl.local().stop_backups_of_snapshot(tag);
    co_await _snap_ctl.local().clear_snapshot(tag, {export_keyspace_name(key.table_name)}, {});
}

// "15 minutes" for a duration of whole minutes, "40 seconds" otherwise.
static sstring format_duration(std::chrono::seconds d) {
    if (d.count() % 60 == 0) {
        return fmt::format("{} minutes", d.count() / 60);
    }
    return fmt::format("{} seconds", d.count());
}

std::vector<locator::host_id> export_service::present_nodes(const sstring& dc) const {
    auto tm = _proxy.local().get_token_metadata_ptr();
    std::vector<locator::host_id> hosts;
    tm->get_topology().for_each_node([&] (const locator::node& node) {
        if (node.dc() == dc && is_present(_gossiper, tm->get_topology(), node.host_id())) {
            hosts.push_back(node.host_id());
        }
    });
    return hosts;
}

std::vector<locator::host_id> export_service::absent_nodes(const sstring& dc) const {
    auto tm = _proxy.local().get_token_metadata_ptr();
    std::vector<locator::host_id> hosts;
    tm->get_topology().for_each_node([&] (const locator::node& node) {
        if (node.dc() == dc && node.is_member() && !node.is_excluded() && !_gossiper.is_alive(node.host_id())) {
            hosts.push_back(node.host_id());
        }
    });
    return hosts;
}

future<> export_service::wait_for_event(std::optional<lowres_clock::time_point> deadline, abort_source& as) {
    const auto wake_up = as.subscribe([this] () noexcept { _event.broadcast(); });
    as.check();
    try {
        if (deadline) {
            co_await _event.when(*deadline);
        } else {
            co_await _event.when();
        }
    } catch (const condition_variable_timed_out&) {
        // The caller checks the time.
    }
    as.check();
}

future<> export_service::wait_for_nodes(export_id id, noncopyable_function<future<std::unordered_set<locator::host_id>>()> get_nodes, std::string_view what,
        abort_source& as) {
    std::unordered_map<locator::host_id, lowres_clock::time_point> absent_since;
    while (true) {
        const auto nodes = co_await get_nodes();
        std::erase_if(absent_since, [&] (const auto& absent) { return !nodes.contains(absent.first); });
        auto tm = _proxy.local().get_token_metadata_ptr();
        const auto now = lowres_clock::now();
        auto first_absence = now;
        for (const auto& host : nodes) {
            if (is_present(_gossiper, tm->get_topology(), host)) {
                // A later absence of the node is counted from its start.
                absent_since.erase(host);
                continue;
            }
            const auto [it, is_new] = absent_since.try_emplace(host, now);
            if (is_new) {
                elogger.info("Export {}: {} waits for the absent node {}", id, what, host);
            }
            if (now - it->second >= failure_timeout()) {
                throw export_failure("NodeUnavailable", fmt::format("Node {}, which {} needs, was absent for {}",
                        host, what, format_duration(failure_timeout())));
            }
            first_absence = std::min(first_absence, it->second);
        }
        if (absent_since.empty()) {
            co_return;
        }
        // The exclusion of a node comes without an event.
        co_await wait_for_event(std::min(first_absence + failure_timeout(), now + std::chrono::seconds(30)), as);
    }
}

// Runs the step `func` until it succeeds, with a longer delay before each retry. If the step
// keeps failing for failure_timeout(), throws export_failure with its last error. An
// export_failure and an abort of `as` end the retries. After another error, calls `on_error` with the
// error. An exception of `on_error` also ends the retries.
template <typename Func, typename OnError>
static future<> retry_step(export_id id, std::string_view step, abort_source& as, Func func, OnError on_error) {
    std::optional<lowres_clock::time_point> failing_since;
    exponential_backoff_retry backoff(std::chrono::seconds(1), std::chrono::seconds(30));
    while (true) {
        std::exception_ptr ep;
        try {
            co_await func();
            co_return;
        } catch (...) {
            ep = std::current_exception();
        }
        if (as.abort_requested()) {
            std::rethrow_exception(as.abort_requested_exception_ptr());
        }
        ep = classify_s3_error(ep);
        if (try_catch<export_failure>(ep)) {
            std::rethrow_exception(ep);
        }
        co_await on_error(ep);
        const auto now = lowres_clock::now();
        failing_since = failing_since.value_or(now);
        if (now - *failing_since >= failure_timeout()) {
            throw export_failure("InternalError", fmt::format("{} kept failing for {}: {}", step, format_duration(failure_timeout()), ep));
        }
        elogger.warn("Export {}: {} failed, it runs again in {}: {}", id, step, backoff.sleep_time(), ep);
        co_await backoff.retry(as);
    }
}

// The `on_error` of a step without S3 requests.
static future<> no_error_check(const std::exception_ptr&) {
    return make_ready_future<>();
}

// Some errors of S3 come without their type: the error of an upload of the backup on a node
// comes back as an RPC error, and s3::client::delete_objects() reports the refused keys in a
// std::runtime_error. After such an error `ep` of `step`, the check of the S3 locations finds a missing
// bucket or a refused access, and then this function throws the failure of the export.
// `checked` is the result of the check.
static void throw_location_failure(export_id id, std::string_view step, const std::exception_ptr& ep,
        future<std::optional<export_service::failure>> checked) {
    if (checked.failed()) {
        elogger.warn("Export {}: cannot check its S3 locations: {}", id, checked.get_exception());
    } else if (auto failure = checked.get()) {
        throw export_failure(failure->code, fmt::format("{} failed: {}. {}", step, ep, failure->message));
    }
}

// Runs one step of an export on a node of the request DC, for the coordinator. Runs on shard 0.
class export_worker {
    export_service& _es;
    // The export at the start of the step.
    const export_entry& _exp;
    const export_id _id;
    export_service::work& _work;

    // Throws unless the export still is in the state of the start of the step. The step can outlive its
    // coordinator, and then a new coordinator can have moved the export.
    future<> check_current() {
        co_await _es._mm.local().get_group0_barrier().trigger(_work.as);
        const auto now = co_await _es.get_export(_exp.table_name, _id);
        if (!now || now->status != _exp.status || now->phase != _exp.phase) {
            throw std::runtime_error(fmt::format("Export {} is no longer in the state {} {}", _id, _exp.status, _exp.phase));
        }
    }

    template <typename Func>
    future<> retry(std::string_view step, Func func) {
        return retry_step(_id, step, _work.as, std::move(func), [this, step] (const std::exception_ptr& ep) -> future<> {
            co_await check_current();
            throw_location_failure(_id, step, ep, co_await coroutine::as_future(_es.check_locations(_exp, _work.as)));
        });
    }

    // Deletes the local snapshot of the export on the present nodes of the request DC, with the verb of
    // the cluster clear snapshot. An absent node keeps its snapshot files: a failure is logged, and does
    // not stop the export. Each node with ALTERNATOR_EXPORT also has CLUSTER_CLEAR_SNAPSHOT.
    future<> clear_snapshots() {
        co_await coroutine::parallel_for_each(_es.present_nodes(_exp.dc), [&] (locator::host_id host) -> future<> {
            auto cleared = co_await coroutine::as_future(ser::snapshot_backup_rpc_verbs::send_clear_snapshot_directory(
                    &_es._ms, host, _work.as, backup_tag(_exp)));
            if (cleared.failed()) {
                elogger.warn("Export {}: cannot delete the snapshot of the export on node {}: {}", _id, host, cleared.get_exception());
            }
        });
    }

    // Deletes the backup and, unless `keep_catalog`, the rows of the snapshot in the snapshot catalog, with the
    // references of the snapshot of a table on object storage.
    future<> delete_backup(bool keep_catalog) {
        db::snapshot_table_helper sth(_es._qp);
        if (is_backup_in_place(_exp)) {
            co_await delete_backup_in_place();
        } else {
            auto s3 = get_export_s3_client(_es._proxy.local().local_db());
            const auto location = backup_location(_exp, s3.endpoint);
            // A large backup can need more time than one limit. Each listed object is progress, so the limit starts again.
            s3_deadline deadline(_work.as);
            // Tests stop the deletion here, as when S3 does not answer.
            auto deleted = co_await coroutine::as_future(utils::get_local_injector().inject("alternator_export_backup_deletion_pause",
                    utils::wait_for_message(std::chrono::minutes(5), &deadline.as())).then([&] {
                return s3.client->delete_objects_with_prefix(location.bucket, location.prefix + "/",
                        [&deadline] (const std::filesystem::path&, const directory_entry&) {
                            deadline.restart();
                            return true;
                        }, &deadline.as());
            }));
            if (deleted.failed()) {
                // A missing bucket holds no backup, as s3::client::delete_objects() also assumes.
                auto ep = deleted.get_exception();
                auto classified = classify_s3_error(ep);
                if (const auto* f = try_catch<export_failure>(classified); !f || f->code() != "S3NoSuchBucket") {
                    std::rethrow_exception(ep);
                }
                elogger.info("Export {}: the backup bucket {} does not exist", _id, location.bucket);
            } else {
                elogger.info("Export {}: deleted the backup, {} objects in s3://{}/{}/", _id, deleted.get(), location.bucket, location.prefix);
            }
        }
        if (keep_catalog) {
            co_return;
        }
        // The cluster clear snapshot keeps the locations of the backup.
        const auto tag = backup_tag(_exp);
        for (const auto& attempt : co_await sth.get_snapshot_attempts(tag)) {
            co_await sth.delete_snapshot_remote_locations(db::make_snapshot_attempt_name(tag, attempt.attempt));
        }
        co_await db::snapshot::clear_cluster_snapshot_catalog(_es._snap_ctl.local(), std::string(tag), {_exp.dc}, _work.as);
    }

    // The snapshot and the backup of a table in object storage are references next to each SSTable in
    // the bucket of the table: a snapshot reference and a backup reference. A node clears only its local
    // snapshot directories, so the export releases these references itself. The components of an
    // SSTable go with its last reference, if the table no longer has the SSTable. The table can be
    // dropped by now, so the location comes from the export. Calls `release` for each SSTable of the
    // snapshot in the request DC, with the name of the committed snapshot attempt, "{tag}/{attempt}",
    // and returns how many it released.
    template <typename Func>
    future<size_t> release_references(Func release) {
        const auto ks = _exp.keyspace_name();
        const auto& cf = _exp.table_name;
        db::snapshot_table_helper sth(_es._qp);
        auto client = _es._proxy.local().local_db().get_user_sstables_manager().get_endpoint_client(_exp.backup_endpoint);
        const data_dictionary::storage_options::object_storage os{
            .bucket = _exp.backup_bucket,
            .endpoint = _exp.backup_endpoint,
            .location = _exp.backup_prefix,
        };
        size_t released = 0;
        if (auto committed = co_await sth.find_committed_snapshot_name(backup_tag(_exp))) {
            for (const auto& rack : co_await sth.get_snapshot_racks(*committed, _exp.dc)) {
                auto entries = co_await sth.get_snapshot_sstables(*committed, ks, cf, _exp.dc, rack);
                co_await max_concurrent_for_each(entries, 16, [&] (const db::snapshot_sstable_entry& e) -> future<> {
                    co_await release(*client, os, *committed, parse_snapshot_sstable(e, ks, cf));
                    ++released;
                });
            }
        }
        co_return released;
    }

    // Releases the snapshot references of a backup in place, which name the snapshot attempt. The
    // backup references keep the backed-up SSTables.
    future<> release_snapshot_references() {
        const auto released = co_await release_references([&] (sstables::object_storage_client& client,
                const data_dictionary::storage_options::object_storage& os, const sstring& committed, const sstables::entry_descriptor& desc) {
            return with_s3_deadline(_work.as, [&] (abort_source& bounded_as) {
                return sstables::release_object_storage_snapshot_ref(client, os, committed, desc, &bounded_as);
            });
        });
        elogger.info("Export {}: released the snapshot references of {} SSTables", _id, released);
    }

    // A backup in place is the backup references, which name the snapshot tag, and a manifest.
    future<> delete_backup_in_place() {
        const auto tag = backup_tag(_exp);
        const auto released = co_await release_references([&] (sstables::object_storage_client& client,
                const data_dictionary::storage_options::object_storage& os, const sstring&, const sstables::entry_descriptor& desc) {
            return with_s3_deadline(_work.as, [&] (abort_source& bounded_as) {
                return sstables::release_object_storage_backup_ref(client, os, tag, desc, &bounded_as);
            });
        });
        auto client = _es._proxy.local().local_db().get_user_sstables_manager().get_endpoint_client(_exp.backup_endpoint);
        co_await with_s3_deadline(_work.as, [&] (abort_source& bounded_as) {
            const auto meta = db::snapshot::snapshot_meta_location(_exp.backup_prefix, _exp.keyspace_name(), _exp.table_name, tag);
            return client->delete_object(sstables::object_name(_exp.backup_bucket, meta,
                    "manifest.json"), &bounded_as);
        });
        elogger.info("Export {}: released the backup references of {} SSTables", _id, released);
    }

    // Runs a step of a cleanup. Returns false if the step failed.
    using cleanup_step_runner = noncopyable_function<future<bool>(std::string_view step, noncopyable_function<future<>()> func)>;

    // The cleanup in S3 of an ended export: the deletion of the backup, unless the configuration keeps
    // it, and of the rows of the data files. A failed export also deletes its manifests and, before the
    // backup, the snapshot references of a backup in place. Each step can run again. Returns false if a
    // step failed.
    future<bool> clean_up_s3(bool keep_catalog, cleanup_step_runner run) {
        // The export is ABORTING in the first cleanup, and FAILED in the later ones.
        const bool failed = _exp.status != export_status::completed;
        bool done = true;
        bool released = true;
        if (failed) {
            // A FAILED export has no manifests. The finalization can have written them before the abort.
            done = co_await run("The deletion of the manifests", [&] () -> future<> {
                auto s3 = get_export_s3_client(_es._proxy.local().local_db());
                const auto target = get_export_target(_exp);
                const auto key_prefix = export_s3_key_prefix(target.prefix, _id);
                const std::array<sstring, 4> keys{key_prefix + "manifest-summary.json", key_prefix + "manifest-summary.md5",
                        key_prefix + "manifest-files.json", key_prefix + "manifest-files.md5"};
                co_await with_s3_deadline(_work.as, [&] (abort_source& bounded_as) {
                    return s3.client->delete_objects(target.bucket, keys, &bounded_as);
                });
            });
        }
        // The backup phase of a completed export released the snapshot references. The release finds
        // them through the snapshot catalog, and the deletion of the backup clears the catalog. So the
        // deletion of the backup waits until the release completes.
        if (failed && is_backup_in_place(_exp)) {
            released = co_await run("The release of the snapshot references", [&] () -> future<> {
                // Tests refuse the release, as S3 refuses an access.
                utils::get_local_injector().inject("alternator_export_snapshot_release_fail", [] {
                    throw export_failure("S3AccessDenied", "Injected refusal of the release of the snapshot references");
                });
                co_await release_snapshot_references();
            });
            done &= released;
        }
        if (released && !co_await _es.keep_backup()) {
            done &= co_await run("The deletion of the backup", [&] () -> future<> {
                // Tests refuse the deletion, as S3 refuses an access.
                utils::get_local_injector().inject("alternator_export_backup_deletion_fail", [] {
                    throw export_failure("S3AccessDenied", "Injected refusal of the deletion of the backup");
                });
                co_await delete_backup(keep_catalog);
            });
        }
        done &= co_await run("The deletion of the rows of the data files", [&] {
            return delete_export_files(_es._qp, _id);
        });
        co_return done;
    }

public:
    export_worker(export_service& es, const export_entry& exp, export_service::work& work)
        : _es(es)
        , _exp(exp)
        , _id(exp.id)
        , _work(work)
    {}

    // The upload of the backup, after the snapshot. Returns the number of tablets of the snapshot.
    future<int32_t> back_up() {
        const auto& exp = _exp;
        abort_source& as = _work.as;
        auto& proxy = _es._proxy.local();
        auto& db = proxy.local_db();
        const auto ks = exp.keyspace_name();
        const auto& cf = exp.table_name;
        const auto tag = backup_tag(exp);
        db::snapshot_table_helper sth(_es._qp);
        auto committed = co_await sth.find_committed_snapshot_name(tag);
        if (!committed) {
            throw export_failure("InternalError", fmt::format("The snapshot {} of the export has no committed attempt", tag));
        }
        utils::chunked_vector<db::snapshot_tablet_entry> tablets;
        co_await retry("The listing of the tablets of the snapshot", [&] () -> future<> {
            tablets = co_await sth.get_snapshot_tablets(*committed, ks, cf, exp.dc);
        });
        // The snapshot skips a tablet without a replica in the request DC that is not excluded. replica_nodes()
        // finds such a tablet before the snapshot, but the tablets can move. Without a tablet, the export would
        // miss items, so the snapshot must cover the token ring before the upload.
        std::ranges::sort(tablets, std::ranges::less{}, &db::snapshot_tablet_entry::first_token);
        // The first token that the tablets before the current one do not cover.
        auto uncovered = dht::first_token();
        bool covers_ring = false;
        for (const auto& t : tablets) {
            if (t.first_token != uncovered) {
                break;
            }
            if (t.last_token == dht::last_token()) {
                covers_ring = true;
                break;
            }
            uncovered = dht::next_token(t.last_token);
        }
        if (!covers_ring) {
            throw export_failure("NodeUnavailable", fmt::format("The snapshot has no tablet with the token {}: the tablet has no replica "
                    "in the datacenter {} that is not excluded", uncovered, exp.dc));
        }

        auto s3 = get_export_s3_client(db);
        const auto location = backup_location(exp, s3.endpoint);
        co_await retry("The upload of the backup", [&] () -> future<> {
            get_existing_table(proxy.local_db(), exp);
            for (const auto& loc : co_await sth.get_snapshot_remote_locations(*committed)) {
                if (loc.datacenter == exp.dc && loc.location == location && loc.state >= db::snapshot_state::remote_and_local) {
                    co_return;
                }
            }
            // The nodes that the backup needs: each node with an unrepaired SSTable that is not
            // uploaded. The backup uploads the repaired SSTables of a tablet from one replica only, as
            // do_cluster_backup() selects them. So for a tablet whose repaired SSTables are partly
            // uploaded, only their node is needed. Else, each node with a repaired SSTable of the tablet.
            std::unordered_map<size_t, int64_t> repaired_at;
            for (const auto& t : tablets) {
                repaired_at.emplace(t.tablet_id, t.repaired_at);
            }
            struct repaired_nodes {
                std::unordered_set<locator::host_id> pending;
                std::unordered_set<locator::host_id> uploaded;
            };
            std::unordered_map<size_t, repaired_nodes> repaired;
            std::unordered_set<locator::host_id> nodes;
            for (const auto& rack : co_await sth.get_snapshot_racks(*committed, exp.dc)) {
                for (const auto& e : co_await sth.get_snapshot_sstables(*committed, ks, cf, exp.dc, rack)) {
                    // A rack can have many SSTables.
                    co_await coroutine::maybe_yield();
                    const bool uploaded = e.state >= db::snapshot_state::remote_and_local;
                    const auto it = repaired_at.find(e.tablet_id);
                    if (it == repaired_at.end() || !repair::is_repaired(it->second, e.repaired_at)) {
                        if (!uploaded) {
                            nodes.insert(e.node);
                        }
                        continue;
                    }
                    auto& r = repaired[e.tablet_id];
                    (uploaded ? r.uploaded : r.pending).insert(e.node);
                }
            }
            for (const auto& r : repaired | std::views::values) {
                for (const auto& host : r.pending) {
                    if (r.uploaded.empty() || r.uploaded.contains(host)) {
                        nodes.insert(host);
                    }
                }
            }
            co_await _es.wait_for_nodes(_id, [&nodes] {
                return make_ready_future<std::unordered_set<locator::host_id>>(nodes);
            }, "the upload of the backup", as);
            // Each node deletes each file of its snapshot after its upload.
            co_await db::snapshot::backup_cluster_snapshot(_es._snap_ctl.local(), std::string(tag), {{ks, cf}}, {{exp.dc, location}}, true, as);
        });

        // Tests stop the export here.
        co_await utils::get_local_injector().inject("alternator_export_after_backup_upload", utils::wait_for_message(std::chrono::minutes(5), &as));
        // Tests fail the export here.
        utils::get_local_injector().inject("alternator_export_failure_after_backup_upload", [] {
            throw export_failure("InternalError", "Injected failure of the export after the upload of its backup");
        });
        // The snapshot files that the backup did not upload.
        co_await clear_snapshots();
        if (is_backup_in_place(exp)) {
            co_await retry("The release of the snapshot references", [&] { return release_snapshot_references(); });
        }
        elogger.info("Export {}: backed up the table to s3://{}/{}/, {} tablets", _id, location.bucket, location.prefix, tablets.size());
        co_return int32_t(tablets.size());
    }

    // The S3 steps of the finalization. The conversions of the export ended before.
    future<export_step_result> finalize() {
        const auto& exp = _exp;
        abort_source& as = _work.as;
        auto& proxy = _es._proxy.local();
        // Tests stop the finalization here.
        co_await utils::get_local_injector().inject("alternator_export_finalization_pause", utils::wait_for_message(std::chrono::minutes(5), &as));

        auto s3 = get_export_s3_client(proxy.local_db());
        const auto target = get_export_target(exp);
        const auto key_prefix = export_s3_key_prefix(target.prefix, _id);
        utils::chunked_vector<export_file_row> files;
        while (true) {
            co_await retry("The listing of the data files", [&] () -> future<> {
                files = co_await get_export_files(_es._qp, _id);
            });
            // One data file of each tablet: the first of its rows, which sort by last_token, then by
            // data_file_key. Each complete conversion of a tablet holds the same items.
            files.erase(std::ranges::unique(files, {}, &export_file_row::last_token).begin(), files.end());
            // Each conversion wrote its row at QUORUM before the conversion phase ended. A missing row is
            // a lost write: the export converts the tablet again.
            if (!exp.tablet_count || files.size() != size_t(*exp.tablet_count)) {
                elogger.warn("Export {}: {} of {} tablets have a data file, converting the rest again", _id, files.size(), exp.tablet_count.value_or(0));
                co_return export_step_result{.tablets_missing = true};
            }
            // Deletes the rows of the selected data files that do not exist, and returns whether it found one.
            // For example, a conversion whose row write timed out can add its row after an earlier
            // finalization deleted the object as an extra data file.
            auto drop_missing_files = [&] () -> future<bool> {
                utils::chunked_vector<export_file_row> missing;
                co_await retry("The check of the data files", [&] () -> future<> {
                    missing.clear();
                    co_await max_concurrent_for_each(files, 16, [&] (const export_file_row& f) -> future<> {
                        const bool exists = co_await with_s3_deadline(as, [&] (abort_source& bounded_as) {
                            return s3.client->object_exists(s3_object_name(target.bucket, f.data_file_key), &bounded_as);
                        });
                        if (!exists) {
                            missing.push_back(f);
                        }
                    });
                });
                if (missing.empty()) {
                    co_return false;
                }
                elogger.warn("Export {}: {} selected data files do not exist, selecting the data files again", _id, missing.size());
                co_await retry("The deletion of the rows of the missing data files", [&] () -> future<> {
                    co_await coroutine::parallel_for_each(missing, [&] (const export_file_row& f) {
                        return delete_export_file(_es._qp, _id, f.last_token, f.data_file_key);
                    });
                });
                co_return true;
            };
            if (co_await drop_missing_files()) {
                continue;
            }
            // The order of the rows is not the order of the keys: a key starts with the token in hex.
            std::ranges::sort(files, std::ranges::less{}, &export_file_row::data_file_key);
            auto is_kept = [&files] (const sstring& key) {
                return std::ranges::binary_search(files, key, std::ranges::less{}, &export_file_row::data_file_key);
            };
            co_await retry("The deletion of the extra data files", [&] () -> future<> {
                // The data files are directly under data/. An object in a folder under it is not one of
                // them: for example, the directory of another export whose S3Prefix is in this folder.
                const auto data_prefix = key_prefix + "data/";
                const auto deleted = co_await with_s3_deadline(as, [&] (abort_source& bounded_as) {
                    return s3.client->delete_objects_with_prefix(target.bucket, data_prefix,
                            [&] (const std::filesystem::path&, const directory_entry& e) {
                                return !e.name.contains('/') && !is_kept(data_prefix + e.name);
                            }, &bounded_as);
                });
                if (deleted) {
                    elogger.info("Export {}: deleted {} data files of repeated conversions", _id, deleted);
                }
            });
            // Tests delete a kept data file here, as a finalization that a former coordinator started does.
            co_await utils::get_local_injector().inject("alternator_export_extra_files_deleted_pause",
                    utils::wait_for_message(std::chrono::minutes(5), &as));
            // A finalization that a former coordinator started can run on another node at the same time. It can
            // have read other rows, and then it deletes a data file that this one keeps. So check again.
            if (!co_await drop_missing_files()) {
                break;
            }
        }

        int64_t item_count = 0;
        int64_t size_bytes = 0;
        sstring manifest_key;
        co_await retry("The upload of the manifests", [&] () -> future<> {
            // After the abort of an export, its cleanup deletes the manifests. stop_work() waits for an
            // upload that started before, and this check refuses a later one.
            co_await check_current();
            _work.start_completion();
            const auto end_completion = defer([this] () noexcept { _work.end_completion(); });
            co_await with_s3_deadline(as, [&] (abort_source& bounded_as) -> future<> {
                // Tests stop the upload of the manifests here.
                co_await utils::get_local_injector().inject("alternator_export_manifest_upload_pause",
                        utils::wait_for_message(std::chrono::minutes(5), &bounded_as));
                if (!co_await s3.client->object_exists(s3_object_name(target.bucket, key_prefix + "_started"), &bounded_as)) {
                    co_await s3.client->put_object(s3_object_name(target.bucket, key_prefix + "_started"), temporary_buffer<char>(), s3::object_metadata{}, &bounded_as);
                }
                // manifest-files.json: one JSON line for each data file, in buffers of about 64 KiB.
                item_count = 0;
                size_bytes = 0;
                memory_data_sink_buffers manifest_files;
                std::string lines;
                auto add_buffer = [&] {
                    manifest_files.push_back(temporary_buffer<char>(lines.data(), lines.size()));
                    lines.clear();
                };
                for (const auto& f : files) {
                    rjson::value entry = rjson::empty_object();
                    rjson::add(entry, "itemCount", rjson::value(f.item_count));
                    rjson::add(entry, "md5Checksum", rjson::from_string(f.md5));
                    rjson::add(entry, "etag", rjson::from_string(f.etag));
                    rjson::add(entry, "dataFileS3Key", rjson::from_string(f.data_file_key));
                    lines += rjson::print(entry);
                    lines += '\n';
                    if (lines.size() >= 64 * 1024) {
                        add_buffer();
                    }
                    item_count += f.item_count;
                    size_bytes += f.size_bytes;
                    co_await coroutine::maybe_yield();
                }
                add_buffer();
                auto manifest_files_key = co_await put_manifest(*s3.client, target.bucket, key_prefix, "manifest-files", std::move(manifest_files), bounded_as);
                rjson::value summary = rjson::empty_object();
                rjson::add(summary, "version", "2020-06-30");
                rjson::add(summary, "exportArn", rjson::from_string(make_export_arn(exp)));
                rjson::add(summary, "startTime", rjson::from_string(format_manifest_time(exp.accepted_at)));
                rjson::add(summary, "endTime", rjson::from_string(format_manifest_time(exp.completed_at.value_or(db_clock::now()))));
                rjson::add(summary, "tableArn", rjson::from_string(target.table_arn));
                rjson::add(summary, "tableId", rjson::from_string(fmt::to_string(exp.table_id)));
                rjson::add(summary, "exportTime", rjson::from_string(format_manifest_time(exp.export_time)));
                rjson::add(summary, "s3Bucket", rjson::from_string(target.bucket));
                // DynamoDB writes null if the request has no S3Prefix.
                rjson::add(summary, "s3Prefix", target.prefix.empty() ? rjson::null_value() : rjson::from_string(target.prefix));
                // Alternator does not know the encryption of the bucket.
                rjson::add(summary, "s3SseAlgorithm", rjson::null_value());
                rjson::add(summary, "s3SseKmsKeyId", rjson::null_value());
                rjson::add(summary, "manifestFilesS3Key", rjson::from_string(manifest_files_key));
                // ScyllaDB does not bill exports. This is the size of the data files.
                rjson::add(summary, "billedSizeBytes", rjson::value(size_bytes));
                rjson::add(summary, "itemCount", rjson::value(item_count));
                rjson::add(summary, "outputFormat", "DYNAMODB_JSON");
                const auto summary_json = rjson::print(summary);
                memory_data_sink_buffers summary_buffers;
                summary_buffers.push_back(temporary_buffer<char>(summary_json.data(), summary_json.size()));
                manifest_key = co_await put_manifest(*s3.client, target.bucket, key_prefix, "manifest-summary", std::move(summary_buffers), bounded_as);
            });
        });
        co_return export_step_result{.item_count = item_count, .billed_size_bytes = size_bytes, .manifest_key = std::move(manifest_key)};
    }

    // The cleanup of an export that ended, or that aborts. An export that aborts deletes its snapshot, and
    // it tries each failed step again for failure_timeout(). An export that ended runs each step once,
    // because the coordinator runs the cleanup again later. Returns false if a step failed. `keep_catalog`
    // keeps the rows of the snapshot catalog.
    future<bool> clean_up(bool keep_catalog) {
        const bool ended = _exp.has_ended();
        if (!ended) {
            co_await clear_snapshots();
        }
        co_return co_await clean_up_s3(keep_catalog, [&] (std::string_view step, noncopyable_function<future<>()> func) -> future<bool> {
            auto done = co_await coroutine::as_future(ended ? func() : retry(step, std::move(func)));
            if (done.failed()) {
                auto ep = done.get_exception();
                if (_work.as.abort_requested()) {
                    std::rethrow_exception(ep);
                }
                elogger.warn("Export {}: {} failed, the cleanup runs it again later: {}", _id, step, ep);
                co_return false;
            }
            co_return true;
        });
    }
};

future<export_step_result> export_service::do_run_step(export_entry exp, export_step step, work& w) {
    // The S3 requests of the step use the S3 connections of this group.
    co_await coroutine::switch_to(_proxy.local().local_db().get_export_import_scheduling_group());
    const auto stop_sub = utils::chain_abort_source(w.as, _as);
    auto check_state = [&] (bool valid) {
        if (!valid) {
            throw std::runtime_error(fmt::format("Export {} is in the state {} {}, which does not have this step", exp.id, exp.status, exp.phase));
        }
    };
    export_step_result result;
    try {
        export_worker worker(*this, exp, w);
        switch (step) {
        case export_step::backup:
            check_state(exp.is_in_phase(export_phase::backup));
            result.tablet_count = co_await worker.back_up();
            break;
        case export_step::finalization:
            check_state(exp.is_in_phase(export_phase::finalization));
            result = co_await worker.finalize();
            break;
        case export_step::cleanup:
        case export_step::partial_cleanup:
            check_state(exp.status == export_status::aborting || exp.cleanup_pending());
            result.cleanup_failed = !co_await worker.clean_up(step == export_step::partial_cleanup);
            break;
        case export_step::check_locations:
            result.failure = co_await check_locations(exp, w.as);
            break;
        }
    } catch (const export_failure& e) {
        result.failure = failure{.code = e.code(), .message = e.what()};
    }
    co_return result;
}

future<export_step_result> export_service::run_step(raft::term_t term, export_key key, export_step step) {
    auto holder = _gate.hold();
    co_await check_term(term, _as);
    auto exp = co_await get_export(key.table_name, key.id);
    if (!exp) {
        throw std::runtime_error(fmt::format("Export {} has no row", key.id));
    }
    const auto step_key = std::pair(key.id, step);
    auto [it, is_new] = _steps.try_emplace(step_key, key.id);
    auto& running = it->second;
    if (!is_new) {
        // A former coordinator started the step.
        elogger.info("Export {}: the step that the coordinator starts already runs on this node", key.id);
        co_return co_await running.result->get_future();
    }
    running.result.emplace(do_run_step(std::move(*exp), step, running));
    auto result = running.result->get_future();
    (void)running.result->get_future().discard_result().handle_exception([] (std::exception_ptr) {
        // `result` has the exception.
    }).finally([this, step_key, holder = std::move(holder)] {
        _steps.erase(step_key);
        _work_ended.broadcast();
    });
    co_return co_await std::move(result);
}

// Coordinates one export: moves it from one phase to the next, and sends its work to the nodes of the
// request DC. A part of export_coordinator.
class export_run {
    export_service& _es;
    raft::server& _raft;
    const raft::term_t _term;
    const export_key _key;
    const export_id _id;
    // Shared by all exports: a shard converts one tablet at a time.
    std::unordered_map<locator::tablet_replica, semaphore>& _shards;
    // Aborted when the coordinator stops, and when the row of the export is gone.
    abort_source _as;
    optimized_optional<abort_source::subscription> _stop_sub;
    // Set when the export is no longer in progress. Then the run also aborts the current phase.
    bool _phases_ended = false;
    abort_source* _phase_as = nullptr;
    // The number of the rounds of the cleanup that failed one after the other.
    unsigned _failed_cleanups = 0;
    // The nodes that were absent in the last round of the cleanup, and that can still upload the backup.
    std::vector<locator::host_id> _absent_uploaders;
    // When all uploads of a failed backup had stopped. Not set while a node can still upload.
    std::optional<lowres_clock::time_point> _uploads_stopped_at;

    // Changes the export with one group0 command. `change` changes the row, and returns false if it
    // changes nothing. Returns whether the command was applied. A former group0 leader changes nothing.
    future<bool> update(std::string_view what, noncopyable_function<bool(export_entry&)> change) {
        return _es.update_export(_key.table_name, _id, fmt::format("Alternator export {}: {}", _id, what), _as,
                [this, change = std::move(change)] (export_entry& e) mutable {
            // Under the group0 guard of the command.
            if (_raft.get_current_term() != _term) {
                throw service::term_changed_error{};
            }
            return change(e);
        });
    }

    // Changes the export with `change`, if the export is in progress. Returns whether it changed it.
    future<bool> update_in_progress(std::string_view what, noncopyable_function<void(export_entry&)> change) {
        return update(what, [change = std::move(change)] (export_entry& e) {
            if (e.status != export_status::in_progress) {
                return false;
            }
            change(e);
            return true;
        });
    }

    // The node that runs the steps of the export: one of the present nodes of the request DC, by a hash of
    // the export and of the node. A new coordinator thus sends a step to the node that already runs it.
    // If no node of the DC is present for `patience`, throws the failure NodeUnavailable.
    future<locator::host_id> pick_node(const export_entry& exp, std::chrono::seconds patience, abort_source& as) {
        const auto start = lowres_clock::now();
        while (true) {
            const auto hosts = _es.present_nodes(exp.dc);
            if (!hosts.empty()) {
                co_return std::ranges::max(hosts, {}, [&] (locator::host_id host) {
                    const auto hash = utils::hash_combine(std::hash<export_id>()(_id), std::hash<locator::host_id>()(host));
                    return std::pair(hash, host);
                });
            }
            check_dc_absence(exp, start, patience);
            co_await _es.wait_for_event(start + patience, as);
        }
    }
    static void check_dc_absence(const export_entry& exp, lowres_clock::time_point absent_since, std::chrono::seconds patience) {
        if (lowres_clock::now() - absent_since >= patience) {
            throw export_failure("NodeUnavailable", fmt::format("All nodes of the datacenter {} were absent for {}", exp.dc,
                    format_duration(patience)));
        }
    }

    // Sends the step to its node once, and returns its result. Throws the failure of the step.
    future<export_step_result> send_step(const export_entry& exp, export_step step, abort_source& as) {
        // An export that ends does not wait for a node: the cleanup runs again when a node is back.
        const auto patience = is_cleanup(step) ? std::chrono::seconds(0) : failure_timeout();
        const auto host = co_await pick_node(exp, patience, as);
        auto result = co_await ser::alternator_export_rpc_verbs::send_alternator_export_run_step(&_es._ms, host, as, _term, _key, step);
        if (result.failure) {
            throw export_failure(result.failure->code, result.failure->message);
        }
        co_return result;
    }

    // Runs the step on a node of the request DC. The node itself tries the parts of the step again. If the
    // RPC fails, for example because the node stopped, sends the step again. `what` names the step.
    future<export_step_result> run_step(const export_entry& exp, export_step step, std::string_view what, abort_source& as) {
        export_step_result result;
        lowres_clock::time_point last_start;
        while (true) {
            bool made_progress = false;
            co_await retry_step(_id, what, as, [&] () -> future<> {
                last_start = lowres_clock::now();
                auto sent = co_await coroutine::as_future(send_step(exp, step, as));
                if (!sent.failed()) {
                    result = sent.get();
                    co_return;
                }
                auto ep = sent.get_exception();
                // The node fails a step that makes no progress for failure_timeout(). So a step that ran for
                // so long made progress, and its failure starts a new failure period.
                if (!try_catch<export_failure>(ep) && lowres_clock::now() - last_start >= failure_timeout()) {
                    elogger.warn("Export {}: {} failed, it runs again: {}", _id, what, ep);
                    made_progress = true;
                    co_return;
                }
                std::rethrow_exception(ep);
            }, no_error_check);
            if (!made_progress) {
                co_return result;
            }
            as.check();
        }
    }

    // Stops the conversions of the export on the present nodes of the request DC, and with `steps` also
    // its steps, but not the cleanup. Waits until they end.
    future<> stop_work(const export_entry& exp, bool steps, abort_source& as) {
        return retry_step(_id, "The stop of the work", as, [this, &exp, steps, &as] {
            return coroutine::parallel_for_each(_es.present_nodes(exp.dc), [this, steps, &as] (locator::host_id host) {
                return ser::alternator_export_rpc_verbs::send_alternator_export_stop_work(&_es._ms, host, as, _term, _id, steps);
            });
        }, no_error_check);
    }

    // The nodes of the request DC that hold a replica of a tablet of the table. An excluded node is
    // not one of them: the snapshot skips it, because it does not come back. Throws export_failure if a
    // tablet has no such replica: the export would miss its items.
    future<std::unordered_set<locator::host_id>> replica_nodes(const export_entry& exp) const {
        auto tm = _es._proxy.local().get_token_metadata_ptr();
        const auto& tablets = tm->tablets();
        const auto& tmap = tablets.get_tablet_map(tablets.get_base_table(exp.table_id));
        std::unordered_set<locator::host_id> hosts;
        for (auto tid : tmap.tablet_ids()) {
            bool has_replica = false;
            for (const auto& replica : tmap.get_tablet_info(tid).replicas) {
                const auto* node = tm->get_topology().find_node(replica.host);
                if (node && node->dc() == exp.dc && !node->is_excluded()) {
                    hosts.insert(replica.host);
                    has_replica = true;
                }
            }
            if (!has_replica) {
                throw export_failure("NodeUnavailable", fmt::format("The tablet with the last token {} has no replica in the datacenter {} "
                        "that is not excluded", tmap.get_last_token(tid), exp.dc));
            }
            co_await coroutine::maybe_yield();
        }
        co_return hosts;
    }

    // Waits until no snapshot request of the export is in progress. A snapshot request does not stop with
    // its coordinator or with the export.
    future<> wait_for_snapshot_requests(const sstring& tag) {
        auto& tsm = _es._topology_state_machine;
        const auto wake_up = _as.subscribe([&tsm] () noexcept { tsm.event.broadcast(); });
        while (true) {
            const auto seen = tsm.reload_count;
            if (!co_await _es._proxy.local().snapshot_in_progress(tag)) {
                co_return;
            }
            co_await tsm.event.when([&] { return _as.abort_requested() || tsm.reload_count != seen; });
            _as.check();
        }
    }

    // Requests the snapshot, and waits for it. An abort of the export does not end the wait, so that the
    // cleanup finds the snapshot. When the coordinator stops, the request continues without it.
    future<> request_snapshot(const export_entry& exp, const sstring& tag) {
        auto request = [] (export_service& es, export_key key, sstring tag, sstring dc) -> future<> {
            // Only the replica nodes of the request DC take the snapshot.
            const db::snapshot_options opts{.dc = std::move(dc)};
            // The request can outlive its coordinator. No snapshot starts after the export left the phase
            // BACKUP, because the cleanup of the export would miss it.
            co_await es._proxy.local().snapshot_keyspace({{export_keyspace_name(key.table_name), key.table_name}}, std::move(tag), opts, [&es, &key] () -> future<> {
                const auto exp = co_await es.get_export(key.table_name, key.id);
                if (!exp || !exp->is_in_phase(export_phase::backup)) {
                    throw std::runtime_error(fmt::format("Export {} no longer needs a snapshot", key.id));
                }
            });
        };
        shared_future<> taken(request(_es, _key, tag, exp.dc));
        (void)taken.get_future().handle_exception([] (std::exception_ptr) {
            // The wait below gets the exception.
        }).finally([holder = _es._gate.hold()] {});
        co_await taken.get_future(_as);
    }

    // The backup phase.
    future<> back_up(const export_entry& exp, abort_source& as) {
        auto& db = _es._proxy.local().local_db();
        const auto tag = backup_tag(exp);
        db::snapshot_table_helper sth(_es._qp);

        // Tests stop the export here.
        co_await utils::get_local_injector().inject("alternator_export_before_snapshot", utils::wait_for_message(std::chrono::minutes(5), &as));
        static constexpr std::string_view step = "The snapshot of the table";
        co_await retry_step(_id, step, as, [&] () -> future<> {
            // A former coordinator can have requested the snapshot.
            co_await wait_for_snapshot_requests(tag);
            if (co_await sth.get_snapshot(tag)) {
                co_return;
            }
            get_existing_table(db, exp);
            // The operator can exclude or replace an absent node during the wait.
            co_await _es.wait_for_nodes(_id, [&] { return replica_nodes(exp); }, "the snapshot", as);
            co_await request_snapshot(exp, tag);
        }, [&] (const std::exception_ptr& ep) -> future<> {
            throw_location_failure(_id, step, ep, co_await coroutine::as_future(check_locations(exp, as)));
        });
        const auto result = co_await run_step(exp, export_step::backup, "The backup", as);
        co_await update_in_progress("end of the backup", [&] (export_entry& e) {
            e.tablet_count = result.tablet_count;
            e.phase = sstring(export_phase::conversion);
        });
    }

    // Checks the S3 locations of the export from a node of the request DC.
    future<std::optional<export_service::failure>> check_locations(const export_entry& exp, abort_source& as) {
        try {
            co_await send_step(exp, export_step::check_locations, as);
        } catch (const export_failure& e) {
            co_return export_service::failure{.code = e.code(), .message = e.what()};
        }
        co_return std::nullopt;
    }

    // The conversion phase: the shards of the request DC convert each tablet of the snapshot that
    // has no data file yet. Each shard converts one tablet at a time.
    future<> convert(const export_entry& exp, abort_source& as) {
        auto& proxy = _es._proxy.local();
        get_existing_table(proxy.local_db(), exp);
        const auto ks = exp.keyspace_name();
        const auto& cf = exp.table_name;
        db::snapshot_table_helper sth(_es._qp);
        sstring snapshot_name;
        // The racks with rows of the snapshot in the catalog. Each conversion reads the rows of its
        // tablet in each of them.
        std::vector<sstring> racks;
        std::deque<db::snapshot_tablet_entry> pending;
        size_t tablet_count = 0;
        co_await retry_step(_id, "The listing of the tablets to convert", as, [&] () -> future<> {
            auto committed = co_await sth.find_committed_snapshot_name(backup_tag(exp));
            if (!committed) {
                throw std::runtime_error(fmt::format("The snapshot {} of the export has no committed attempt", backup_tag(exp)));
            }
            snapshot_name = *committed;
            auto snapshot_racks = co_await sth.get_snapshot_racks(snapshot_name, exp.dc);
            racks.assign(snapshot_racks.begin(), snapshot_racks.end());
            auto tablets = co_await sth.get_snapshot_tablets(snapshot_name, ks, cf, exp.dc);
            const auto converted = co_await get_converted_tablets(_es._qp, _id);
            pending.clear();
            for (const auto& t : tablets) {
                if (!std::ranges::binary_search(converted, dht::token::to_int64(t.last_token))) {
                    pending.push_back(t);
                }
            }
            tablet_count = tablets.size();
        }, no_error_check);
        if (pending.empty()) {
            co_return;
        }
        elogger.info("Export {}: converting {} of {} tablets", _id, pending.size(), tablet_count);

        // If all nodes left the datacenter, this fails the export after failure_timeout().
        co_await pick_node(exp, failure_timeout(), as);
        // Any shard of the request DC can convert any tablet, because the data is in S3.
        std::vector<locator::tablet_replica> targets;
        proxy.get_token_metadata_ptr()->get_topology().for_each_node([&] (const locator::node& node) {
            if (node.dc() == exp.dc && node.is_normal()) {
                for (uint32_t shard = 0; shard < node.get_shard_count(); ++shard) {
                    targets.push_back({node.host_id(), shard});
                }
            }
        });
        // The first shards of the list get the first tablets. A random order spreads the tablets of a
        // table with fewer tablets than shards over the nodes, and over the exports that run together.
        std::ranges::shuffle(targets, std::mt19937(random_bits()));

        std::optional<export_failure> failure;
        // Since when each tablet that fails has failed, by its last token.
        std::unordered_map<int64_t, lowres_clock::time_point> failing_since;
        // Since when no node of the request DC is present.
        std::optional<lowres_clock::time_point> dc_absent_since;
        // The number of conversions that run.
        size_t in_flight = 0;
        // Ends the wait for the shards: all tablets are converted, the export fails, or `as` was aborted.
        abort_source done_as;
        const auto done_sub = utils::chain_abort_source(done_as, as);
        // Wakes up the fibers that wait for a tablet: a tablet is pending again, or the wait ended.
        condition_variable tablet_returned;
        const auto done_wake_up = done_as.subscribe([&tablet_returned] () noexcept { tablet_returned.broadcast(); });
        auto fail = [&] (export_failure f) {
            failure = std::move(f);
            done_as.request_abort();
        };
        co_await coroutine::parallel_for_each(targets, [&] (const locator::tablet_replica& target) -> future<> {
            exponential_backoff_retry backoff(std::chrono::seconds(1), std::chrono::seconds(30));
            auto& shard = _shards.try_emplace(target, 1).first->second;
            while (!done_as.abort_requested()) {
                if (pending.empty() && in_flight == 0) {
                    done_as.request_abort();
                    break;
                }
                try {
                    if (pending.empty()) {
                        co_await tablet_returned.when([&] { return done_as.abort_requested() || !pending.empty(); });
                        continue;
                    }
                    if (!is_present(_es._gossiper, proxy.get_token_metadata_ptr()->get_topology(), target.host)) {
                        // The other shards convert the tablets in the meantime.
                        std::optional<lowres_clock::time_point> deadline;
                        if (_es.present_nodes(exp.dc).empty()) {
                            dc_absent_since = dc_absent_since.value_or(lowres_clock::now());
                            check_dc_absence(exp, *dc_absent_since, failure_timeout());
                            deadline = *dc_absent_since + failure_timeout();
                        } else {
                            dc_absent_since.reset();
                        }
                        co_await _es.wait_for_event(deadline, done_as);
                        continue;
                    }
                    dc_absent_since.reset();
                    // Another export can use the shard.
                    const auto slot = co_await get_units(shard, 1, done_as);
                    if (pending.empty()) {
                        continue;
                    }
                    auto tablet = pending.front();
                    pending.pop_front();
                    const int64_t last_token = dht::token::to_int64(tablet.last_token);
                    ++in_flight;
                    auto converted = co_await coroutine::as_future(ser::alternator_export_rpc_verbs::send_alternator_export_convert_tablet(
                            &_es._ms, target.host, done_as, _term, _key, target.shard, snapshot_name, int64_t(tablet.tablet_id),
                            dht::token::to_int64(tablet.first_token), last_token, racks));
                    --in_flight;
                    if (!converted.failed()) {
                        if (auto failed = converted.get()) {
                            throw export_failure(failed->code, failed->message);
                        }
                        failing_since.erase(last_token);
                        backoff.reset();
                        continue;
                    }
                    auto ep = converted.get_exception();
                    pending.push_back(std::move(tablet));
                    tablet_returned.signal();
                    done_as.check();
                    const auto now = lowres_clock::now();
                    const auto since = failing_since.try_emplace(last_token, now).first->second;
                    if (now - since >= failure_timeout()) {
                        throw export_failure("InternalError", fmt::format("The conversion of the tablet with the last token {} kept failing for {}: {}",
                                last_token, format_duration(failure_timeout()), ep));
                    }
                    elogger.warn("Export {}: the conversion of the tablet with the last token {} on node {} shard {} failed, another shard "
                            "converts it: {}", _id, last_token, target.host, target.shard, ep);
                } catch (const export_failure& e) {
                    // The first failure is the failure of the export.
                    if (!failure) {
                        fail(e);
                    }
                    break;
                } catch (...) {
                    if (done_as.abort_requested()) {
                        break;
                    }
                    throw;
                }
                // A free shard takes the tablet. This shard takes a tablet again after the delay.
                (co_await coroutine::as_future(backoff.retry(done_as))).ignore_ready_future();
            }
        });
        if (failure) {
            throw *failure;
        }
        as.check();
        if (!pending.empty()) {
            throw std::runtime_error(fmt::format("Export {}: {} tablets were not converted, and no shard of datacenter {} is left",
                    _id, pending.size(), exp.dc));
        }
    }

    // The finalization phase. The export completes, or it returns to the conversion if a tablet has no
    // data file.
    future<> finalize(const export_entry& exp, abort_source& as) {
        // No data file of a present node appears after the finalization lists data/: a node waits for a
        // conversion that completes its upload. A node that became absent during the completion can
        // still add a data file. A finalization that a former coordinator started continues.
        co_await stop_work(exp, false, as);
        const auto result = co_await run_step(exp, export_step::finalization, "The finalization", as);
        if (result.tablets_missing) {
            co_await update_in_progress("return to the conversion", [] (export_entry& e) {
                e.phase = sstring(export_phase::conversion);
                e.completed_at = std::nullopt;
            });
            co_return;
        }
        // With its manifests, the export is complete. The deletion of the backup is a cleanup after the
        // end: a failed deletion does not fail the export, and the conversion can use the backup until
        // the export completes.
        const bool keep_backup = co_await _es.keep_backup();
        const bool completed = co_await update_in_progress("completion", [&] (export_entry& e) {
            e.status = export_status::completed;
            e.item_count = result.item_count;
            e.billed_size_bytes = result.billed_size_bytes;
            e.export_manifest = result.manifest_key;
            if (!keep_backup) {
                e.phase = sstring(export_phase::cleanup);
            }
        });
        if (!completed) {
            co_return;
        }
        ++_es._stats.exports_completed;
        elogger.info("Export {}: completed, {} items in {} bytes", _id, result.item_count, result.billed_size_bytes);
        auto deleted = co_await coroutine::as_future(delete_export_files(_es._qp, _id));
        if (deleted.failed()) {
            elogger.warn("Export {}: cannot delete the rows of its data files, the cleanup deletes them later: {}", _id, deleted.get_exception());
            co_await update("cleanup of the rows of the data files", [] (export_entry& e) {
                if (!e.has_ended() || e.cleanup_pending()) {
                    return false;
                }
                e.phase = sstring(export_phase::cleanup);
                return true;
            });
        }
    }

    // Stops the work of the failed export `exp`, and returns the step that cleans it up. The cleanup of an
    // export that failed during its backup is partial, and runs again, while an object can still appear:
    // - An absent node can still upload its SSTables, until it is back or is no longer a member of the cluster.
    // - S3 can store an object after the node gave up the request. Nothing tells when S3 is done with it, so
    //   the last round comes cleanup_retry_period() after the uploads stopped.
    // A new coordinator does not know when the uploads stopped, so it waits for the whole period again.
    future<export_step> prepare_cleanup(const export_entry& exp) {
        // The end of the backup sets tablet_count.
        const bool backup_failed = !exp.tablet_count;
        const auto absent_uploaders = [&] {
            return backup_failed ? _es.absent_nodes(exp.dc) : std::vector<locator::host_id>();
        };
        _absent_uploaders = absent_uploaders();
        bool stopped = false;
        try {
            co_await stop_work(exp, true, _as);
            stopped = true;
        } catch (const export_failure& e) {
            elogger.warn("Export {}: the failure of the export continues: {}", _id, e.what());
        }
        // A node that became absent during the stop did not get it.
        std::ranges::copy(absent_uploaders(), std::back_inserter(_absent_uploaders));
        if (!stopped || !_absent_uploaders.empty()) {
            _uploads_stopped_at = std::nullopt;
            co_return export_step::partial_cleanup;
        }
        if (!backup_failed) {
            co_return export_step::cleanup;
        }
        const auto now = lowres_clock::now();
        if (!_uploads_stopped_at) {
            _uploads_stopped_at = now;
        }
        co_return now - *_uploads_stopped_at >= cleanup_retry_period() ? export_step::cleanup : export_step::partial_cleanup;
    }

    // The failure path: stops the work of the export, deletes the snapshot and the backup, and ends the
    // export as FAILED. If the cleanup did not complete, the export ends in the phase CLEANUP.
    future<> fail(const export_entry& exp) {
        if (exp.phase == export_phase::backup) {
            co_await wait_for_snapshot_requests(backup_tag(exp));
        }
        bool cleaned_up = false;
        bool round_failed = true;
        const auto step = co_await prepare_cleanup(exp);
        try {
            round_failed = (co_await run_step(exp, step, "The cleanup", _as)).cleanup_failed;
            cleaned_up = step == export_step::cleanup && !round_failed;
        } catch (const export_failure& e) {
            elogger.warn("Export {}: the failure of the export continues: {}", _id, e.what());
        }
        const bool failed = co_await update("failure", [&] (export_entry& e) {
            if (e.status != export_status::aborting) {
                return false;
            }
            e.status = export_status::failed;
            e.completed_at = db_clock::now();
            if (!cleaned_up) {
                e.phase = sstring(export_phase::cleanup);
            }
            return true;
        });
        if (failed) {
            ++_es._stats.exports_failed;
            elogger.warn("Export {}: failed: {}: {}", _id, exp.failure_code.value_or(""), exp.failure_message.value_or(""));
        }
        _failed_cleanups = round_failed ? 1 : 0;
    }

    // Waits until the next round of the cleanup: for the delay that follows a failed round, for the last round
    // of a failed backup, or until a node is back that the cleanup waits for: one of _absent_uploaders, or any
    // node of the request DC after all of them were absent.
    future<> wait_for_cleanup_round(const export_entry& exp) {
        auto next = lowres_clock::now();
        if (_failed_cleanups) {
            next += _failed_cleanups < quick_cleanup_rounds ? quick_cleanup_period() : cleanup_retry_period();
        } else if (_uploads_stopped_at) {
            next = *_uploads_stopped_at + cleanup_retry_period();
        } else if (!_absent_uploaders.empty()) {
            // The node can also leave the cluster.
            next += cleanup_retry_period();
        }
        bool was_absent = false;
        while (true) {
            const auto present = _es.present_nodes(exp.dc);
            if (present.empty()) {
                was_absent = true;
                co_await _es.wait_for_event(std::nullopt, _as);
            } else if (was_absent || std::ranges::find_first_of(present, _absent_uploaders) != present.end() || lowres_clock::now() >= next) {
                co_return;
            } else {
                co_await _es.wait_for_event(next, _as);
            }
        }
    }

    // One round of the cleanup of an ended export in the phase CLEANUP. When the cleanup completes, clears
    // the phase.
    future<> clean_up(const export_entry& exp) {
        co_await wait_for_cleanup_round(exp);
        bool done = false;
        bool round_failed = true;
        try {
            const auto step = exp.status == export_status::failed ? co_await prepare_cleanup(exp) : export_step::cleanup;
            round_failed = (co_await send_step(exp, step, _as)).cleanup_failed;
            done = step == export_step::cleanup && !round_failed;
        } catch (...) {
            if (_as.abort_requested()) {
                throw;
            }
            elogger.warn("Export {}: cannot run its cleanup: {}", _id, std::current_exception());
        }
        _failed_cleanups = round_failed ? _failed_cleanups + 1 : 0;
        if (round_failed) {
            elogger.warn("Export {}: its cleanup did not complete, it runs again later", _id);
        }
        if (!done) {
            co_return;
        }
        co_await update("end of the cleanup", [] (export_entry& e) {
            if (!e.cleanup_pending()) {
                return false;
            }
            e.phase = "";
            return true;
        });
        elogger.info("Export {}: completed its cleanup in S3", _id);
    }

    // Runs the current phase of the export `exp`, which is in progress, and moves the export to its next
    // phase. If the export fails, starts its failure path.
    future<> run_phase(const export_entry& exp) {
        abort_source as;
        const auto stop_sub = utils::chain_abort_source(as, _as);
        _phase_as = &as;
        const auto reset = defer([this] () noexcept { _phase_as = nullptr; });
        if (_phases_ended) {
            co_return;
        }
        std::optional<export_failure> failure;
        try {
            if (exp.phase == export_phase::backup) {
                co_await back_up(exp, as);
            } else if (exp.phase == export_phase::conversion) {
                co_await convert(exp, as);
                co_await update_in_progress("end of the conversion", [&] (export_entry& e) {
                    e.phase = sstring(export_phase::finalization);
                    e.completed_at = db_clock::now();
                });
            } else {
                co_await finalize(exp, as);
            }
        } catch (const export_failure& e) {
            failure = e;
        } catch (...) {
            // If the export started aborting, the next round reads it again.
            if (!_phases_ended || _as.abort_requested()) {
                throw;
            }
        }
        if (failure) {
            elogger.warn("Export {}: fails with {}: {}", _id, failure->code(), failure->what());
            co_await update_in_progress("start of the failure", [&] (export_entry& e) {
                e.status = export_status::aborting;
                e.failure_code = failure->code();
                e.failure_message = failure->what();
            });
        }
    }

public:
    export_run(export_service& es, raft::server& raft, raft::term_t term, export_key key,
            std::unordered_map<locator::tablet_replica, semaphore>& shards, abort_source& as)
        : _es(es)
        , _raft(raft)
        , _term(term)
        , _key(std::move(key))
        , _id(_key.id)
        , _shards(shards)
        , _stop_sub(utils::chain_abort_source(_as, as))
    {}

    // Tells the run the state of its export after a change of group0: nullptr if the export has no row.
    void on_change(const export_entry* exp) {
        if (!exp) {
            _as.request_abort();
        } else if (exp->status != export_status::in_progress) {
            _phases_ended = true;
            if (_phase_as) {
                _phase_as->request_abort();
            }
        }
    }

    // Returns when the export ended and its cleanup completed, or when the coordinator stops.
    future<> run() {
        exponential_backoff_retry backoff(std::chrono::seconds(1), std::chrono::seconds(30));
        while (!_as.abort_requested()) {
            std::exception_ptr ep;
            try {
                const auto exp = co_await _es.get_export(_key.table_name, _id);
                if (!exp) {
                    co_return;
                }
                if (exp->status == export_status::aborting) {
                    co_await fail(*exp);
                } else if (exp->cleanup_pending()) {
                    co_await clean_up(*exp);
                } else if (exp->has_ended()) {
                    co_return;
                } else {
                    co_await run_phase(*exp);
                }
                backoff.reset();
                continue;
            } catch (...) {
                ep = std::current_exception();
            }
            if (_as.abort_requested()) {
                elogger.debug("Export {}: the coordinator stops: {}", _id, ep);
                break;
            }
            elogger.warn("Export {}: the coordination failed, it continues in {}: {}", _id, backoff.sleep_time(), ep);
            (co_await coroutine::as_future(backoff.retry(_as))).ignore_ready_future();
        }
    }
};

// The coordinator of all exports, on the group0 leader. Runs on shard 0.
class export_coordinator {
    export_service& _es;
    raft::server& _raft;
    const raft::term_t _term;
    abort_source& _as;
    std::unordered_map<locator::tablet_replica, semaphore> _shards;
    std::unordered_map<export_id, export_run> _runs;
    gate _gate;

    // Starts a run for each export that needs one, and tells the runs the new state of their exports.
    future<> update_runs() {
        // The runs whose export has no row stay in `gone`.
        auto gone = _runs | std::views::keys | std::ranges::to<std::unordered_set>();
        std::vector<export_key> to_start;
        co_await _es.for_each_export([&] (export_entry exp) {
            gone.erase(exp.id);
            if (const auto it = _runs.find(exp.id); it != _runs.end()) {
                it->second.on_change(&exp);
            } else if (exp.is_active() || exp.cleanup_pending()) {
                elogger.info("Export {}: this node coordinates the export, {} {}", exp.id, exp.status, exp.phase);
                to_start.push_back(exp.key());
            }
            return stop_iteration::no;
        });
        for (const auto& id : gone) {
            if (const auto it = _runs.find(id); it != _runs.end()) {
                it->second.on_change(nullptr);
            }
        }
        // Tests write rows that the coordinator must not run.
        if (utils::get_local_injector().enter("alternator_export_start_no_run")) {
            co_return;
        }
        for (const auto& key : to_start) {
            auto& run = _runs.try_emplace(key.id, _es, _raft, _term, key, _shards, _as).first->second;
            (void)run.run().finally([this, id = key.id, holder = _gate.hold()] {
                _runs.erase(id);
            });
        }
    }

public:
    export_coordinator(export_service& es, raft::server& raft, raft::term_t term, abort_source& as)
        : _es(es)
        , _raft(raft)
        , _term(term)
        , _as(as)
    {}

    future<> run() {
        auto& hooks = _es._topology_state_machine.alternator_exports;
        const auto wake_up = _as.subscribe([&hooks] () noexcept { hooks.event.broadcast(); });
        while (!_as.abort_requested()) {
            const auto seen = hooks.version;
            auto updated = co_await coroutine::as_future(update_runs());
            if (updated.failed()) {
                elogger.warn("Cannot read the exports, the coordinator reads them again: {}", updated.get_exception());
                (co_await coroutine::as_future(sleep_abortable(std::chrono::seconds(1), _as))).ignore_ready_future();
                continue;
            }
            co_await hooks.event.when([&] { return _as.abort_requested() || hooks.version != seen; });
        }
        co_await _gate.close();
    }
};

future<> export_service::coordinate(raft::server& raft, raft::term_t term, abort_source& leader_as) {
    const auto holder = _gate.try_hold();
    if (!holder) {
        co_return;
    }
    abort_source as;
    const auto leader_sub = utils::chain_abort_source(as, leader_as);
    const auto stop_sub = utils::chain_abort_source(as, _as);
    elogger.info("This node coordinates the exports to S3, in the Raft term {}", term);
    co_await export_coordinator(*this, raft, term, as).run();
    elogger.info("This node no longer coordinates the exports to S3");
}

future<> export_service::clear_ended_snapshots() {
    co_await coroutine::switch_to(_proxy.local().local_db().get_export_import_scheduling_group());
    auto& hooks = _topology_state_machine.alternator_exports;
    const auto wake_up = _as.subscribe([&hooks] () noexcept { hooks.event.broadcast(); });
    const auto dc = _proxy.local().get_token_metadata_ptr()->get_topology().get_datacenter();
    // The ended exports whose snapshot is deleted, while their rows exist.
    std::unordered_set<export_id> cleared;
    while (!_as.abort_requested()) {
        const auto seen = hooks.version;
        bool failed = false;
        try {
            std::unordered_set<export_id> ended;
            std::vector<export_key> to_clear;
            co_await for_each_export([&] (export_entry exp) {
                // Only the nodes of the request DC took the snapshot. A table on object storage has no local snapshot.
                if (exp.has_ended() && exp.dc == dc && !is_backup_in_place(exp)) {
                    ended.insert(exp.id);
                    if (!cleared.contains(exp.id)) {
                        to_clear.push_back(exp.key());
                    }
                }
                return stop_iteration::no;
            });
            for (const auto& key : to_clear) {
                auto done = co_await coroutine::as_future(clear_snapshot(key));
                if (!done.failed()) {
                    cleared.insert(key.id);
                    continue;
                }
                // The next round tries this snapshot again. The other snapshots do not wait for it.
                failed = true;
                auto ep = done.get_exception();
                _as.check();
                elogger.warn("Export {}: cannot delete its snapshot on this node, it tries again later: {}", key.id, ep);
            }
            std::erase_if(cleared, [&] (const export_id& id) { return !ended.contains(id); });
        } catch (...) {
            failed = true;
            if (!_as.abort_requested()) {
                elogger.warn("Cannot delete the snapshots of the ended exports on this node, it tries again later: {}", std::current_exception());
            }
        }
        if (failed) {
            try {
                co_await hooks.event.when(quick_cleanup_period(), [&] { return _as.abort_requested() || hooks.version != seen; });
            } catch (const condition_variable_timed_out&) {
            }
        } else {
            co_await hooks.event.when([&] { return _as.abort_requested() || hooks.version != seen; });
        }
    }
}

} // namespace alternator
