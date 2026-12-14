/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "alternator/export_service.hh"
#include "alternator/export_types.hh"

#include <charconv>
#include <deque>
#include <unordered_set>

#include <fmt/chrono.h>
#include <fmt/ranges.h>
#include <seastar/core/coroutine.hh>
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
#include "locator/tablets.hh"
#include "message/messaging_service.hh"
#include "mutation/canonical_mutation.hh"
#include "mutation/mutation_compactor.hh"
#include "readers/combined.hh"
#include "replica/database.hh"
#include "service/raft/group0_state_machine.hh"
#include "service/raft/raft_group0_client.hh"
#include "service/migration_manager.hh"
#include "service/storage_proxy.hh"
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
#include "utils/exceptions.hh"
#include "utils/memory_data_sink.hh"
#include "utils/div_ceil.hh"
#include "utils/hashers.hh"
#include "utils/lister.hh"
#include "utils/log.hh"
#include "utils/rjson.hh"
#include "utils/s3/aws_error.hh"
#include "utils/s3/client.hh"
#include "utils/UUID_gen.hh"

namespace alternator {

static logging::logger elogger("alternator-export-service");

using export_entry = db::system_keyspace::alternator_export_entry;
using export_status = db::system_keyspace::alternator_export_status;
using export_phase = db::system_keyspace::alternator_export_phase;

// The variant bits of a UUID, in its least significant half.
static constexpr uint64_t uuid_variant_bits = uint64_t(1) << 63;

// 32 random bits.
static uint32_t random_bits() {
    return uint32_t(utils::make_random_uuid().get_least_significant_bits());
}

utils::UUID make_export_id(db_clock::time_point accepted_at) {
    auto millis = std::chrono::duration_cast<std::chrono::milliseconds>(accepted_at.time_since_epoch());
    return utils::UUID_gen::get_time_UUID(millis, int64_t(uuid_variant_bits | random_bits()));
}

sstring export_id_to_string(utils::UUID export_id) {
    auto millis = utils::UUID_gen::unix_timestamp(export_id).count();
    return fmt::format("{:014d}-{:08x}", millis, uint32_t(export_id.get_least_significant_bits()));
}

std::optional<utils::UUID> export_id_from_string(std::string_view export_id) {
    static constexpr size_t digit_count = 14;
    static constexpr size_t hex_digit_count = 8;
    if (export_id.size() != digit_count + 1 + hex_digit_count || export_id[digit_count] != '-') {
        return std::nullopt;
    }
    auto is_digit = [] (char c) { return c >= '0' && c <= '9'; };
    auto is_hex_digit = [] (char c) { return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'); };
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
    return utils::UUID_gen::get_time_UUID(std::chrono::milliseconds(millis), int64_t(uuid_variant_bits | random));
}

sstring export_s3_key_prefix(std::string_view s3_prefix, utils::UUID export_id) {
    // Do not add a second '/' if the prefix ends with one.
    return s3_prefix.empty() || s3_prefix.ends_with('/')
            ? fmt::format("{}AWSDynamoDB/{}/", s3_prefix, export_id_to_string(export_id))
            : fmt::format("{}/AWSDynamoDB/{}/", s3_prefix, export_id_to_string(export_id));
}

sstring export_backup_prefix(std::string_view backup_prefix, utils::UUID export_id) {
    while (backup_prefix.ends_with('/')) {
        backup_prefix.remove_suffix(1);
    }
    return backup_prefix.empty() ? export_id_to_string(export_id) : sstring(fmt::format("{}/{}", backup_prefix, export_id_to_string(export_id)));
}

// The failure rules of an export. Tests make them shorter with error injection.
//
// If a node that an export needs is absent for this long, or a step of the export keeps failing for
// this long, the export fails.
static std::chrono::seconds failure_timeout() {
    if (auto s = utils::get_local_injector().inject_parameter<uint32_t>("alternator_export_failure_timeout_seconds")) {
        return std::chrono::seconds(*s);
    }
    return std::chrono::minutes(15);
}
// How often the coordinator checks whether an absent node is back, and how often the watchdog
// checks the coordinators.
static std::chrono::seconds check_period() {
    if (auto s = utils::get_local_injector().inject_parameter<uint32_t>("alternator_export_check_period_seconds")) {
        return std::chrono::seconds(*s);
    }
    return std::chrono::seconds(30);
}
// How long a ClientToken refers to its export after the export ends. DynamoDB counts its 8 hours from
// the first request.
static constexpr auto client_token_retention_after_end = std::chrono::hours(8);
// How long a ClientToken refers to its export while the export runs: until the export row expires.
static constexpr auto client_token_retention_while_running = std::chrono::days(90);

// An error of an export that a retry cannot correct. It fails the export, with a DynamoDB
// FailureCode.
class export_failure : public std::runtime_error {
    sstring _code;
public:
    export_failure(sstring code, const sstring& message) : std::runtime_error(message), _code(std::move(code)) {}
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
    try {
        std::rethrow_exception(ep);
    } catch (const storage_io_error& e) {
        // As DynamoDB does for S3NoSuchBucket and S3AccessDenied, the code is "S3" and the error code
        // of S3. Only NoSuchBucket names a missing bucket. A missing object, such as an SSTable of the
        // backup, gets NoSuchKey, or HTTP 404 without a type for a HEAD request, which has no body.
        if (e.code().value() == ENOENT) {
            auto cause = e.cause();
            const auto* s3_error = cause ? try_catch<aws::aws_exception>(cause) : nullptr;
            if (s3_error && s3_error->error().get_error_type() == aws::aws_error_type::NO_SUCH_BUCKET) {
                return std::make_exception_ptr(export_failure("S3NoSuchBucket",
                        fmt::format("The specified bucket does not exist: {}", e.what())));
            }
            return std::make_exception_ptr(export_failure("S3NoSuchKey",
                    fmt::format("An object that the export reads does not exist: {}", e.what())));
        }
        if (e.code().value() == EACCES) {
            return std::make_exception_ptr(export_failure("S3AccessDenied",
                    fmt::format("Access to the bucket was denied: {}", e.what())));
        }
    } catch (const std::nested_exception& e) {
        // A multipart upload with no uploaded part nests the error of a part in its own error.
        if (auto inner = e.nested_ptr()) {
            if (auto nested = classify_s3_error(std::move(inner)); try_catch<export_failure>(nested)) {
                return nested;
            }
        }
    } catch (...) {
    }
    return ep;
}

// The target of an export, from its stored request.
struct export_target {
    sstring table_arn;
    sstring bucket;
    // Empty if the request had no S3Prefix.
    sstring prefix;
    // The ExportFormat of the request: DYNAMODB_JSON or ION.
    sstring format;
};

static export_target get_export_target(const export_entry& exp) {
    // The request was validated when it was accepted.
    auto request = rjson::parse(exp.request);
    const rjson::value* prefix = rjson::find(request, "S3Prefix");
    const rjson::value* format = rjson::find(request, "ExportFormat");
    return export_target{
        .table_arn = sstring(rjson::to_string_view(rjson::get(request, "TableArn"))),
        .bucket = sstring(rjson::to_string_view(rjson::get(request, "S3Bucket"))),
        .prefix = prefix ? sstring(rjson::to_string_view(*prefix)) : sstring(),
        .format = format ? sstring(rjson::to_string_view(*format)) : sstring("DYNAMODB_JSON"),
    };
}

// The keyspace and the table of an export. The table may no longer exist, so they are read from
// the TableArn of the request.
static std::pair<sstring, sstring> get_export_table_names(const export_entry& exp) {
    // parse_arn() returns views of the ARN, so the ARN must outlive them.
    const auto target = get_export_target(exp);
    const auto parts = parse_arn(target.table_arn, "TableArn", "table", "");
    return {sstring(parts.keyspace_name), sstring(parts.table_name)};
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
static export_s3_client get_s3_client(replica::database& db) {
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
    return export_id_to_string(exp.export_id);
}
static bool is_backup_in_place(const export_entry& exp) {
    return !exp.backup_endpoint.empty();
}
static db::snapshot_dc_location backup_location(const export_entry& exp, const sstring& endpoint) {
    return db::snapshot_dc_location{
        .endpoint = is_backup_in_place(exp) ? exp.backup_endpoint : endpoint,
        .bucket = exp.backup_bucket,
        .prefix = is_backup_in_place(exp) ? exp.backup_prefix : export_backup_prefix(exp.backup_prefix, exp.export_id),
    };
}

// Deletes the objects under `prefix` in `bucket` for which `keep` returns false. Returns how many
// it deleted. A listing page and a DeleteObjects request each take up to 1000 keys.
static future<size_t> delete_objects_with_prefix(shared_ptr<s3::client> client, const sstring& bucket, const sstring& prefix,
        std::function<bool(std::string_view key)> keep, abort_source& as) {
    constexpr size_t keys_per_batch = 1000;
    size_t deleted = 0;
    std::vector<sstring> keys;
    co_await with_closeable(abstract_lister::make<s3::client::bucket_lister>(client, bucket, prefix, keys_per_batch),
            coroutine::lambda([&] (abstract_lister& lister) -> future<> {
        while (auto entry = co_await lister.get()) {
            if (auto key = prefix + entry->name; !keep || !keep(key)) {
                keys.push_back(std::move(key));
            }
            if (keys.size() == keys_per_batch) {
                co_await client->delete_objects(bucket, keys, &as);
                deleted += std::exchange(keys, {}).size();
            }
        }
    }));
    if (!keys.empty()) {
        co_await client->delete_objects(bucket, keys, &as);
        deleted += keys.size();
    }
    co_return deleted;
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
    }
    auto md5_content = base64_encode(hasher.finalize());
    co_await client.put_object(s3_object_name(bucket, json_key), std::move(content), s3::object_metadata{}, &as);
    co_await client.put_object(s3_object_name(bucket, md5_key), temporary_buffer<char>(md5_content.data(), md5_content.size()), s3::object_metadata{}, &as);
    co_return json_key;
}

// The manifests give times in ISO 8601 UTC with milliseconds, e.g. "2020-11-04T07:28:34.028Z".
static sstring format_manifest_time(db_clock::time_point tp) {
    auto millis = tp.time_since_epoch().count() % 1000;
    return fmt::format("{:%FT%T}.{:03}Z", fmt::gmtime(db_clock::to_time_t(tp)), millis);
}

// A row of system_distributed.alternator_export_files: the data file of a tablet. The rows are written
// and read at QUORUM, or at ONE in a cluster of one node, see db::effective_cl().
struct export_file_row {
    // The tablet of the snapshot, by its last token.
    int64_t last_token;
    export_data_file file;
};

// The rows expire if nothing deletes them, for example when the coordinator stops after the command
// that ends the export.
static constexpr auto export_file_row_ttl = std::chrono::days(90);

static future<> insert_export_file(cql3::query_processor& qp, utils::UUID export_id,
        const export_file_row& row) {
    using sdks = db::system_distributed_keyspace;
    static const sstring query = format("INSERT INTO {}.{} (export_id, last_token, data_file_key, etag, item_count, md5, size_bytes) "
            "VALUES (?, ?, ?, ?, ?, ?, ?) USING TTL {}", sdks::NAME, sdks::ALTERNATOR_EXPORT_FILES,
            std::chrono::duration_cast<std::chrono::seconds>(export_file_row_ttl).count());
    co_await qp.execute_internal(query, db::effective_cl(qp, db::consistency_level::QUORUM), {export_id, row.last_token, row.file.data_file_key, row.file.etag,
            row.file.item_count, row.file.md5, row.file.size_bytes}, cql3::query_processor::cache_internal::yes).discard_result();
}

static future<utils::chunked_vector<export_file_row>> get_export_files(cql3::query_processor& qp, utils::UUID export_id) {
    using sdks = db::system_distributed_keyspace;
    static const sstring query = format("SELECT * FROM {}.{} WHERE export_id = ?", sdks::NAME, sdks::ALTERNATOR_EXPORT_FILES);
    utils::chunked_vector<export_file_row> rows;
    co_await qp.query_internal(query, db::effective_cl(qp, db::consistency_level::QUORUM), {export_id}, 1000, [&rows] (const cql3::untyped_result_set_row& row) {
        if (row.has("etag") && row.has("md5") && row.has("item_count") && row.has("size_bytes")) {
            rows.push_back(export_file_row{
                .last_token = row.get_as<int64_t>("last_token"),
                .file = export_data_file{
                    .data_file_key = row.get_as<sstring>("data_file_key"),
                    .etag = row.get_as<sstring>("etag"),
                    .md5 = row.get_as<sstring>("md5"),
                    .item_count = row.get_as<int64_t>("item_count"),
                    .size_bytes = row.get_as<int64_t>("size_bytes"),
                },
            });
        }
        return make_ready_future<stop_iteration>(stop_iteration::no);
    });
    co_return rows;
}

// The tablets, by their last token, that have a data file.
static future<std::unordered_set<int64_t>> get_converted_tablets(cql3::query_processor& qp, utils::UUID export_id) {
    using sdks = db::system_distributed_keyspace;
    static const sstring query = format("SELECT last_token FROM {}.{} WHERE export_id = ?", sdks::NAME, sdks::ALTERNATOR_EXPORT_FILES);
    std::unordered_set<int64_t> tokens;
    co_await qp.query_internal(query, db::effective_cl(qp, db::consistency_level::QUORUM), {export_id}, 1000, [&tokens] (const cql3::untyped_result_set_row& row) {
        tokens.insert(row.get_as<int64_t>("last_token"));
        return make_ready_future<stop_iteration>(stop_iteration::no);
    });
    co_return tokens;
}

// Deletes the row of one data file.
static future<> delete_export_file(cql3::query_processor& qp, utils::UUID export_id, int64_t last_token, const sstring& data_file_key) {
    using sdks = db::system_distributed_keyspace;
    static const sstring query = format("DELETE FROM {}.{} WHERE export_id = ? AND last_token = ? AND data_file_key = ?",
            sdks::NAME, sdks::ALTERNATOR_EXPORT_FILES);
    co_await qp.execute_internal(query, db::effective_cl(qp, db::consistency_level::QUORUM), {export_id, last_token, data_file_key},
            cql3::query_processor::cache_internal::yes).discard_result();
}

static future<> delete_export_files(cql3::query_processor& qp, utils::UUID export_id) {
    using sdks = db::system_distributed_keyspace;
    static const sstring query = format("DELETE FROM {}.{} WHERE export_id = ?", sdks::NAME, sdks::ALTERNATOR_EXPORT_FILES);
    co_await qp.execute_internal(query, db::effective_cl(qp, db::consistency_level::QUORUM), {export_id}, cql3::query_processor::cache_internal::yes).discard_result();
}

// Runs `make_mutations` under a group0 guard, and applies the mutations that it returns as one group0
// command. Under the guard, the local group0 state is up to date, so the check of the state and the
// change are atomic. Retries on a concurrent change of group0. Returns false if `make_mutations`
// returned nothing, and applies nothing then. Runs on shard 0.
template <typename Func>
static future<bool> group0_update(service::raft_group0_client& client, abort_source& as, std::string_view description, Func make_mutations) {
    while (true) {
        auto guard = co_await client.start_operation(as, service::raft_timeout{});
        std::optional<utils::chunked_vector<canonical_mutation>> mutations = co_await make_mutations(guard.write_timestamp());
        if (!mutations) {
            co_return false;
        }
        auto cmd = client.prepare_command(service::write_mutations{std::move(*mutations)}, guard, description);
        try {
            co_await client.add_entry(std::move(cmd), std::move(guard), as);
            co_return true;
        } catch (const service::group0_concurrent_modification&) {
            elogger.debug("{}: concurrent modification of group0, retrying", description);
        }
    }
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

public:
    item_writer(const schema& s, export_pipeline_interface& pipeline, int64_t& item_count, abort_source& as)
        : _schema(s), _pipeline(pipeline), _item_count(item_count), _as(as), _key_attributes(rjson::empty_object())
        , _attrs_column_id(s.get_column_definition(to_bytes(executor::ATTRS_COLUMN_NAME))->id)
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

// Writes the items of the merged content of `sstables` in `range` to `pipeline`. Counts them in
// `item_count`.
static future<> write_items(schema_ptr schema, reader_permit permit, const std::vector<sstables::shared_sstable>& sstables,
        const dht::partition_range& range, gc_clock::time_point query_time, export_pipeline_interface& pipeline, int64_t& item_count,
        abort_source& as, scheduling_group sg) {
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
        reader.consume_in_thread(compact_for_query<item_writer>(*schema, query_time, schema->full_slice(), query::max_rows,
                query::max_partitions, tombstone_gc_state::no_gc(), item_writer(*schema, pipeline, item_count, as)));
    });
}

// S3 accepts at most 10,000 parts in one upload. The part size keeps the data file of the tablet
// below 9,000 parts. It assumes that a data file, gzip-compressed JSON or Ion, is at most twice as
// large as the uncompressed SSTables of the tablet. Ion text is usually shorter than JSON, because it
// has no objects that name the type of each value. Some parts of Ion are longer: the version marker of
// each line, the annotation of each set, and the escape of DEL or of a C1 control character. These are
// few repeated forms, which gzip compresses well.
static size_t data_file_part_size(uint64_t sstables_size) {
    constexpr uint64_t max_parts = 9000;
    // The upload sink clamps the part size to the limits of S3.
    return div_ceil(2 * sstables_size, max_parts);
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
        if (!task_id.uuid().is_timestamp() || !co_await _es._sys_ks.local().get_alternator_export(task_id.uuid())) {
            co_return std::nullopt;
        }
        co_return tasks::virtual_task_hint{};
    }
    virtual future<tasks::is_abortable> is_abortable(tasks::virtual_task_hint) const override {
        return make_ready_future<tasks::is_abortable>(tasks::is_abortable::yes);
    }
    virtual future<std::optional<tasks::task_status>> get_status(tasks::task_id id, tasks::virtual_task_hint) override {
        auto exp = co_await _es._sys_ks.local().get_alternator_export(id.uuid());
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
            .is_abortable = tasks::is_abortable(exp->export_status == export_status::in_progress),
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
        while (true) {
            auto exp = co_await _es._sys_ks.local().get_alternator_export(id.uuid());
            if (!exp) {
                co_return std::nullopt;
            }
            if (exp->has_ended()) {
                co_return co_await get_status(id, hint);
            }
            co_await sleep_abortable(std::chrono::seconds(1), _es._as);
        }
    }
    // A failure of the abort, for example of its group0 change, reaches the caller.
    virtual future<> abort(tasks::task_id id, tasks::virtual_task_hint) noexcept override {
        return _es.abort(id.uuid());
    }
    virtual future<std::vector<tasks::task_stats>> get_stats() override {
        auto exports = co_await _es._sys_ks.local().get_alternator_exports();
        auto oldest = db_clock::now() - get_task_manager().get_user_task_ttl();
        std::vector<tasks::task_stats> ret;
        for (const auto& exp : exports) {
            if (!exp.completed_at || *exp.completed_at >= oldest) {
                ret.push_back(make_stats(exp));
            }
            co_await coroutine::maybe_yield();
        }
        co_return ret;
    }
private:
    static tasks::task_manager::task_state get_state(const export_entry& exp) {
        if (exp.export_status == export_status::completed) {
            return tasks::task_manager::task_state::done;
        }
        if (exp.export_status == export_status::failed) {
            return tasks::task_manager::task_state::failed;
        }
        return tasks::task_manager::task_state::running;
    }
    tasks::task_stats make_stats(const export_entry& exp) const {
        auto [ks, table] = get_export_table_names(exp);
        return tasks::task_stats{
            .task_id = tasks::task_id{exp.export_id},
            .type = "alternator_export",
            .kind = tasks::task_kind::cluster,
            .scope = "table",
            .state = get_state(exp),
            .sequence_number = 0,
            .keyspace = ks,
            .table = table,
            .entity = exp.export_arn,
            .shard = 0,
            .start_time = exp.accepted_at,
            .end_time = exp.completed_at.value_or(db_clock::time_point{}),
        };
    }
    // The tablets of the snapshot that have a data file, of all tablets of the snapshot.
    future<tasks::task_manager::task::progress> get_progress(const export_entry& exp) const {
        if (exp.export_status == export_status::completed) {
            co_return tasks::task_manager::task::progress{.completed = 1, .total = 1};
        }
        if (!exp.tablet_count) {
            co_return tasks::task_manager::task::progress{};
        }
        auto converted = co_await get_converted_tablets(_es._sys_ks.local().query_processor(), exp.export_id);
        co_return tasks::task_manager::task::progress{.completed = double(converted.size()), .total = double(*exp.tablet_count)};
    }
};

export_service::export_service(sharded<service::storage_proxy>& proxy, sharded<db::system_keyspace>& sys_ks, sharded<db::snapshot_ctl>& snap_ctl,
        sharded<db::cluster_config_manager>& cluster_config, netw::messaging_service& ms, gms::gossiper& gossiper,
        service::raft_group0_client& group0_client, sharded<service::migration_manager>& mm, tasks::task_manager& tm)
    : _proxy(proxy)
    , _sys_ks(sys_ks)
    , _snap_ctl(snap_ctl)
    , _cluster_config(cluster_config)
    , _ms(ms)
    , _gossiper(gossiper)
    , _group0_client(group0_client)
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
        sm::make_counter("export_items", _stats.items_exported,
                sm::description("The number of items that this shard wrote to the data files of Alternator exports to S3")),
        sm::make_counter("export_bytes", _stats.bytes_exported,
                sm::description("The size of the data files of Alternator exports to S3 that this shard uploaded, in bytes")),
        sm::make_gauge("export_conversions_running", [this] { return _conversions.size(); },
                sm::description("The number of conversions of tablets of Alternator exports to S3 that run on this shard")),
        sm::make_counter("exports_started", _stats.exports_started,
                sm::description("The number of Alternator exports to S3 that this node accepted")),
        sm::make_counter("exports_completed", _stats.exports_completed,
                sm::description("The number of Alternator exports to S3 that this node coordinated to completion")),
        sm::make_counter("exports_failed", _stats.exports_failed,
                sm::description("The number of Alternator exports to S3 that ended FAILED on this node: a request that S3 refused, or an export that this node coordinated")),
    });
}

export_service::~export_service() = default;

future<> export_service::start() {
    _tm.register_module(_task_module->get_name(), _task_module);
    ser::alternator_export_rpc_verbs::register_alternator_export_convert_tablet(&_ms, [this] (utils::UUID export_id, int32_t generation,
            uint32_t shard, sstring snapshot_name, int64_t tablet_id, int64_t first_token, int64_t last_token, std::vector<sstring> racks) {
        return container().invoke_on(shard % this_smp_shard_count(), [=] (export_service& es) {
            return es.convert_tablet(export_id, generation, snapshot_name, tablet_id, first_token, last_token, racks);
        });
    });
    ser::alternator_export_rpc_verbs::register_alternator_export_stop_conversions(&_ms, [this] (utils::UUID export_id, int32_t generation) {
        return container().invoke_on_all([=] (export_service& es) {
            return es.stop_conversions(export_id, generation);
        });
    });
    ser::alternator_export_rpc_verbs::register_alternator_export_clear_snapshot(&_ms, [this] (sstring ks, sstring tag) {
        return clear_snapshot(std::move(ks), std::move(tag));
    });
    if (this_shard_id() == 0) {
        _task_module->make_virtual_task<export_virtual_task>(*this);
        _main_loop = main_loop();
    }
    return make_ready_future<>();
}

future<> export_service::stop() {
    _as.request_abort();
    _wakeup.broken();
    for (auto& c : _conversions) {
        c.as.request_abort();
    }
    // unregister() waits for the running handlers, and a conversion ends only after its abort.
    co_await ser::alternator_export_rpc_verbs::unregister(&_ms);
    co_await std::exchange(_main_loop, make_ready_future<>());
    co_await _gate.close();
    co_await _task_module->stop();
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

// An export reads alternator_export_keep_backup when it ends: it can run for hours, and an operator
// can change the option meanwhile.
future<bool> export_service::keep_backup() {
    using namespace db::cluster_config_registry;
    auto& cc = _cluster_config.local();
    co_await cc.refresh();
    co_return cc.resolve_boolean_config(*find(option_name::alternator_export_keep_backup), {});
}

future<export_service::accept_result> export_service::accept(export_entry entry) {
    if (this_shard_id() != 0) {
        // group0 commands run on shard 0.
        co_return co_await container().invoke_on(0, [entry = std::move(entry)] (export_service& es) mutable {
            return es.accept(std::move(entry));
        });
    }
    auto holder = _gate.hold();
    std::optional<accept_result> earlier;
    using namespace db::cluster_config_registry;
    // The limit as this node stores it, as in get_backup_config().
    co_await _cluster_config.local().refresh();
    const int64_t max_exports = _cluster_config.local().resolve_integer_config(*find(option_name::alternator_max_concurrent_exports), {});
    co_await group0_update(_group0_client, _as, fmt::format("start Alternator export {}", entry.export_id),
            [&] (api::timestamp_type ts) -> future<std::optional<utils::chunked_vector<canonical_mutation>>> {
        auto& sys_ks = _sys_ks.local();
        if (auto token = co_await sys_ks.get_alternator_export_client_token(entry.client_token)) {
            earlier = accept_result{.export_id = token->export_id, .request = token->request, .created = false};
            co_return std::nullopt;
        }
        db_clock::time_point token_expiry = db_clock::now() + client_token_retention_after_end;
        if (entry.export_status == export_status::in_progress) {
            int64_t in_progress = 0;
            for (const auto& e : co_await sys_ks.get_alternator_exports()) {
                in_progress += e.is_active();
            }
            if (in_progress >= max_exports) {
                throw limit_exceeded(fmt::format("There are already {} exports in progress, and the limit "
                        "(alternator_max_concurrent_exports) is {}", in_progress, max_exports));
            }
            token_expiry = entry.accepted_at + client_token_retention_while_running;
        }
        // An export id has 32 random bits, so two requests in one millisecond can get the same id.
        if (co_await sys_ks.get_alternator_export(entry.export_id)) {
            throw std::runtime_error(fmt::format("Export id {} is in use. Send the request again", entry.export_id));
        }
        utils::chunked_vector<canonical_mutation> mutations;
        mutations.emplace_back(co_await sys_ks.make_alternator_export_mutation(entry, ts));
        mutations.emplace_back(co_await sys_ks.make_alternator_export_client_token_mutation(entry, token_expiry, ts));
        co_return mutations;
    });
    if (earlier) {
        co_return std::move(*earlier);
    }
    if (entry.export_status == export_status::in_progress) {
        ++_stats.exports_started;
    } else {
        ++_stats.exports_failed;
    }
    // The main loop starts the coordinator of the export on this node.
    _wakeup.broadcast();
    co_return accept_result{.export_id = entry.export_id, .request = entry.request, .created = true};
}

future<> export_service::abort(utils::UUID export_id) {
    if (this_shard_id() != 0) {
        co_return co_await container().invoke_on(0, [export_id] (export_service& es) {
            return es.abort(export_id);
        });
    }
    auto holder = _gate.hold();
    bool ended = false;
    bool aborted = co_await update_export(export_id, fmt::format("abort Alternator export {}", export_id), [&ended] (export_entry& e) {
        if (e.export_status != export_status::in_progress) {
            ended = e.has_ended();
            return false;
        }
        e.export_status = sstring(export_status::aborting);
        e.failure_code = "ExportAborted";
        e.failure_message = "An operator aborted the export through the task manager";
        return true;
    });
    if (ended) {
        throw tasks::task_not_abortable(tasks::task_id{export_id});
    }
    if (aborted) {
        elogger.info("Export {}: aborted through the task manager", export_id);
    }
}

future<bool> export_service::update_export(utils::UUID id, std::string description, noncopyable_function<bool(export_entry&)> change) {
    co_return co_await group0_update(_group0_client, _as, std::move(description),
            [&] (api::timestamp_type ts) -> future<std::optional<utils::chunked_vector<canonical_mutation>>> {
        auto e = co_await _sys_ks.local().get_alternator_export(id);
        if (!e || !change(*e)) {
            co_return std::nullopt;
        }
        utils::chunked_vector<canonical_mutation> mutations;
        mutations.emplace_back(co_await _sys_ks.local().make_alternator_export_mutation(*e, ts));
        co_return mutations;
    });
}

future<std::optional<export_service::failure>> export_service::check_locations(const export_entry& entry) {
    auto& db = _proxy.local().local_db();
    std::exception_ptr ep;
    try {
        auto s3 = get_s3_client(db);
        auto target = get_export_target(entry);
        std::vector<std::pair<sstring, sstring>> locations{{target.bucket, export_s3_key_prefix(target.prefix, entry.export_id)}};
        // A backup in place writes only to the storage of the table.
        if (!is_backup_in_place(entry)) {
            locations.emplace_back(entry.backup_bucket, export_backup_prefix(entry.backup_prefix, entry.export_id) + "/");
        }
        for (const auto& [bucket, prefix] : locations) {
            co_await with_closeable(abstract_lister::make<s3::client::bucket_lister>(s3.client, bucket, prefix, 1),
                    [] (abstract_lister& lister) { return lister.get().discard_result(); });
            const auto probe = s3_object_name(bucket, prefix + "_probe");
            co_await s3.client->put_object(probe, temporary_buffer<char>(), s3::object_metadata{}, &_as);
            co_await s3.client->delete_object(probe, &_as);
        }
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

future<> export_service::write_started(const export_entry& entry) {
    try {
        auto s3 = get_s3_client(_proxy.local().local_db());
        auto target = get_export_target(entry);
        co_await s3.client->put_object(s3_object_name(target.bucket, export_s3_key_prefix(target.prefix, entry.export_id) + "_started"),
                temporary_buffer<char>(), s3::object_metadata{}, &_as);
    } catch (...) {
        elogger.warn("Export {}: cannot write _started, the finalization writes it: {}", entry.export_id, std::current_exception());
    }
}

future<export_conversion_result> export_service::convert_tablet(utils::UUID export_id, int32_t generation, sstring snapshot_name,
        int64_t tablet_id, int64_t first_token, int64_t last_token, std::vector<sstring> racks) {
    auto holder = _gate.hold();
    auto& db = _proxy.local().local_db();
    co_await coroutine::switch_to(db.get_export_import_scheduling_group());

    // A conversion with a newer generation shows that an older coordinator was replaced. Stop the
    // conversions that it started on this shard.
    for (auto& c : _conversions) {
        if (c.export_id == export_id && c.generation < generation) {
            c.as.request_abort();
        }
    }
    auto& conv = _conversions.emplace_back(export_id, generation);
    auto conv_it = std::prev(_conversions.end());
    auto remove_conversion = defer([this, conv_it] () noexcept {
        _conversions.erase(conv_it);
        _conversion_ended.broadcast();
    });
    auto stop_sub = utils::chain_abort_source(conv.as, _as);
    abort_source& as = conv.as;

    export_conversion_result result;
    try {
        // Each shard converts one tablet at a time, of all exports.
        auto slot = co_await get_units(_conversion_slots, 1, as);
        auto& sys_ks = _sys_ks.local();
        // The export, after a group0 read barrier. A node that is cut off from the cluster has an old
        // group0 state, and the barrier does not complete there. So such a node does not start a
        // conversion, and does not start the completion of an upload, with an old state.
        auto read_export = [&] () -> future<std::optional<export_entry>> {
            co_await _mm.local().get_group0_barrier().trigger(as);
            co_return co_await sys_ks.get_alternator_export(export_id);
        };
        auto exp = co_await read_export();
        if (!exp || exp->export_status != export_status::in_progress || exp->phase != export_phase::conversion) {
            throw std::runtime_error(fmt::format("Export {} is not in its conversion phase on this node", export_id));
        }
        if (exp->coordinator_generation > generation) {
            throw std::runtime_error(fmt::format("Export {}: refusing a conversion of generation {}, the export has generation {}",
                    export_id, generation, exp->coordinator_generation));
        }
        const auto table = get_existing_table(db, *exp);
        const auto schema = table->schema();
        auto s3 = get_s3_client(db);
        auto target = get_export_target(*exp);

        // The backed-up SSTables of the tablet. The backup uploads each unrepaired SSTable of every
        // replica, and each repaired SSTable of one replica only. The others stay "local".
        db::snapshot_table_helper sth(sys_ks.query_processor());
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
            auto desc = sstables::parse_path(std::filesystem::path(std::string_view(e.toc_name)), schema->ks_name(), schema->cf_name());
            if (!desc) {
                throw std::runtime_error(fmt::format("Cannot parse the name {} of SSTable {}: {}", e.toc_name, e.sstable_id, desc.error()));
            }
            // No abort source: an SSTable can outlive this conversion. The item writer checks for
            // the abort of the conversion.
            auto options = in_place ? table->get_storage_options()
                    : data_dictionary::make_object_storage_options(s3.endpoint, std::string(db::object_storage_endpoint_param::s3_type), location.bucket,
                            fmt::format("{}/{}", db::snapshot::sstables_location(location.prefix), e.sstable_id), nullptr,
                            data_dictionary::storage_options::object_storage_layout::foreign);
            auto sst = sst_man.make_sstable(schema, options, desc->generation, e.sstable_id, sstables::sstable_state::normal,
                    desc->version, desc->format);
            co_await sst->load(erm->get_sharder(*schema), sstables::sstable_open_config{.load_bloom_filter = false});
            sstables[i] = std::move(sst);
        });
        const uint64_t sstables_size = std::ranges::fold_left(sstables | std::views::transform([] (const auto& sst) { return sst->data_size(); }),
                uint64_t(0), std::plus{});

        // Tests stop the conversion here.
        co_await utils::get_local_injector().inject("alternator_export_conversion_pause", utils::wait_for_message(std::chrono::minutes(5), &as));
        // Each attempt to convert the tablet writes an object of its own: a late attempt cannot
        // overwrite the data file of another attempt. The finalization keeps one data file of each
        // tablet.
        const bool is_ion = target.format == "ION";
        auto key = fmt::format("{}data/{:016x}-{:08x}.{}.gz", export_s3_key_prefix(target.prefix, export_id), uint64_t(last_token), random_bits(),
                is_ion ? "ion" : "json");
        elogger.debug("Export {}: converting tablet {} ({} SSTables, {} bytes) to s3://{}/{}", export_id, last_token, sstables.size(),
                sstables_size, target.bucket, key);
        auto pipeline = co_await create_sink_pipeline(s3_target_config{s3.client, s3_object_name(target.bucket, key), &as,
                data_file_part_size(sstables_size)}, gzip_compression{}, is_ion ? item_format{ion_format{}} : item_format{dynamodb_json_format{}});
        int64_t item_count = 0;
        // The conversion runs in a maintenance group, so this is the semaphore of the maintenance reads.
        auto permit = db.get_reader_concurrency_semaphore().make_tracking_only_permit(schema, "alternator_export", db::no_timeout, {});
        // The token range of the tablet, as it was at the time of the snapshot.
        auto range = dht::to_partition_range(dht::token_range::make(
                dht::token_range::bound(dht::token::from_int64(first_token), true),
                dht::token_range::bound(dht::token::from_int64(last_token), true)));
        // Each attempt reads the items at the same time, so each complete conversion holds the same items.
        const auto query_time = gc_clock::from_time_t(db_clock::to_time_t(exp->accepted_at));
        auto written = co_await coroutine::as_future(write_items(schema, permit, sstables, range, query_time, *pipeline, item_count, as,
                db.get_export_import_scheduling_group()));
        // A newer coordinator may have taken over the export in the meantime, or the finalization
        // may have started. Then the upload must not complete.
        auto is_current = [&] () -> future<> {
            auto now = co_await read_export();
            if (!now || now->coordinator_generation != generation || now->export_status != export_status::in_progress
                    || now->phase != export_phase::conversion) {
                throw std::runtime_error(fmt::format("Export {}: the coordinator of generation {} was replaced, or the conversion phase ended",
                        export_id, generation));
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
        auto flushed = co_await coroutine::as_future(pipeline->flush_and_close());
        if (flushed.failed()) {
            std::rethrow_exception(classify_s3_error(flushed.get_exception()));
        }
        auto uploaded = flushed.get();
        export_file_row row{
            .last_token = last_token,
            .file = export_data_file{
                .data_file_key = std::move(key),
                .etag = std::move(uploaded.etag),
                .md5 = std::move(uploaded.md5),
                .item_count = item_count,
                .size_bytes = int64_t(uploaded.size_in_bytes),
            },
        };
        // The check again, so that the finalization of a newer coordinator gets no new data file
        // after it listed them. The finalization deletes the object of a data file that it does not
        // keep.
        co_await is_current();
        co_await insert_export_file(sys_ks.query_processor(), export_id, row);
        ++_stats.tablets_converted;
        _stats.items_exported += item_count;
        _stats.bytes_exported += uploaded.size_in_bytes;
        elogger.debug("Export {}: converted tablet {}, {} items", export_id, last_token, item_count);
        result.file = std::move(row.file);
    } catch (...) {
        ++_stats.conversion_failures;
        auto ep = classify_s3_error(std::current_exception());
        // The backup does not change, so a retry of the conversion fails on the same item. The
        // FailureCode UnsupportedItem is Alternator's own: DynamoDB has no such failure.
        if (const auto* e = try_catch<unsupported_item_error>(ep)) {
            ep = std::make_exception_ptr(export_failure("UnsupportedItem", e->what()));
        }
        const auto* f = try_catch<export_failure>(ep);
        if (!f) {
            elogger.info("Export {}: the conversion of tablet {} failed, the coordinator will try it again: {}", export_id, last_token, ep);
            std::rethrow_exception(ep);
        }
        elogger.warn("Export {}: the conversion of tablet {} failed: {}", export_id, last_token, f->what());
        result.failure_code = f->code();
        result.failure_message = f->what();
    }
    co_return result;
}

future<> export_service::stop_conversions(utils::UUID export_id, int32_t generation) {
    auto holder = _gate.hold();
    auto matches = [&] (const conversion& c) {
        return c.export_id == export_id && c.generation <= generation;
    };
    for (auto& c : _conversions) {
        if (matches(c)) {
            c.as.request_abort();
        }
    }
    co_await _conversion_ended.wait([&] {
        return std::ranges::none_of(_conversions, matches);
    });
}

future<> export_service::clear_snapshot(sstring ks, sstring tag) {
    auto holder = _gate.hold();
    co_await _snap_ctl.local().clear_snapshot(std::move(tag), {std::move(ks)}, {});
}

// Thrown when the export no longer names this node as its coordinator, with the generation of this
// coordinator: the watchdog removed it, and another node took the export over.
class lost_coordination : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

// "15 minutes" for a duration of whole minutes, "40 seconds" otherwise.
static sstring format_duration(std::chrono::seconds d) {
    if (d.count() % 60 == 0) {
        return fmt::format("{} minutes", d.count() / 60);
    }
    return fmt::format("{} seconds", d.count());
}

// Coordinates one export: runs its phases, and sends its tablets to the shards of the request DC.
// Runs on shard 0 of the coordinator node. Each change of the export is a group0 command that
// checks that the export still names this node as its coordinator, with the same generation.
class export_coordinator {
    export_service& _es;
    const utils::UUID _id;
    const int32_t _generation;
    const locator::host_id _me;
    db::system_keyspace& _sys_ks;

    // Whether the export names this coordinator, with its generation.
    bool is_mine(const std::optional<export_entry>& exp) const {
        return exp && exp->coordinator == _me && exp->coordinator_generation == _generation;
    }
    [[noreturn]] void throw_lost() const {
        throw lost_coordination(fmt::format("Export {}: this node no longer coordinates generation {} of the export", _id, _generation));
    }

    // Changes the export, unless it no longer names this coordinator: then throws lost_coordination.
    // `change` changes the row, adds other mutations of the command, and returns false if it changes
    // nothing. Returns whether the command was applied.
    using change_func = noncopyable_function<future<bool>(export_entry&, api::timestamp_type, utils::chunked_vector<canonical_mutation>&)>;
    future<bool> update(std::string_view what, change_func change) {
        bool lost = false;
        bool applied = co_await group0_update(_es._group0_client, _es._as, fmt::format("Alternator export {}: {}", _id, what),
                [&] (api::timestamp_type ts) -> future<std::optional<utils::chunked_vector<canonical_mutation>>> {
            auto exp = co_await _sys_ks.get_alternator_export(_id);
            if (!is_mine(exp)) {
                lost = true;
                co_return std::nullopt;
            }
            utils::chunked_vector<canonical_mutation> mutations;
            if (!co_await change(*exp, ts, mutations)) {
                co_return std::nullopt;
            }
            mutations.emplace_back(co_await _sys_ks.make_alternator_export_mutation(*exp, ts));
            co_return mutations;
        });
        if (lost) {
            throw_lost();
        }
        co_return applied;
    }

    // Throws lost_coordination unless the export names this coordinator after a group0 read barrier.
    // read() sees only the group0 state that this node applied. These steps check this first: the
    // snapshot request, the upload of the backup, the deletion of the extra data files, and the
    // upload of the manifests.
    future<> check_coordination(abort_source& as) {
        co_await _es._mm.local().get_group0_barrier().trigger(as);
        co_await read();
    }

    // Changes the export with `change`, if the export is in progress. Returns whether it changed it.
    future<bool> update_in_progress(std::string_view what, noncopyable_function<void(export_entry&)> change) {
        return update(what, [change = std::move(change)] (export_entry& e, api::timestamp_type, utils::chunked_vector<canonical_mutation>&) -> future<bool> {
            if (e.export_status != export_status::in_progress) {
                co_return false;
            }
            change(e);
            co_return true;
        });
    }

    future<export_entry> read() {
        auto exp = co_await _sys_ks.get_alternator_export(_id);
        if (!is_mine(exp)) {
            throw_lost();
        }
        co_return std::move(*exp);
    }

    // Runs the step `func` until it succeeds, with a longer delay before each retry. If the step
    // keeps failing for failure_timeout(), throws export_failure with its last error. An
    // export_failure, lost_coordination and an abort of `as` end the retries.
    template <typename Func>
    future<> retry(std::string_view step, abort_source& as, Func func) {
        std::optional<db_clock::time_point> failing_since;
        exponential_backoff_retry backoff(std::chrono::seconds(1), std::chrono::seconds(30));
        while (true) {
            std::exception_ptr ep;
            try {
                co_await func();
                co_return;
            } catch (...) {
                ep = std::current_exception();
            }
            if (try_catch<export_failure>(ep) || try_catch<lost_coordination>(ep)) {
                std::rethrow_exception(ep);
            }
            if (as.abort_requested()) {
                std::rethrow_exception(as.abort_requested_exception_ptr());
            }
            ep = classify_s3_error(ep);
            if (try_catch<export_failure>(ep)) {
                std::rethrow_exception(ep);
            }
            const auto now = db_clock::now();
            failing_since = failing_since.value_or(now);
            if (now - *failing_since >= failure_timeout()) {
                throw export_failure("InternalError", fmt::format("{} kept failing for {}: {}", step, format_duration(failure_timeout()), ep));
            }
            elogger.warn("Export {}: {} failed, it runs again in {}: {}", _id, step, backoff.sleep_time(), ep);
            co_await backoff.retry(as);
        }
    }

    // Waits until each of `nodes` is present. If one of them is absent for failure_timeout(),
    // throws export_failure that names it. `what` names the step that needs the nodes.
    future<> wait_for_nodes(const std::unordered_set<locator::host_id>& nodes, std::string_view what, abort_source& as) {
        std::unordered_map<locator::host_id, db_clock::time_point> absent_since;
        while (true) {
            auto tm = _es._proxy.local().get_token_metadata_ptr();
            const auto now = db_clock::now();
            std::vector<locator::host_id> absent;
            for (const auto& host : nodes) {
                if (is_present(_es._gossiper, tm->get_topology(), host)) {
                    // A later absence of the node is counted from its start.
                    absent_since.erase(host);
                } else {
                    absent.push_back(host);
                    const auto since = absent_since.try_emplace(host, now).first->second;
                    if (now - since >= failure_timeout()) {
                        throw export_failure("NodeUnavailable", fmt::format("Node {}, which {} needs, was absent for {}",
                                host, what, format_duration(failure_timeout())));
                    }
                }
            }
            if (absent.empty()) {
                co_return;
            }
            elogger.info("Export {}: {} waits for the absent nodes {}", _id, what, absent);
            co_await sleep_abortable(check_period(), as);
        }
    }

    // The present nodes of the datacenter `dc`.
    static std::vector<locator::host_id> dc_nodes(export_service& es, const sstring& dc) {
        auto tm = es._proxy.local().get_token_metadata_ptr();
        std::vector<locator::host_id> hosts;
        tm->get_topology().for_each_node([&] (const locator::node& node) {
            if (node.dc() == dc && is_present(es._gossiper, tm->get_topology(), node.host_id())) {
                hosts.push_back(node.host_id());
            }
        });
        return hosts;
    }

    // The nodes of the request DC that hold a replica of a tablet of the table. An excluded node is
    // not one of them: the snapshot skips it, because it does not come back.
    future<std::unordered_set<locator::host_id>> replica_nodes(const export_entry& exp) const {
        auto tm = _es._proxy.local().get_token_metadata_ptr();
        const auto& tablets = tm->tablets();
        const auto& tmap = tablets.get_tablet_map(tablets.get_base_table(exp.table_id));
        std::unordered_set<locator::host_id> hosts;
        for (auto tid : tmap.tablet_ids()) {
            for (const auto& replica : tmap.get_tablet_info(tid).replicas) {
                const auto* node = tm->get_topology().find_node(replica.host);
                if (node && node->dc() == exp.dc && !node->is_excluded()) {
                    hosts.insert(replica.host);
                }
            }
            co_await coroutine::maybe_yield();
        }
        co_return hosts;
    }

    // Stops the conversions of the export `id`, of the generation `generation` and of the older
    // generations, on the present nodes of the datacenter `dc`. Does not use the coordinator, so
    // that it can run after the coordinator ends.
    static future<> stop_conversions(export_service& es, utils::UUID id, int32_t generation, sstring dc) {
        co_await coroutine::parallel_for_each(dc_nodes(es, dc), [&] (locator::host_id host) {
            return ser::alternator_export_rpc_verbs::send_alternator_export_stop_conversions(&es._ms, host, id, generation);
        });
    }
    future<> stop_conversions(sstring dc) {
        return stop_conversions(_es, _id, _generation, std::move(dc));
    }

    // Deletes the local snapshot of the export on the present nodes of the request DC. An absent
    // node keeps its snapshot files: a failure is logged, and does not stop the export.
    future<> clear_snapshots(const export_entry& exp) {
        const auto ks = get_export_table_names(exp).first;
        co_await coroutine::parallel_for_each(dc_nodes(_es, exp.dc), [&] (locator::host_id host) -> future<> {
            auto cleared = co_await coroutine::as_future(ser::alternator_export_rpc_verbs::send_alternator_export_clear_snapshot(
                    &_es._ms, host, ks, backup_tag(exp)));
            if (cleared.failed()) {
                elogger.warn("Export {}: cannot delete the snapshot of the export on node {}: {}", _id, host, cleared.get_exception());
            }
        });
    }

    // Deletes the backup and the rows of the snapshot in the snapshot catalog.
    future<> delete_backup(const export_entry& exp, abort_source& as) {
        auto [ks, cf] = get_export_table_names(exp);
        db::snapshot_table_helper sth(_sys_ks.query_processor());
        if (is_backup_in_place(exp)) {
            co_await delete_backup_in_place(exp, ks, cf, as);
        } else {
            auto s3 = get_s3_client(_es._proxy.local().local_db());
            const auto location = backup_location(exp, s3.endpoint);
            const auto deleted = co_await delete_objects_with_prefix(s3.client, location.bucket, location.prefix + "/", {}, as);
            elogger.info("Export {}: deleted the backup, {} objects in s3://{}/{}/", _id, deleted, location.bucket, location.prefix);
        }
        co_await sth.delete_snapshot(backup_tag(exp), ks, cf, exp.dc);
    }

    // The snapshot and the backup of a table in object storage are references next to each SSTable in
    // the bucket of the table: a snapshot reference and a backup reference. A node clears only its local
    // snapshot directories, so the export releases these references itself. The components of an
    // SSTable go with its last reference, if the table no longer has the SSTable. The table can be
    // dropped by now, so the location comes from the export. Calls `release` for each SSTable of the
    // snapshot in the request DC, with the name of the committed snapshot attempt, "{tag}/{attempt}",
    // and returns how many it released.
    template <typename Func>
    future<size_t> release_references(const export_entry& exp, Func release) {
        auto [ks, cf] = get_export_table_names(exp);
        db::snapshot_table_helper sth(_sys_ks.query_processor());
        auto client = _es._proxy.local().local_db().get_user_sstables_manager().get_endpoint_client(exp.backup_endpoint);
        const data_dictionary::storage_options::object_storage os{
            .bucket = exp.backup_bucket,
            .endpoint = exp.backup_endpoint,
            .location = exp.backup_prefix,
        };
        size_t released = 0;
        if (auto committed = co_await sth.find_committed_snapshot_name(backup_tag(exp))) {
            for (const auto& rack : co_await sth.get_snapshot_racks(*committed, exp.dc)) {
                auto entries = co_await sth.get_snapshot_sstables(*committed, ks, cf, exp.dc, rack);
                co_await max_concurrent_for_each(entries, 16, [&] (const db::snapshot_sstable_entry& e) -> future<> {
                    auto desc = sstables::parse_path(std::filesystem::path(std::string_view(e.toc_name)), ks, cf);
                    if (!desc) {
                        throw std::runtime_error(fmt::format("Cannot parse the name {} of SSTable {}: {}", e.toc_name, e.sstable_id, desc.error()));
                    }
                    desc->sid = e.sstable_id;
                    co_await release(*client, os, *committed, *desc);
                    ++released;
                });
            }
        }
        co_return released;
    }

    // Releases the snapshot references of a backup in place, which name the snapshot attempt. The
    // backup references keep the backed-up SSTables.
    future<> release_snapshot_references(const export_entry& exp) {
        const auto released = co_await release_references(exp, [&] (sstables::object_storage_client& client,
                const data_dictionary::storage_options::object_storage& os, const sstring& committed, const sstables::entry_descriptor& desc) {
            return sstables::release_object_storage_snapshot_ref(client, os, committed, desc);
        });
        elogger.info("Export {}: released the snapshot references of {} SSTables", _id, released);
    }

    // A backup in place is the backup references, which name the snapshot tag, and a manifest.
    future<> delete_backup_in_place(const export_entry& exp, const sstring& ks, const sstring& cf, abort_source& as) {
        const auto tag = backup_tag(exp);
        const auto released = co_await release_references(exp, [&] (sstables::object_storage_client& client,
                const data_dictionary::storage_options::object_storage& os, const sstring&, const sstables::entry_descriptor& desc) {
            return sstables::release_object_storage_backup_ref(client, os, tag, desc);
        });
        auto client = _es._proxy.local().local_db().get_user_sstables_manager().get_endpoint_client(exp.backup_endpoint);
        co_await client->delete_object(sstables::object_name(exp.backup_bucket, db::snapshot::snapshot_meta_location(exp.backup_prefix, ks, cf, tag),
                "manifest.json"), &as);
        elogger.info("Export {}: released the backup references of {} SSTables", _id, released);
    }

    // Runs `func` with an abort source that this coordinator aborts when the export starts aborting,
    // or when this node no longer coordinates the export.
    template <typename Func>
    future<> run_phase(Func func) {
        abort_source as;
        auto stop_sub = utils::chain_abort_source(as, _es._as);
        bool done = false;
        auto watch = [&] () -> future<> {
            while (!done) {
                try {
                    co_await sleep_abortable(std::min(check_period(), std::chrono::seconds(5)), as);
                } catch (...) {
                    co_return;
                }
                auto exp = co_await coroutine::as_future(_sys_ks.get_alternator_export(_id));
                if (exp.failed()) {
                    exp.ignore_ready_future();
                    continue;
                }
                auto e = exp.get();
                if (!is_mine(e) || e->export_status != export_status::in_progress) {
                    as.request_abort();
                    co_return;
                }
            }
        };
        auto watcher = watch();
        auto result = co_await coroutine::as_future(func(as));
        done = true;
        // Wakes up the watcher. Does nothing if the watcher already requested the abort.
        as.request_abort();
        co_await std::move(watcher);
        co_await std::move(result);
    }

    // The backup phase. Returns the number of tablets of the snapshot.
    future<int32_t> backup(const export_entry& exp, abort_source& as) {
        auto& proxy = _es._proxy.local();
        auto& db = proxy.local_db();
        get_existing_table(db, exp);
        auto [ks, cf] = get_export_table_names(exp);
        const auto tag = backup_tag(exp);
        db::snapshot_table_helper sth(_sys_ks.query_processor());

        // Tests stop the export here.
        co_await utils::get_local_injector().inject("alternator_export_before_snapshot", utils::wait_for_message(std::chrono::minutes(5), &as));
        co_await retry("The snapshot of the table", as, [&] () -> future<> {
            if (co_await sth.get_snapshot(tag)) {
                co_return;
            }
            get_existing_table(db, exp);
            co_await wait_for_nodes(co_await replica_nodes(exp), "the snapshot", as);
            co_await check_coordination(as);
            // Only the replica nodes of the request DC take the snapshot, and each of them checks
            // its free disk space first.
            const db::snapshot_options opts{.dc = exp.dc, .check_disk_space = true};
            auto taken = co_await coroutine::as_future(proxy.snapshot_keyspace({{ks, cf}}, tag, opts));
            if (taken.failed()) {
                auto ep = taken.get_exception();
                auto message = fmt::format("{}", ep);
                if (message.find(db::snapshot_disk_space_error) != std::string::npos) {
                    throw export_failure("InsufficientDiskSpace", message);
                }
                // A snapshot request of an earlier coordinator may have taken the snapshot.
                if (co_await sth.get_snapshot(tag)) {
                    co_return;
                }
                std::rethrow_exception(ep);
            }
        });
        auto committed = co_await sth.find_committed_snapshot_name(tag);
        if (!committed) {
            throw export_failure("InternalError", fmt::format("The snapshot {} of the export has no committed attempt", tag));
        }

        auto s3 = get_s3_client(db);
        const auto location = backup_location(exp, s3.endpoint);
        co_await retry("The upload of the backup", as, [&] () -> future<> {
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
            for (const auto& t : co_await sth.get_snapshot_tablets(*committed, ks, cf, exp.dc)) {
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
            co_await wait_for_nodes(nodes, "the upload of the backup", as);
            co_await check_coordination(as);
            // Each node deletes each file of its snapshot after its upload.
            co_await db::snapshot::backup_cluster_snapshot(_es._snap_ctl.local(), std::string(tag), {{ks, cf}}, {{exp.dc, location}}, true, as);
        });

        // Tests stop the export here.
        co_await utils::get_local_injector().inject("alternator_export_after_backup_upload", utils::wait_for_message(std::chrono::minutes(5), &as));
        // The snapshot files that the backup did not upload.
        co_await clear_snapshots(exp);
        if (is_backup_in_place(exp)) {
            co_await retry("The release of the snapshot references", as, [&] { return release_snapshot_references(exp); });
        }
        utils::chunked_vector<db::snapshot_tablet_entry> tablets;
        co_await retry("The listing of the tablets of the snapshot", as, [&] () -> future<> {
            tablets = co_await sth.get_snapshot_tablets(*committed, ks, cf, exp.dc);
        });
        elogger.info("Export {}: backed up the table to s3://{}/{}/, {} tablets", _id, location.bucket, location.prefix, tablets.size());
        co_return int32_t(tablets.size());
    }

    // The conversion phase: the shards of the request DC convert each tablet of the snapshot that
    // has no data file yet. Each shard converts one tablet at a time.
    future<> convert(const export_entry& exp, abort_source& as) {
        auto& proxy = _es._proxy.local();
        get_existing_table(proxy.local_db(), exp);
        auto [ks, cf] = get_export_table_names(exp);
        db::snapshot_table_helper sth(_sys_ks.query_processor());
        sstring snapshot_name;
        // The racks with rows of the snapshot in the catalog. Each conversion reads the rows of its
        // tablet in each of them.
        std::vector<sstring> racks;
        std::deque<db::snapshot_tablet_entry> pending;
        size_t tablet_count = 0;
        co_await retry("The listing of the tablets to convert", as, [&] () -> future<> {
            auto committed = co_await sth.find_committed_snapshot_name(backup_tag(exp));
            if (!committed) {
                throw std::runtime_error(fmt::format("The snapshot {} of the export has no committed attempt", backup_tag(exp)));
            }
            snapshot_name = *committed;
            auto snapshot_racks = co_await sth.get_snapshot_racks(snapshot_name, exp.dc);
            racks.assign(snapshot_racks.begin(), snapshot_racks.end());
            auto tablets = co_await sth.get_snapshot_tablets(snapshot_name, ks, cf, exp.dc);
            const auto converted = co_await get_converted_tablets(_sys_ks.query_processor(), _id);
            pending.clear();
            for (const auto& t : tablets) {
                if (!converted.contains(dht::token::to_int64(t.last_token))) {
                    pending.push_back(t);
                }
            }
            tablet_count = tablets.size();
        });
        if (pending.empty()) {
            co_return;
        }
        elogger.info("Export {}: converting {} of {} tablets", _id, pending.size(), tablet_count);

        // Any shard of the request DC can convert any tablet, because the data is in S3.
        struct shard_target {
            locator::host_id host;
            uint32_t shard;
        };
        std::vector<shard_target> targets;
        proxy.get_token_metadata_ptr()->get_topology().for_each_node([&] (const locator::node& node) {
            if (node.dc() == exp.dc && node.is_normal()) {
                for (uint32_t shard = 0; shard < node.get_shard_count(); ++shard) {
                    targets.push_back(shard_target{node.host_id(), shard});
                }
            }
        });

        std::optional<export_service::failure> failure;
        // Since when each tablet that fails has failed, by its last token.
        std::unordered_map<int64_t, db_clock::time_point> failing_since;
        // The number of conversions that run.
        size_t in_flight = 0;
        condition_variable changed;
        // Stop the conversions of this export without waiting for them, and wake up the shards.
        auto on_abort = as.subscribe([&] () noexcept {
            changed.broadcast();
            try {
                (void)with_gate(_es._gate, [&es = _es, id = _id, generation = _generation, dc = exp.dc] {
                    return stop_conversions(es, id, generation, dc).handle_exception([id] (std::exception_ptr ep) {
                        elogger.warn("Export {}: cannot stop the conversions: {}", id, ep);
                    });
                });
            } catch (...) {
                // The node shuts down.
            }
        });
        co_await coroutine::parallel_for_each(targets, [&] (const shard_target& target) -> future<> {
            exponential_backoff_retry backoff(std::chrono::seconds(1), std::chrono::seconds(30));
            while (!failure && !as.abort_requested()) {
                if (pending.empty()) {
                    if (in_flight == 0) {
                        break;
                    }
                    co_await changed.wait();
                    continue;
                }
                if (!is_present(_es._gossiper, proxy.get_token_metadata_ptr()->get_topology(), target.host)) {
                    // The other shards convert the tablets in the meantime.
                    try {
                        co_await sleep_abortable(check_period(), as);
                    } catch (...) {
                        break;
                    }
                    continue;
                }
                auto tablet = pending.front();
                pending.pop_front();
                const int64_t last_token = dht::token::to_int64(tablet.last_token);
                ++in_flight;
                auto converted = co_await coroutine::as_future(ser::alternator_export_rpc_verbs::send_alternator_export_convert_tablet(
                        &_es._ms, target.host, _id, _generation, target.shard, snapshot_name, int64_t(tablet.tablet_id),
                        dht::token::to_int64(tablet.first_token), last_token, racks));
                --in_flight;
                changed.broadcast();
                if (!converted.failed()) {
                    auto result = converted.get();
                    if (result.file) {
                        failing_since.erase(last_token);
                        backoff.reset();
                        continue;
                    }
                    failure = export_service::failure{result.failure_code.value_or("InternalError"), result.failure_message.value_or("")};
                    // Stop the other conversions: the export fails.
                    as.request_abort();
                    break;
                }
                auto ep = converted.get_exception();
                pending.push_back(std::move(tablet));
                if (as.abort_requested()) {
                    break;
                }
                const auto now = db_clock::now();
                const auto since = failing_since.try_emplace(last_token, now).first->second;
                if (now - since >= failure_timeout()) {
                    failure = export_service::failure{"InternalError", fmt::format("The conversion of the tablet with the last token {} kept failing for {}: {}",
                            last_token, format_duration(failure_timeout()), ep)};
                    as.request_abort();
                    break;
                }
                elogger.warn("Export {}: the conversion of the tablet with the last token {} on node {} shard {} failed, another shard "
                        "converts it: {}", _id, last_token, target.host, target.shard, ep);
                // A free shard takes the tablet. This shard takes a tablet again after the delay.
                try {
                    co_await backoff.retry(as);
                } catch (...) {
                    break;
                }
            }
        });
        if (failure) {
            throw export_failure(failure->code, failure->message);
        }
        as.check();
        if (!pending.empty()) {
            throw std::runtime_error(fmt::format("Export {}: {} tablets were not converted, and no shard of datacenter {} is left",
                    _id, pending.size(), exp.dc));
        }
    }

    // The finalization phase. Returns false if the export cannot complete, and continues in another
    // state.
    future<bool> finalize(const export_entry& exp) {
        auto& proxy = _es._proxy.local();
        // Not under run_phase(): an abort does not stop the steps below. The completion command
        // applies only to an export in progress, and fail() deletes the manifests of an aborted export.
        abort_source& as = _es._as;
        // No data file of a present node appears after the listing of data/ below. A node that became
        // absent while it completed the upload of a data file can still add one.
        co_await retry("The stop of the conversions", as, [&] { return stop_conversions(exp.dc); });
        // Tests stop the finalization here.
        co_await utils::get_local_injector().inject("alternator_export_finalization_pause", utils::wait_for_message(std::chrono::minutes(5), &as));

        auto s3 = get_s3_client(proxy.local_db());
        const auto target = get_export_target(exp);
        const auto key_prefix = export_s3_key_prefix(target.prefix, _id);
        utils::chunked_vector<export_file_row> files;
        while (true) {
            co_await retry("The listing of the data files", as, [&] () -> future<> {
                files = co_await get_export_files(_sys_ks.query_processor(), _id);
            });
            // One data file of each tablet: the first of its rows, which sort by last_token, then by
            // data_file_key. Each complete conversion of a tablet holds the same items, and two
            // coordinators keep the same files.
            files.erase(std::ranges::unique(files, {}, &export_file_row::last_token).begin(), files.end());
            // Each conversion wrote its row at QUORUM before the conversion phase ended. A missing row is
            // a lost write: the export converts the tablet again.
            if (!exp.tablet_count || files.size() != size_t(*exp.tablet_count)) {
                elogger.warn("Export {}: {} of {} tablets have a data file, converting the rest again", _id, files.size(), exp.tablet_count.value_or(0));
                co_await update_in_progress("return to the conversion", [] (export_entry& e) {
                    e.phase = sstring(export_phase::conversion);
                    e.completed_at = std::nullopt;
                });
                co_return false;
            }
            // The object of a selected data file can be missing. For example, a conversion whose row
            // write timed out can add its row after an earlier finalization deleted the object as an
            // extra data file. The finalization deletes the row of such a file, and selects again.
            std::vector<export_file_row> missing;
            co_await retry("The check of the data files", as, [&] () -> future<> {
                missing.clear();
                co_await max_concurrent_for_each(files, 16, [&] (const export_file_row& f) -> future<> {
                    if (!co_await s3.client->object_exists(s3_object_name(target.bucket, f.file.data_file_key), &as)) {
                        missing.push_back(f);
                    }
                });
            });
            if (missing.empty()) {
                break;
            }
            elogger.warn("Export {}: {} selected data files do not exist, selecting the data files again", _id, missing.size());
            co_await retry("The deletion of the rows of the missing data files", as, [&] () -> future<> {
                co_await coroutine::parallel_for_each(missing, [&] (const export_file_row& f) {
                    return delete_export_file(_sys_ks.query_processor(), _id, f.last_token, f.file.data_file_key);
                });
            });
        }
        std::unordered_set<sstring> kept_keys;
        for (const auto& f : files) {
            kept_keys.insert(f.file.data_file_key);
        }
        co_await retry("The deletion of the extra data files", as, [&] () -> future<> {
            // A newer coordinator may keep other data files. Only the current coordinator deletes.
            co_await check_coordination(as);
            const auto deleted = co_await delete_objects_with_prefix(s3.client, target.bucket, key_prefix + "data/",
                    [&] (std::string_view key) { return kept_keys.contains(sstring(key)); }, as);
            if (deleted) {
                elogger.info("Export {}: deleted {} data files of repeated conversions", _id, deleted);
            }
        });

        int64_t item_count = 0;
        int64_t size_bytes = 0;
        sstring manifest_key;
        co_await retry("The upload of the manifests", as, [&] () -> future<> {
            co_await check_coordination(as);
            if (!co_await s3.client->object_exists(s3_object_name(target.bucket, key_prefix + "_started"), &as)) {
                co_await s3.client->put_object(s3_object_name(target.bucket, key_prefix + "_started"), temporary_buffer<char>(), s3::object_metadata{}, &as);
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
                rjson::add(entry, "itemCount", rjson::value(f.file.item_count));
                rjson::add(entry, "md5Checksum", rjson::from_string(f.file.md5));
                rjson::add(entry, "etag", rjson::from_string(f.file.etag));
                rjson::add(entry, "dataFileS3Key", rjson::from_string(f.file.data_file_key));
                lines += rjson::print(entry);
                lines += '\n';
                if (lines.size() >= 64 * 1024) {
                    add_buffer();
                }
                item_count += f.file.item_count;
                size_bytes += f.file.size_bytes;
                co_await coroutine::maybe_yield();
            }
            add_buffer();
            auto manifest_files_key = co_await put_manifest(*s3.client, target.bucket, key_prefix, "manifest-files", std::move(manifest_files), as);
            rjson::value summary = rjson::empty_object();
            rjson::add(summary, "version", "2020-06-30");
            rjson::add(summary, "exportArn", rjson::from_string(exp.export_arn));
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
            rjson::add(summary, "outputFormat", rjson::from_string(target.format));
            const auto summary_json = rjson::print(summary);
            memory_data_sink_buffers summary_buffers;
            summary_buffers.push_back(temporary_buffer<char>(summary_json.data(), summary_json.size()));
            manifest_key = co_await put_manifest(*s3.client, target.bucket, key_prefix, "manifest-summary", std::move(summary_buffers), as);
        });

        if (!co_await _es.keep_backup()) {
            co_await retry("The deletion of the backup", as, [&] { return delete_backup(exp, as); });
        }
        co_await clear_snapshots(exp);
        const bool completed = co_await update("completion", [&] (export_entry& e, api::timestamp_type ts,
                utils::chunked_vector<canonical_mutation>& mutations) -> future<bool> {
            if (e.export_status != export_status::in_progress) {
                co_return false;
            }
            e.export_status = sstring(export_status::completed);
            e.item_count = item_count;
            e.billed_size_bytes = size_bytes;
            e.export_manifest = manifest_key;
            mutations.emplace_back(co_await _sys_ks.make_alternator_export_client_token_mutation(e,
                    db_clock::now() + client_token_retention_after_end, ts));
            co_return true;
        });
        if (!completed) {
            co_return false;
        }
        ++_es._stats.exports_completed;
        elogger.info("Export {}: completed, {} items in {} bytes", _id, item_count, size_bytes);
        auto deleted = co_await coroutine::as_future(delete_export_files(_sys_ks.query_processor(), _id));
        if (deleted.failed()) {
            elogger.warn("Export {}: cannot delete the rows of its data files, they expire later: {}", _id, deleted.get_exception());
        }
        co_return true;
    }

    // The failure path: stops the conversions, deletes the snapshot and the backup, and ends the
    // export as FAILED. A step that keeps failing does not stop the next steps.
    future<> fail(const export_entry& exp) {
        auto& proxy = _es._proxy.local();
        abort_source& as = _es._as;
        auto best_effort = [&] (std::string_view step, noncopyable_function<future<>()> func) -> future<> {
            auto done = co_await coroutine::as_future(retry(step, as, std::move(func)));
            if (done.failed()) {
                auto ep = done.get_exception();
                if (try_catch<lost_coordination>(ep) || as.abort_requested()) {
                    std::rethrow_exception(ep);
                }
                elogger.warn("Export {}: {} failed, the failure of the export continues: {}", _id, step, ep);
            }
        };
        co_await best_effort("The stop of the conversions", [&] { return stop_conversions(exp.dc); });
        // A FAILED export has no manifests. The finalization can have written them before the abort.
        co_await best_effort("The deletion of the manifests", [&] () -> future<> {
            auto s3 = get_s3_client(proxy.local_db());
            const auto target = get_export_target(exp);
            const auto key_prefix = export_s3_key_prefix(target.prefix, _id);
            const std::array<sstring, 4> keys{key_prefix + "manifest-summary.json", key_prefix + "manifest-summary.md5",
                    key_prefix + "manifest-files.json", key_prefix + "manifest-files.md5"};
            co_await s3.client->delete_objects(target.bucket, keys, &as);
        });
        co_await clear_snapshots(exp);
        if (is_backup_in_place(exp)) {
            co_await best_effort("The release of the snapshot references", [&] { return release_snapshot_references(exp); });
        }
        if (!co_await _es.keep_backup()) {
            co_await best_effort("The deletion of the backup", [&] { return delete_backup(exp, as); });
        }
        co_await best_effort("The deletion of the rows of the data files", [&] {
            return delete_export_files(_sys_ks.query_processor(), _id);
        });
        const bool failed = co_await update("failure", [&] (export_entry& e, api::timestamp_type ts, utils::chunked_vector<canonical_mutation>& mutations) -> future<bool> {
            if (e.export_status != export_status::aborting) {
                co_return false;
            }
            e.export_status = sstring(export_status::failed);
            e.completed_at = db_clock::now();
            mutations.emplace_back(co_await _sys_ks.make_alternator_export_client_token_mutation(e,
                    db_clock::now() + client_token_retention_after_end, ts));
            co_return true;
        });
        if (failed) {
            ++_es._stats.exports_failed;
            elogger.warn("Export {}: failed: {}: {}", _id, exp.failure_code.value_or(""), exp.failure_message.value_or(""));
        }
    }

public:
    export_coordinator(export_service& es, utils::UUID id, int32_t generation)
        : _es(es)
        , _id(id)
        , _generation(generation)
        , _me(es._proxy.local().get_token_metadata_ptr()->get_topology().my_host_id())
        , _sys_ks(es._sys_ks.local())
    {}

    future<> run() {
        elogger.info("Export {}: this node coordinates the export, with generation {}", _id, _generation);
        while (true) {
            std::optional<export_service::failure> failure;
            try {
                auto exp = co_await read();
                if (exp.export_status == export_status::aborting) {
                    co_await fail(exp);
                    co_return;
                }
                if (exp.export_status != export_status::in_progress) {
                    co_return;
                }
                if (exp.phase == export_phase::backup) {
                    int32_t tablet_count = 0;
                    co_await run_phase([&] (abort_source& as) -> future<> {
                        tablet_count = co_await backup(exp, as);
                    });
                    co_await update_in_progress("end of the backup", [&] (export_entry& e) {
                        e.tablet_count = tablet_count;
                        e.phase = sstring(export_phase::conversion);
                    });
                } else if (exp.phase == export_phase::conversion) {
                    co_await run_phase([&] (abort_source& as) {
                        return convert(exp, as);
                    });
                    co_await update_in_progress("end of the conversion", [&] (export_entry& e) {
                        e.phase = sstring(export_phase::finalization);
                        e.completed_at = db_clock::now();
                    });
                } else if (co_await finalize(exp)) {
                    co_return;
                }
            } catch (const lost_coordination& e) {
                elogger.info("{}", e.what());
                co_return;
            } catch (const export_failure& e) {
                failure = export_service::failure{e.code(), e.what()};
            } catch (const abort_requested_exception&) {
                // Also sleep_aborted. The export started aborting, or this node no longer
                // coordinates it: the next round reads the export again.
                if (_es._as.abort_requested()) {
                    throw;
                }
            }
            if (failure) {
                elogger.warn("Export {}: fails with {}: {}", _id, failure->code, failure->message);
                co_await update_in_progress("start of the failure", [&] (export_entry& e) {
                    e.export_status = sstring(export_status::aborting);
                    e.failure_code = failure->code;
                    e.failure_message = failure->message;
                });
            }
        }
    }
};

future<> export_service::coordinate(utils::UUID export_id, int32_t generation) {
    // The S3 requests of the coordinator use the S3 connections of this group.
    co_await coroutine::switch_to(_proxy.local().local_db().get_export_import_scheduling_group());
    try {
        export_coordinator coordinator(*this, export_id, generation);
        co_await coordinator.run();
    } catch (...) {
        auto ep = std::current_exception();
        if (_as.abort_requested()) {
            elogger.debug("Export {}: the coordinator stops with the node: {}", export_id, ep);
        } else if (const auto* lost = try_catch<lost_coordination>(ep)) {
            elogger.info("{}", lost->what());
        } else {
            elogger.warn("Export {}: the coordinator failed, and it starts again later: {}", export_id, ep);
        }
    }
}

void export_service::start_coordinator(utils::UUID export_id, int32_t generation) {
    auto it = _coordinated.find(export_id);
    if (it != _coordinated.end() && it->second == generation) {
        return;
    }
    auto holder = _gate.try_hold();
    if (!holder) {
        return;
    }
    _coordinated[export_id] = generation;
    (void)coordinate(export_id, generation).finally([this, export_id, generation, holder = std::move(*holder)] {
        auto it = _coordinated.find(export_id);
        if (it != _coordinated.end() && it->second == generation) {
            _coordinated.erase(it);
        }
    });
}

future<> export_service::run_main_loop_once() {
    auto& proxy = _proxy.local();
    if (!proxy.features().alternator_export) {
        co_return;
    }
    auto tm = proxy.get_token_metadata_ptr();
    const auto& topology = tm->get_topology();
    const auto me = topology.my_host_id();
    const auto* my_node = topology.find_node(me);
    if (!my_node || !my_node->is_normal()) {
        co_return;
    }
    const sstring my_dc = my_node->dc();
    std::erase_if(_absent_since, [&] (const auto& e) { return is_present(_gossiper, topology, e.first); });
    auto exports = co_await _sys_ks.local().get_alternator_exports();
    // The exports in progress first: after a start, the deletion of the old snapshots below can take long.
    std::ranges::stable_partition(exports, [] (const export_entry& e) { return !e.has_ended(); });
    for (const auto& exp : exports) {
        if (exp.dc != my_dc) {
            continue;
        }
        if (exp.has_ended()) {
            // The coordinator deletes the snapshots of the present nodes only. A node that was absent
            // at the end of the export deletes its snapshot here. A failed deletion runs again later.
            if (!_snapshots_cleared.contains(exp.export_id)) {
                auto cleared = co_await coroutine::as_future(clear_snapshot(get_export_table_names(exp).first, backup_tag(exp)));
                if (cleared.failed()) {
                    elogger.warn("Export {}: cannot delete the snapshot of this node, it tries again later: {}", exp.export_id, cleared.get_exception());
                } else {
                    _snapshots_cleared.insert(exp.export_id);
                }
            }
            continue;
        }
        // A node that starts continues each export that names it as the coordinator.
        if (exp.coordinator == me) {
            start_coordinator(exp.export_id, exp.coordinator_generation);
            continue;
        }
        // The watchdog: it removes a coordinator that is absent for failure_timeout().
        if (exp.coordinator) {
            const auto host = *exp.coordinator;
            if (is_present(_gossiper, topology, host)) {
                _absent_since.erase(host);
                continue;
            }
            const auto now = db_clock::now();
            const auto since = _absent_since.try_emplace(host, now).first->second;
            if (now - since < failure_timeout()) {
                continue;
            }
            bool removed = co_await update_export(exp.export_id, fmt::format("remove the absent coordinator of Alternator export {}", exp.export_id),
                    [&] (export_entry& e) {
                if (e.coordinator != host || e.coordinator_generation != exp.coordinator_generation) {
                    return false;
                }
                e.coordinator = std::nullopt;
                return true;
            });
            if (removed) {
                elogger.warn("Export {}: removed its coordinator {}, which was absent for {}", exp.export_id, host, format_duration(failure_timeout()));
            }
        }
        // The takeover: a node of the request DC names itself the coordinator of an export without
        // one. The group0 guard applies only one of the concurrent takeovers.
        // The generation of the takeover. Each try of the command sets it again, because a concurrent
        // change of group0 makes the command run again.
        int32_t generation = 0;
        const bool taken = co_await update_export(exp.export_id, fmt::format("take over Alternator export {}", exp.export_id),
                [&] (export_entry& e) {
            if (e.coordinator || !e.is_active()) {
                return false;
            }
            e.coordinator = me;
            e.coordinator_generation += 1;
            generation = e.coordinator_generation;
            return true;
        });
        if (taken) {
            elogger.info("Export {}: this node took over the export, with generation {}", exp.export_id, generation);
            start_coordinator(exp.export_id, generation);
        }
    }
}

future<> export_service::main_loop() {
    co_await coroutine::switch_to(_proxy.local().local_db().get_export_import_scheduling_group());
    while (!_as.abort_requested()) {
        try {
            co_await run_main_loop_once();
        } catch (...) {
            if (_as.abort_requested()) {
                break;
            }
            elogger.warn("The coordination of the exports failed, it runs again later: {}", std::current_exception());
        }
        try {
            co_await _wakeup.wait(check_period());
        } catch (const condition_variable_timed_out&) {
        } catch (const broken_condition_variable&) {
            break;
        }
    }
}

} // namespace alternator
