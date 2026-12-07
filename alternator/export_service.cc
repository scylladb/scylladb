/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "alternator/export_service.hh"
#include "alternator/error.hh"
#include "alternator/export.hh"

#include <charconv>
#include <random>
#include <unordered_set>

#include <fmt/chrono.h>
#include <seastar/core/coroutine.hh>
#include <seastar/core/metrics.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/coroutine/switch_to.hh>
#include <seastar/util/defer.hh>

#include "data_dictionary/data_dictionary.hh"
#include "db/object_storage_endpoint_param.hh"
#include "db/system_keyspace.hh"
#include "raft/raft.hh"
#include "idl/alternator_export.dist.hh"
#include "locator/tablets.hh"
#include "message/messaging_service.hh"
#include "replica/database.hh"
#include "service/storage_proxy.hh"
#include "service/storage_service.hh"
#include "service/tablet_operation.hh"
#include "service/topology_guard.hh"
#include "sstables/object_storage_client.hh"
#include "sstables/sstables_manager.hh"
#include "utils/base64.hh"
#include "utils/chain_abort_source.hh"
#include "utils/error_injection.hh"
#include "utils/exceptions.hh"
#include "utils/hashers.hh"
#include "utils/lister.hh"
#include "utils/rjson.hh"
#include "utils/s3/client.hh"
#include "utils/UUID_gen.hh"
#include "tasks/task_handler.hh"
#include "tasks/task_manager.hh"
#include "tasks/virtual_task_hint.hh"
#include <seastar/coroutine/maybe_yield.hh>

namespace alternator {

static logging::logger elogger("alternator-export-service");

// The variant bits of a UUID, in its least significant half.
static constexpr uint64_t uuid_variant_bits = uint64_t(1) << 63;

utils::UUID make_export_id(db_clock::time_point accepted_at) {
    static thread_local std::mt19937 rng(std::random_device{}());
    auto millis = std::chrono::duration_cast<std::chrono::milliseconds>(accepted_at.time_since_epoch());
    return utils::UUID_gen::get_time_UUID(millis, int64_t(uuid_variant_bits | uint32_t(rng())));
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

// The target of an export, from its stored request.
struct export_target {
    sstring table_arn;
    sstring bucket;
    // Empty if the request had no S3Prefix.
    sstring prefix;
};

static export_target get_export_target(const db::system_keyspace::alternator_export_entry& exp) {
    // The request was validated when it was accepted.
    auto request = rjson::parse(exp.request);
    const rjson::value* prefix = rjson::find(request, "S3Prefix");
    return export_target{
        .table_arn = sstring(rjson::to_string_view(rjson::get(request, "TableArn"))),
        .bucket = sstring(rjson::to_string_view(rjson::get(request, "S3Bucket"))),
        .prefix = prefix ? sstring(rjson::to_string_view(*prefix)) : sstring(),
    };
}

// The S3 client of an export. `client` calls back into `endpoint_client` (for the clients of
// other shards), so `endpoint_client` is kept alive while `client` is used.
struct export_s3_client {
    shared_ptr<sstables::object_storage_client> endpoint_client;
    shared_ptr<s3::client> client;
};

// An export failure which a retry will not fix. It fails the whole export, with this
// DynamoDB FailureCode.
class export_failure : public std::runtime_error {
    sstring _code;
public:
    export_failure(sstring code, const sstring& message) : std::runtime_error(message), _code(std::move(code)) {}
    const sstring& code() const noexcept { return _code; }
};

// The configuration does not map buckets to endpoints, so an export needs exactly one S3
// endpoint in object_storage_endpoints, and uses it for all buckets. The request checks this
// too, but the configuration can change while the export runs, and differ between nodes.
static export_s3_client get_s3_client(replica::database& db) {
    auto& sstm = db.get_user_sstables_manager();
    auto endpoints = sstm.endpoints(db::object_storage_endpoint_param::s3_type);
    if (endpoints.size() != 1) {
        throw export_failure("S3EndpointNotConfigured", fmt::format(
                "Export to S3 needs exactly one S3 endpoint in object_storage_endpoints, found {}", endpoints.size()));
    }
    auto endpoint_client = sstm.get_endpoint_client(endpoints.front());
    auto client = sstables::get_s3_client(endpoint_client);
    if (!client) {
        on_internal_error(elogger, fmt::format("object storage endpoint {} is not an S3 endpoint", endpoints.front()));
    }
    return export_s3_client{.endpoint_client = std::move(endpoint_client), .client = std::move(client)};
}

// s3::client addresses objects as "/bucket/key".
static sstring s3_object_name(std::string_view bucket, std::string_view key) {
    return fmt::format("/{}/{}", bucket, key);
}

// Translates an S3 error that no retry fixes to an export_failure. s3::client maps all "not
// found" errors (NoSuchBucket, HTTP 404) to ENOENT, and 401, 403 and AccessDenied to EACCES.
static std::exception_ptr classify_s3_error(std::exception_ptr ep) {
    try {
        std::rethrow_exception(ep);
    } catch (const storage_io_error& e) {
        if (e.code().value() == ENOENT) {
            return std::make_exception_ptr(export_failure("S3NoSuchBucket",
                    fmt::format("The specified bucket does not exist or could not be reached: {}", e.what())));
        }
        if (e.code().value() == EACCES) {
            return std::make_exception_ptr(export_failure("S3AccessDenied",
                    fmt::format("Access to the bucket was denied: {}", e.what())));
        }
    } catch (...) {
    }
    return ep;
}

// Writes `<name>.json` and `<name>.md5`, the base64 md5 of the former, as DynamoDB does for
// manifests. Returns the key of the .json object.
static future<sstring> put_manifest(s3::client& client, std::string_view bucket, std::string_view key_prefix,
        std::string_view name, std::string content, abort_source& as) {
    sstring json_key = fmt::format("{}{}.json", key_prefix, name);
    auto md5_key = fmt::format("{}{}.md5", key_prefix, name);
    md5_hasher hasher;
    hasher.update(content.data(), content.size());
    auto md5_content = base64_encode(hasher.finalize());
    co_await client.put_object(s3_object_name(bucket, json_key), temporary_buffer<char>(content.data(), content.size()), s3::object_metadata{}, &as);
    co_await client.put_object(s3_object_name(bucket, md5_key), temporary_buffer<char>(md5_content.data(), md5_content.size()), s3::object_metadata{}, &as);
    co_return json_key;
}

// Manifest files report times as ISO 8601 UTC with millisecond precision,
// e.g. "2020-11-04T07:28:34.028Z".
static sstring format_manifest_time(db_clock::time_point tp) {
    auto millis = tp.time_since_epoch().count() % 1000;
    return fmt::format("{:%FT%T}.{:03}Z", fmt::gmtime(db_clock::to_time_t(tp)), millis);
}


class export_task_module : public tasks::task_manager::module {
public:
    explicit export_task_module(tasks::task_manager& tm) noexcept
        : tasks::task_manager::module(tm, "alternator_exports")
    {}
};

// An export runs on the whole cluster, and its state is in group0, so any node can describe it.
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
            .is_abortable = tasks::is_abortable(stats.state == tasks::task_manager::task_state::running),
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
        if (!co_await get_status(id, hint)) {
            co_return std::nullopt;
        }
        co_await _es._ss.local().wait_for_alternator_export(id.uuid());
        co_return co_await get_status(id, std::move(hint));
    }
    virtual future<> abort(tasks::task_id id, tasks::virtual_task_hint) noexcept override {
        try {
            co_await _es._ss.local().abort_alternator_export(id.uuid());
        } catch (...) {
            elogger.warn("Failed to abort export {}: {}", id, std::current_exception());
        }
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
    static tasks::task_manager::task_state get_state(const db::system_keyspace::alternator_export_entry& exp) {
        using status = db::system_keyspace::alternator_export_status;
        if (exp.export_status == status::completed) {
            return tasks::task_manager::task_state::done;
        }
        if (exp.export_status == status::failed) {
            return tasks::task_manager::task_state::failed;
        }
        return tasks::task_manager::task_state::running;
    }
    tasks::task_stats make_stats(const db::system_keyspace::alternator_export_entry& exp) const {
        sstring ks, table;
        if (auto t = _es._proxy.local().local_db().get_tables_metadata().get_table_if_exists(exp.table_id)) {
            ks = t->schema()->ks_name();
            table = t->schema()->cf_name();
        }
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
    // The tablets which the export no longer has to export, of all tablets.
    future<tasks::task_manager::task::progress> get_progress(const db::system_keyspace::alternator_export_entry& exp) const {
        auto tm = _es._proxy.local().get_token_metadata_ptr();
        if (get_state(exp) == tasks::task_manager::task_state::done) {
            co_return tasks::task_manager::task::progress{.completed = 1, .total = 1};
        }
        if (!tm->tablets().has_tablet_map(exp.table_id)) {
            co_return tasks::task_manager::task::progress{};
        }
        const auto& tmap = tm->tablets().get_tablet_map(tm->tablets().get_base_table(exp.table_id));
        double left = 0;
        for (auto tid : tmap.tablet_ids()) {
            auto* trinfo = tmap.get_tablet_transition_info(tid);
            if (std::ranges::binary_search(tmap.get_tablet_info(tid).pending_alternator_exports, exp.export_id)
                    || (trinfo && trinfo->transition == locator::tablet_transition_kind::alternator_export && trinfo->alternator_export_id == exp.export_id)) {
                ++left;
            }
            co_await coroutine::maybe_yield();
        }
        double total = tmap.tablet_count();
        co_return tasks::task_manager::task::progress{.completed = total - left, .total = total};
    }
};

export_service::export_service(sharded<service::storage_proxy>& proxy, sharded<service::storage_service>& ss,
        netw::messaging_service& ms, sharded<db::system_keyspace>& sys_ks, tasks::task_manager& tm)
    : _proxy(proxy)
    , _ss(ss)
    , _ms(ms)
    , _sys_ks(sys_ks)
    , _tm(tm)
    , _task_module(make_shared<export_task_module>(tm))
{
    namespace sm = seastar::metrics;
    _metrics.add_group("alternator", {
        sm::make_counter("export_tablets", _stats.tablets_exported,
                sm::description("number of tablets that this shard exported to S3")),
        sm::make_counter("export_tablet_failures", _stats.tablet_export_failures,
                sm::description("number of attempts of this shard to export a tablet to S3 that failed")),
        sm::make_counter("export_items", _stats.items_exported,
                sm::description("number of items that this shard exported to S3")),
        sm::make_counter("export_bytes", _stats.bytes_exported,
                sm::description("number of bytes of data files that this shard uploaded to S3")),
        sm::make_counter("exports_finalized", _stats.exports_finalized,
                sm::description("number of exports to S3 whose manifests this shard wrote")),
        sm::make_gauge("export_tablets_running", _stats.tablet_exports_running,
                sm::description("number of tablets that this shard is exporting to S3 now")),
    });
}

export_service::~export_service() = default;

future<> export_service::start() {
    _tm.register_module(_task_module->get_name(), _task_module);
    if (this_shard_id() == 0) {
        _task_module->make_virtual_task<export_virtual_task>(*this);
    }
    ser::alternator_export_rpc_verbs::register_alternator_export_tablet(&_ms,
            [this] (raft::server_id dst_id, locator::global_tablet_id gid, utils::UUID export_id) {
        return _ss.local().handle_raft_rpc(dst_id, [&container = container(), gid, export_id] (service::storage_service& ss) {
            return ss.do_tablet_operation(gid, "Alternator export",
                    [&container, gid, export_id] (locator::tablet_metadata_guard& guard) -> future<service::tablet_operation_result> {
                auto& tmap = guard.get_tablet_map();
                auto* trinfo = tmap.get_tablet_transition_info(gid.tablet);
                // The coordinator may have moved on, e.g. after the export was aborted.
                if (!trinfo || trinfo->transition != locator::tablet_transition_kind::alternator_export
                        || trinfo->alternator_export_id != export_id || !trinfo->session_id) {
                    throw std::runtime_error(fmt::format("Tablet {} is not being exported by export {}", gid, export_id));
                }
                auto my_id = guard.get_token_metadata()->get_topology().my_host_id();
                if (!trinfo->alternator_export_worker || trinfo->alternator_export_worker->host != my_id) {
                    throw std::runtime_error(fmt::format("Tablet {} of export {} is exported by {}, not by this node",
                            gid, export_id, trinfo->alternator_export_worker));
                }
                auto shard = trinfo->alternator_export_worker->shard;
                auto range = tmap.get_token_range(gid.tablet);
                auto session = trinfo->session_id;
                co_return co_await container.invoke_on(shard, [gid, export_id, session, range] (export_service& es) {
                    return es.export_tablet(gid, export_id, session, range);
                });
            }).then([] (service::tablet_operation_result res) {
                return std::get<service::tablet_operation_alternator_export_result>(std::move(res));
            });
        });
    });
    ser::alternator_export_rpc_verbs::register_alternator_export_finalize(&_ms,
            [this] (raft::server_id dst_id, utils::UUID export_id) {
        return _ss.local().handle_raft_rpc(dst_id, [&container = container(), export_id] (service::storage_service& ss) {
            return container.local().finalize(export_id);
        });
    });
    return make_ready_future<>();
}

future<> export_service::stop() {
    co_await ser::alternator_export_rpc_verbs::unregister(&_ms);
    _as.request_abort();
    co_await _gate.close();
    co_await _task_module->stop();
}

future<service::tablet_operation_alternator_export_result> export_service::export_tablet(locator::global_tablet_id gid,
        utils::UUID export_id, service::session_id session, dht::token_range range) {
    auto holder = _gate.hold();
    ++_stats.tablet_exports_running;
    auto running = defer([this] () noexcept { --_stats.tablet_exports_running; });
    auto& db = _proxy.local().local_db();
    co_await coroutine::switch_to(db.get_export_import_scheduling_group());

    // Aborting the export closes the session of the tablet's transition, so it stops this.
    service::session_topology_guard session_guard(session);
    abort_source as;
    auto session_sub = utils::chain_abort_source(as, session_guard.abort_source());
    auto stop_sub = utils::chain_abort_source(as, _as);

    service::tablet_operation_alternator_export_result result;
    try {
        auto exp = co_await _sys_ks.local().get_alternator_export(export_id);
        if (!exp || exp->export_status != db::system_keyspace::alternator_export_status::in_progress) {
            throw std::runtime_error(fmt::format("Export {} is no longer in progress", export_id));
        }
        auto target = get_export_target(*exp);
        schema_ptr schema;
        try {
            // gid is a tablet of the base table, if the exported table is colocated with one.
            schema = db.find_schema(exp->table_id);
        } catch (const data_dictionary::no_such_column_family&) {
            throw export_failure("TableNotFoundException", "The table was deleted during the export");
        }
        auto s3 = get_s3_client(db);
        auto key_prefix = export_s3_key_prefix(target.prefix, export_id);

        // As DynamoDB does, write this empty object before the data. It shows that the bucket is
        // writable. Each tablet writes it, and the first one to fail reports a bad bucket.
        try {
            co_await s3.client->put_object(s3_object_name(target.bucket, key_prefix + "_started"), temporary_buffer<char>(), s3::object_metadata{}, &as);
        } catch (...) {
            std::rethrow_exception(classify_s3_error(std::current_exception()));
        }

        // Each attempt to export the tablet writes its own data file, named after the session of
        // its transition: an attempt that the coordinator gave up on can still be running, and
        // must not overwrite the data file of a later one. Finalization deletes the data files that
        // are not in the manifest. The name is short (64 bits), because DynamoDB accepts an S3Prefix
        // of up to 948 characters, and the whole key must fit in the 1024 bytes of an S3 key.
        auto data_file_key = fmt::format("{}data/{:016x}.json.gz", key_prefix,
                uint64_t(session.uuid().get_most_significant_bits() ^ session.uuid().get_least_significant_bits()));
        elogger.debug("Export {}: exporting tablet {} to s3://{}/{}", export_id, gid, target.bucket, data_file_key);

        int64_t item_count = 0;
        auto pipeline = co_await create_sink_pipeline(s3_target_config{s3.client, s3_object_name(target.bucket, data_file_key), &as}, gzip_compression{});
        // flush_and_close() is asynchronous and mandatory, so the scan's outcome is kept and
        // rethrown after it.
        auto scan = co_await coroutine::as_future(export_scan_token_range(_proxy.local(), schema, range, as, empty_service_permit(),
                [&pipeline, &item_count, this] (rjson::value item) -> future<> {
            co_await utils::get_local_injector().inject("alternator_export_tablet_pause",
                    [] (auto& handler) -> future<> {
                        co_await handler.wait_for_message(std::chrono::steady_clock::now() + std::chrono::minutes{5});
                    });
            rjson::value wrapper = rjson::empty_object();
            rjson::add(wrapper, "Item", std::move(item));
            co_await pipeline->process(wrapper);
            ++item_count;
            ++_stats.items_exported;
        }));
        auto flushed = co_await coroutine::as_future(pipeline->flush_and_close());
        pipeline.reset();
        if (scan.failed()) {
            flushed.ignore_ready_future();
            std::rethrow_exception(scan.get_exception());
        }
        if (flushed.failed()) {
            std::rethrow_exception(classify_s3_error(flushed.get_exception()));
        }
        auto uploaded = flushed.get();
        result.data_file_key = std::move(data_file_key);
        result.etag = std::move(uploaded.etag);
        result.md5 = std::move(uploaded.md5);
        result.item_count = item_count;
        result.size_bytes = uploaded.size_in_bytes;
        ++_stats.tablets_exported;
        _stats.bytes_exported += uploaded.size_in_bytes;
        elogger.debug("Export {}: exported tablet {}, {} items", export_id, gid, item_count);
    } catch (const export_failure& e) {
        ++_stats.tablet_export_failures;
        elogger.warn("Export {}: export of tablet {} failed: {}", export_id, gid, e.what());
        result.failure_code = e.code();
        result.failure_message = e.what();
    } catch (const api_error& e) {
        // E.g. a keyspace without replicas in the datacenter, see export_scan_token_range().
        ++_stats.tablet_export_failures;
        elogger.warn("Export {}: export of tablet {} failed: {}", export_id, gid, e.what());
        result.failure_code = e._type;
        result.failure_message = e._msg;
    } catch (...) {
        ++_stats.tablet_export_failures;
        elogger.info("Export {}: export of tablet {} failed, the topology coordinator will retry it: {}",
                export_id, gid, std::current_exception());
        throw;
    }
    co_return result;
}

future<service::alternator_export_finalize_result> export_service::finalize(utils::UUID export_id) {
    auto holder = _gate.hold();
    auto& db = _proxy.local().local_db();
    co_await coroutine::switch_to(db.get_export_import_scheduling_group());

    service::alternator_export_finalize_result result;
    try {
        auto exp = co_await _sys_ks.local().get_alternator_export(export_id);
        if (!exp || exp->export_status != db::system_keyspace::alternator_export_status::in_progress) {
            throw std::runtime_error(fmt::format("Export {} is no longer in progress", export_id));
        }
        auto target = get_export_target(*exp);
        auto files = co_await _sys_ks.local().get_alternator_export_files(export_id);
        auto s3 = get_s3_client(db);
        auto key_prefix = export_s3_key_prefix(target.prefix, export_id);
        auto data_prefix = key_prefix + "data/";

        // Delete the data files of attempts which did not make it into the manifest.
        std::unordered_set<sstring> committed;
        for (const auto& f : files) {
            committed.insert(f.data_file_key);
        }
        std::vector<sstring> orphans;
        {
            // Not deferred_close(): it waits for close() with get(), which works only in a seastar
            // thread, and aborts a coroutine whose lister has not closed yet.
            auto lister = abstract_lister::make<s3::client::bucket_lister>(s3.client, target.bucket, data_prefix);
            std::exception_ptr listing_error;
            try {
                while (auto entry = co_await lister.get()) {
                    auto key = data_prefix + entry->name;
                    if (!committed.contains(key)) {
                        orphans.push_back(std::move(key));
                    }
                }
            } catch (...) {
                listing_error = std::current_exception();
            }
            co_await lister.close();
            if (listing_error) {
                std::rethrow_exception(listing_error);
            }
        }
        if (!orphans.empty()) {
            elogger.info("Export {}: deleting {} data files of failed attempts", export_id, orphans.size());
            co_await s3.client->delete_objects(target.bucket, orphans, &_as);
        }

        // manifest-files.json - JSON lines, one object for each data file.
        int64_t item_count = 0;
        int64_t size_bytes = 0;
        std::string manifest_files;
        for (const auto& f : files) {
            rjson::value entry = rjson::empty_object();
            rjson::add(entry, "itemCount", rjson::value(f.item_count));
            rjson::add(entry, "md5Checksum", rjson::from_string(f.md5));
            rjson::add(entry, "etag", rjson::from_string(f.etag));
            rjson::add(entry, "dataFileS3Key", rjson::from_string(f.data_file_key));
            manifest_files += rjson::print(entry);
            manifest_files += '\n';
            item_count += f.item_count;
            size_bytes += f.size_bytes;
            co_await coroutine::maybe_yield();
        }
        auto manifest_files_key = co_await put_manifest(*s3.client, target.bucket, key_prefix, "manifest-files", std::move(manifest_files), _as);

        rjson::value summary = rjson::empty_object();
        rjson::add(summary, "version", "2020-06-30");
        rjson::add(summary, "exportArn", rjson::from_string(exp->export_arn));
        rjson::add(summary, "startTime", rjson::from_string(format_manifest_time(exp->accepted_at)));
        rjson::add(summary, "endTime", rjson::from_string(format_manifest_time(db_clock::now())));
        rjson::add(summary, "tableArn", rjson::from_string(target.table_arn));
        rjson::add(summary, "tableId", rjson::from_string(fmt::to_string(exp->table_id)));
        // The scan is not a snapshot: it reads each tablet at a different time, between startTime
        // and endTime. exportTime is the requested time.
        rjson::add(summary, "exportTime", rjson::from_string(format_manifest_time(exp->export_time)));
        rjson::add(summary, "s3Bucket", rjson::from_string(target.bucket));
        // DynamoDB writes null if the request has no S3Prefix.
        rjson::add(summary, "s3Prefix", target.prefix.empty() ? rjson::null_value() : rjson::from_string(target.prefix));
        // Alternator does not know the encryption of the bucket.
        rjson::add(summary, "s3SseAlgorithm", rjson::null_value());
        rjson::add(summary, "s3SseKmsKeyId", rjson::null_value());
        rjson::add(summary, "manifestFilesS3Key", rjson::from_string(manifest_files_key));
        // ScyllaDB does not bill exports. This is the size of the data files, as in DescribeExport.
        rjson::add(summary, "billedSizeBytes", rjson::value(size_bytes));
        rjson::add(summary, "itemCount", rjson::value(item_count));
        rjson::add(summary, "outputFormat", "DYNAMODB_JSON");
        result.manifest_key = co_await put_manifest(*s3.client, target.bucket, key_prefix, "manifest-summary", rjson::print(summary), _as);
        ++_stats.exports_finalized;
    } catch (const export_failure& e) {
        result.failure_code = e.code();
        result.failure_message = e.what();
    } catch (...) {
        auto ep = classify_s3_error(std::current_exception());
        try {
            std::rethrow_exception(ep);
        } catch (const export_failure& e) {
            result.failure_code = e.code();
            result.failure_message = e.what();
        }
    }
    co_return result;
}

} // namespace alternator
