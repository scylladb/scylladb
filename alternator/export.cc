/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "alternator/export.hh"
#include "alternator/error.hh"
#include "alternator/executor.hh"
#include "alternator/executor_util.hh"

#include "bytes.hh"
#include "cdc/log.hh"
#include "cql3/query_options.hh"
#include "cql3/result_set.hh"
#include "cql3/selection/selection.hh"
#include "db_clock.hh"
#include "db/config.hh"
#include "db/consistency_level.hh"
#include "db/consistency_level_type.hh"
#include "db/object_storage_endpoint_param.hh"
#include "db/system_distributed_keyspace.hh"
#include "db/timeout_clock.hh"
#include "dht/i_partitioner.hh"
#include "exceptions/exceptions.hh"
#include "gms/feature_service.hh"
#include "gms/gossiper.hh"
#include "gms/i_endpoint_state_change_subscriber.hh"
#include "locator/host_id.hh"
#include "locator/token_metadata.hh"
#include "query/query-request.hh"
#include "replica/database.hh"
#include "schema/schema.hh"
#include "service_permit.hh"
#include "service/client_state.hh"
#include "service/pager/paging_state.hh"
#include "service/pager/query_pagers.hh"
#include "service/paxos/paxos_state.hh"
#include "service/storage_proxy.hh"
#include "sstables/object_storage_client.hh"
#include "sstables/sstables_manager.hh"
#include "types/types.hh"
#include "utils/assert.hh"
#include "utils/base64.hh"
#include "utils/chunked_vector.hh"
#include "utils/error_injection.hh"
#include "utils/exceptions.hh"
#include "utils/hashers.hh"
#include "utils/overloaded_functor.hh"
#include "utils/rjson.hh"
#include "utils/s3/client.hh"
#include "utils/utf8.hh"
#include "utils/UUID.hh"
#include <seastar/core/coroutine.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/iostream.hh>
#include <seastar/core/on_internal_error.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/temporary_buffer.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/coroutine/switch_to.hh>
#include <seastar/util/defer.hh>
#include <seastar/util/log.hh>

#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <cmath>
#include <exception>
#include <limits>
#include <optional>
#include <ranges>
#include <stdexcept>
#include <string_view>
#include <string>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>
#include <zlib.h>
#include <fmt/format.h>

namespace alternator {

// Helper functions for the export to S3 metadata in the system_distributed keyspace.
// There are two tables:
// 1) `alternator_export_to_s3_exports` - the key is the export ARN. Has the export metadata
//    (table id, client token, status, timestamps, etc.).
// 2) `alternator_export_to_s3_client_tokens` - maps client tokens to export ARNs, with the
//    original request, for idempotent retries.
// For the schemas, see db/system_distributed_keyspace.cc.
// All writes to these tables must use the helper functions, which apply the correct
// conditions. db::alternator_export_table_helper does the CQL. The functions below only
// convert the rows.

// Identifies one incarnation of a node: host_id and gossip generation. The value changes
// after a restart, and after a restart of gossip (`nodetool disablegossip` and `enablegossip`):
// both increase the gossip generation. The export and the garbage collector
// use this.
// The `node_id` columns store it as "{host_id}:{gossip_generation}".
// A default value (a null host_id) means "no node".
struct live_node_identifier {
    locator::host_id host_id;
    std::uint32_t gossip_generation = 0;

    sstring to_string() const {
        if (!host_id) {
            return sstring();
        }
        return fmt::format("{}:{}", host_id, gossip_generation);
    }

    // Parses the value of to_string(). Returns a default value for empty or incorrect input.
    static live_node_identifier from_string(std::string_view str);

    auto operator<=>(const live_node_identifier&) const = default;
};

// A row of the client token table, used as db/ returns it, like export_row.
using client_row = db::alternator_export_table_helper::client_token_row;

} // namespace alternator

template <> struct fmt::formatter<alternator::live_node_identifier> : fmt::formatter<string_view> {
    auto format(const alternator::live_node_identifier& id, fmt::format_context& ctx) const {
        return fmt::format_to(ctx.out(), "{}", id.to_string());
    }
};

namespace alternator {

static logging::logger xlogger("alternator-export");

// TTL of export rows. Each write of a row sets it (see insert_export() below).
// DynamoDB keeps the export history (DescribeExport / ListExports) for 90 days.
static constexpr std::chrono::seconds export_row_ttl = std::chrono::days(90);

live_node_identifier live_node_identifier::from_string(std::string_view str) {
    if (str.empty()) {
        return live_node_identifier{};
    }
    auto pos = str.rfind(':');
    if (pos == std::string_view::npos || pos == 0) {
        xlogger.warn("Invalid node_id format: {}", str);
        return live_node_identifier{};
    }
    std::uint32_t generation = 0;
    auto gen_str = str.substr(pos + 1);
    auto [ptr, ec] = std::from_chars(gen_str.data(), gen_str.data() + gen_str.size(), generation);
    if (ec != std::errc() || ptr != gen_str.data() + gen_str.size()) {
        xlogger.warn("Invalid node_id format: {}", str);
        return live_node_identifier{};
    }
    locator::host_id host_id;
    try {
        host_id = locator::host_id(utils::UUID(str.substr(0, pos)));
    } catch (...) {
        xlogger.warn("Invalid node_id format: {}", str);
        return live_node_identifier{};
    }
    return live_node_identifier{ .host_id = host_id, .gossip_generation = generation };
}


// Returns nullopt if it inserted the row, and the existing row if a row with the same ARN is
// already there.
static future<std::optional<export_row>> insert_export(db::system_distributed_keyspace& sdks, const export_row& row) {
    db::alternator_export_table_helper helper(sdks.qp());
    // Set the TTL on insert. update_export() cannot change the row marker, so a row inserted
    // without a TTL does not expire.
    co_return co_await helper.insert_export(row, export_row_ttl);
}

// Each write sets the TTL, see insert_export().
static future<bool> update_export(db::system_distributed_keyspace& sdks, const export_row& row, const sstring& old_export_status,
        const sstring& old_node_id) {
    db::alternator_export_table_helper helper(sdks.qp());
    co_return co_await helper.update_export(row, old_export_status, old_node_id, export_row_ttl);
}

// Replaces each byte which starts an invalid UTF-8 sequence with '?'. failure_message is a text
// column, which refuses invalid UTF-8, and an S3 server can send such an error message. A refused
// value would fail each retry of write_final_export_row().
static sstring to_valid_utf8(std::string_view s) {
    auto data = [] (std::string_view s) { return reinterpret_cast<const uint8_t*>(s.data()); };
    if (utils::utf8::validate(data(s), s.size())) {
        return sstring(s);
    }
    std::string result;
    result.reserve(s.size());
    while (auto pos = utils::utf8::validate_with_error_position(data(s), s.size())) {
        result.append(s.substr(0, *pos));
        result.push_back('?');
        s.remove_prefix(*pos + 1);
    }
    result.append(s);
    return sstring(result);
}

// Makes `row` a FAILED row. update_export() writes all columns, so this also clears the fields
// that only a COMPLETED row has.
static void set_failed(export_row& row, std::string_view failure_code, std::string_view failure_message) {
    row.export_status = "FAILED";
    row.failure_code = sstring(failure_code);
    row.failure_message = to_valid_utf8(failure_message);
    row.completed_at = db_clock::now();
    row.export_manifest = std::nullopt;
    row.item_count = std::nullopt;
    row.billed_size_bytes = std::nullopt;
}

// One attempt of write_final_export_row(). The conditional update fails if there is no row
// (the export can fail before the row is written). Then we insert the row. If the insert
// fails, a row exists that we must not overwrite, unless it is our IN_PROGRESS row.
static future<bool> try_write_final_export_row(db::system_distributed_keyspace& sdks, const export_row& row) {
    // Tests fail this write, to make write_final_export_row() retry it.
    utils::get_local_injector().inject("alternator_export_to_s3_final_write",
            [] { throw std::runtime_error("injected failure alternator_export_to_s3_final_write"); });
    // Tests make the update miss the row, as the case below does.
    if (!utils::get_local_injector().enter("alternator_export_to_s3_final_write_update_not_applied")
            && co_await update_export(sdks, row, "IN_PROGRESS", row.node_id)) {
        co_return true;
    }
    auto existing_row = co_await insert_export(sdks, row);
    if (!existing_row) {
        co_return true;
    }
    // The update can miss our IN_PROGRESS row. If its insert timed out after only a minority of
    // the replicas accepted it, the Paxos round of the update may not see it, and the Paxos
    // round of the insert above then completes it. Without a second update, the row would stay
    // IN_PROGRESS, and the garbage collector does not take the rows of a running node.
    if (existing_row->export_status == "IN_PROGRESS" && existing_row->node_id == row.node_id
            && existing_row->client_token == row.client_token) {
        co_return co_await update_export(sdks, row, "IN_PROGRESS", row.node_id);
    }
    co_return false;
}

// Writes the terminal state (COMPLETED / FAILED) of an `IN_PROGRESS` export row of this node.
// Retries while the write throws. Each attempt is conditional (a write that timed out can still
// apply).
// We must not stop retrying: the garbage collector does not collect rows of a node that can
// still run them (see `running_node_ids`). Without this write, the row stays `IN_PROGRESS`
// until the node restarts or the TTL expires.
// Returns false if the row is not IN_PROGRESS under this node: the garbage collector took it, or
// an earlier attempt that timed out applied.
// Throws if `as` is aborted (the node stops). Then the garbage collector of the next
// incarnation collects the row.
// The retries can take long. The request path cannot wait, so it writes with
// try_write_final_export_row() and hands the retries to finish_export_in_background().
static future<bool> write_final_export_row(db::system_distributed_keyspace& sdks, const export_row& row, abort_source& as) {
    constexpr std::chrono::seconds first_retry_delay{1};
    constexpr std::chrono::seconds max_retry_delay{60};
    for (auto delay = first_retry_delay; ; delay = std::min(delay * 2, max_retry_delay)) {
        try {
            co_return co_await try_write_final_export_row(sdks, row);
        } catch (...) {
            xlogger.warn("Export {}: failed to write the final state {}, retrying in {}s: {}",
                    row.export_arn, row.export_status, delay.count(), std::current_exception());
        }
        co_await seastar::sleep_abortable(delay, as);
    }
}

// `query_processor` throws the coordinator errors. Convert overload and rate limit errors to
// RequestLimitExceeded, so that the client retries (the same as
// create_api_error_from_coordinators_exception() does for data tables).
// The reads below convert errors for all callers. Only the garbage collector scans all the client
// tokens, and it calls the helper directly, thus that read does not convert the errors. For
// writes, the request path converts the errors. Background fibers retry all errors.
template <typename T>
static future<T> translate_coordinator_errors(future<T> f) {
    try {
        co_return co_await std::move(f);
    } catch (const exceptions::rate_limit_exception& e) {
        throw api_error::request_limit_exceeded(e.what());
    } catch (const exceptions::overloaded_exception& e) {
        throw api_error::request_limit_exceeded(e.what());
    }
}

// `qs` is the query state of the client request. Background fibers give null, and the read
// uses the internal query state.
static future<std::optional<client_row>> get_client_row(db::system_distributed_keyspace& sdks, const sstring& client_token,
        service::query_state* qs = nullptr) {
    db::alternator_export_table_helper helper(sdks.qp());
    co_return co_await translate_coordinator_errors(helper.get_client_token(client_token, qs));
}

static future<std::optional<export_row>> get_export(db::system_distributed_keyspace& sdks, const sstring& export_arn,
        service::query_state* qs = nullptr) {
    db::alternator_export_table_helper helper(sdks.qp());
    co_return co_await translate_coordinator_errors(helper.get_export(export_arn, qs));
}

// The export columns that ListExports and the garbage collector use. ExportType comes from
// `request`.
using export_summary_row = db::alternator_export_table_helper::export_summary_row;

// Returns all exports, in no specified order. If set, `as` aborts the scan.
static future<utils::chunked_vector<export_summary_row>> get_all_exports(db::system_distributed_keyspace& sdks,
        const abort_source* as = nullptr, service::query_state* qs = nullptr) {
    db::alternator_export_table_helper helper(sdks.qp());
    co_return co_await translate_coordinator_errors(helper.get_all_exports(as, qs));
}

// Interfaces for `sink` / `source` pipelines.
// The `sink` pipeline consists of 3 stages:
//   - formatter (implements public interface `export_pipeline_interface`) - serializes rjson::value as-is to simple binary format (JSON lines, Ion, CSV are required by Amazon specs),
//   - compressor (implements `compression_interface`) - optionally compresses the data - Amazon S3 requires support for gzip compression,
//   - writer (implements `storage_sink_interface`) - writes the data to the storage (e.g. S3 or in-memory).
// After construction user is expected to call `export_pipeline_interface::process()` with an item to export,
// which will call a compressor and a writer for that item. After that the future will complete and user is free to call
// `export_pipeline_interface::process()` with another item. Once all items are processed, user is expected to call
// `export_pipeline_interface::flush_and_close()` to finalize the pipeline - the call is cascaded down the pipeline
// (`compression_interface::flush_and_close()`, then `storage_sink_interface::flush_and_close()`), flushing whatever is still
// buffered and returning the `export_pipeline_interface::result` (etag, md5 and size) of the written object. The call is
// mandatory - without it part of the data might not be written - and must be done exactly once, with no `process()` calls after it.

struct storage_sink_interface {
    virtual future<> write(std::span<const std::byte>) = 0;
    virtual future<export_pipeline_interface::result> flush_and_close() = 0;
    virtual ~storage_sink_interface() = default;
};

struct compression_interface {
    virtual future<> compress(std::span<const std::byte>) = 0;
    virtual future<export_pipeline_interface::result> flush_and_close() = 0;
    virtual ~compression_interface() = default;
};

// The `source` pipeline consists of 3 stages:
//   - reader (implements `source_interface`) - reads the data from the storage (e.g. S3 or in-memory).
//   - decompressor (implements `decompression_interface`) - optionally decompresses the data - Amazon S3 requires support for gzip compression,
//   - parser (implements `parsing_interface`) - deserializes binary data to rjson::value as-is (JSON lines, Ion, CSV are required by Amazon specs),
// After pipeline construction (see `create_**` family of factory functions in header `export.hh`) user is expected to
// call `import_pipeline_interface::read_all()`. This will read all data from the source (implementing `source_interface`), calling `read_some()` in a loop, for each blob
// calling `decompression_interface::decompress()` with it, which will - optionally - decompress it,
// then calling `parsing_interface::parse()` with the decompressed data. The `parse()` call will invoke the `on_item` (passed to the pipeline factory function) callback
// for each parsed item. Once all data is read, `read_all()` future will complete. After that user is expected to call `import_pipeline_interface::close()` to finalize the pipeline.
struct source_interface {
    virtual future<std::span<const std::byte>> read_some() = 0;
    virtual future<> close() = 0;
    virtual ~source_interface() = default;
};

struct parsing_interface {
    virtual future<> parse(std::span<const std::byte>) = 0;
    virtual future<> close() = 0;
    virtual void cancel() noexcept = 0;
    virtual ~parsing_interface() = default;
};

struct decompression_interface {
    virtual future<> decompress(std::span<const std::byte>) = 0;
    virtual future<> close() = 0;
    virtual void cancel() noexcept = 0;
    virtual ~decompression_interface() = default;
};

// Accumulates the summary of the bytes handed to a storage sink - their total size and md5 digest -
// and turns it into the `export_pipeline_interface::result` reported by `flush_and_close()`.
// Shared by all sinks, so that every one of them reports the summary the same way. The etag is the
// one part of the summary the builder cannot know, so the sink hands it in - see the two finalizers.
class sink_result_builder {
    md5_hasher _md5;
    size_t _total_size = 0;

    export_pipeline_interface::result build(sstring etag, const bytes& md5) {
        auto md5_encoded = base64_encode(md5);
        return export_pipeline_interface::result{
            .etag = std::move(etag),
            .md5 = std::move(md5_encoded),
            .size_in_bytes = _total_size
        };
    }
public:
    void update(std::span<const std::byte> data) {
        _total_size += data.size();
        _md5.update(reinterpret_cast<const char*>(data.data()), data.size());
    }
    // An object uploaded in several parts gets an etag which is not the md5 of its content, so the
    // S3 sink cannot compute the etag itself and passes in the one from S3's reply to the request
    // that created the object. This function is meant for such sinks.
    export_pipeline_interface::result finalize(sstring etag) {
        return build(std::move(etag), _md5.finalize());
    }
    // For sinks which have no etag of their own - the in-memory test sink. Amazon S3 reports the hex
    // md5 of the content as the etag of an object uploaded in a single part, so report the same here.
    export_pipeline_interface::result finalize_with_md5_etag() {
        auto md5 = _md5.finalize();
        return build(to_hex(md5), md5);
    }
};

// In memory sink - stores data to a caller owned in_memory_test_storage buffer object.
// Single threaded, single "file" use only.
class in_memory_storage_sink : public storage_sink_interface {
    std::shared_ptr<in_memory_test_storage> _storage;
    sink_result_builder _result;
public:
    explicit in_memory_storage_sink(std::shared_ptr<in_memory_test_storage> storage)
        : _storage(std::move(storage)) {}

    future<> write(std::span<const std::byte> data) override {
        _storage->append(data);
        _result.update(data);
        co_return;
    }
    future<export_pipeline_interface::result> flush_and_close() override {
        _storage->flush_write();
        co_return _result.finalize_with_md5_etag();
    }
};

// No compression compressor - passes data further down the pipeline.
class noop_compressor : public compression_interface {
    std::unique_ptr<storage_sink_interface> _sink;

public:
    // Nothing here can fail, so the sink is taken over right away - see gzip_compressor below for
    // why a stage of the pipeline takes over the stage below it only once it no longer can.
    explicit noop_compressor(std::unique_ptr<storage_sink_interface>&& sink) : _sink(std::move(sink)) {}

    future<> compress(std::span<const std::byte> data) override {
        co_await _sink->write(data);
    }
    future<export_pipeline_interface::result> flush_and_close() override {
        return _sink->flush_and_close();
    }
};

// Gzip compressor - compresses data using gzip format and writes compressed chunks to the storage sink.
// Not every call to compress() produces output; zlib may buffer data internally.
// All data is guaranteed to be flushed when flush_and_close() is called.
class gzip_compressor : public compression_interface {
    std::unique_ptr<storage_sink_interface> _sink;
    z_stream _zs = {};
    static constexpr size_t _buf_size = 4096;
    // Upper bound on the input handed to a single deflate() call - see compress().
    static constexpr size_t _max_input_size = 16 * 1024;

    // Calls deflate() until a call leaves room in the output buffer, writing out whatever it produced.
    // Leftover output space is how zlib signals that it is done with what it was given, so the single
    // condition covers both callers: with Z_NO_FLUSH (compress()) it means the input has been consumed,
    // with Z_FINISH (flush_and_close()) it means deflate() has returned Z_STREAM_END.
    future<> deflate_to_sink(int flush_type) {
        do {
            std::array<std::byte, _buf_size> output;
            _zs.next_out = reinterpret_cast<Bytef*>(output.data());
            _zs.avail_out = _buf_size;

            int ret = deflate(&_zs, flush_type);
            if (ret < Z_OK) {
                throw std::runtime_error(fmt::format("Alternator S3 export pipeline: gzip compression {}error (deflate returned {}): {}",
                        flush_type == Z_FINISH ? "flush " : "", ret, _zs.msg ? _zs.msg : "<no message>"));
            }

            auto produced = _buf_size - _zs.avail_out;
            if (produced > 0) {
                co_await _sink->write(std::span<const std::byte>(output.data(), produced));
            }
        } while (_zs.avail_out == 0);
    }

public:
    // Takes the sink over only once zlib is initialized. Initialization can fail - deflateInit2()
    // reports Z_MEM_ERROR when zlib's internal state fails to allocate - and a storage sink
    // destroyed without flush_and_close() is not something a destructor can deal with: the S3
    // one leaks its upload stream together with a started multipart upload (see ~s3_storage_sink()).
    // Taking the parameter by reference rather than by value leaves the sink - and with it the
    // responsibility to close it asynchronously - with the caller until that can no longer happen.
    explicit gzip_compressor(std::unique_ptr<storage_sink_interface>&& sink) {
        auto ret = deflateInit2(&_zs, Z_DEFAULT_COMPRESSION, Z_DEFLATED, 16 + MAX_WBITS, 8, Z_DEFAULT_STRATEGY);
        if (ret != Z_OK) {
            throw std::runtime_error(fmt::format("Alternator S3 export pipeline: gzip compressor initialization error (deflateInit2 returned {}): {}", ret, _zs.msg ? _zs.msg : "<no message>"));
        }
        _sink = std::move(sink);
    }
    gzip_compressor(const gzip_compressor&) = delete;
    gzip_compressor(gzip_compressor&&) = delete;
    gzip_compressor& operator=(const gzip_compressor&) = delete;
    gzip_compressor& operator=(gzip_compressor&&) = delete;

    ~gzip_compressor() {
        deflateEnd(&_zs);
    }

    future<> compress(std::span<const std::byte> data) override {
        // A single deflate() call is CPU bound and returns only once it has consumed all of its
        // input or filled its output buffer, so bounding its cost means keeping both small. A
        // small output buffer alone is not enough: on compressible data - and serialized items
        // are - 4 KB of output can absorb megabytes of input, which is milliseconds of reactor
        // stall in one call. Feeding the input in slices of at most _max_input_size bounds the
        // work of each call regardless of the compression ratio; a preemption point between the
        // slices is what actually breaks the stall up, and it has to be here rather than next to
        // the sink write in deflate_to_sink(), because a slice may produce no output at all.
        while (!data.empty()) {
            auto chunk = data.first(std::min(data.size(), _max_input_size));
            data = data.subspan(chunk.size());
            _zs.next_in = reinterpret_cast<Bytef*>(const_cast<std::byte*>(chunk.data()));
            _zs.avail_in = static_cast<uInt>(chunk.size());

            co_await deflate_to_sink(Z_NO_FLUSH);

            co_await coroutine::maybe_yield();
        }
    }

    future<export_pipeline_interface::result> flush_and_close() override {
        std::exception_ptr exception = nullptr;
        try {
            _zs.next_in = nullptr;
            _zs.avail_in = 0;
            co_await deflate_to_sink(Z_FINISH);
        }
        catch (...) {
            exception = std::current_exception();
        }
        auto res = export_pipeline_interface::result{};
        try {
            res = co_await _sink->flush_and_close();
        } catch (...) {
            if (!exception) {
                exception = std::current_exception();
            }
        }
        if (exception) {
            std::rethrow_exception(exception);
        }
        co_return res;
    }
};

// Formatter that converts rjson::value item to single JSON line and passes it to the compressor.
// The line is terminated with a newline character, so that the source pipeline can parse it line by line.
class json_formatter : public export_pipeline_interface {
    std::unique_ptr<compression_interface> _sink;
public:
    json_formatter(std::unique_ptr<compression_interface> sink) : _sink(std::move(sink)) {}

    future<> process(const rjson::value &item) override {
        // TODO(rcybulski): this is extremely slow and naive - we need a streaming version of `rjson::print` here.
        auto line = rjson::print(item);
        line += "\n";
        co_await _sink->compress(std::as_bytes(std::span<const char>(line)));
    }
    future<result> flush_and_close() override {
        return _sink->flush_and_close();
    }
};

// In memory source object - reads data from a caller owned in_memory_test_storage buffer object.
// Single threaded, single "file" use only.
// Due to a low chunk size this is test only class.
class in_memory_source : public source_interface {
    std::shared_ptr<in_memory_test_storage> _storage;
    size_t _position = 0;

public:
    in_memory_source(std::shared_ptr<in_memory_test_storage> storage)
        : _storage(std::move(storage)) {}

    future<std::span<const std::byte>> read_some() override {
        auto data = _storage->data();
        auto* ptr = reinterpret_cast<const char*>(data.data());
        if (!ptr) {
            co_return std::span<const std::byte>{};
        }
        constexpr size_t chunk_size = 16;
        // We feed the data in small chunks here to test the pipeline.
        const auto n = std::min(chunk_size, data.size() - _position);
        const auto result = std::span<const std::byte>(reinterpret_cast<const std::byte*>(ptr + _position), n);
        _position += n;
        co_return result;
    }

    future<> close() override {
        _storage->flush_read();
        return make_ready_future();
    }
};

// No compression decompressor - passes data further up the pipeline.
class noop_decompressor : public decompression_interface {
    std::unique_ptr<parsing_interface> _parser;
public:
    noop_decompressor(std::unique_ptr<parsing_interface> parser) : _parser(std::move(parser)) {}

    future<> decompress(std::span<const std::byte> data) override {
        co_await _parser->parse(data);
    }
    void cancel() noexcept override {
        _parser->cancel();
    }
    future<> close() override {
        return _parser->close();
    }
};

// Gzip decompressor - decompresses gzip data and passes decompressed chunks to the parser.
class gzip_decompressor : public decompression_interface {
    std::unique_ptr<parsing_interface> _parser;
    z_stream _zs = {};
    // Set when inflate() reports the end of a gzip member, cleared when the next member is started.
    // At close() time it tells a complete object from a truncated one: zlib verifies the CRC32 and
    // ISIZE trailer - gzip's only integrity check - exclusively at the end of a member, so an
    // object that was cut short (an interrupted export, a partial download) decodes as far as it
    // goes and would otherwise be reported as a clean, complete import.
    bool _stream_ended = false;
    // Set by cancel(), so that close() does not report a truncated stream on top of whatever error
    // aborted the import in the first place.
    bool _cancelled = false;

    // True if we have not yet processed any data. Needed to distinguish between an empty stream
    // and a truncated one.
    bool _no_input_yet = true;

    static constexpr size_t _buf_size = 4096;

    // A gzip file may consist of several members concatenated (RFC 1952 2.2) - what pigz,
    // `cat a.gz b.gz` and any producer that compresses in chunks emit. zlib stops at the end of
    // each member and keeps returning Z_STREAM_END without consuming anything until the stream is
    // reset, so continuing into the next member has to be done explicitly.
    void start_next_member() {
        auto res = inflateReset(&_zs);
        if (res != Z_OK) {
            throw std::runtime_error(fmt::format("Alternator S3 import pipeline: gzip decompression error (inflateReset returned {}): {}", res, _zs.msg ? _zs.msg : "<no message>"));
        }
        _stream_ended = false;
    }

public:
    explicit gzip_decompressor(std::unique_ptr<parsing_interface> parser)
        : _parser(std::move(parser)) {
        auto res = inflateInit2(&_zs, 16 + MAX_WBITS);
        if (res != Z_OK) {
            throw std::runtime_error(fmt::format("Alternator S3 import pipeline: gzip decompression error (inflateInit2 returned {}): {}", res, _zs.msg ? _zs.msg : "<no message>"));
        }
    }
    gzip_decompressor(const gzip_decompressor&) = delete;
    gzip_decompressor(gzip_decompressor&&) = delete;
    gzip_decompressor& operator=(const gzip_decompressor&) = delete;
    gzip_decompressor& operator=(gzip_decompressor&&) = delete;

    ~gzip_decompressor() {
        inflateEnd(&_zs);
    }

    future<> decompress(std::span<const std::byte> data) override {
        if (data.empty()) {
            co_return;
        }

        _no_input_yet = false;

        // The previous chunk ended exactly on a member boundary, so this one opens a new member.
        if (_stream_ended) {
            start_next_member();
        }

        _zs.next_in = reinterpret_cast<Bytef*>(const_cast<std::byte*>(data.data()));
        _zs.avail_in = static_cast<uInt>(data.size());

        do {
            std::array<std::byte, _buf_size> output;
            _zs.next_out = reinterpret_cast<Bytef*>(output.data());
            _zs.avail_out = _buf_size;

            int ret = inflate(&_zs, Z_NO_FLUSH);
            if (ret != Z_OK && ret != Z_STREAM_END && ret != Z_BUF_ERROR) {
                throw api_error::validation(fmt::format("Alternator S3 import pipeline: gzip decompression error: {}", _zs.msg ? _zs.msg : "<no message>"));
            }

            auto produced = _buf_size - _zs.avail_out;
            if (produced > 0) {
                // The loop's preemption point: co_await yields once the task quota is used up, even on a ready future.
                co_await _parser->parse(std::span<const std::byte>(output.data(), produced));
            }

            if (ret == Z_STREAM_END) {
                _stream_ended = true;
                // Anything left in the input buffer belongs to the next member. Resetting only
                // when there is input left keeps an object whose last member ends on a chunk
                // boundary from being restarted into a member that never arrives.
                if (_zs.avail_in == 0) {
                    co_return;
                }
                start_next_member();
            } else if (ret == Z_BUF_ERROR && produced == 0) {
                // No progress is possible - inflate() needs more input than this chunk holds.
                // Every iteration hands zlib an empty _buf_size output buffer, so the only way it
                // can stall is on input, which means it has already taken the whole chunk into its
                // internal state - nothing of `data` is left to carry over, and the next chunk
                // resumes from there. If the object ends here instead, close() reports the
                // truncation. The check guards the carry-over-free assumption: `data` does not
                // outlive this call, so anything zlib left behind would be silently lost.
                if (_zs.avail_in != 0) {
                    on_internal_error(xlogger, "gzip decompression stalled with unconsumed input");
                }
                co_return;
            }
        } while (_zs.avail_in > 0 || _zs.avail_out == 0);
    }
    void cancel() noexcept override {
        inflateEnd(&_zs);
        _zs = {};
        _cancelled = true;
        _parser->cancel();
    }

    future<> close() override {
        // We consider stream of size 0 (_no_input_yet set to true) as valid, not truncated and empty stream
        // (this is done because AWS can produce .gz files of size 0 for empty partitions).
        if (_cancelled || _stream_ended || _no_input_yet) {
            co_return co_await _parser->close();
        }
        // Cancel the parser (to prevent any complaining from it) before throwing the error.
        _parser->cancel();
        throw api_error::validation("Alternator S3 import pipeline: gzip decompression error: truncated gzip stream");
    }
};

// Json parser that accumulates incoming data until it sees a newline character,
// then parses the accumulated line as JSON and invokes the on_item callback with the parsed rjson::value.
// The last line is parsed and sent to callback even if it doesn't end with a newline.
class json_parser : public parsing_interface {
    std::function<future<>(rjson::value)> _on_item;
    std::string _buffer;
public:
    json_parser(std::function<future<>(rjson::value)> on_item) : _on_item(std::move(on_item)) {}
    future<> parse(std::span<const std::byte> data) override {
        static constexpr const size_t maximum_buffer_size_in_mb = 16;

        auto sv = std::string_view(reinterpret_cast<const char*>(data.data()), data.size());
        size_t pos = 0;
        while (pos < sv.size()) {
            auto nl = sv.find('\n', pos);
            if (nl == std::string_view::npos) {
                nl = sv.size();
            }
            if (_buffer.size() + (nl - pos) > maximum_buffer_size_in_mb * 1024 * 1024) {
                throw api_error::payload_too_large(fmt::format("JSON line exceeds maximum buffer size of {} MB", maximum_buffer_size_in_mb));
            }
            _buffer.append(sv.substr(pos, nl - pos));
            // We found a newline character, so we have a complete line to process.
            if (nl < sv.size()) {
                // We ignore empty lines here as a good will (those should not happen in valid JSON input).
                if (!_buffer.empty()) {
                    auto _ = defer([&]() noexcept {
                        _buffer.clear();
                    });
                    co_await _on_item(rjson::parse(_buffer));
                    co_await coroutine::maybe_yield();
                }
            }
            pos = nl + 1;
        }
    }
    void cancel() noexcept override {
        _buffer.clear();
    }
    future<> close() override {
        if (!_buffer.empty()) {
            // Process any remaining data as a final line (even if it doesn't end with a newline).
            auto _ = defer([&]() noexcept {
                _buffer.clear();
            });
            co_await _on_item(rjson::parse(_buffer));
        }
        co_return;
    }
};

// S3 reports the etag as an RFC 9110 entity-tag, i.e. wrapped in double quotes. The manifest
// files report it the way DynamoDB does - as a bare string - so drop the quotes.
// The returned view points into the caller's buffer, which has to outlive it.
static std::string_view strip_etag_quotes(std::string_view etag) {
    if (etag.size() >= 2 && etag.starts_with('"') && etag.ends_with('"')) {
        etag.remove_prefix(1);
        etag.remove_suffix(1);
    }
    return etag;
}

/// Writes data to an S3 object. The data is passed to `s3::client` object, which will upload it to S3 asynchronously.
/// The upload is completed when `flush_and_close()` is called.
class s3_storage_sink : public storage_sink_interface {
    sstring _object_name;
    std::unique_ptr<output_stream<char>> _upload_stream;
    // A future that will produce the ETag value once the underlying sink's flush() resolves.
    // If the upload fails, it resolves exceptionally instead - with the flush()'s exception, or
    // with broken_promise if the sink got closed without ever being flushed. Whenever closing
    // the stream throws, flush_and_close() discards this future - with whatever exception it
    // carries - and propagates the close()'s exception instead, as that is the one describing
    // why the upload failed.
    future<sstring> _etag_future;
    sink_result_builder _result;
    bool _closed = false;

    // The number of parts in one piece of the jumbo sink: the default of the sink unless a test
    // sets a smaller value with an injection, so that a small data file has several pieces.
    static std::optional<unsigned> parts_per_piece() {
        return utils::get_local_injector().inject_parameter<unsigned>("alternator_export_to_s3_max_parts_per_piece");
    }

    // The target of the delegating constructor below - the sink and the etag future have to be
    // created before the member initialization starts, as a future has no default constructor.
    // If the allocation of the stream throws, sink_and_etag is destroyed while unwinding. A pair
    // destroys its members in reverse order, so the future goes away first - detaching itself
    // from its promise - and the sink, carrying that promise, only afterwards: nothing is left
    // to wait for and no exception is ever produced. The opposite order would not do: destroying
    // the sink first breaks the promise and leaves an exceptional future to be dropped. The
    // future cannot be ignore_ready_future()-d either: at this point it is still unresolved and
    // ignoring an unresolved future asserts.
    s3_storage_sink(sstring&& object_name, std::pair<data_sink, future<sstring>> sink_and_etag)
        : _object_name(std::move(object_name))
        , _upload_stream(std::make_unique<output_stream<char>>(std::move(sink_and_etag.first)))
        , _etag_future(std::move(sink_and_etag.second))
    {
    }

public:
    // The constructor above takes object_name by rvalue reference, so it stays intact until
    // it runs - the second argument may use it no matter in which order the arguments happen
    // to be evaluated. The client is not kept here: the sink the stream holds keeps it alive
    // for as long as the upload needs it.
    s3_storage_sink(shared_ptr<s3::client> client, sstring object_name, abort_source *as)
        : s3_storage_sink(std::move(object_name),
                          client->make_upload_jumbo_sink_and_get_etag(object_name, s3::object_metadata{}, parts_per_piece(), std::nullopt, as))
    {
    }
    ~s3_storage_sink() {
        if (!_closed) {
            // The stream still holds buffered data and, most likely, a started multipart upload.
            // Getting rid of them is asynchronous (see `upload_sink_base::close()`) and there is
            // nothing left here that could wait for it, while destroying the stream as-is would
            // trip output_stream's own assert. Report the bug and leak the stream instead - the
            // upload keeps the s3::client alive, so nothing dangles, and the operation that failed
            // to close the sink fails on its own, without taking the whole node down with it.
            on_internal_error_noexcept(xlogger, fmt::format("s3_storage_sink {} destroyed without calling flush_and_close() - it will leave leftovers in S3", _object_name));
            [[maybe_unused]] auto* leaked = _upload_stream.release();
            // _etag_future is destroyed unresolved, as the leaked sink never sets its promise.
        }
    }

    future<> write(std::span<const std::byte> data) override {
        if (_closed) {
            on_internal_error(xlogger, fmt::format("s3_storage_sink {} write called after flush_and_close", _object_name));
        }
        // we will return the future from write() directly, no need to add `co_await` here.
        _result.update(data);
        return _upload_stream->write(reinterpret_cast<const char*>(data.data()), data.size());
    }

    future<export_pipeline_interface::result> flush_and_close() override {
        if (_closed) {
            on_internal_error(xlogger, fmt::format("s3_storage_sink {} already closed", _object_name));
        }
        _closed = true;
        try {
            co_await _upload_stream->close();
        }
        catch(...) {
            // We will ignore _etag_future if the upload failed, as the tag holds no interest
            // then - but it has to be ignored explicitly, or seastar reports the exception it
            // carries as an ignored one. It is resolved by now even though close() threw:
            // output_stream::close() closes the sink whether flushing it succeeded or not,
            // and the sink resolves the tag before it finishes closing (see
            // make_upload_jumbo_sink_and_get_etag()).
            _etag_future.ignore_ready_future();
            throw;
        }
        auto etag = co_await std::move(_etag_future);
        auto stripped_etag = strip_etag_quotes(etag);
        // The upload itself succeeded, but S3 reported no tag the client could make sense of
        // (see make_upload_jumbo_sink_and_get_etag()) - the caller is the one expected to check
        // for that. The manifest describing the export has to carry the tag of the object, so
        // an export with no tag to report is of no use to anybody - fail it instead of handing
        // out a result with an empty etag.
        if (stripped_etag.empty()) {
            throw std::runtime_error(fmt::format("S3 reported no usable etag for the uploaded object {}", _object_name));
        }
        co_return _result.finalize(sstring(stripped_etag));
    }
};

/// Reads some data from an S3 object. Returns empty span when the S3 object is fully read.
class s3_storage_source : public source_interface {
    shared_ptr<s3::client> _client;
    sstring _object_name;
    abort_source *_as;
    temporary_buffer<char> _buffer;
    std::optional<input_stream<char>> _src;
public:
    s3_storage_source(shared_ptr<s3::client> client, sstring object_name, abort_source *as)
        : _client(std::move(client))
        , _object_name(std::move(object_name))
        , _as(as)
        , _src(_client->make_chunked_download_source(_object_name, s3::full_range, as))
    {
    }
    ~s3_storage_source() {
        SCYLLA_ASSERT(!_src && "s3_storage_source destroyed without calling close().");
    }

    future<std::span<const std::byte>> read_some() override {
        if (!_src) {
            on_internal_error(xlogger, fmt::format("s3_storage_source {} already closed", _object_name));
        }
        // An abort cuts the request in flight, but the download source still hands out the data
        // that it holds and the data that the connection received before the cut - possibly the
        // rest of the object. Check here, so that an abort fails the next read.
        if (_as) {
            _as->check();
        }
        try {
            _buffer = co_await _src->read();
        } catch (...) {
            // The HTTP client already reports a request that an abort cut short with the abort's
            // exception. This check is a guard: any read that fails after an abort reports the abort.
            if (_as) {
                _as->check();
            }
            throw;
        }
        co_return std::span<const std::byte>(reinterpret_cast<const std::byte*>(_buffer.get()), _buffer.size());
    }
    future<> close() override {
        if (_src) {
            auto z = std::exchange(_src, std::nullopt);
            co_await z->close();
        }
    }
};


/// Reads data from a source object (in-memory or S3) and feeds it through a decompression_interface.
/// read_all() streams the entire object, calling decompress() for each chunk.
class import_pipeline_impl : public import_pipeline_interface {
    std::unique_ptr<source_interface> _source;
    std::unique_ptr<decompression_interface> _decompressor;

public:
    import_pipeline_impl(std::unique_ptr<source_interface> source, std::unique_ptr<decompression_interface> decompressor) noexcept
        : _source(std::move(source))
        , _decompressor(std::move(decompressor))
    {
    }
    ~import_pipeline_impl() {
        SCYLLA_ASSERT(!_source && !_decompressor && "import_pipeline_impl destroyed without calling close().");
    }

    future<> read_all() override {
        if (!_source) {
            on_internal_error(xlogger, "import_pipeline_impl read_all() called after source was closed");
        }
        try {
            while (true) {
                auto buf = co_await _source->read_some();
                if (buf.empty()) {
                    break;
                }
                co_await _decompressor->decompress(buf);
            }
        }
        catch(...) {
            _decompressor->cancel();
            throw;
        }
    }
    future<> close() override {
        std::exception_ptr exception;

        if (_source) {
            try {
                auto z = std::exchange(_source, nullptr);
                co_await z->close();
            } catch(...) {
                if (!exception) {
                    exception = std::current_exception();
                }
            }
        }
        if (_decompressor) {
            try {
                auto z = std::exchange(_decompressor, nullptr);
                co_await z->close();
            } catch(...) {
                if (!exception) {
                    exception = std::current_exception();
                }
            }
        }
        if (exception) {
            std::rethrow_exception(std::move(exception));
        }
    }
};

// Note: `sink` is taken over by the created compressor only if the construction succeeds - on failure
// it is left with the caller, which has to close it asynchronously. See gzip_compressor's constructor.
static std::unique_ptr<compression_interface> make_compressor(compression_type compression, std::unique_ptr<storage_sink_interface>&& sink) {
    return std::visit(overloaded_functor{
        [&](const no_compression&) -> std::unique_ptr<compression_interface> {
            return std::make_unique<noop_compressor>(std::move(sink));
        },
        [&](const gzip_compression&) -> std::unique_ptr<compression_interface> {
            return std::make_unique<gzip_compressor>(std::move(sink));
        }
    }, compression);
}

static std::unique_ptr<decompression_interface> make_decompressor(compression_type compression, std::unique_ptr<parsing_interface> parser) {
    return std::visit(overloaded_functor{
        [&](const no_compression&) -> std::unique_ptr<decompression_interface> {
            return std::make_unique<noop_decompressor>(std::move(parser));
        },
        [&](const gzip_compression&) -> std::unique_ptr<decompression_interface> {
            return std::make_unique<gzip_decompressor>(std::move(parser));
        }
    }, compression);
}

static std::unique_ptr<decompression_interface> create_decompression_pipeline(std::function<future<>(rjson::value)> on_item, compression_type compression) {
    auto parser = std::make_unique<json_parser>(std::move(on_item));
    return make_decompressor(compression, std::move(parser));
}

// Factory function to create sink pipeline. Depending on target_config it will be either
// - in_memory_target_config - in-memory sink pipeline for testing.
// - s3_target_config - pipeline that will write to S3 object.
future<std::unique_ptr<export_pipeline_interface>> create_sink_pipeline(std::variant<in_memory_target_config, s3_target_config> target_config, compression_type compression) {
    std::unique_ptr<storage_sink_interface> sink;
    std::unique_ptr<compression_interface> compressor;

    // Unfortunately we can't rely on destructors, as those don't handle exceptions and don't work in asynchronous context.
    // A half-built pipeline has to be torn down explicitly: the stages above the sink can fail to construct
    // (zlib initialization allocates, and so does every `make_unique` here), while an s3_storage_sink
    // destroyed without flush_and_close() leaks its upload stream together with a started multipart
    // upload - see its destructor. Each stage therefore takes the stage below it over only once it can
    // no longer fail, so that whatever the failing step did not take is still owned here and can be closed.
    std::exception_ptr exception;
    try {
        sink = std::visit(overloaded_functor{
            [&](in_memory_target_config &cfg) -> std::unique_ptr<storage_sink_interface> {
                if (!cfg.storage) {
                    on_internal_error(xlogger, "in_memory_target_config::storage is null");
                }
                return std::make_unique<in_memory_storage_sink>(std::move(cfg.storage));
            },
            [&](s3_target_config &cfg) -> std::unique_ptr<storage_sink_interface> {
                if (!cfg.client) {
                    on_internal_error(xlogger, "s3_target_config::client is null");
                }
                return std::make_unique<s3_storage_sink>(std::move(cfg.client), std::move(cfg.object_name), cfg.as);
            }
        }, target_config);
        // json_formatter's own constructor cannot fail, but the allocation which precedes it can - and
        // then the compressor, with the sink already inside it, is still owned by the local below.
        compressor = make_compressor(compression, std::move(sink));
        co_return std::make_unique<json_formatter>(std::move(compressor));
    } catch(...) {
        exception = std::current_exception();
    }

    // Closing the pipeline on this path finalizes the target object, so a failed export can leave an
    // empty object behind - with gzip that is a header-and-trailer-only member, or zero bytes when it was
    // the compressor itself which failed to construct and only the bare sink is closed below - overwriting
    // whatever was stored under that name before. It is the `output_stream` inside s3_storage_sink which
    // forces that: it cannot be disposed of without flushing, and flushing a stream which wrote nothing
    // PUTs an empty object (no multipart upload has been started yet at this point, so there is nothing
    // to abort either). The caller learns about the failure from the exception rethrown below.
    // Note that such an object reads back as a valid, empty export rather than as a failure: a
    // header-and-trailer-only member ends with Z_STREAM_END like any other, and an object with no bytes
    // at all is accepted as an empty stream by gzip_decompressor::close(). The caller must therefore not
    // take the presence of the object for success. See the contract on
    // export_pipeline_interface::flush_and_close() in export.hh.
    if (compressor) {
        // The compressor got the sink, so closing it closes the sink too.
        try {
            auto z = std::exchange(compressor, nullptr);
            co_await z->flush_and_close().discard_result();
        } catch(...) {
            if (!exception) {
                exception = std::current_exception();
            }
        }
    } else if (sink) {
        try {
            auto z = std::exchange(sink, nullptr);
            co_await z->flush_and_close().discard_result();
        } catch(...) {
            if (!exception) {
                exception = std::current_exception();
            }
        }
    }
    std::rethrow_exception(exception);
}

// Factory function to create source pipeline. Depending on target_config it will be either
// - in_memory_target_config - in-memory source pipeline for testing.
// - s3_target_config - pipeline that will read from S3 object.
// Note: `on_item` callback must be valid until `import_pipeline_interface::close()` is resolved.
future<std::unique_ptr<import_pipeline_interface>> create_source_pipeline(std::variant<in_memory_target_config, s3_target_config> target_config, std::function<future<>(rjson::value)> on_item, compression_type compression) {
    std::unique_ptr<source_interface> source;
    std::unique_ptr<decompression_interface> decompressor;

    // Unfortunately we can't rely on destructors, as those don't handle exceptions and don't work in asynchronous context.
    std::exception_ptr exception;
    try {
        source = std::visit(overloaded_functor{
            [&](in_memory_target_config &cfg) -> std::unique_ptr<source_interface> {
                if (!cfg.storage) {
                    on_internal_error(xlogger, "in_memory_target_config::storage is null");
                }
                return std::make_unique<in_memory_source>(std::move(cfg.storage));
            },
            [&](s3_target_config &cfg) -> std::unique_ptr<source_interface> {
                if (!cfg.client) {
                    on_internal_error(xlogger, "s3_target_config::client is null");
                }
                return std::make_unique<s3_storage_source>(std::move(cfg.client), std::move(cfg.object_name), cfg.as);
            }
        }, target_config);
        decompressor = create_decompression_pipeline(std::move(on_item), compression);

        co_return std::make_unique<import_pipeline_impl>(std::move(source), std::move(decompressor));
    } catch(...) {
        exception = std::current_exception();
    }

    if (source) {
        try {
            co_await source->close();
        } catch(...) {
            if (!exception) {
                exception = std::current_exception();
            }
        }
    }
    if (decompressor) {
        try {
            co_await decompressor->close();
        } catch(...) {
            if (!exception) {
                exception = std::current_exception();
            }
        }
    }
    std::rethrow_exception(exception);
}

// DynamoDB reports the timestamps of an export as seconds since the epoch, keeping the sub-second
// part.
static double to_epoch_seconds(db_clock::time_point tp) {
    return std::chrono::duration<double>(tp.time_since_epoch()).count();
}

// For the export operations, DynamoDB reports a malformed ARN as ValidationException. parse_arn,
// which other operations also use, reports some malformed ARNs as AccessDeniedException, so this
// function changes that error to ValidationException.
static arn_parts parse_arn_reporting_validation(std::string_view arn, std::string_view arn_field_name, std::string_view type_name, std::string_view expected_postfix) {
    try {
        return parse_arn(arn, arn_field_name, type_name, expected_postfix);
    } catch (const api_error& e) {
        if (e._type == "AccessDeniedException") {
            throw api_error::validation(e._msg);
        }
        throw;
    }
}

// --- Export orchestration helpers ---

// The configured S3 endpoints. The configuration does not map buckets to endpoints. Thus an
// export to S3 needs exactly one S3 endpoint in object_storage_endpoints, and uses it for all
// buckets.
static std::vector<sstring> s3_endpoints(service::storage_proxy& proxy) {
    return proxy.local_db().get_user_sstables_manager().endpoints(db::object_storage_endpoint_param::s3_type);
}

// The S3 client of an export. `client` calls back into `endpoint_client` (for the clients of
// other shards), so the export keeps `endpoint_client` alive while it uses `client`, also if the
// endpoint is removed from the configuration meanwhile.
struct export_s3_client {
    seastar::shared_ptr<sstables::object_storage_client> endpoint_client;
    seastar::shared_ptr<s3::client> client;
};

// Gets the S3 client of the S3 endpoint `endpoint` of object_storage_endpoints.
static export_s3_client get_s3_client(service::storage_proxy& proxy, const sstring& endpoint) {
    auto endpoint_client = proxy.local_db().get_user_sstables_manager().get_endpoint_client(endpoint);
    auto client = sstables::get_s3_client(endpoint_client);
    if (!client) {
        on_internal_error(xlogger, fmt::format("object storage endpoint {} is not an S3 endpoint", endpoint));
    }
    return export_s3_client{ .endpoint_client = std::move(endpoint_client), .client = std::move(client) };
}

// Returns the identifier of this node incarnation (host_id + gossip_generation).
// Returns nullopt if the gossiper has no state for this node, that is before gossip starts.
static std::optional<live_node_identifier> get_self_node_id(gms::gossiper& gossiper) {
    auto host_id = gossiper.my_host_id();
    auto ep_state = gossiper.get_this_endpoint_state_ptr();
    if (!ep_state) {
        return std::nullopt;
    }
    auto generation = ep_state->get_heart_beat_state().get_generation();
    return live_node_identifier{ .host_id = host_id, .gossip_generation = std::uint32_t(generation.value()) };
}

// The time a node must be unreachable before the garbage collector can take its exports.
// DOWN is not sufficient: after a reactor stall or a network partition, the node can continue
// the export and write to S3 after we marked it FAILED. A dead node does not come back with
// the same incarnation, so a long timeout only delays the cleanup.
static std::chrono::seconds node_unreachable_timeout() {
    // A test makes the timeout short, to collect the exports of a node which stays down.
    if (auto s = utils::get_local_injector().inject_parameter<std::uint32_t>("alternator_export_to_s3_node_unreachable_timeout_s")) {
        return std::chrono::seconds(*s);
    }
    return std::chrono::hours(1);
}

// The nodes that can still run an export.
struct running_node_ids {
    // The gossip generation of each node that can still run an export: the nodes the gossiper
    // knows, except those unreachable for longer than `node_unreachable_timeout()`, and the
    // cluster members the gossiper does not know (see get_running_nodes()). A node that is not
    // here cannot run an export.
    // The generation is 0 if we do not know the incarnation: at restart, a node loads its peers
    // from system.peers with generation 0 (see gms::gossiper::add_saved_endpoint()), and a
    // member which the gossiper does not know has no incarnation at all. 0 is not higher than
    // the generation of any row, so such a node always counts as running. A node from
    // system.peers is also not alive from the start, so the timeout applies to it too.
    std::unordered_map<locator::host_id, std::uint32_t> generations;

    // Returns true if `node_id` can still run an export. Also returns true for "no node" (a
    // missing or incorrect `node_id`), because we cannot know if that row is orphaned. Thus the
    // garbage collector does not change such a row, and the row stays until its TTL removes it.
    // This is also true for a client token row: if the row has no export row, a retry with its
    // ClientToken gets IN_PROGRESS for the 8 hours of the client token TTL. Only a corrupt write
    // makes such a row, because this node always writes a correct `node_id`.
    bool may_be_running(const live_node_identifier& node_id) const {
        if (!node_id.host_id) {
            return true;
        }
        auto it = generations.find(node_id.host_id);
        if (it == generations.end()) {
            // The node is unreachable for longer than `node_unreachable_timeout()`, or it is not
            // a member of the cluster any more (it was removed or replaced).
            return false;
        }
        // Only a higher generation shows that the node restarted, or restarted gossip. After a
        // gossip restart the export still runs, but we take it: the node cannot tell its exports
        // from those of an earlier incarnation. Its final write then does not apply. A lower
        // generation can be old gossip state or the placeholder 0, so the writer can still run.
        return it->second <= node_id.gossip_generation;
    }
};

// Returns the nodes that can still run an export, see running_node_ids.
static running_node_ids get_running_nodes(gms::gossiper& gossiper, const locator::token_metadata& tm) {
    running_node_ids result;
    auto timeout = node_unreachable_timeout();
    auto now = gms::endpoint_state::clk::now();
    // The callback must not yield.
    gossiper.for_each_endpoint_state([&] (const gms::endpoint_state& ep_state) {
        auto host_id = ep_state.get_host_id();
        // A node is unreachable if it is not alive for this node, and its gossip state did not
        // change for `timeout`. The other nodes relay the heartbeat of a node, so a node which
        // only this node cannot reach still counts as running. The update time starts when this node
        // learns the state, so the timeout also applies to a node which died before this node
        // joined, and which this node never saw alive.
        if (!gossiper.is_alive(host_id) && now - ep_state.get_update_timestamp() > timeout) {
            return;
        }
        auto generation = ep_state.get_heart_beat_state().get_generation();
        result.generations.emplace(host_id, std::uint32_t(std::max<std::int32_t>(generation.value(), 0)));
    });
    // A node for which the gossiper has no state at all is not necessarily dead: the gossip view
    // of this node can still be incomplete, for example in the first round after this node
    // joined. The loop above does not see such a node, so `node_unreachable_timeout()` would never
    // hold the round back. Thus, add every cluster member which the gossiper does not know, with the
    // generation 0 of an unknown incarnation. A node which is not a member any more (it was
    // removed or replaced) stays out, so the round still takes its exports.
    for (const auto& host_id : tm.get_host_ids()) {
        if (!gossiper.get_endpoint_state_ptr(host_id)) {
            result.generations.emplace(host_id, 0);
        }
    }
    return result;
}

// Generates a unique export id in the DynamoDB format, see is_valid_export_id().
static sstring generate_export_id(db_clock::time_point accepted_at) {
    static thread_local std::mt19937 rng(std::random_device{}());
    auto epoch_millis = std::chrono::duration_cast<std::chrono::milliseconds>(accepted_at.time_since_epoch()).count();
    return fmt::format("{:014d}-{:08x}", epoch_millis, std::uint32_t(rng()));
}

// An export ARN is a table ARN, `/export/` and the export id. Expected format:
// arn:scylla:alternator:<keyspace>:scylla:table/<name>/export/<id>, or AWS format:
// arn:aws:dynamodb:<region>:<account>:table/<name>/export/<id>.
static constexpr std::string_view export_arn_infix = "/export/";

// Returns the table ARN and the export id of an export ARN, or nullopt if there is no `/export/`.
// The last `/export/` is the delimiter: a table can be named `export`, and an export id has no `/`.
static std::optional<std::pair<std::string_view, std::string_view>> split_export_arn(std::string_view export_arn) {
    auto pos = export_arn.rfind(export_arn_infix);
    if (pos == std::string_view::npos) {
        return std::nullopt;
    }
    return std::pair{export_arn.substr(0, pos), export_arn.substr(pos + export_arn_infix.size())};
}

// A DynamoDB export id is the start time in milliseconds since the epoch (14 digits), a dash,
// and 8 hex digits (e.g. `01695353076000-06e2188f`). DynamoDB returns ValidationException for
// an id with a different format. generate_export_id() uses the same format.
static bool is_valid_export_id(std::string_view export_id) {
    static constexpr size_t digit_count = 14;
    static constexpr size_t hex_digit_count = 8;
    if (export_id.size() != digit_count + 1 + hex_digit_count || export_id[digit_count] != '-') {
        return false;
    }
    auto is_digit = [] (char c) { return c >= '0' && c <= '9'; };
    auto is_hex_digit = [&] (char c) { return is_digit(c) || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F'); };
    return std::ranges::all_of(export_id.substr(0, digit_count), is_digit)
            && std::ranges::all_of(export_id.substr(digit_count + 1), is_hex_digit);
}

// Returns the accept time of an export from the export id in its ARN (see
// generate_export_id()). If the export row is missing, the ARN is the only record of this
// time. Returns nullopt if the ARN has no valid export id.
static std::optional<db_clock::time_point> accept_time_from_export_arn(std::string_view export_arn) {
    auto split = split_export_arn(export_arn);
    if (!split) {
        return std::nullopt;
    }
    auto export_id = split->second;
    if (!is_valid_export_id(export_id)) {
        return std::nullopt;
    }
    // is_valid_export_id() checked the 14 digits, so this cannot fail.
    std::int64_t epoch_millis = 0;
    std::from_chars(export_id.data(), export_id.data() + export_id.find('-'), epoch_millis);
    return db_clock::time_point(std::chrono::duration_cast<db_clock::duration>(
            std::chrono::milliseconds(epoch_millis)));
}

// Returns the time of the export data: the ExportTime of the request, or the accept time if
// the request has no ExportTime. We validated the request when we accepted it. If ExportTime
// is not a number (a corrupt row), we use the accept time.
static db_clock::time_point export_time_of_request(const rjson::value& request, db_clock::time_point accepted_at) {
    const rjson::value* export_time = rjson::find(request, "ExportTime");
    if (!export_time || !export_time->IsNumber()) {
        return accepted_at;
    }
    // DynamoDB rounds ExportTime to the nearest millisecond, which is the db_clock precision.
    return db_clock::time_point(std::chrono::round<db_clock::duration>(
            std::chrono::duration<double>(export_time->GetDouble())));
}

// Returns true if the status is final.
static bool is_terminal_status(std::string_view export_status) {
    return export_status == "COMPLETED" || export_status == "FAILED";
}

// DynamoDB has only IN_PROGRESS, COMPLETED and FAILED. We report any other stored status
// as IN_PROGRESS.
static rjson::value reported_status(std::string_view export_status) {
    return rjson::from_string(is_terminal_status(export_status) ? export_status : "IN_PROGRESS");
}

// Builds the ExportDescription of an export row for DescribeExport and ExportTableToPointInTime.
static rjson::value build_export_description_response(const export_row& exp) {
    rjson::value export_desc = rjson::empty_object();
    rjson::add(export_desc, "ExportArn", rjson::from_string(exp.export_arn));
    rjson::add(export_desc, "ExportStatus", reported_status(exp.export_status));
    rjson::add(export_desc, "StartTime", rjson::value(to_epoch_seconds(exp.accepted_at)));

    // Copy these fields from the original request (ExportFormat has a default). We validated the
    // request when we accepted it, so a parse error is a corrupt row, not a caller error.
    try {
        auto exported_request = rjson::parse(exp.request);
        rjson::add(export_desc, "TableArn", rjson::copy(rjson::get(exported_request, "TableArn")));
        rjson::add(export_desc, "S3Bucket", rjson::copy(rjson::get(exported_request, "S3Bucket")));
        if (const rjson::value* s3_prefix = rjson::find(exported_request, "S3Prefix")) {
            rjson::add(export_desc, "S3Prefix", rjson::copy(*s3_prefix));
        }
        const rjson::value* export_format = rjson::find(exported_request, "ExportFormat");
        rjson::add(export_desc, "ExportFormat", export_format ? rjson::copy(*export_format) : rjson::from_string("DYNAMODB_JSON"));
        if (const rjson::value* export_type = rjson::find(exported_request, "ExportType")) {
            rjson::add(export_desc, "ExportType", rjson::copy(*export_type));
        }
    } catch (const rjson::error& e) {
        throw std::runtime_error(fmt::format("Export '{}' has a malformed request: {}", exp.export_arn, e.what()));
    }

    // TableId is the id of the exported table (a name can be reused, an id cannot). The id is
    // nil if the export row was not written by its node: the garbage collector writes it, or a
    // retry with the ClientToken finds no export row. Then we do not report TableId.
    if (exp.table_id) {
        rjson::add(export_desc, "TableId", rjson::from_string(exp.table_id.to_sstring()));
    }
    rjson::add(export_desc, "ExportTime", rjson::value(to_epoch_seconds(exp.export_time)));
    rjson::add(export_desc, "ClientToken", rjson::from_string(exp.client_token));

    // These fields are set only when the export finishes.
    if (exp.export_manifest) {
        rjson::add(export_desc, "ExportManifest", rjson::from_string(*exp.export_manifest));
    }
    if (exp.failure_code) {
        rjson::add(export_desc, "FailureCode", rjson::from_string(*exp.failure_code));
    }
    if (exp.failure_message) {
        rjson::add(export_desc, "FailureMessage", rjson::from_string(*exp.failure_message));
    }
    if (exp.item_count) {
        rjson::add(export_desc, "ItemCount", rjson::value(*exp.item_count));
    }
    if (exp.billed_size_bytes) {
        rjson::add(export_desc, "BilledSizeBytes", rjson::value(*exp.billed_size_bytes));
    }
    if (exp.completed_at) {
        rjson::add(export_desc, "EndTime", rjson::value(to_epoch_seconds(*exp.completed_at)));
    }

    rjson::value response = rjson::empty_object();
    rjson::add(response, "ExportDescription", std::move(export_desc));
    return response;
}

// Returns the FAILED export row for a client token row whose node stopped between its two
// writes. Uses the times of the original request (the accept time from the ARN and the
// ExportTime of the request), not the time of this round.
static export_row failed_row_for_orphaned_client_token(const client_row& ct, const live_node_identifier& self_node_id) {
    // Parse the user request of the client token row.
    rjson::value request;
    sstring stored_request = ct.request;
    try {
        request = rjson::parse(ct.request);
    } catch (...) {
        xlogger.debug("Failed to parse request from client token row {}: {}", ct.client_token, ct.request);
        // This does not occur in normal operation. Make a replacement request and store
        // it, so that DescribeExport can describe the FAILED export.
        request = rjson::empty_object();
        // Do not use a default view: rjson::from_string() throws if data() is null.
        auto split = split_export_arn(ct.export_arn);
        std::string_view table_arn = split ? split->first : "";
        // The export description requires TableArn and S3Bucket, so always set them.
        rjson::add(request, "TableArn", rjson::from_string(table_arn));
        rjson::add(request, "S3Bucket", rjson::from_string(""));
        stored_request = sstring(rjson::print(request));
    }

    auto now = db_clock::now();
    auto accepted_at = accept_time_from_export_arn(ct.export_arn).value_or(now);

    return export_row{
        .export_arn = ct.export_arn,
        .client_token = ct.client_token,
        .request = std::move(stored_request),
        // The client token row has no table id. The table of the same name can be a different
        // table (dropped and created again), so the id stays nil and DescribeExport has no TableId.
        .table_id = ::table_id(),
        .export_status = "FAILED",
        .export_id_token = "",
        .export_time = export_time_of_request(request, accepted_at),
        .accepted_at = accepted_at,
        .node_id = self_node_id.to_string(),
        .failure_code = "NodeFailure",
        .failure_message = "The node that initiated the export has failed before the export could start.",
        .completed_at = now,
    };
}

// Marks as FAILED the export row `exp` of a node which cannot run it. `exp` must be the full
// row, because the conditional write sets all non-key columns.
// Does nothing if the row changed since the caller read it: a different node took the export, or
// the export finished.
// Checks the owner with the current gossip state, not with the one at the start of the round: the
// owner can be reachable again (e.g. after a partition), and then it can still finish the export.
// The conditional write cannot check that, so this only makes the window shorter.
static future<> collect_export_row(service::storage_proxy& proxy, db::system_distributed_keyspace& sdks,
        gms::gossiper& gossiper, const live_node_identifier& self_node_id, const export_row& exp) {
    auto exp_node_id = live_node_identifier::from_string(exp.node_id);
    if (get_running_nodes(gossiper, *proxy.get_token_metadata_ptr()).may_be_running(exp_node_id)
            || is_terminal_status(exp.export_status)) {
        xlogger.debug("Export row {} is of node {} in status {}, skipping", exp.export_arn, exp_node_id, exp.export_status);
        co_return;
    }

    // One conditional write takes the row and finishes it. The condition on the pair
    // (export_status, node_id) lets only one collector apply the write. We do not delete
    // the data that the dead node wrote to S3. A failed export never deletes its data.
    // The user must clean it up.
    // The write must set the TTL too: it writes all non-key columns.
    xlogger.debug("Marking export row {} as FAILED", exp.export_arn);
    auto failed_export_row = exp;
    set_failed(failed_export_row, "NodeFailure", "The node that was performing the export has failed before the export could finish.");
    failed_export_row.node_id = self_node_id.to_string();
    if (!co_await update_export(sdks, failed_export_row, exp.export_status, exp.node_id)) {
        // A different node took the row first. Skip it.
        xlogger.debug("Failed to update export row {} to FAILED, it may have been updated by another node", exp.export_arn);
    } else {
        xlogger.warn("Export {} failed with NodeFailure: its node {} cannot run it", exp.export_arn, exp_node_id);
    }
}

// Does one garbage collection round for S3 exports.
// A round can take a long time, thus it checks `as` between rows, so that stop() does not wait
// for the full round. A later round (of this node or of a different node) collects the
// remaining rows.
static future<> garbage_collect_s3_exports(service::storage_proxy& proxy, db::system_distributed_keyspace& sdks,
        gms::gossiper& gossiper, abort_source& as) {
    // This is maintenance work, the same as the export. Use the same scheduling group.
    co_await coroutine::switch_to(proxy.local_db().get_export_import_scheduling_group());

    // To take a row, we write the identifier of this node, so we need gossip state. If there is
    // no gossip state, fail the round (do not return). Then the retry is after
    // `s3_exports_gc_retry_period`, not after `s3_exports_gc_period`. Gossip usually starts
    // soon, and a single-node cluster has no other collector. Check this before the scans.
    auto self_node_id_opt = get_self_node_id(gossiper);
    if (!self_node_id_opt) {
        throw std::runtime_error("this node has no gossip state, so it can't take over the exports of dead nodes");
    }
    auto self_node_id = std::move(*self_node_id_opt);

    db::alternator_export_table_helper helper(sdks.qp());
    auto client_tokens = co_await helper.get_all_client_tokens(&as);
    auto exports = co_await get_all_exports(sdks, &as);
    // We can take a row if its node is not in `running_nodes` (see `node_unreachable_timeout()`).
    // Rows of previous incarnations of this node are always taken, because the current
    // generation of this node is higher. This includes the rows of exports which still run
    // after a restart of gossip (see may_be_running()).
    // This state only selects the rows to look at. Each write which takes a row checks the
    // owner again with the current state (see collect_export_row()).
    auto running_nodes = get_running_nodes(gossiper, *proxy.get_token_metadata_ptr());

    xlogger.debug("Garbage collection: {} client tokens, {} exports, {} nodes which may be running an export, self node_id={}",
        client_tokens.size(), exports.size(), running_nodes.generations.size(), self_node_id);

    // The ARNs of the export rows of all owners. A collector does not rewrite the `node_id` of a
    // client token row, so the export row of a dead node's token can belong to a live node now.
    std::unordered_set<std::string_view> existing_export_arns;
    existing_export_arns.reserve(exports.size());
    for (const auto& e : exports) {
        co_await coroutine::maybe_yield();
        existing_export_arns.insert(e.export_arn);
    }

    // We catch errors for each row and continue with the next row. If one bad row stopped the
    // round, each round would stop at the same row, and the loop over the export rows below
    // would never run.
    size_t uncollected_rows = 0;

    for (auto& ct : client_tokens) {
        as.check();
        // Most rows do not await, so yield here.
        co_await coroutine::maybe_yield();
        // Skip a client token row of a node that can still run.
        if (running_nodes.may_be_running(live_node_identifier::from_string(ct.node_id))) {
            continue;
        }

        if (!existing_export_arns.contains(ct.export_arn)
                && !get_running_nodes(gossiper, *proxy.get_token_metadata_ptr()).may_be_running(
                        live_node_identifier::from_string(ct.node_id))) {
            // The node stopped between its two writes (checked again with the current gossip
            // state, as in collect_export_row()). Write a FAILED export row for the token ARN.
            xlogger.debug("Client token row {} of dead node {} has no export row {}, creating a FAILED export row",
                    ct.client_token, ct.node_id, ct.export_arn);
            try {
                auto existing = co_await insert_export(sdks, failed_row_for_orphaned_client_token(ct, self_node_id));
                if (!existing) {
                    xlogger.warn("Export {} failed with NodeFailure: its node {} stopped before it wrote the export row",
                            ct.export_arn, ct.node_id);
                } else {
                    // The scan did not see the row, but the insert did. A Paxos round of the dead
                    // node had accepted the row without a commit, and our insert completed that
                    // round. The loop below uses the scan, thus it does not collect the row.
                    // Collect it here.
                    xlogger.info("Export row {} of client token {} appeared after the scan, collecting it",
                            ct.export_arn, ct.client_token);
                    co_await collect_export_row(proxy, sdks, gossiper, self_node_id, *existing);
                }
            } catch (...) {
                xlogger.warn("Failed to create the FAILED export row {} of client token {}: {}",
                        ct.export_arn, ct.client_token, std::current_exception());
                ++uncollected_rows;
            }
        }
    }

    for (auto& summary : exports) {
        as.check();
        co_await coroutine::maybe_yield();
        // Collect only rows of nodes that cannot run.
        auto node_id = live_node_identifier::from_string(summary.node_id.value_or(sstring()));
        if (running_nodes.may_be_running(node_id)) {
            continue;
        }
        auto status = summary.status.value_or(sstring());
        if (is_terminal_status(status)) {
            // The export is finished. Nothing to collect.
            xlogger.debug("Export row {} is already in terminal state {}, skipping", summary.export_arn, status);
            continue;
        }
        xlogger.debug("Collecting export row {} of node {} in state {}", summary.export_arn, node_id, status);

        try {
            // The scan read only some columns. update_export() writes the full row, so read it.
            auto row = co_await get_export(sdks, summary.export_arn);
            if (!row) {
                // The row expired in the meantime.
                continue;
            }
            // collect_export_row() checks the owner and the status again. A different node can
            // have taken the export after the scan.
            co_await collect_export_row(proxy, sdks, gossiper, self_node_id, *row);
        } catch (...) {
            // Same as the loop above: a later round collects this row.
            xlogger.warn("Failed to collect export row {} of node {}: {}",
                    summary.export_arn, node_id, std::current_exception());
            ++uncollected_rows;
        }
    }

    // If some rows were not collected, fail the round, so that the retry is sooner than
    // `s3_exports_gc_period` (with backoff, see `s3_exports_gc_max_retry_period`). On abort,
    // throw the abort exception, so that the collector stops.
    as.check();
    if (uncollected_rows) {
        throw std::runtime_error(fmt::format("could not collect {} row(s)", uncollected_rows));
    }
    xlogger.debug("Garbage collection: finished");
}

static constexpr std::chrono::hours s3_exports_gc_period{4};

// The delay before the first retry of a failed garbage collection round. A round can fail at
// start-up (no gossip, or system_distributed is not available), and the exports of the previous
// incarnation stay IN_PROGRESS until a round succeeds.
static constexpr std::chrono::minutes s3_exports_gc_retry_period{1};

// The maximum retry delay of a failed garbage collection round. The delay doubles after each
// failure, up to this value, so that a lasting problem (for example, a partition that stays
// unavailable) does not keep the collector retrying every minute. A successful round resets
// the delay to `s3_exports_gc_retry_period`.
static constexpr std::chrono::minutes s3_exports_gc_max_retry_period = s3_exports_gc_period;

// Error injection that lets tests start the next garbage collection round. When enabled, the
// garbage collector waits for a message, not for `s3_exports_gc_period`.
static constexpr std::string_view s3_exports_gc_wakeup_injection = "alternator_export_to_s3_gc_wakeup";
// Error injection entered after each round that `s3_exports_gc_wakeup_injection` started. Tests
// use its enter count (`/v2/error_injection/injection/{injection}/enters`) to wait for the
// round. Enable both injections: without the wakeup injection, the count does not increase.
// The round enters it only if its parameter "owner" is the same at the end of the round as at
// the start. A test enables it with an owner of its own, so a round that an earlier test started
// (e.g. one whose wait timed out) cannot end the wait of this test.
static constexpr std::string_view s3_exports_gc_finished_injection = "alternator_export_to_s3_gc_finished";

// The collector sleeps in steps of this length, and looks at the time of the next round after
// each step. A gossip event can move the next round earlier, see request_gc_round().
static constexpr std::chrono::minutes s3_exports_gc_poll_period{1};

// Node-down events in the same slot of this length (slots start at multiples of the length, see
// request_gc_round()) ask for one round, not one round each: a rolling restart
// would otherwise make each node run a round per restarted node, back to back, an hour later.
// request_gc_round() moves a requested time later, never earlier: an earlier round would come
// before the node of the event is unreachable for `node_unreachable_timeout()`, and would not
// take its exports.
static constexpr std::chrono::minutes s3_exports_gc_request_merge_period{1};

void executor::s3_exports::request_gc_round(lowres_clock::duration delay) {
    // Round the time up to a multiple of `bucket`, so that the requests of one bucket are one
    // element of the set. A test makes `delay` a few seconds; a bucket of a tenth of it keeps the
    // round of each event of the test its own.
    auto at = lowres_clock::now() + delay;
    auto bucket = std::min<lowres_clock::duration>(s3_exports_gc_request_merge_period, delay / 10);
    if (bucket > lowres_clock::duration::zero()) {
        if (auto rem = at.time_since_epoch() % bucket; rem != lowres_clock::duration::zero()) {
            at += bucket - rem;
        }
    }
    _gc_round_requests.insert(at);
}

// Waits for the time of the next garbage collection round of S3 exports: the earliest of
// `_gc_round_at` and `_gc_round_requests`. If the wakeup error injection is enabled, waits for
// its message instead.
// Returns true if error injection started the round (a test), false otherwise.
future<bool> executor::s3_exports::wait_for_next_gc_round() {
    auto& injector = utils::get_local_injector();
    for (;;) {
        if (injector.is_enabled(s3_exports_gc_wakeup_injection)) {
            // Messages are not shared, so each message starts one round. A message sent
            // before the wait is not lost.
            co_await injector.inject(s3_exports_gc_wakeup_injection,
                    utils::wait_for_message(s3_exports_gc_period, &_as), false);
            // Disabling the injection also ends the wait, without a message. Such a wakeup
            // must not start a round: the round could end after the next test enabled the
            // injections again, and that test would take it for its own round.
            if (!injector.is_enabled(s3_exports_gc_wakeup_injection)) {
                continue;
            }
            co_return true;
        }
        auto now = lowres_clock::now();
        auto round_at = _gc_round_requests.empty()
                ? _gc_round_at : std::min(_gc_round_at, *_gc_round_requests.begin());
        if (now >= round_at) {
            // The round which starts now answers all the requests which are due. A request
            // which comes during the round stays, and asks for the round after this one.
            _gc_round_requests.erase(_gc_round_requests.begin(), _gc_round_requests.upper_bound(now));
            co_return false;
        }
        lowres_clock::duration step = std::min<lowres_clock::duration>(round_at - now, s3_exports_gc_poll_period);
        // A sleeping collector must also see when a test enables `s3_exports_gc_wakeup_injection`.
        // Thus, with error injection, sleep in 1 second steps.
        if constexpr (std::is_same_v<utils::error_injection_type, utils::error_injection<true>>) {
            step = std::min<lowres_clock::duration>(step, std::chrono::seconds(1));
        }
        co_await seastar::sleep_abortable(step, _as);
    }
}

// Asks for a garbage collection round after a node died or left the cluster. The design of the
// export asks for a round on each node-down event. The round does not start immediately: the
// collector takes an export only after its node was unreachable for `node_unreachable_timeout()`.
// Thus a round before that time takes nothing. The round starts one second later, because the
// collector compares the time since the last gossip update of the node with the timeout. A round
// can take the exports of a removed node immediately, but the delay is the same. The delay also
// gives the token metadata of this node sufficient time to show the removal.
// Without these rounds, the exports of a node which stays down stay IN_PROGRESS until the next
// periodic round, a maximum of `s3_exports_gc_period` later. The rounds of all nodes can start
// at the same time. This is safe: a round reads only the IN_PROGRESS rows, and the conditional
// write prevents a second collection.
class executor::s3_exports::gc_node_down_subscriber : public gms::i_endpoint_state_change_subscriber {
    executor::s3_exports& _s3_exports;
    void request_round() {
        _s3_exports.request_gc_round(node_unreachable_timeout() + std::chrono::seconds(1));
    }
public:
    explicit gc_node_down_subscriber(executor::s3_exports& owner) noexcept : _s3_exports(owner) {}
    future<> on_dead(gms::inet_address, locator::host_id, gms::endpoint_state_ptr, gms::permit_id) override {
        request_round();
        return make_ready_future<>();
    }
    future<> on_remove(gms::inet_address, locator::host_id, gms::permit_id) override {
        request_round();
        return make_ready_future<>();
    }
};

future<> executor::s3_exports::stop() {
    _as.request_abort();
    co_await _gate.close();
}

future<> executor::s3_exports::run_garbage_collector() {
    auto holder = _gate.try_hold();
    if (!holder) {
        // The executor is stopping.
        co_return;
    }
    // A node-down event asks for a round, see gc_node_down_subscriber.
    auto subscriber = seastar::make_shared<gc_node_down_subscriber>(*this);
    _e._gossiper.register_(subscriber);
    // The delay of the next retry, see `s3_exports_gc_max_retry_period`.
    std::chrono::minutes retry_period = s3_exports_gc_retry_period;
    // `_gc_round_at` is in the past, thus the first round does not wait.
    while (!_as.abort_requested()) {
        try {
            auto triggered_by_injection = co_await wait_for_next_gc_round();
            std::optional<sstring> round_owner;
            if (triggered_by_injection) {
                if (auto owner = utils::get_local_injector().inject_parameter<std::string_view>(s3_exports_gc_finished_injection, "owner")) {
                    round_owner = sstring(*owner);
                }
            }
            auto notify = defer([triggered_by_injection, round_owner = std::move(round_owner)] () noexcept {
                if (!triggered_by_injection) {
                    return;
                }
                try {
                    auto& injector = utils::get_local_injector();
                    auto owner = injector.inject_parameter<std::string_view>(s3_exports_gc_finished_injection, "owner");
                    if (owner.has_value() == round_owner.has_value() && (!owner || *owner == std::string_view(*round_owner))) {
                        injector.enter(s3_exports_gc_finished_injection);
                    }
                } catch (...) {
                    xlogger.warn("Failed to notify the end of a garbage collection round: {}", std::current_exception());
                }
            });
            co_await garbage_collect_s3_exports(_e._proxy, _e._sdks, _e._gossiper, _as);
            _gc_round_at = lowres_clock::now() + s3_exports_gc_period;
            retry_period = s3_exports_gc_retry_period;
        } catch (const abort_requested_exception&) {
            break;
        } catch (...) {
            xlogger.warn("Garbage collection of S3 exports failed: {}", std::current_exception());
            _gc_round_at = lowres_clock::now() + retry_period;
            retry_period = std::min(retry_period * 2, s3_exports_gc_max_retry_period);
        }
    }
    co_await _e._gossiper.unregister_(subscriber);
}

static bool is_ascii_alnum(char c) {
    return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
}

// The bucket and the prefix of a request become part of the path of the S3 requests of the export
// (see `s3_object_name()`). s3::client URI-encodes that path, but it keeps '/' and '.' as they are,
// so a '/' in the bucket would send the requests to a different bucket. For the bucket, we accept
// the characters and the length which DynamoDB accepts. DynamoDB also requires a letter or a digit
// as the first and the last character, so we require it too.
static bool is_valid_s3_bucket_name(std::string_view bucket) {
    return bucket.size() >= 3 && bucket.size() <= 255
            && is_ascii_alnum(bucket.front()) && is_ascii_alnum(bucket.back())
            && std::ranges::all_of(bucket, [] (char c) {
        return is_ascii_alnum(c) || c == '.' || c == '-' || c == '_';
    });
}

// DynamoDB accepts any S3 key as a prefix, but we accept only letters, digits and "/!-_.*'()",
// which S3 documents as safe in a key name (see docs/alternator/compatibility.md). s3::client
// URI-encodes the path, thus other characters can work too, but S3 documents that they need
// special handling, and no test sends them to S3 yet (SCYLLADB-6440).
// A "." or ".." segment between slashes is refused: the encoding keeps it, and an HTTP server or
// proxy can resolve such a segment, so the export would write elsewhere than DescribeExport
// reports, e.g. to another bucket with "../".
// DynamoDB refuses a prefix of fewer than 3 or more than 948 characters. The upper limit leaves
// space in the 1024 bytes of an S3 key for the keys that the export appends. An empty
// `prefix` means that the request has no S3Prefix.
static bool is_valid_s3_prefix(std::string_view prefix) {
    static constexpr std::string_view other_safe_characters = "/!-_.*'()";
    if ((!prefix.empty() && prefix.size() < 3) || prefix.size() > 948 || !std::ranges::all_of(prefix, [] (char c) {
            return is_ascii_alnum(c) || other_safe_characters.find(c) != std::string_view::npos;
        })) {
        return false;
    }
    return std::ranges::none_of(prefix | std::views::split('/'), [] (auto segment) {
        std::string_view s(segment.begin(), segment.end());
        return s == "." || s == "..";
    });
}

// The failure code and the failure message of an export which a clean shutdown of its node
// stopped. Only s3_exports::stop() aborts the export fibers, thus an abort is a shutdown.
static constexpr std::string_view node_shutdown_failure_code = "NodeShutdown";
static constexpr std::string_view node_shutdown_failure_message =
        "The node that was performing the export was shut down before the export could finish.";

future<executor::request_return_type> executor::export_table_to_point_in_time(client_state& client_state, service_permit permit, rjson::value request, std::unique_ptr<audit::audit_info_alternator>& audit_info) {
    _stats.api_operations.export_table_to_point_in_time++;
    // A node of an older version does not run exports, and it does not run the garbage collector
    // of exports. The SEP of the export asks to refuse an export until all nodes support it.
    if (!_proxy.features().alternator_export_to_s3) {
        co_return api_error::unknown_operation("ExportTableToPointInTime not yet supported. Upgrade all nodes to a version that supports it.");
    }

    // Required parameter
    auto table_arn = get_non_empty_string_attribute(request, "TableArn");
    // DynamoDB's limit. The table lookup ignores some parts of the ARN (e.g. the account), and
    // the metadata rows store the TableArn of the request, so it must be bounded.
    if (table_arn.size() > 1024) {
        co_return api_error::validation("TableArn attribute: must have at most 1024 characters");
    }
    // The metadata rows store the TableArn and the ClientToken in text columns, which refuse a
    // value that is not valid UTF-8. The JSON parser does not check the encoding.
    auto is_valid_utf8 = [] (std::string_view s) {
        return utils::utf8::validate(reinterpret_cast<const uint8_t*>(s.data()), s.size());
    };
    if (!is_valid_utf8(table_arn)) {
        co_return api_error::validation("TableArn attribute: must be valid UTF-8");
    }

    // Validate that the table exists
    arn_parts parts;
    try {
        parts = parse_arn_reporting_validation(table_arn, "TableArn", "table", "");
    }
    catch (api_error& e) {
        co_return std::move(e);
    }
    maybe_audit(audit_info, audit::statement_category::QUERY, parts.keyspace_name, parts.table_name, "ExportTableToPointInTime", request);

    // As in DynamoDB, a retry of a deleted table also gets TableNotFoundException.
    std::optional<data_dictionary::table> table;
    if (is_alternator_keyspace(parts.keyspace_name)) {
        table = _proxy.data_dictionary().try_find_table(parts.keyspace_name, parts.table_name);
    }
    // Only a table which ListTables lists can be exported. The other tables of the keyspace, e.g.
    // the CDC log of a table with Streams, are internal, so they are not found.
    if (table && (table->schema()->is_view() || cdc::is_log_schema(*table->schema())
            || service::paxos::paxos_store::try_get_base_table(table->schema()->cf_name()))) {
        table.reset();
    }
    if (!table) {
        co_return api_error::table_not_found(
                fmt::format("TableArn: Invalid table ARN `{}` - not found", table_arn));
    }
    schema_ptr schema = table->schema();
    get_stats_from_schema(_proxy, *schema)->api_operations.export_table_to_point_in_time++;

    // Reading the table needs SELECT on it, writing it out to S3 needs MODIFY on ALL OBJECT STORAGE.
    co_await verify_permission(_enforce_authorization, _warn_authorization, client_state, schema, auth::permission::SELECT, _stats);
    co_await verify_object_storage_permission(_enforce_authorization, _warn_authorization, client_state, auth::permission::MODIFY, _stats);

    // Required parameter
    auto s3_bucket = get_non_empty_string_attribute(request, "S3Bucket");

    // Optional parameters
    auto s3_prefix = get_non_empty_string_attribute(request, "S3Prefix", "");

    auto export_format = get_non_empty_string_attribute(request, "ExportFormat", "DYNAMODB_JSON");
    auto export_type = get_non_empty_string_attribute(request, "ExportType", "");

    // ExportTime must be in the 5 minutes before `now` (see the check below).
    auto now = db_clock::now();
    // The ExportTime of the request, rounded to the millisecond. Without it, the export uses its
    // accept time.
    std::optional<db_clock::time_point> requested_export_time;
    const rjson::value* export_time_v = rjson::find(request, "ExportTime");
    auto user_client_token = get_non_empty_string_attribute(request, "ClientToken", "");

    // Validate the parameters before the ClientToken lookup, the same as DynamoDB: an invalid
    // request with a used token gets the validation error, not ExportConflictException. Then the
    // corrected request can use the same token. Also, an invalid request must not insert a client
    // token row or a FAILED export row.
    // Conditions that can change after we accept a request (ExportTime too old, no single S3
    // endpoint) are checked after the ClientToken lookup, so that a retry can find its export.
    if (export_format != "DYNAMODB_JSON") {
        co_return api_error::validation(
                fmt::format("ExportFormat attribute: must be DYNAMODB_JSON, not `{}`", export_format));
    }

    if (!export_type.empty() && export_type != "FULL_EXPORT") {
        co_return api_error::validation(
                fmt::format("ExportType attribute: must be FULL_EXPORT, not `{}`", export_type));
    }

    // DynamoDB refuses a ClientToken with a '$' or with more than 1024 characters.
    constexpr size_t max_client_token_length = 1024;
    if (!is_valid_client_token(user_client_token) || user_client_token.size() > max_client_token_length) {
        co_return api_error::validation(fmt::format(
                "ClientToken attribute: must not contain '$', and must have at most {} characters",
                max_client_token_length));
    }
    if (!is_valid_utf8(user_client_token)) {
        co_return api_error::validation("ClientToken attribute: must be valid UTF-8");
    }

    constexpr std::array unsupported_parameters{
            "FilterSpecification",
            "IncrementalExportSpecification",
            "S3BucketOwner",
            "S3SseAlgorithm",
            "S3SseKmsKeyId",
    };
    for (auto name : unsupported_parameters) {
        if (rjson::find(request, name)) {
            co_return api_error::validation(fmt::format("{} attribute is not supported", name));
        }
    }

    if (!is_valid_s3_bucket_name(s3_bucket)) {
        co_return api_error::validation(fmt::format("S3Bucket attribute: `{}` is not a valid bucket name - "
                "it must have 3 to 255 characters, each of them a letter, a digit, '.', '-' or '_'", s3_bucket));
    }

    if (!is_valid_s3_prefix(s3_prefix)) {
        co_return api_error::validation(fmt::format("S3Prefix attribute: `{}` is not a valid key prefix - "
                "it must have 3 to 948 characters, each of them a letter, a digit or one of \"/!-_.*'()\", "
                "and no \".\" or \"..\" segment between slashes", s3_prefix));
    }

    if (export_time_v) {
        if (!export_time_v->IsNumber()) {
            co_return api_error::validation("Expected a number attribute ExportTime");
        }
        double seconds = export_time_v->GetDouble();
        // ExportTime becomes int64 milliseconds (db_clock). The cap, 9999-12-31T23:59:59Z, is far
        // below the limit of that type, so the conversion below cannot overflow.
        constexpr double max_export_time = 253402300799; // 9999-12-31T23:59:59Z
        if (std::isnan(seconds) || seconds < 0 || seconds > max_export_time) {
            co_return api_error::invalid_export_time("ExportTime number is out of range of valid values for this field");
        }
        // DynamoDB rounds a requested ExportTime to the nearest millisecond.
        requested_export_time = db_clock::time_point(std::chrono::round<db_clock::duration>(
                std::chrono::duration<double>(seconds)));
    }

    if (user_client_token.empty()) {
        co_return api_error::validation("ClientToken attribute is required");
    }

    auto node_id_opt = get_self_node_id(_gossiper);
    if (!node_id_opt) {
        // Without a node identifier, we cannot own the export.
        co_return api_error::internal("This node is not gossiping, so it can't start an export. Please retry the operation.");
    }
    auto node_id = std::move(*node_id_opt);

    // The request that we store and compare on a retry: only the members which we support (add a
    // member here when it becomes supported). We validated each of them above, so the stored
    // request is small, and a request cannot fill the metadata rows with members which we ignore.
    rjson::value request_to_compare = rjson::empty_object();
    for (std::string_view name : {"TableArn", "S3Bucket", "S3Prefix", "ExportFormat", "ExportType", "ExportTime"}) {
        if (const rjson::value* v = rjson::find(request, name)) {
            rjson::add_with_string_name(request_to_compare, name, rjson::copy(*v));
        }
    }
    sstring stored_request(rjson::print(request_to_compare));

    sstring client_token(user_client_token);

    auto accepted_at = db_clock::now();

    // As in DynamoDB, the export id is also the name of the S3 directory of the export. The ARN is
    // the table ARN and `/export/<export id>`.
    auto export_id_token = generate_export_id(accepted_at);
    auto export_arn = fmt::format("{}/export/{}",
            rjson::to_string_view(generate_arn_for_table(parts.keyspace_name, parts.table_name)), export_id_token);

    // `row_accepted_at` is the accept time of the export: now for a new export, or the accept time
    // of the original request for a retry that did not find the export row.
    auto build_export_row = [&](const sstring& arn, db_clock::time_point row_accepted_at) {
        return export_row{
            .export_arn = arn,
            .client_token = client_token,
            .request = stored_request,
            .table_id = schema->id(),
            .export_status = "IN_PROGRESS",
            .export_id_token = export_id_token,
            .export_time = requested_export_time.value_or(row_accepted_at),
            .accepted_at = row_accepted_at,
            .node_id = node_id.to_string(),
        };
    };
    // The row of the new export. A failure below writes it as FAILED, so we create it first.
    auto erow = build_export_row(export_arn, accepted_at);

    // The reads below use the query state of this request.
    service::query_state qs(client_state, {}, permit);

    // DynamoDB makes a parameter with its default value equal to the absent parameter. We add the
    // default values before the comparison, but we do not store them: DescribeExport shows
    // ExportType only if the request had it.
    auto with_defaults = [] (rjson::value r) {
        for (auto [name, value] : {std::pair{"ExportFormat", "DYNAMODB_JSON"}, std::pair{"ExportType", "FULL_EXPORT"}}) {
            if (!rjson::find(r, name)) {
                rjson::add_with_string_name(r, name, rjson::from_string(value));
            }
        }
        return r;
    };

    // Answers a retry of a used ClientToken: describes the export of the token row, the same as
    // DescribeExport. If the parameters are different, returns the conflict error (as DynamoDB).
    auto describe_token_export = [&] (const client_row& crow) -> future<sstring> {
        // The answer describes an export, so it needs the permission of DescribeExport too. The
        // export itself needs only MODIFY on ALL OBJECT STORAGE, which does not allow describing.
        co_await verify_object_storage_permission(_enforce_authorization, _warn_authorization, client_state, auth::permission::SELECT, _stats);

        // rjson comparison ignores the order of object members. A stored request that does not
        // parse does not occur in normal operation. We treat it as different.
        auto stored = rjson::try_parse(crow.request);
        if (!stored || with_defaults(std::move(*stored)) != with_defaults(rjson::copy(request_to_compare))) {
            // Different request: return the export conflict error, as DynamoDB does.
            xlogger.debug("Export conflict: different parameters");
            throw api_error::export_conflict("Duplicate request detected - an export with this ClientToken already exists with different parameters");
        }

        // Read the export row of this client token (in progress, completed or failed).
        auto token_export_row = co_await get_export(_sdks, crow.export_arn, &qs);
        xlogger.debug("Export row for ClientToken {}: {}", client_token, token_export_row ? "found" : "not found");
        if (!token_export_row) {
            // The owner did not write the export row yet, or it died before it wrote it. Insert the
            // IN_PROGRESS row which the owner inserts, so that DescribeExport finds the export of
            // the ARN which we return. The owner then takes the row as its own and runs the export,
            // and the garbage collector fails the row of a dead owner. The row has the times of the
            // original request (the accept time from the ARN), not of this retry. The ClientToken
            // row has no table id, and the table of this name can be a different one (dropped and
            // created again), so the row has no TableId until the owner writes its final state.
            auto split = split_export_arn(crow.export_arn);
            auto row_accepted_at = accept_time_from_export_arn(crow.export_arn).value_or(accepted_at);
            token_export_row = export_row{
                .export_arn = crow.export_arn,
                .client_token = client_token,
                .request = crow.request,
                .table_id = ::table_id(),
                .export_status = "IN_PROGRESS",
                .export_id_token = split ? sstring(split->second) : sstring(),
                .export_time = requested_export_time.value_or(row_accepted_at),
                .accepted_at = row_accepted_at,
                .node_id = crow.node_id,
            };
            // A token row without an export id or a correct node_id is corrupt. Do not insert its
            // export row: no owner would take it, and the garbage collector does not take a row of
            // an unknown node, so the row would stay IN_PROGRESS for the 90 days of its TTL.
            if (split && live_node_identifier::from_string(crow.node_id).host_id) {
                if (auto existing = co_await translate_coordinator_errors(insert_export(_sdks, *token_export_row))) {
                    xlogger.debug("Export row for ClientToken {} was inserted by a different writer", client_token);
                    token_export_row = std::move(existing);
                } else {
                    xlogger.debug("Inserted the IN_PROGRESS export row for ClientToken {}", client_token);
                }
            }
        }
        else {
            // The export row exists. Return the same response as DescribeExport.
            xlogger.debug("Returning existing export description for ClientToken {}", client_token);
        }
        co_return rjson::print(build_export_description_response(*token_export_row));
    };

    // A retry does not start an export, so answer it before the slot check below. If a different
    // request inserts the token row after this read, the insert below finds it.
    if (auto existing_client_row = co_await get_client_row(_sdks, client_token, &qs)) {
        xlogger.debug("ClientToken {} already exists", client_token);
        co_return co_await describe_token_export(*existing_client_row);
    }

    // From here, the request starts a new export. Check the two conditions that can change after
    // we accept a request. A retry skips them, so that it always finds its export.
    // ExportTime must be in the last 5 minutes. DynamoDB refuses a time in the future.
    if (requested_export_time) {
        // `now` is cut down to the millisecond, while ExportTime is rounded to the nearest
        // millisecond. Thus a request for the current time can be one millisecond after `now`.
        if (*requested_export_time > now + std::chrono::milliseconds(1)
                || now - *requested_export_time > std::chrono::minutes(5)) {
            co_return api_error::invalid_export_time(fmt::format("ExportTime must be in the last 5 minutes. "
                                "ExportTime: {} s , current time: {} s", to_epoch_seconds(*requested_export_time),
                                to_epoch_seconds(now)));
        }
    }

    // The S3 endpoint comes from the configuration, which must have exactly one. The export
    // uses the client of the endpoint which we check here: a live update of the configuration
    // after this check does not change the destination of the export. Do not wait between the
    // check and getting the client, or an update can come between them.
    auto endpoints = s3_endpoints(_proxy);
    if (endpoints.size() != 1) {
        co_return api_error::validation(fmt::format(
                "Export to S3 needs exactly one S3 endpoint in object_storage_endpoints, found {}", endpoints.size()));
    }
    auto s3_client = get_s3_client(_proxy, endpoints.front());

    // Reserve the export slot before the first write, so that a rejected request does not write
    // rows. If the slot is not given to start_export(), it is released when this function
    // returns.
    auto export_slot = _s3_exports->try_reserve_export_slot();
    if (!export_slot) {
        co_return api_error::limit_exceeded(fmt::format(
                "Too many exports are already running - at most {} of them may run at once on one shard "
                "(configuration variable alternator_max_concurrent_exports_per_shard). Please retry the operation later.",
                _proxy.local_db().get_config().alternator_max_concurrent_exports_per_shard()));
    }

    // Only the request that inserts the client token row runs the export. After that insert (it
    // can apply even if it throws), a failure must write the FAILED export row, because the
    // garbage collector does that only for dead nodes. If the insert throws and the token row has
    // a different ARN, the token is of another request, and we write no row. If the insert throws
    // an unavailable error, it did not apply, and we write no row either.
    // `own_export_arn` is true if the ARN of `erow` belongs to this request.
    // Both writes convert overload errors to RequestLimitExceeded (see
    // translate_coordinator_errors()). We still write the FAILED export row, because a refused
    // CAS can still apply. If the token row has our ARN, the client then gets that FAILED export,
    // not RequestLimitExceeded, because a retry with the same ClientToken must get the same
    // answer. Otherwise the retry can start a different export, so the client gets the error.
    // `client_token_is_ours` is false if the token insert threw and we did not find our token row.
    bool own_export_arn = true;
    bool client_token_insert_returned = false;
    bool client_token_is_ours = true;
    bool gossip_restarted = false;
    std::exception_ptr failure;

    // Tests stop two requests with the same ClientToken here, after their ClientToken lookup, so
    // that both of them insert the token row.
    co_await utils::get_local_injector().inject("alternator_export_to_s3_pause_before_client_token_insert",
            [] (auto& handler) -> future<> {
                co_await handler.wait_for_message(std::chrono::steady_clock::now() + std::chrono::minutes{5});
            });

    // A gossip restart (e.g. `nodetool disablegossip` and `enablegossip`) during the ClientToken
    // lookup above raised the generation of this node. The rows below would carry the old
    // generation, so the garbage collector would take the export as one of an earlier
    // incarnation. Nothing is written yet, so refuse the request, and a retry uses the new
    // generation.
    if (get_self_node_id(_gossiper) != node_id) {
        co_return api_error::internal("The gossip of this node restarted, so it can't start the export. Please retry the operation.");
    }

    try {
        db::alternator_export_table_helper helper(_sdks.qp());
        // The insert returns the existing token row if it did not apply. Tests use the injection
        // to fail the insert as a coordinator without enough live replicas does.
        const client_row new_client_row{
            .client_token = client_token,
            .export_arn = export_arn,
            .request = stored_request,
            .node_id = node_id.to_string(),
        };
        auto existing_client_row = co_await translate_coordinator_errors(seastar::futurize_invoke([&] {
            utils::get_local_injector().inject("alternator_export_to_s3_client_token_insert_unavailable",
                    [] { throw exceptions::unavailable_exception(
                            "injected failure alternator_export_to_s3_client_token_insert_unavailable",
                            db::consistency_level::SERIAL, 2, 1); });
            utils::get_local_injector().inject("alternator_export_to_s3_client_token_insert_timeout",
                    [] { throw exceptions::mutation_write_timeout_exception(
                            sstring("injected failure alternator_export_to_s3_client_token_insert_timeout"),
                            db::consistency_level::SERIAL, 0, 2, db::write_type::CAS); });
            return helper.insert_client_token(new_client_row);
        }));
        client_token_insert_returned = true;

        utils::get_local_injector().inject("alternator_export_to_s3_after_client_token_insertion",
                [] { throw std::runtime_error("injected failure alternator_export_to_s3_after_client_token_insertion"); });

        // A CAS that applied can return "not applied" with our own row (see below). Tests use
        // this injection to cause it.
        if (utils::get_local_injector().enter("alternator_export_to_s3_client_token_insert_not_applied")) {
            existing_client_row = client_row{
                .client_token = client_token,
                .export_arn = export_arn,
                .request = stored_request,
                .node_id = node_id.to_string(),
            };
        }

        if (existing_client_row) {
            // A different request reserved this ClientToken. Answer as a retry of that request.
            xlogger.debug("ClientToken {} already exists", client_token);

            // Until the test below, the token row can have our ARN, so `own_export_arn` stays
            // true. If this injection throws, the FAILED path below writes our export row. Without
            // that row, a retry inserts an IN_PROGRESS export row, which stays until its TTL
            // expires: the garbage collector does not take it, because this node is alive.
            utils::get_local_injector().inject("alternator_export_to_s3_after_client_token_conflict",
                    [] { throw std::runtime_error("injected failure alternator_export_to_s3_after_client_token_conflict"); });

            // If the row has our ARN, it is our row, reported as "not applied": a concurrent CAS
            // can commit the value of our CAS. Only this request knows this ARN. Continue and run
            // the export.
            if (existing_client_row->export_arn != export_arn) {
                // The token row belongs to a different request. No row points to our ARN, so we
                // have no export to mark FAILED.
                own_export_arn = false;
                co_return co_await describe_token_export(*existing_client_row);
            }
        }

        // The export row below is ours, so from here a failure writes FAILED. This includes a
        // failed insert, because a write that timed out can still apply.
        // The insert returns the existing export row if it did not apply. Tests use the injection
        // to fail the insert as an overloaded coordinator does.
        auto existing_export_row = co_await translate_coordinator_errors(seastar::futurize_invoke([&] {
            utils::get_local_injector().inject("alternator_export_to_s3_export_row_insert_overloaded",
                    [] { throw exceptions::overloaded_exception(sstring(
                            "injected failure alternator_export_to_s3_export_row_insert_overloaded")); });
            return insert_export(_sdks, erow);
        }));

        utils::get_local_injector().inject("alternator_export_to_s3_after_export_row_insertion",
                [] { throw std::runtime_error("injected failure alternator_export_to_s3_after_export_row_insertion"); });

        // Same as for the client token row: tests use this injection to return "not applied".
        if (utils::get_local_injector().enter("alternator_export_to_s3_export_row_insert_not_applied")) {
            existing_export_row = erow;
        }

        if (existing_export_row) {
            // The garbage collector can also write a row for this ARN (if this node is unreachable
            // for more than one hour). A retry with our ClientToken can insert our IN_PROGRESS row
            // before us, see describe_token_export. Or a concurrent CAS committed our value.
            xlogger.debug("Export row for ClientToken {} and ExportArn {} already exists",
                    client_token, export_arn);
            // An IN_PROGRESS row with our export id and our ClientToken is our row (the garbage
            // collector writes an empty id or FAILED, a retry writes our id and ClientToken). Run
            // the export, or the row stays IN_PROGRESS. Another export of this table can have the
            // same id (the same millisecond and random number). Then we must not run a second
            // export into its S3 directory.
            if (existing_export_row->export_id_token != export_id_token
                    || existing_export_row->client_token != client_token
                    || existing_export_row->export_status != "IN_PROGRESS") {
                // Not our row. Report it as DescribeExport does.
                xlogger.debug("Export row for ExportArn {} is not this request's own, not starting the export",
                        export_arn);
                co_return rjson::print(build_export_description_response(*existing_export_row));
            }
            xlogger.debug("Export row for ExportArn {} is this request's own, starting the export", export_arn);
        }

        // Build the response before we start the fiber. After the fiber starts, a failure here
        // (e.g. no memory) must not write FAILED while the fiber continues the export.
        xlogger.debug("Returning IN_PROGRESS response for ClientToken {}", client_token);
        auto response = rjson::print(build_export_description_response(erow));

        // The same for a gossip restart during the inserts. The rows are written, so do not start
        // an export that the garbage collector would mark FAILED: fail it now, with the failure
        // code which the garbage collector gives it, NodeFailure (see may_be_running()).
        if (get_self_node_id(_gossiper) != node_id) {
            gossip_restarted = true;
            throw std::runtime_error("The gossip of the node restarted before the export could start.");
        }

        xlogger.debug("Launching background export fiber for ClientToken {}", client_token);
        _s3_exports->start_export(*export_slot, std::move(s3_client), schema, erow, table_arn, s3_bucket, s3_prefix);
        co_return std::move(response);
    }
    catch (...) {
        if (!own_export_arn) {
            // The token row has a different ARN. We have no export to mark FAILED.
            throw;
        }
        // Keep the failure for the failure message of the export row below.
        failure = std::current_exception();
    }
    if (!client_token_insert_returned) {
        // The coordinator throws an unavailable error before the CAS starts (see
        // storage_proxy::cas()), so the token stays free. A FAILED row would answer this request,
        // but a retry with the token would start a different export. Thus report the error, and
        // the retry starts the export.
        if (try_catch<exceptions::unavailable_exception>(failure)) {
            std::rethrow_exception(failure);
        }
        // Our insert threw, so we do not know if it applied. A token row with a different ARN is
        // final (our insert is IF NOT EXISTS): we have no export, and a FAILED row of our ARN would
        // be an export without a client token. Any other result (no row, our row, a failed read)
        // does not exclude that our insert applies, so we write the FAILED row below. Only our
        // row tells that a retry gets this export. Without it (e.g. the insert timed out before
        // a quorum accepted it), a retry can reserve the token for a new export, so we report
        // the error, as for the unavailable error above.
        std::optional<client_row> token_row;
        try {
            token_row = co_await get_client_row(_sdks, client_token, &qs);
        } catch (...) {
            xlogger.debug("Export {}: failed to read the client token row after a failed insert: {}",
                    export_arn, std::current_exception());
        }
        if (token_row && token_row->export_arn != export_arn) {
            std::rethrow_exception(failure);
        }
        client_token_is_ours = token_row.has_value();
    }
    auto* e = try_catch<std::exception>(failure);
    if (_s3_exports->abort_requested()) {
        set_failed(erow, node_shutdown_failure_code, node_shutdown_failure_message);
    } else if (gossip_restarted) {
        set_failed(erow, "NodeFailure", e ? e->what() : "Unknown error");
    } else {
        set_failed(erow, "Exception", e ? e->what() : "Unknown error");
    }
    // `failed_row_stored` is true if the FAILED export row of this request is stored.
    bool failed_row_stored = false;
    try {
        if (co_await try_write_final_export_row(_sdks, erow)) {
            xlogger.warn("Export {} failed before it started, with {}: {}", erow.export_arn, *erow.failure_code,
                    *erow.failure_message);
            failed_row_stored = true;
        }
        else {
            // The write did not apply: the garbage collector took the export and wrote its own
            // FAILED row, with other values. Answer with the error, so that a retry reports that row.
            xlogger.debug("Export {} failed during starting up phase, but the row is no longer ours",
                    erow.export_arn);
        }
    } catch (...) {
        // This write must not be given up (see write_final_export_row()). The request cannot
        // wait, so a background fiber retries it, with the export slot of this request.
        // start_export() takes that slot only when its export fiber starts, so if it throws, this
        // request still holds the slot. If it throws because the gate is closed, the fiber below
        // does not start either.
        xlogger.warn("Export {}: failed to write the FAILED state, retrying in the background: {}",
                erow.export_arn, std::current_exception());
        _s3_exports->finish_export_in_background(std::move(*export_slot), std::move(erow));
    }
    // Answer with this FAILED export only if a retry with the same ClientToken finds it, that is
    // if the token row has our ARN and the FAILED export row is stored. Else answer with the
    // error. An SDK retries it with the same ClientToken, and the retry reports what is stored. If
    // only the write of the FAILED row threw, the retry gets IN_PROGRESS until the background
    // fiber above writes FAILED.
    if (!client_token_is_ours || !failed_row_stored) {
        std::rethrow_exception(failure);
    }
    // Answer with the FAILED export, also for an api_error such as RequestLimitExceeded. An SDK
    // retries such an error with the same ClientToken, and the retry finds this FAILED export.
    co_return rjson::print(build_export_description_response(erow));
}

// An export ARN is a table ARN followed by `/export/<id>`.
static arn_parts parse_export_arn(std::string_view export_arn, std::string_view arn_field_name) {
    auto parts = parse_arn_reporting_validation(export_arn, arn_field_name, "Export", export_arn_infix);
    // parse_arn accepts all export ids, also an empty id.
    auto export_id = parts.postfix.substr(export_arn_infix.size());
    if (!is_valid_export_id(export_id)) {
        throw api_error::validation(fmt::format("{}: Invalid Export ARN `{}` - `{}` after `{}` is not an export id",
                arn_field_name, export_arn, export_id, export_arn_infix));
    }
    return parts;
}

future<executor::request_return_type> executor::describe_export(client_state& client_state, tracing::trace_state_ptr trace_state, service_permit permit, rjson::value request, std::unique_ptr<audit::audit_info_alternator>& audit_info) {
    _stats.api_operations.describe_export++;

    // Parsing the export ARN also tells us which table the export belongs to.
    auto export_arn = get_non_empty_string_attribute(request, "ExportArn");
    auto parts = parse_export_arn(export_arn, "ExportArn");

    maybe_audit(audit_info, audit::statement_category::QUERY, parts.keyspace_name, parts.table_name, "DescribeExport", request);

    // The exported table may have been dropped after the export was accepted, and DynamoDB keeps
    // describing such exports. Per-table metrics live on the table object, so they only exist for
    // as long as it does, and only Alternator's own tables get them.
    if (parts.keyspace_name.starts_with(executor::KEYSPACE_NAME_PREFIX)) {
        if (auto table = _proxy.data_dictionary().try_find_table(parts.keyspace_name, parts.table_name)) {
            get_stats_from_schema(_proxy, *table->schema())->api_operations.describe_export++;
        }
    }

    // Unlike the export itself, needs no permission on the table, which may have been deleted since.
    co_await verify_object_storage_permission(_enforce_authorization, _warn_authorization, client_state, auth::permission::SELECT, _stats);

    service::query_state qs(client_state, std::move(trace_state), std::move(permit));
    auto exp = co_await get_export(_sdks, sstring(export_arn), &qs);
    // DynamoDB answers ExportNotFoundException also when the ARN names a table it does not have,
    // but ValidationException when no table can have the name the ARN gives.
    if (!exp) {
        if (parts.keyspace_name.empty()) {
            co_return api_error::validation(fmt::format("ExportArn: Invalid Export ARN `{}` - empty keyspace name", export_arn));
        }
        validate_table_name(parts.table_name, "ExportArn: Invalid Export ARN - table name");
        co_return api_error::export_not_found(fmt::format("ExportArn: Export `{}` not found", export_arn));
    }
    // The insert of the export row writes these columns, so a row without one of them is corrupt.
    // table_id is not checked: the garbage collector can write a FAILED row with a nil table_id.
    for (auto [column, missing] : {
            std::pair{"client_token", exp->client_token.empty()},
            std::pair{"request", exp->request.empty()},
            std::pair{"export_status", exp->export_status.empty()},
            std::pair{"export_time", exp->export_time == db_clock::time_point{}},
            std::pair{"accepted_at", exp->accepted_at == db_clock::time_point{}}}) {
        if (missing) {
            throw std::runtime_error(fmt::format("Export '{}' has no {} in {}.{}", export_arn, column,
                    db::system_distributed_keyspace::NAME, db::system_distributed_keyspace::ALTERNATOR_EXPORT_TO_S3_EXPORTS));
        }
    }

    co_return rjson::print(build_export_description_response(*exp));
}

// Consistency level of the scan: LOCAL_QUORUM for NetworkTopologyStrategy, QUORUM otherwise
// (other strategies may have no replicas in the local DC). With a single token owner in the
// local DC / cluster, LOCAL_ONE / ONE.
//
// FIXME: based on expiration_consistency_level() from #32200. Merge the two as a followup.
static db::consistency_level scan_consistency_level(const locator::token_metadata& tm,
        const locator::effective_replication_map& erm) {
    const auto& rs = erm.get_replication_strategy();
    if (rs.get_type() != locator::replication_strategy_type::network_topology) {
        return tm.count_normal_token_owners() > 1
            ? db::consistency_level::QUORUM : db::consistency_level::ONE;
    }
    const auto& local_dc = tm.get_topology().get_datacenter();
    const auto dc_token_owners = tm.get_datacenter_token_owners();
    const auto it = dc_token_owners.find(local_dc);
    if (it != dc_token_owners.end() && it->second.size() == 1) {
        return db::consistency_level::LOCAL_ONE;
    }
    return db::consistency_level::LOCAL_QUORUM;
}

seastar::future<> export_scan_table(
    service::storage_proxy& proxy,
    schema_ptr schema,
    abort_source& as,
    service_permit permit,
    seastar::noncopyable_function<seastar::future<>(rjson::value)> cb)
{
    as.check();

    // Run as a maintenance job, so the scan doesn't compete with user traffic. Remote replicas
    // serve it via the `$maintenance` RPC tenant (in the streaming group).
    // A group of its own next to streaming in the maintenance supergroup: with equal CPU shares,
    // an hours-long scan cannot starve streaming on this shard.
    // Switch before the first read - the pager computes the page byte limit from the current group.
    co_await coroutine::switch_to(proxy.local_db().get_export_import_scheduling_group());

    // Build a wildcard selection (SELECT *) for all columns.
    auto selection = cql3::selection::selection::wildcard(schema);

    // The wildcard selection expects every column, static ones included.
    auto regular_columns =
        schema->regular_columns()
        | std::views::transform(&column_definition::id)
        | std::ranges::to<query::column_id_vector>();
    auto static_columns =
        schema->static_columns()
        | std::views::transform(&column_definition::id)
        | std::ranges::to<query::column_id_vector>();

    // `allow_short_read` lets the byte and tombstone limits end a page early (the pager sets
    // it too, but the scan relies on it). `bypass_cache` avoids evicting user data from cache.
    // Same as the TTL scanner (`ttl.cc`).
    query::partition_slice::option_set opts = selection->get_query_options();
    opts.set<query::partition_slice::option::allow_short_read>();
    opts.set<query::partition_slice::option::bypass_cache>();

    // Scan all clustering ranges (no restriction).
    std::vector<query::clustering_range> ck_bounds{
        query::clustering_range::make_open_ended_both_sides()};

    auto partition_slice = query::partition_slice(
        std::move(ck_bounds), std::move(static_columns), std::move(regular_columns), opts);

    // No authorization check here - the caller must do it.
    auto& client_state = service::client_state::for_internal_calls();
    tracing::trace_state_ptr trace_state;
    service::query_state query_state(client_state, trace_state, std::move(permit));

    // The scan runs for hours, so don't hold the token metadata / replication map past this.
    const db::consistency_level cl = [&] {
        auto tm = proxy.get_token_metadata_ptr();
        auto erm = schema->table().get_effective_replication_map();
        // With RF=0 a read silently returns an empty result (quorum of zero replicas),
        // so the export would "succeed" with no items.
        if (erm->get_replication_strategy().get_type() == locator::replication_strategy_type::network_topology) {
            const auto& local_dc = tm->get_topology().get_datacenter();
            if (db::local_quorum_for(*erm, local_dc) == 0) {
                throw api_error::validation(fmt::format(
                        "Cannot export {}.{}: keyspace has no replicas in the local datacenter {}",
                        schema->ks_name(), schema->cf_name(), local_dc));
            }
        } else if (db::quorum_for(*erm) == 0) {
            throw api_error::validation(fmt::format(
                    "Cannot export {}.{}: keyspace has no replicas (replication factor 0)",
                    schema->ks_name(), schema->cf_name()));
        }
        return scan_consistency_level(*tm, *erm);
    }();

    // Without a tombstone limit a long run of tombstones could time out every attempt and
    // the scan would never progress. `storage_proxy::get_tombstone_limit()` disables the limit
    // for internal groups (ours included), so read the config directly. Read per pager, so
    // live config updates apply.
    auto tombstone_limit = [&proxy] {
        return proxy.features().empty_replica_pages
                ? query::tombstone_limit(proxy.local_db().get_config().query_tombstone_page_limit())
                : query::tombstone_limit::max;
    };

    // Every page (and every retry) uses a new pager, resumed from the last good paging state:
    //  - a pager consumes its ranges while fetching, so a retry on it could query an empty
    //    range, be reported as "exhausted" and silently skip the rest of the table,
    //  - a pager keeps its command's `timestamp`, so on a long scan rows with expired TTL
    //    would be exported as live.
    // The pager refers to the query options, so it's destroyed first.
    std::unique_ptr<cql3::query_options> query_options;
    std::unique_ptr<service::pager::query_pager> pager;
    auto make_pager = [&] (lw_shared_ptr<const service::pager::paging_state> paging_state) {
        pager.reset();
        query_options = std::make_unique<cql3::query_options>(
            std::make_unique<cql3::query_options>(cl, std::vector<cql3::raw_value>{}),
            std::move(paging_state));

        // Fresh command with a fresh `timestamp`. `max_result_size` is recomputed by the pager
        // before every page.
        auto command = ::make_lw_shared<query::read_command>(
            schema->id(), schema->version(), partition_slice,
            proxy.get_max_result_size(partition_slice),
            tombstone_limit());

        // Scan the full token ring.
        dht::partition_range_vector partition_ranges{
            dht::partition_range::make_open_ended_both_sides()};

        pager = service::pager::query_pagers::pager(
            proxy, schema, selection, query_state, *query_options,
            std::move(command), std::move(partition_ranges), nullptr);
    };

    // Paging state of the last successfully read page (null - start from the beginning).
    lw_shared_ptr<const service::pager::paging_state> last_page_state = nullptr;
    bool exhausted = false;

    // Row limit of a page. Doubles after each fast page (up to `unlimited_page_size`, where only
    // the 1 MiB byte limit applies) and halves after each failed attempt (down to one row).
    // Kept across pages, as the cluster's condition carries over.
    static constexpr uint32_t unlimited_page_size = std::numeric_limits<uint32_t>::max();
    static constexpr uint32_t min_page_size = 1;
    // Start small - a too large first page would just cost a failed attempt.
    static constexpr uint32_t initial_page_size = 128;
    uint32_t page_size = initial_page_size;
    // With `unlimited_page_size`, halving starts from the row count of the last page instead
    // (or from `assumed_page_rows` if that page was empty).
    uint32_t last_page_rows = 0;
    static constexpr uint32_t assumed_page_rows = 1000;

    // Give up after this many read failures of a single-row page (several minutes of retries).
    static constexpr int max_smallest_page_failures = 10;

    // Failed attempts are logged as warnings only once the page shrank this much (a run of
    // failures), otherwise at debug level.
    static constexpr uint32_t warn_page_size = 16;
    auto retry_log_level = [&page_size] {
        return page_size <= warn_page_size ? logging::log_level::warn : logging::log_level::debug;
    };

    while (!exhausted) {
        as.check();
        std::unique_ptr<cql3::result_set> rs;

        make_pager(last_page_state);

        // Exponential backoff between attempts at the same page.
        static constexpr auto initial_retry_delay = std::chrono::seconds(1);
        static constexpr auto max_retry_delay = std::chrono::seconds(30);
        auto retry_delay = initial_retry_delay;
        // Read failures of this page at `min_page_size`.
        int smallest_page_failures = 0;

        // Transient errors are retried without limit, as a failed scan can't be resumed - stop
        // it via `as`. The only exception is a read failure persisting at `min_page_size`.
        // Errors not caught below fail the scan.
        for (int attempts = 1; ; ++attempts) {
            // Short deadline (`alternator_timeout_in_ms`) - it bounds how long an abort can go
            // unnoticed, and a retry is cheap.
            auto timeout = executor::default_timeout();
            auto started = db::timeout_clock::now();
            try {
                rs = co_await pager->fetch_page(page_size, gc_clock::now(), timeout);
                last_page_rows = static_cast<uint32_t>(rs->size());
                // Fast read - grow the page.
                if (page_size != unlimited_page_size
                        && (db::timeout_clock::now() - started) * 4 < timeout - started) {
                    page_size = page_size > unlimited_page_size / 2
                            ? unlimited_page_size : page_size * 2;
                }
                break;
            } catch(exceptions::read_timeout_exception&) {
                xlogger.log(retry_log_level(),
                        "S3 export scanner read timed out (attempt {}), retrying: {}",
                        attempts, std::current_exception());
            } catch(exceptions::read_failure_exception_with_timeout&) {
                // A closed connection, not a replica failure - treat it as a timeout.
                xlogger.log(retry_log_level(),
                        "S3 export scanner lost the connection to a replica (attempt {}), retrying: {}",
                        attempts, std::current_exception());
            } catch(exceptions::read_failure_exception&) {
                // A smaller page may still succeed. Failures are counted, because reaching
                // `min_page_size` alone doesn't mean a run of failures (e.g. one halving from
                // a 2-row page of 400 KB items gets there).
                if (page_size <= min_page_size
                        && ++smallest_page_failures >= max_smallest_page_failures) {
                    xlogger.error("S3 export scanner read failed on a replica {} times (attempt "
                            "{}) with the smallest possible page, giving up: {}",
                            smallest_page_failures, attempts, std::current_exception());
                    // Prefer reporting an abort requested during the read.
                    as.check();
                    throw;
                }
                xlogger.log(retry_log_level(),
                        "S3 export scanner read failed on a replica (attempt {}), "
                        "retrying with a smaller page: {}",
                        attempts, std::current_exception());
            } catch(exceptions::unavailable_exception&) {
                xlogger.log(retry_log_level(),
                        "S3 export scanner read found too few replicas available (attempt {}), retrying: {}",
                        attempts, std::current_exception());
            } catch(exceptions::overloaded_exception&) {
                xlogger.log(retry_log_level(),
                        "S3 export scanner read was rejected, the node is overloaded (attempt {}), retrying: {}",
                        attempts, std::current_exception());
            }
            // Prefer reporting an abort requested during the read.
            as.check();
            std::chrono::milliseconds delay = retry_delay;
            // Tests shorten the backoff to reach the give-up path quickly.
            if (auto ms = utils::get_local_injector().inject_parameter<uint32_t>("export_scan_retry_delay_ms")) {
                delay = std::chrono::milliseconds(*ms);
            }
            try {
                co_await seastar::sleep_abortable(delay, as);
            } catch (const seastar::sleep_aborted&) {
                // report the abort source's exception, not sleep_abortable()'s own one
                as.check();
                throw;
            }
            retry_delay = std::min(retry_delay * 2, max_retry_delay);
            // Halve the page size (see `last_page_rows`).
            uint32_t halve_from = page_size;
            if (page_size == unlimited_page_size) {
                halve_from = last_page_rows > 0 ? last_page_rows : assumed_page_rows;
            }
            page_size = std::max(min_page_size, halve_from / 2);
            // A failed pager can't be reused (see `make_pager`).
            make_pager(last_page_state);
        }
        last_page_state = pager->state(std::nullopt);
        exhausted = pager->is_exhausted();

        for (const auto& row : rs->rows()) {
            co_await coroutine::maybe_yield();
            as.check();
            rjson::value item = rjson::empty_object();
            describe_single_item(*selection, row, std::nullopt, item);
            co_await cb(std::move(item));
        }
    }
}

// Throws std::runtime_error for an incomplete row, or for a row whose request is not valid JSON.
static rjson::value make_export_summary(const export_summary_row& exp) {
    if (!exp.status || !exp.request) {
        throw std::runtime_error(fmt::format("Export '{}' has no {}", exp.export_arn, exp.status ? "request" : "export_status"));
    }
    rjson::value summary = rjson::empty_object();
    rjson::add(summary, "ExportArn", rjson::from_string(exp.export_arn));
    rjson::add(summary, "ExportStatus", reported_status(*exp.status));
    // ListExports always reports ExportType, also when the ExportTableToPointInTime request did not
    // specify ExportType. Then report the default value, FULL_EXPORT.
    try {
        auto exported_request = rjson::parse(*exp.request);
        const rjson::value* export_type = rjson::find(exported_request, "ExportType");
        rjson::add(summary, "ExportType", export_type ? rjson::copy(*export_type) : rjson::from_string("FULL_EXPORT"));
    } catch (const rjson::error& e) {
        throw std::runtime_error(fmt::format("Export '{}' has a malformed request: {}", exp.export_arn, e.what()));
    }
    return summary;
}

future<executor::request_return_type> executor::list_exports(client_state& client_state, tracing::trace_state_ptr trace_state, service_permit permit, rjson::value request, std::unique_ptr<audit::audit_info_alternator>& audit_info) {
    _stats.api_operations.list_exports++;

    // DynamoDB returns at most 25 summaries per page, and 10 when the request has no MaxResults.
    static constexpr int max_results_limit = 25;
    static constexpr int default_max_results = 10;

    // DynamoDB ignores a null parameter and reports a parameter of the wrong JSON type as
    // SerializationException.
    int max_results = default_max_results;
    if (const rjson::value* max_results_v = rjson::find(request, "MaxResults"); max_results_v && !max_results_v->IsNull()) {
        if (!max_results_v->IsNumber()) {
            co_return api_error::serialization("MaxResults must be an integer");
        }
        // DynamoDB truncates a fractional MaxResults.
        auto requested = std::trunc(max_results_v->GetDouble());
        if (requested < 1 || requested > max_results_limit) {
            co_return api_error::validation(fmt::format("MaxResults must be between 1 and {} inclusive", max_results_limit));
        }
        max_results = static_cast<int>(requested);
    }

    // TableArn is optional - without it every table's exports are listed.
    std::optional<arn_parts> table_parts;
    if (const rjson::value* table_arn_v = rjson::find(request, "TableArn"); table_arn_v && !table_arn_v->IsNull()) {
        if (!table_arn_v->IsString()) {
            co_return api_error::serialization("tableArn parameter: failed to parse - must be a string");
        }
        auto table_arn = rjson::to_string_view(*table_arn_v);
        if (table_arn.empty() || table_arn.size() > 1024) {
            co_return api_error::validation("tableArn parameter: failed to parse - must be between 1 and 1024 characters");
        }
        table_parts = parse_arn_reporting_validation(table_arn, "TableArn", "table", "");
    }

    // NextToken is the ARN of the last export in the previous page, which is where the ExportArn order
    // resumes. DynamoDB documents its NextToken only as a string copied from the previous response.
    std::string_view next_token;
    if (const rjson::value* next_token_v = rjson::find(request, "NextToken"); next_token_v && !next_token_v->IsNull()) {
        if (!next_token_v->IsString()) {
            co_return api_error::serialization("NextToken must be a string");
        }
        next_token = rjson::to_string_view(*next_token_v);
        auto next_token_parts = parse_export_arn(next_token, "NextToken"); // throw when non-conformant
        // DynamoDB rejects a NextToken that a listing of another table handed out.
        if (table_parts && (next_token_parts.keyspace_name != table_parts->keyspace_name || next_token_parts.table_name != table_parts->table_name)) {
            co_return api_error::validation(fmt::format("NextToken: Provided nextToken is invalid: `{}` comes from a listing of another table", next_token));
        }
    }

    maybe_audit(audit_info, audit::statement_category::QUERY,
                table_parts ? table_parts->keyspace_name : "", table_parts ? table_parts->table_name : "",
                "ListExports", request);

    // Unlike the export itself, needs no permission on the exported tables, which may have been deleted since.
    co_await verify_object_storage_permission(_enforce_authorization, _warn_authorization, client_state, auth::permission::SELECT, _stats);

    // For a TableArn of a table that does not exist, DynamoDB returns an empty body without
    // ExportSummaries, also when the table was deleted after an export, but ValidationException
    // when no table can have the name the ARN gives. As in ExportTableToPointInTime, a table outside
    // Alternator counts as one that does not exist.
    if (table_parts && (!is_alternator_keyspace(table_parts->keyspace_name) || !_proxy.data_dictionary().try_find_table(table_parts->keyspace_name, table_parts->table_name))) {
        if (table_parts->keyspace_name.empty()) {
            co_return api_error::validation("TableArn: Invalid Table ARN - empty keyspace name");
        }
        validate_table_name(table_parts->table_name, "TableArn: Invalid Table ARN - table name");
        co_return rjson::print(rjson::empty_object());
    }

    service::query_state qs(client_state, std::move(trace_state), std::move(permit));
    auto exports = co_await get_all_exports(_sdks, nullptr, &qs);

    // The exports table is partitioned by export ARN, so the TableArn filter is applied here, to the
    // table part of each export ARN. A row with a malformed ARN is skipped with a warning.
    std::vector<const export_summary_row*> listed;
    for (const auto& exp : exports) {
        try {
            auto parts = parse_export_arn(exp.export_arn, "ExportArn");
            if (!table_parts || (parts.keyspace_name == table_parts->keyspace_name && parts.table_name == table_parts->table_name)) {
                listed.push_back(&exp);
            }
        } catch (const api_error& e) {
            xlogger.warn("ListExports: leaving out export '{}' with a malformed ARN: {}", exp.export_arn, e.what());
        }
        co_await coroutine::maybe_yield();
    }

    // DynamoDB documents this order, ExportArn descending. Within one table it is also newest first,
    // because an export id starts with its zero-padded start time.
    std::ranges::sort(listed, [] (const export_summary_row* lhs, const export_summary_row* rhs) {
        return lhs->export_arn > rhs->export_arn;
    });

    rjson::value response = rjson::empty_object();
    rjson::add(response, "ExportSummaries", rjson::empty_array());
    auto& export_summaries = response["ExportSummaries"];

    int emitted = 0;
    bool has_more = false;
    std::optional<sstring> last_export_arn;
    // Fill the page from the first export after NextToken. Only the exports on the page are turned
    // into summaries; an incomplete or malformed row is skipped with a warning.
    auto after_next_token = std::ranges::partition_point(listed, [&] (const export_summary_row* exp) {
        return !next_token.empty() && exp->export_arn >= next_token;
    });
    for (const export_summary_row* exp : std::ranges::subrange(after_next_token, listed.end())) {
        rjson::value summary;
        try {
            summary = make_export_summary(*exp);
        } catch (const std::runtime_error& e) {
            xlogger.warn("ListExports: leaving out export '{}': {}", exp->export_arn, e.what());
            continue;
        }
        if (emitted == max_results) {
            has_more = true;
            break;
        }
        rjson::push_back(export_summaries, std::move(summary));
        last_export_arn = exp->export_arn;
        ++emitted;
    }

    if (has_more && last_export_arn) {
        rjson::add(response, "NextToken", rjson::from_string(*last_export_arn));
    }

    co_return rjson::print(std::move(response));
}

// Manifest files report times as ISO 8601 UTC with millisecond precision,
// e.g. "2020-11-04T07:28:34.028Z".
static sstring format_manifest_time(db_clock::time_point tp) {
    auto millis = tp.time_since_epoch().count() % 1000;
    return fmt::format("{:%FT%T}.{:03}Z", fmt::gmtime(db_clock::to_time_t(tp)), millis);
}

// A garbage collector can mark a running export FAILED: after a restart of gossip on its node,
// or after its node was unreachable for an hour. Then the export must not export more items or
// upload the manifests. Thus this reads the export `row` and throws if it is not IN_PROGRESS
// under this node any more. run_export() still completes the data file with the items exported
// so far (SCYLLADB-6843). A failed read does not stop the export: the node may not reach the
// other nodes, and the garbage collector may not take the row.
static future<> stop_if_collected(db::system_distributed_keyspace& sdks, const export_row& row) {
    auto current = co_await coroutine::as_future(get_export(sdks, row.export_arn));
    if (current.failed()) {
        xlogger.debug("Export {}: failed to read the export row: {}", row.export_arn, current.get_exception());
    } else if (auto r = current.get(); !r || r->export_status != "IN_PROGRESS" || r->node_id != row.node_id) {
        throw std::runtime_error("A garbage collector marked the export FAILED");
    }
}

// The fiber of one export. The state is the pair (export_status, node_id) of the export row.
// The worker changes the row from IN_PROGRESS to COMPLETED or FAILED. The garbage collector
// changes the row of a dead incarnation from IN_PROGRESS to FAILED. Each write is
// conditional on the pair, so a late worker cannot overwrite a takeover.
// The fiber retries the write of the terminal state until it applies or the node stops (see
// write_final_export_row()). The caller holds the export slot until the fiber ends.
static future<> run_export(
        service::storage_proxy& proxy,
        db::system_distributed_keyspace& sdks,
        stats& stats,
        abort_source& as,
        schema_ptr schema,
        export_row row,
        export_s3_client s3_client,
        std::string table_arn,
        std::string s3_bucket,
        std::string s3_prefix) {
    // The full export is maintenance work, not only the scan. The fiber starts in the scheduling
    // group of the request, so change it.
    co_await coroutine::switch_to(proxy.local_db().get_export_import_scheduling_group());
    // Tests throw an exception that escapes this function (as bad_alloc can), to check that the
    // caller writes FAILED.
    utils::get_local_injector().inject("alternator_export_to_s3_unexpected_exception",
            [] { throw std::runtime_error("injected failure alternator_export_to_s3_unexpected_exception"); });

    int64_t item_count = 0;

    // The block below throws to report a failure. The message comes from the exception. A step
    // that has a different failure code sets it before it throws.
    std::string failure_code = "Exception";
    std::string failure_message;
    try {
        // As in DynamoDB, all objects of the export are in a directory with the export id as name.
        // Do not add a second '/' if the prefix ends with '/'.
        auto s3_key_prefix = s3_prefix.empty() || s3_prefix.ends_with('/')
            ? fmt::format("{}AWSDynamoDB/{}/", s3_prefix, row.export_id_token)
            : fmt::format("{}/AWSDynamoDB/{}/", s3_prefix, row.export_id_token);
        xlogger.info("Export {} of table {} to s3://{}/{} started", row.export_arn, table_arn, s3_bucket, s3_key_prefix);
        auto& client = s3_client.client;
        // s3::client addresses objects as "/bucket/key".
        auto s3_object_name = [&s3_bucket](std::string_view key) {
            return fmt::format("/{}/{}", s3_bucket, key);
        };
        // Writes the manifest file "<name>.json" and the object "<name>.md5" with the base64 md5
        // of its content. Returns the key of the .json object.
        auto put_manifest = [&client, &s3_object_name, &s3_key_prefix, &as](std::string_view name, std::string content) -> future<sstring> {
            sstring json_key = fmt::format("{}{}.json", s3_key_prefix, name);
            auto md5_key = fmt::format("{}{}.md5", s3_key_prefix, name);
            md5_hasher hasher;
            hasher.update(content.data(), content.size());
            auto md5_content = base64_encode(hasher.finalize());
            co_await client->put_object(s3_object_name(json_key), temporary_buffer<char>(content.data(), content.size()), s3::object_metadata{}, &as);
            co_await client->put_object(s3_object_name(md5_key), temporary_buffer<char>(md5_content.data(), md5_content.size()), s3::object_metadata{}, &as);
            co_return json_key;
        };

        // The data file is named after the random part of the export id (8 hex digits). DynamoDB
        // refuses a prefix of more than 948 characters, so that its longest key, 76 characters
        // after the prefix, fits in the 1024 bytes of an S3 key. A temporary piece of the data file
        // appends "_<number>" to its key, and with the short name, the key of a piece also has
        // at most 64 characters after the prefix.
        auto data_file_name = std::string_view(row.export_id_token).substr(row.export_id_token.find('-') + 1);
        auto data_object_key = fmt::format("{}data/{}.json.gz", s3_key_prefix, data_file_name);

        try {
            // As DynamoDB does, write this empty object first. It shows that the bucket is writable.
            auto started_object_name = s3_object_name(fmt::format("{}_started", s3_key_prefix));
            co_await client->put_object(started_object_name, temporary_buffer<char>(), s3::object_metadata{}, &as);
            // The data file is made of pieces with UploadPartCopy, which needs s3:GetObject, as a
            // GET does. DynamoDB does not need this permission. Without this GET, such an export
            // fails only after the scan, with an error which does not name the permission.
            co_await client->get_object_contiguous(started_object_name, s3::full_range, &as);
        }
        catch (const storage_io_error& e) {
            // s3::client maps all "not found" errors (NoSuchBucket, HTTP 404) to ENOENT, so we
            // cannot be sure that the bucket is missing. Usually it is, so use the DynamoDB code,
            // but put the server error in the message.
            if (e.code().value() == ENOENT) {
                failure_code = "S3NoSuchBucket";
                throw std::runtime_error(fmt::format("The specified bucket does not exist or could not be reached: {}", e.what()));
            }
            // s3::client maps 401, 403 and AccessDenied to EACCES.
            if (e.code().value() == EACCES) {
                failure_code = "S3AccessDenied";
                throw std::runtime_error(fmt::format("Access to the bucket was denied: {}", e.what()));
            }
            throw;
        }

        // Create the S3 sink pipeline.
        // Always call `flush_and_close()`. It is asynchronous, so RAII is not possible. Thus we
        // keep the result of the scan in a future and rethrow it after the close.
        // After a failed scan, the close completes the upload, so the partial data file stays in
        // the bucket. Only an abort aborts the multipart upload.
        auto pipeline = co_await create_sink_pipeline(s3_target_config{ client, s3_object_name(data_object_key), &as }, gzip_compression{});

        // The time of the next read of the export row in the item callback below. The first item
        // reads it.
        auto next_owner_check = lowres_clock::time_point::min();
        auto scan = co_await coroutine::as_future(export_scan_table(proxy, schema, as, empty_service_permit(),
                [&pipeline, &item_count, &stats, &as, &sdks, &row, &next_owner_check](rjson::value item) -> future<> {
            utils::get_local_injector().inject("alternator_export_to_s3_in_item_handler",
                    [] { throw std::runtime_error("injected failure alternator_export_to_s3_in_item_handler"); });
            // Stops the export fiber during the scan, so that a test can interrupt a running
            // export (e.g. kill the node) while the row is IN_PROGRESS. The wait ends on a
            // message, when the injection is disabled, or when the node stops.
            // With the parameter "pause_after_items", the fiber exports that many items
            // first. A test uses it to stop an export which already has an open multipart
            // upload of the data file.
            co_await utils::get_local_injector().inject("alternator_export_to_s3_pause_in_item_handler",
                    [&item_count, &as] (auto& handler) -> future<> {
                        auto pause_after_items = handler.template get<int64_t>("pause_after_items");
                        if (pause_after_items && item_count < *pause_after_items) {
                            co_return;
                        }
                        co_await handler.wait_for_message(std::chrono::steady_clock::now() + std::chrono::minutes{5}, &as);
                    });

            // Read the export row about once a minute, see stop_if_collected().
            if (lowres_clock::now() >= next_owner_check) {
                next_owner_check = lowres_clock::now() + std::chrono::minutes(1);
                co_await stop_if_collected(sdks, row);
            }
            rjson::value wrapper = rjson::empty_object();
            rjson::add(wrapper, "Item", std::move(item));
            co_await pipeline->process(wrapper);
            ++item_count;
            ++stats.s3_exports.items;
        }));

        auto flushed = co_await coroutine::as_future(pipeline->flush_and_close());
        pipeline.reset();
        if (scan.failed()) {
            // The scan failed first, so report its exception.
            flushed.ignore_ready_future();
            std::rethrow_exception(scan.get_exception());
        }
        auto export_result = flushed.get();

        row.completed_at = db_clock::now();
        row.item_count = item_count;
        // ScyllaDB does not bill exports.
        row.billed_size_bytes = 0;

        // The scan can take hours. Do not upload the manifests of an export that a garbage
        // collector took during the scan.
        co_await stop_if_collected(sdks, row);

        // Make and upload the manifest files.
        // manifest-files.json - JSON lines, one object for each data file.
        rjson::value data_file_entry = rjson::empty_object();
        rjson::add(data_file_entry, "itemCount", rjson::value(item_count));
        rjson::add(data_file_entry, "md5Checksum", rjson::from_string(export_result.md5));
        rjson::add(data_file_entry, "etag", rjson::from_string(export_result.etag));
        rjson::add(data_file_entry, "dataFileS3Key", rjson::from_string(data_object_key));
        auto manifest_files_content = rjson::print(data_file_entry) + "\n";
        auto manifest_files_key = co_await put_manifest("manifest-files", std::move(manifest_files_content));

        // manifest-summary.json
        rjson::value summary = rjson::empty_object();
        rjson::add(summary, "version", "2020-06-30");
        rjson::add(summary, "exportArn", rjson::from_string(row.export_arn));
        rjson::add(summary, "startTime", rjson::from_string(format_manifest_time(row.accepted_at)));
        rjson::add(summary, "endTime", rjson::from_string(format_manifest_time(*row.completed_at)));
        rjson::add(summary, "tableArn", rjson::from_string(table_arn));
        rjson::add(summary, "tableId", rjson::from_string(fmt::to_string(schema->id())));
        // We do not support point-in-time exports, and the scan is not a snapshot: each page has
        // a new timestamp, between `startTime` and `endTime`. We report `exportTime` for
        // compatibility. It is the requested time, in the 5 minutes before the accept time.
        rjson::add(summary, "exportTime", rjson::from_string(format_manifest_time(row.export_time)));
        rjson::add(summary, "s3Bucket", rjson::from_string(s3_bucket));
        // DynamoDB writes null if the request has no S3Prefix.
        rjson::add(summary, "s3Prefix", s3_prefix.empty() ? rjson::null_value() : rjson::from_string(s3_prefix));
        // Alternator does not know the encryption of the bucket.
        rjson::add(summary, "s3SseAlgorithm", rjson::null_value());
        rjson::add(summary, "s3SseKmsKeyId", rjson::null_value());
        rjson::add(summary, "manifestFilesS3Key", rjson::from_string(manifest_files_key));
        rjson::add(summary, "billedSizeBytes", rjson::value(int64_t(0)));
        rjson::add(summary, "itemCount", rjson::value(item_count));
        rjson::add(summary, "outputFormat", "DYNAMODB_JSON");
        auto manifest_summary_content = rjson::print(summary);
        auto manifest_summary_key = co_await put_manifest("manifest-summary", std::move(manifest_summary_content));

        // Set COMPLETED only after all uploads. If an upload throws, the status stays IN_PROGRESS,
        // and the code after this block writes FAILED.
        row.export_manifest = manifest_summary_key;
        row.export_status = "COMPLETED";
        // Increase the metric before the final write below makes the row COMPLETED. Then a client
        // that sees COMPLETED in DescribeExport also sees this export in the metric.
        ++stats.s3_exports.completed;
        xlogger.info("Export {} completed with {} items", row.export_arn, item_count);
    } catch (const std::exception& e) {
        if (as.abort_requested()) {
            failure_code = node_shutdown_failure_code;
            failure_message = node_shutdown_failure_message;
        } else {
            failure_message = e.what();
        }
    } catch (...) {
        failure_message = "Unknown error";
    }

    if (row.export_status != "COMPLETED") {
        // The success path sets the fields of a COMPLETED row before it uploads the manifests,
        // and set_failed() clears them.
        set_failed(row, failure_code, failure_message);
        ++stats.s3_exports.failed;
        xlogger.warn("Export {} failed with {}: {}", row.export_arn, failure_code, failure_message);
    }
    // A failure of this write must not make a COMPLETED export FAILED: its data and manifests are
    // in S3. The write must not be given up either.
    if (!co_await write_final_export_row(sdks, row, as)) {
        xlogger.warn("Export {}: the write of {} did not apply. The garbage collector took the row, or an "
                "earlier attempt that timed out applied", row.export_arn, row.export_status);
    }
}

// Reads the live configuration on each call. If the limit decreases below the number of
// running exports, the running exports continue.
auto executor::s3_exports::try_reserve_export_slot() -> std::optional<slot> {
    if (_running_exports >= _e._proxy.local_db().get_config().alternator_max_concurrent_exports_per_shard()) {
        return std::nullopt;
    }
    return slot(_running_exports);
}

void executor::s3_exports::start_export(slot& export_slot, export_s3_client s3_client, schema_ptr schema, export_row row,
        std::string table_arn, std::string s3_bucket, std::string s3_prefix) {
    // The copy of the row for an unexpected failure, see export_fiber(). If this copy throws, or
    // the gate is closed, the fiber does not start, and the caller writes FAILED.
    auto failed_row = row;
    auto gate_holder = _gate.hold();
    (void)export_fiber(std::move(gate_holder), std::move(export_slot), std::move(s3_client), std::move(schema), std::move(row),
            std::move(failed_row), std::move(table_arn), std::move(s3_bucket), std::move(s3_prefix));
    ++_e._stats.s3_exports.started;
}

future<> executor::s3_exports::export_fiber(gate::holder gate_holder, slot export_slot, export_s3_client s3_client, schema_ptr schema, export_row row,
        export_row failed_row, std::string table_arn, std::string s3_bucket, std::string s3_prefix) {
    try {
        co_await run_export(_e._proxy, _e._sdks, _e._stats, _as, std::move(schema), std::move(row), std::move(s3_client),
                std::move(table_arn), std::move(s3_bucket), std::move(s3_prefix));
        co_return;
    } catch (...) {
        if (_as.abort_requested()) {
            // The node stops while run_export() retries the write of the final state. The garbage
            // collector of the next incarnation collects the row.
            xlogger.debug("Export {}: the node stops before the write of the final state", failed_row.export_arn);
            co_return;
        }
        xlogger.error("Export fiber for {} failed unexpectedly, writing FAILED: {}", failed_row.export_arn,
                std::current_exception());
    }
    // run_export() writes the result of the export, so an exception from it is unexpected (for
    // example, bad_alloc). The row can stay IN_PROGRESS, which the garbage collector does not
    // take while this node runs. Thus write FAILED from the copy of the row before the export.
    ++_e._stats.s3_exports.failed;
    set_failed(failed_row, "Exception", "Unknown error");
    try {
        co_await write_final_export_row(_e._sdks, failed_row, _as);
    } catch (...) {
        xlogger.debug("Export {}: the node stops before the write of FAILED: {}", failed_row.export_arn,
                std::current_exception());
    }
}

// The fiber starts in the scheduling group of its caller, a request, so it changes to the group
// of the exports.
future<> executor::s3_exports::finish_export_fiber(gate::holder gate_holder, slot export_slot, export_row row) {
    // `write_final_export_row()` throws only on abort. Any other exception is unexpected. Log both.
    try {
        co_await coroutine::switch_to(_e._proxy.local_db().get_export_import_scheduling_group());
        if (!co_await write_final_export_row(_e._sdks, row, _as)) {
            xlogger.debug("Export {}: the background write of {} did not apply",
                    row.export_arn, row.export_status);
        }
    } catch (...) {
        xlogger.warn("Background fiber finishing export {} gave up: {}", row.export_arn, std::current_exception());
    }
}

void executor::s3_exports::finish_export_in_background(slot export_slot, export_row row) {
    if (_gate.is_closed()) {
        // The executor stops. The garbage collector of the next incarnation collects the row.
        return;
    }
    // See the declaration in export.hh for why this write is never given up and why the fiber
    // keeps the slot.
    (void)finish_export_fiber(_gate.hold(), std::move(export_slot), std::move(row));
}

} // namespace alternator
