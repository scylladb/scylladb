/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "seastarx.hh"
#include <cstddef>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <variant>
#include <vector>
#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/sstring.hh>
#include <seastar/util/noncopyable_function.hh>
#include "utils/rjson.hh"

namespace s3 { class client; }

namespace alternator {

// Compression type selection for export/import pipelines.
// Pass one of these structs to create_sink_pipeline / create_source_pipeline to select compression mode.
struct no_compression {};
struct gzip_compression {};
using compression_type = std::variant<no_compression, gzip_compression>;

// Selects the format in which a sink pipeline writes the items, the ExportFormat of
// ExportTableToPointInTime. Pass one of these structs to create_sink_pipeline.
// - dynamodb_json_format - each item serialized as-is, as a line of JSON,
// - ion_format - each item as a line of Ion text, as DynamoDB writes an export in the ION format:
//   an Ion version marker, then the item. The item must be an object whose members are items in
//   the DynamoDB JSON format (the export passes {"Item": <item>}). The typed values become Ion
//   values: N a decimal, B a blob, a set a list with the annotation $dynamodb_SS, $dynamodb_NS or
//   $dynamodb_BS, M a struct.
// A source pipeline reads only dynamodb_json_format.
struct dynamodb_json_format {};
struct ion_format {};
using item_format = std::variant<dynamodb_json_format, ion_format>;

// process() of an ion_format sink pipeline throws this error for an item that it cannot write, such
// as a FLOAT32VECTOR value or a value that is not in the DynamoDB JSON format. Alternator does not
// validate the value of NULL and the values inside L, M and sets on write, so a stored item can hold
// such values.
// The export then fails with the FailureCode UnsupportedItem, and what() is its FailureMessage.
class unsupported_item_error : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

// An interface encapsulating write (sink) pipeline for exporting data. Is used to implement DynamoDB export api (ExportTableToPointInTime call).
// The pipeline is a multistage processing unit. It takes an `rjson::value` item, serializes it in the `item_format` given to
// the factory, and writes it. `dynamodb_json_format` serializes an item of any content as-is. The pipeline writes to
// test-only in-memory storage or to S3, uncompressed (`no_compression`) or gzip compressed (`gzip_compression`) - see
// `compression_type` above.
// Call respective factory method below (`create_sink_pipeline`) to construct.
// Call `process()` method for each item (they might come in random order) - they will be serialized and written to the appropriate sink.
// After all items are processed, call `flush_and_close()` to flush and finalize the pipeline - the call is mandatory, otherwise part of the data might not be written.
// Calls to `process()` and `flush_and_close()` must be serialized, i.e. each call is allowed only after previous call's future is completed.
struct export_pipeline_interface {
    // Invokes whole pipeline for a single item. The future will complete once item is processed.
    // This doesn't mean the item hit external storage, but you're free to process another item.
    // Call to `process()` is allowed only after previous call to `process()` or `flush_and_close()` future is completed.
    // Caller is responsible for ensuring `item` is kept alive until the future is completed.
    // With `ion_format`, throws `unsupported_item_error` for an item that it cannot write. Then no part of the item is written.
    virtual future<> process(const rjson::value &item) = 0;

    struct result {
        // as returned from AWS, without quotes
        sstring etag;
        // md5 of the content, base64 encoded, with filled padding if necessary
        sstring md5;
        // size of the content in bytes
        size_t size_in_bytes = 0;
    };
    // Flushes and closes the pipeline. The future will complete once all items are flushed and pipeline is finalized.
    // Do not call process() after calling flush_and_close(). Do not call `flush_and_close()` more than once.
    // The outcome of the export is carried solely by the exceptions from the factory function and from this call.
    // A failure of either can still leave an object behind under the target name, and such an object is
    // indistinguishable from the result of a successful export of no items - a source pipeline reads it back as
    // zero items, without reporting an error. The caller must therefore not record, publish or otherwise treat
    // the target object as an export unless both calls succeeded.
    virtual future<result> flush_and_close() = 0;

    virtual ~export_pipeline_interface() = default;
};

// An interface encapsulating read (source) pipeline. This mirrors write (sink) pipeline - what sink pipeline can produce, source pipeline will consume.
// This will be used in future for DynamoDB import api (ImportTable call).
// Added currently for testing purposes - so we have a consistent way to read exported data without relying on connection to S3 / DynamoDB.
// Call respective factory method below (`create_source_pipeline`) to construct.
// Call `read_all()` (only once!) method to start reading the data - it will read all data, pass it through the decompressor and parser
// and call the callback provided to the factory function for each parsed item. The pipeline will wait
// for each callback's future to complete before processing the next item.
// After all data is read (the future from `read_all()` call completes), call `close()` to flush and finalize the pipeline.
// `close()` might call the item callback any number of times and might fail.
// Calling `close()` is required and needs to be done manually. `close()` can be called more than once.
struct import_pipeline_interface {
    // Reads all available data from the source, feeds it through the decompression and parsing pipeline,
    // and invokes the on_item callback (passed to the pipeline constructor function) for each parsed item.
    // The future completes after source is exhausted.
    // Note: you still need to call `close()` to finalize the pipeline and release all resources,
    // even if `read_all()` fails, is aborted via abort_source or is not called.
    // If an abort_source was supplied in the target config and the abort fires, this future
    // resolves with an exception rather than returning normally.
    // Completing without an exception does not mean the whole export was read - only a successful
    // `close()` does, see below.
    virtual future<> read_all() = 0;

    // Closes the pipeline, releasing all resources. The call doesn't read additional data.
    // Do not call read_all() after calling close().
    // With gzip compression this is also where the completeness of the object is verified: zlib checks the
    // CRC32 and ISIZE trailer only at the end of a member, so an object that was cut short decodes (and reports
    // items) as far as it goes and fails only here, with a `truncated gzip stream` validation error. An object
    // with no bytes at all is accepted as an empty stream and read back as zero items instead, because AWS
    // produces zero-byte .gz objects for empty partitions.
    virtual future<> close() = 0;

    virtual ~import_pipeline_interface() = default;
};

// Simple in-memory byte buffer used for testing the export pipeline without actual S3 or compression.
// Represents content of single file. Allows both exporting and importing data.
class in_memory_test_storage {
    std::vector<std::byte> _data;
    bool _read_flushed = false;
    bool _write_flushed = false;
public:
    void append(std::span<const std::byte> bytes) {
        _data.insert(_data.end(), bytes.begin(), bytes.end());
    }
    std::span<const std::byte> data() const { return _data; }

    // for testing calling `flush` methods - pipeline will call those methods when flush / flush_and_close is called, and we want to verify that.
    void flush_read() { _read_flushed = true; }
    void flush_write() { _write_flushed = true; }
    bool is_read_flushed() const { return _read_flushed; }
    bool is_write_flushed() const { return _write_flushed; }
};

struct in_memory_target_config {
    std::shared_ptr<in_memory_test_storage> storage;
};

// Configuration for the S3 target of either pipeline. The sink writes the object with one plain
// multipart upload (`s3::client::make_upload_sink_and_get_etag`), so that no temporary object shows
// in the bucket. The source reads it with `s3::client::make_chunked_download_source`.
// `as`, if set, is handed to the S3 client by both pipelines:
//  - source: an abort makes `read_all()` fail with an exception; the items of the data already
//    read (one download buffer, or what it decompresses to) can still reach the callback before
//    that; `close()` is still required,
//  - sink: an abort makes `process()` fail with an exception; `flush_and_close()` is still required.
// If set, it must stay valid until the future returned by `flush_and_close()` (sink) or `close()`
// (source) resolves.
struct s3_target_config {
    shared_ptr<s3::client> client;
    sstring object_name;
    abort_source *as = nullptr;
    // The part size of the multipart upload of the sink. S3 accepts at most 10,000 parts, so the
    // part size limits the size of the object. The default is s3::minimum_part_size.
    std::optional<size_t> part_size = std::nullopt;
};

// Create sink pipeline for a single file. Depending on the configuration:
// - in_memory_target_config - creates in-memory sink pipeline for testing.
//   You should not use the same in_memory_test_storage object for sink and source pipeline simultaneously -
//   you need to complete sink pipeline first, then create and run source pipeline.
// - s3_target_config - creates sink pipeline that will write to S3 object. The object will be created if it doesn't exist, or overwritten if it does.
// The function is a coroutine, because a pipeline which fails to build half way has to close the stages
// it already created - closing a storage sink is asynchronous. Closing them finalizes the target object,
// so a failed call can leave an empty object behind, overwriting whatever was stored under that name before -
// see `export_pipeline_interface::flush_and_close()` above for what that means for the caller, and the
// definition of this function for why that object appears and why it is not worth avoiding.
future<std::unique_ptr<export_pipeline_interface>> create_sink_pipeline(std::variant<in_memory_target_config, s3_target_config> target_config, compression_type compression,
        item_format format = dynamodb_json_format{});

// Create source pipeline for a single file. Depending on the configuration:
// - in_memory_target_config - creates in-memory source pipeline for testing.
//   You should not use the same in_memory_test_storage object for sink and source pipeline simultaneously -
//   you need to complete sink pipeline first, then create and run source pipeline.
// - s3_target_config - creates source pipeline that will read from S3 object.
// A caller that wants to know whether it read a whole export must let `close()` succeed - with gzip
// compression that is where the object's completeness is checked, see `import_pipeline_interface::close()`.
future<std::unique_ptr<import_pipeline_interface>> create_source_pipeline(std::variant<in_memory_target_config, s3_target_config> target_config, std::function<future<>(rjson::value)> on_item, compression_type compression);


} // namespace alternator
