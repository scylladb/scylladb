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
#include "alternator/export_service.hh"

#include "bytes.hh"
#include "cdc/log.hh"
#include "db_clock.hh"
#include "db/system_keyspace.hh"
#include "exceptions/exceptions.hh"
#include "gms/feature_service.hh"
#include "locator/tablet_replication_strategy.hh"
#include "replica/database.hh"
#include "schema/schema.hh"
#include "service_permit.hh"
#include "service/client_state.hh"
#include "service/migration_manager.hh"
#include "service/storage_proxy.hh"
#include "sstables/storage.hh"
#include "utils/assert.hh"
#include "utils/base64.hh"
#include "utils/hashers.hh"
#include "utils/overloaded_functor.hh"
#include "utils/rjson.hh"
#include "utils/s3/client.hh"
#include <seastar/core/coroutine.hh>
#include <seastar/core/iostream.hh>
#include <seastar/core/on_internal_error.hh>
#include <seastar/core/temporary_buffer.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/util/defer.hh>
#include <seastar/util/log.hh>

#include <algorithm>
#include <array>
#include <chrono>
#include <cmath>
#include <exception>
#include <optional>
#include <ranges>
#include <stdexcept>
#include <string_view>
#include <string>
#include <utility>
#include <vector>
#include <zlib.h>

namespace alternator {

static logging::logger xlogger("alternator-export");

// Interfaces for `sink` / `source` pipelines.
// The `sink` pipeline consists of 3 stages:
//   - formatter (implements public interface `export_pipeline_interface`) - serializes rjson::value to text lines: JSON as-is, or Ion,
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

// The functions below write Ion text in the form of the ION example in the AWS documentation, and
// in the form of ion-java where the example shows none. Any Ion reader also reads other forms of the
// same values, so this form only makes the output easier to compare with an export of DynamoDB.

// Appends `text` as an Ion string (`quote` is '"') or a quoted symbol (`quote` is '\''). Copies the
// bytes of `text`, and escapes the backslash, the quote, and the ASCII and C1 control characters, as
// ion-java does. In UTF-8, a C1 control character (U+0080 to U+009F) is the byte 0xC2 followed by
// the byte of the code point, and Ion reads `\xHH` as U+00HH. Alternator does not validate UTF-8, so
// bytes that are not valid UTF-8 are copied as they are, as in the DYNAMODB_JSON format.
static void append_ion_quoted(std::string& out, std::string_view text, char quote) {
    out.reserve(out.size() + text.size() + 2);
    out += quote;
    auto append_hex_escape = [&] (unsigned char c) {
        static constexpr char hex_digits[] = "0123456789abcdef";
        out += "\\x";
        out += hex_digits[c >> 4];
        out += hex_digits[c & 0xf];
    };
    size_t run_start = 0;
    for (size_t i = 0; i < text.size(); ++i) {
        const auto c = static_cast<unsigned char>(text[i]);
        const bool c1_control = c == 0xc2 && i + 1 < text.size() && static_cast<unsigned char>(text[i + 1]) >= 0x80
                && static_cast<unsigned char>(text[i + 1]) <= 0x9f;
        if (c >= 0x20 && c != 0x7f && c != '\\' && c != static_cast<unsigned char>(quote) && !c1_control) {
            continue;
        }
        out += text.substr(run_start, i - run_start);
        switch (c) {
        case 0x00: out += "\\0"; break;
        case 0x07: out += "\\a"; break;
        case 0x08: out += "\\b"; break;
        case '\t': out += "\\t"; break;
        case '\n': out += "\\n"; break;
        case 0x0b: out += "\\v"; break;
        case '\f': out += "\\f"; break;
        case '\r': out += "\\r"; break;
        case '\\': out += "\\\\"; break;
        default:
            if (c == static_cast<unsigned char>(quote)) {
                out += '\\';
                out += quote;
            } else if (c1_control) {
                append_hex_escape(static_cast<unsigned char>(text[++i]));
            } else {
                append_hex_escape(c);
            }
        }
        run_start = i + 1;
    }
    out += text.substr(run_start);
    out += quote;
}

// Appends `name` as the name of a field of an Ion struct: an identifier as it is, any other name
// quoted. An Ion keyword, or `$` followed by digits (a symbol id), is not an identifier.
static void append_ion_field_name(std::string& out, std::string_view name) {
    auto is_identifier_start = [] (char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || c == '$';
    };
    auto is_digit = [] (char c) { return c >= '0' && c <= '9'; };
    const bool identifier = !name.empty() && is_identifier_start(name[0])
            && std::ranges::all_of(name.substr(1), [&] (char c) { return is_identifier_start(c) || is_digit(c); })
            && name != "null" && name != "true" && name != "false" && name != "nan"
            && !(name.size() > 1 && name[0] == '$' && std::ranges::all_of(name.substr(1), is_digit));
    if (identifier) {
        out += name;
    } else {
        append_ion_quoted(out, name, '\'');
    }
}

// Appends the DynamoDB number `number` as an Ion decimal, in the form of an Ion export of DynamoDB.
// The trailing zeros of the digits go into the exponent: 600 becomes `6d2`, and 103 becomes `103.`.
// Without a point or an exponent, Ion reads an integer. The rest follows ion-java for a BigDecimal:
// the point is among the digits, or after `0.` and at most 5 zeros, or else there is an exponent.
// Alternator does not validate a number inside L, M or NS on write, so `number` can have any
// spelling, or be no number. Such a number can be very long, so the parser takes linear time.
static void append_ion_decimal(std::string& out, std::string_view number) {
    auto not_a_number = [&] {
        return unsupported_item_error("Ion export: a value of type N is not a number");
    };
    auto too_large = [&] {
        return unsupported_item_error("Ion export: a value of type N has too many digits or too large an exponent");
    };
    std::string_view rest = number;
    auto take_sign = [&] {
        const bool negative = rest.starts_with('-');
        if (negative || rest.starts_with('+')) {
            rest.remove_prefix(1);
        }
        return negative;
    };
    auto take_digits = [&] {
        const auto end = std::min(rest.find_first_not_of("0123456789"), rest.size());
        const auto digits = rest.substr(0, end);
        rest.remove_prefix(end);
        return digits;
    };
    const bool negative = take_sign();
    const std::string_view integer = take_digits();
    std::string_view fraction;
    if (rest.starts_with('.')) {
        rest.remove_prefix(1);
        fraction = take_digits();
    }
    if (integer.empty() && fraction.empty()) {
        throw not_a_number();
    }
    int64_t exponent = 0;
    if (rest.starts_with('e') || rest.starts_with('E')) {
        rest.remove_prefix(1);
        const bool negative_exponent = take_sign();
        const std::string_view exponent_digits = take_digits();
        if (exponent_digits.empty()) {
            throw not_a_number();
        }
        // This bound only keeps the arithmetic below inside int64_t. The check of the magnitude sets the real limit.
        for (const char c : exponent_digits) {
            exponent = exponent * 10 + (c - '0');
            if (exponent > std::numeric_limits<int32_t>::max()) {
                throw too_large();
            }
        }
        if (negative_exponent) {
            exponent = -exponent;
        }
    }
    if (!rest.empty()) {
        throw not_a_number();
    }
    std::string all_digits;
    all_digits.reserve(integer.size() + fraction.size());
    all_digits += integer;
    all_digits += fraction;
    // The value is `all_digits` times 10 to the power `exponent`.
    exponent -= int64_t(fraction.size());
    const auto first_nonzero = all_digits.find_first_not_of('0');
    if (first_nonzero == std::string::npos) {
        // Zero has no sign and no exponent: -0 and 0.00 both become `0.`.
        out += "0.";
        return;
    }
    const auto last_nonzero = all_digits.find_last_not_of('0');
    exponent += int64_t(all_digits.size() - 1 - last_nonzero);
    const std::string_view digits = std::string_view(all_digits).substr(first_nonzero, last_nonzero - first_nonzero + 1);
    const auto precision = int64_t(digits.size());
    // The exponent of the first digit: 1.5 has 0, 600 has 2, 0.001 has -3.
    const int64_t magnitude = precision - 1 + exponent;
    // Alternator refuses more than 38 digits and a magnitude outside -130 to 125 on write. It does not
    // check the result of an addition that it stores inside L or M: 9e125 + 9e125, or 1e125 + 1e-130
    // with 256 digits. These limits accept such results. Values beyond them can only be values that
    // Alternator stored without parsing, inside L, M or a set, and Ion readers refuse some of them:
    // the C extension of amazon-ion reads at most 10000 digits.
    if (precision > 1000 || magnitude > 1000 || magnitude < -1000) {
        throw too_large();
    }
    if (negative) {
        out += '-';
    }
    if (exponent == 0) {
        out += digits;
        out += '.';
    } else if (exponent < 0 && magnitude >= 0) {
        const auto digits_before_point = precision + exponent;
        out += digits.substr(0, digits_before_point);
        out += '.';
        out += digits.substr(digits_before_point);
    } else if (exponent < 0 && magnitude >= -6) {
        // A magnitude of -1 to -6 gives at most 5 zeros after the point.
        out += "0.";
        out.append(-exponent - precision, '0');
        out += digits;
    } else {
        fmt::format_to(std::back_inserter(out), "{}d{}", digits, exponent);
    }
}

static bool is_base64(std::string_view text) {
    if (text.size() % 4 != 0) {
        return false;
    }
    const size_t padding = text.ends_with("==") ? 2 : text.ends_with('=') ? 1 : 0;
    return std::ranges::all_of(text.substr(0, text.size() - padding), [] (char c) {
        return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '+' || c == '/';
    });
}

static void append_ion_struct(std::string& out, const rjson::value& attributes);

// Appends a value of the scalar type `type` (S, N or B) of DynamoDB.
static void append_ion_scalar(std::string& out, std::string_view type, const rjson::value& value) {
    if (!value.IsString()) {
        throw unsupported_item_error(fmt::format("Ion export: a value of type {} is not a JSON string", type));
    }
    const std::string_view text = rjson::to_string_view(value);
    if (type == "S") {
        append_ion_quoted(out, text, '"');
    } else if (type == "N") {
        append_ion_decimal(out, text);
    } else if (type == "B") {
        // DynamoDB JSON and Ion text both write a blob in base64, so the text goes into the output as
        // it is. Alternator does not validate a B value inside L, M or BS. Text that is not base64,
        // such as `}},x:{{`, could end the blob and add Ion values.
        if (!is_base64(text)) {
            throw unsupported_item_error("Ion export: a value of type B is not valid base64");
        }
        out += "{{";
        out += text;
        out += "}}";
    } else {
        on_internal_error(xlogger, fmt::format("Ion export: unknown scalar type {}", type));
    }
}

// Appends a value in the DynamoDB JSON format, an object such as {"S": "text"}, as an Ion value.
static void append_ion_value(std::string& out, const rjson::value& typed_value) {
    if (!typed_value.IsObject() || typed_value.MemberCount() != 1) {
        throw unsupported_item_error("Ion export: a value is not an object with one member, as in the DynamoDB JSON format");
    }
    const auto& member = *typed_value.MemberBegin();
    const std::string_view type = rjson::to_string_view(member.name);
    const rjson::value& value = member.value;
    auto append_list = [&] (auto append_element) {
        if (!value.IsArray()) {
            throw unsupported_item_error(fmt::format("Ion export: a value of type {} is not a JSON array", type));
        }
        out += '[';
        bool first = true;
        for (const rjson::value& element : value.GetArray()) {
            if (!first) {
                out += ',';
            }
            first = false;
            append_element(element);
        }
        out += ']';
    };
    if (type == "BOOL") {
        if (!value.IsBool()) {
            throw unsupported_item_error("Ion export: a value of type BOOL is not a JSON boolean");
        }
        out += value.GetBool() ? "true" : "false";
    } else if (type == "NULL") {
        // Alternator does not check the value of NULL on write. An Ion null holds no value, so
        // {"NULL": false} also becomes null.
        if (!value.IsBool()) {
            throw unsupported_item_error("Ion export: a value of type NULL is not a JSON boolean");
        }
        out += "null";
    } else if (type == "SS" || type == "NS" || type == "BS") {
        // Ion has no set type. The annotation, such as $dynamodb_SS, tells a set from a list. The first
        // letter of the set type is the type of the elements.
        out += "$dynamodb_";
        out += type;
        out += "::";
        append_list([&] (const rjson::value& element) { append_ion_scalar(out, type.substr(0, 1), element); });
    } else if (type == "L") {
        append_list([&] (const rjson::value& element) { append_ion_value(out, element); });
    } else if (type == "M") {
        append_ion_struct(out, value);
    } else if (type == "S" || type == "N" || type == "B") {
        append_ion_scalar(out, type, value);
    } else {
        // FLOAT32VECTOR is a type of ScyllaDB only, so the Ion export of DynamoDB has no form for it.
        // A form of our own would be unknown to the readers of an export, so the export fails. Other
        // type names are stored data, which the message must not hold: DescribeExport shows it
        // without a permission on the table.
        if (type == "FLOAT32VECTOR") {
            throw unsupported_item_error("Ion export: the type FLOAT32VECTOR cannot be exported in the ION format");
        }
        throw unsupported_item_error("Ion export: a value has an unknown type");
    }
}

// Appends the attributes of an item or a map, an object of names and values in the DynamoDB JSON
// format, as an Ion struct.
static void append_ion_struct(std::string& out, const rjson::value& attributes) {
    if (!attributes.IsObject()) {
        throw unsupported_item_error("Ion export: a value of type M is not a JSON object");
    }
    out += '{';
    bool first = true;
    for (auto it = attributes.MemberBegin(); it != attributes.MemberEnd(); ++it) {
        if (!first) {
            out += ',';
        }
        first = false;
        append_ion_field_name(out, rjson::to_string_view(it->name));
        out += ':';
        append_ion_value(out, it->value);
    }
    out += '}';
}

// Formatter that converts an rjson::value item to a single line of Ion text, as DynamoDB writes an
// export in the ION format, and passes it to the compressor. Each line begins with an Ion version
// marker, so each line can be read on its own. See ion_format in export.hh for the input it takes.
class ion_formatter : public export_pipeline_interface {
    std::unique_ptr<compression_interface> _sink;
public:
    ion_formatter(std::unique_ptr<compression_interface> sink) : _sink(std::move(sink)) {}

    // Like json_formatter, builds the whole line in one contiguous string. A fix of SCYLLADB-4227,
    // which is about that string, must also change this formatter.
    future<> process(const rjson::value &item) override {
        std::string line = "$ion_1_0 {";
        // Each member of `item`, such as "Item", holds the attributes of an item, not a typed value.
        bool first = true;
        for (auto it = item.MemberBegin(); it != item.MemberEnd(); ++it) {
            if (!first) {
                line += ',';
            }
            first = false;
            append_ion_field_name(line, rjson::to_string_view(it->name));
            line += ':';
            append_ion_struct(line, it->value);
        }
        line += "}\n";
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
    s3_storage_sink(shared_ptr<s3::client> client, sstring object_name, abort_source *as, std::optional<size_t> part_size)
        : s3_storage_sink(std::move(object_name),
                          client->make_upload_sink_and_get_etag(object_name, s3::object_metadata{}, as, part_size))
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
            // make_upload_sink_and_get_etag()).
            _etag_future.ignore_ready_future();
            throw;
        }
        auto etag = co_await std::move(_etag_future);
        auto stripped_etag = strip_etag_quotes(etag);
        // The upload itself succeeded, but S3 reported no tag the client could make sense of
        // (see make_upload_sink_and_get_etag()) - the caller is the one expected to check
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
future<std::unique_ptr<export_pipeline_interface>> create_sink_pipeline(std::variant<in_memory_target_config, s3_target_config> target_config, compression_type compression,
        item_format format) {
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
                return std::make_unique<s3_storage_sink>(std::move(cfg.client), std::move(cfg.object_name), cfg.as, cfg.part_size);
            }
        }, target_config);
        // The constructors of the formatters cannot fail, but the allocation before them can. Then the
        // local `compressor` still owns the compressor, with the sink inside it.
        compressor = make_compressor(compression, std::move(sink));
        co_return std::visit(overloaded_functor{
            [&](const dynamodb_json_format&) -> std::unique_ptr<export_pipeline_interface> {
                return std::make_unique<json_formatter>(std::move(compressor));
            },
            [&](const ion_format&) -> std::unique_ptr<export_pipeline_interface> {
                return std::make_unique<ion_formatter>(std::move(compressor));
            }
        }, format);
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

// DynamoDB refuses a ClientToken with a '$' or with more than 1024 characters.
static constexpr size_t max_client_token_length = 1024;
static bool is_valid_client_token(std::string_view token) {
    return token.size() <= max_client_token_length && token.find('$') == std::string_view::npos;
}

static bool is_ascii_alnum(char c) {
    return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
}

// The bucket becomes part of the path of the S3 requests of the export. s3::client URI-encodes that
// path, but it keeps '/' as it is, so a '/' in the bucket would send the requests to another bucket.
// We accept the characters and the length that DynamoDB accepts. DynamoDB also requires a letter or
// a digit as the first and the last character, so we require it too.
static bool is_valid_s3_bucket_name(std::string_view bucket) {
    return bucket.size() >= 3 && bucket.size() <= 255
            && is_ascii_alnum(bucket.front()) && is_ascii_alnum(bucket.back())
            && std::ranges::all_of(bucket, [] (char c) {
        return is_ascii_alnum(c) || c == '.' || c == '-' || c == '_';
    });
}

// DynamoDB refuses an S3Prefix of fewer than 3 or more than 948 characters. The upper limit leaves
// room in the 1024 bytes of an S3 key for the keys that the export appends. We also refuse a "." or
// ".." segment between slashes: s3::client keeps such a segment in the path of the request, and an
// HTTP server or proxy can resolve it. Then the export would write elsewhere than DescribeExport
// reports, for example to another bucket with "../". An empty `prefix` means that the request has no
// S3Prefix.
static constexpr size_t min_s3_prefix_length = 3;
static constexpr size_t max_s3_prefix_length = 948;
static bool is_valid_s3_prefix(std::string_view prefix) {
    if (!prefix.empty() && (prefix.size() < min_s3_prefix_length || prefix.size() > max_s3_prefix_length)) {
        return false;
    }
    return std::ranges::none_of(prefix | std::views::split('/'), [] (auto segment) {
        std::string_view s(segment.begin(), segment.end());
        return s == "." || s == "..";
    });
}

using export_entry = db::system_keyspace::alternator_export_entry;

// DynamoDB reports no ExportStatus but IN_PROGRESS, COMPLETED and FAILED. An export that aborts is
// still in progress.
static rjson::value reported_export_status(std::string_view status) {
    using st = db::system_keyspace::alternator_export_status;
    return rjson::from_string(status == st::completed || status == st::failed ? status : st::in_progress);
}

// The ExportDescription of DescribeExport, also returned by ExportTableToPointInTime.
static rjson::value make_export_description_response(const export_entry& exp) {
    rjson::value export_desc = rjson::empty_object();
    rjson::add(export_desc, "ExportArn", rjson::from_string(exp.export_arn));
    rjson::add(export_desc, "ExportStatus", reported_export_status(exp.export_status));
    rjson::add(export_desc, "StartTime", rjson::value(to_epoch_seconds(exp.accepted_at)));

    // The fields describing the request are echoed back from the request that started the export,
    // with the ExportFormat ExportTableToPointInTime defaults to. That request was validated when it
    // was accepted, so one that cannot be read back is a corrupt row, and not the caller's error.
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

    // TableId identifies the table the export was taken from, not whatever table now answers to
    // the export's name - names can be reused, ids cannot.
    rjson::add(export_desc, "TableId", rjson::from_string(exp.table_id.to_sstring()));
    rjson::add(export_desc, "ExportTime", rjson::value(to_epoch_seconds(exp.export_time)));
    rjson::add(export_desc, "ClientToken", rjson::from_string(exp.client_token));

    // Everything below describes a finished export.
    if (exp.export_manifest) {
        rjson::add(export_desc, "ExportManifest", rjson::from_string(*exp.export_manifest));
    }
    // An export that cleans up after its failure already has the failure, but DynamoDB reports a
    // failure only for a FAILED export.
    if (exp.failure_code && exp.has_ended()) {
        rjson::add(export_desc, "FailureCode", rjson::from_string(*exp.failure_code));
    }
    if (exp.failure_message && exp.has_ended()) {
        rjson::add(export_desc, "FailureMessage", rjson::from_string(*exp.failure_message));
    }
    if (exp.item_count) {
        rjson::add(export_desc, "ItemCount", rjson::value(*exp.item_count));
    }
    if (exp.billed_size_bytes) {
        rjson::add(export_desc, "BilledSizeBytes", rjson::value(*exp.billed_size_bytes));
    }
    // DynamoDB reports EndTime only for an export that ended.
    if (exp.completed_at && exp.has_ended()) {
        rjson::add(export_desc, "EndTime", rjson::value(to_epoch_seconds(*exp.completed_at)));
    }

    rjson::value response = rjson::empty_object();
    rjson::add(response, "ExportDescription", std::move(export_desc));
    return response;
}

// An export ARN is a table ARN followed by `/export/<id>`.
static arn_parts parse_export_arn(std::string_view export_arn, std::string_view arn_field_name) {
    static constexpr std::string_view export_infix = "/export/";
    auto parts = parse_arn_reporting_validation(export_arn, arn_field_name, "Export", export_infix);
    // parse_arn accepts an empty export id.
    if (parts.postfix.size() == export_infix.size()) {
        throw api_error::validation(fmt::format("{}: Invalid Export ARN `{}` - no export id after `{}`",
                arn_field_name, export_arn, export_infix));
    }
    return parts;
}

// The exports are group0 state, of which this node may not have applied the latest changes: the
// export may have just been started through another node. Only an export which is not found needs
// a read barrier. `as` ends the wait for the barrier when the server stops.
static future<std::optional<export_entry>> get_export(db::system_keyspace& sys_ks, service::migration_manager& mm, utils::UUID export_id,
        abort_source& as) {
    auto exp = co_await sys_ks.get_alternator_export(export_id);
    if (!exp) {
        co_await mm.get_group0_barrier().trigger(as);
        exp = co_await sys_ks.get_alternator_export(export_id);
    }
    co_return exp;
}

future<executor::request_return_type> executor::export_table_to_point_in_time(client_state& client_state, service_permit permit, rjson::value request, std::unique_ptr<audit::audit_info_alternator>& audit_info) {
    _stats.api_operations.export_table_to_point_in_time++;

    // Required parameter
    auto table_arn = get_non_empty_string_attribute(request, "TableArn");
    // DynamoDB's limit. The table lookup ignores some parts of the ARN (e.g. the account), and
    // the export row stores the TableArn of the request, so it must be bounded.
    if (table_arn.size() > 1024) {
        co_return api_error::validation("TableArn attribute: must have at most 1024 characters");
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

    if (!parts.keyspace_name.starts_with(executor::KEYSPACE_NAME_PREFIX)) {
        co_return api_error::table_not_found(
                fmt::format("TableArn: Invalid table ARN `{}` - not found", table_arn));
    }

    schema_ptr schema;
    try {
        schema = _proxy.data_dictionary().find_schema(parts.keyspace_name, parts.table_name);
    } catch (const data_dictionary::no_such_column_family&) {
        co_return api_error::table_not_found(
                fmt::format("TableArn: Invalid table ARN `{}` - not found", table_arn));
    }
    // The CDC log of a stream is not a table in DynamoDB. An index needs no check: parse_arn() refuses a
    // ':' in the table name.
    if (cdc::is_log_schema(*schema)) {
        co_return api_error::table_not_found(
                fmt::format("TableArn: Invalid table ARN `{}` - not found", table_arn));
    }
    get_stats_from_schema(_proxy, *schema)->api_operations.export_table_to_point_in_time++;

    // Reading the table needs SELECT on it, writing it out to S3 needs MODIFY on ALL OBJECT STORAGE.
    // The same permission covers the backup bucket.
    co_await verify_permission(_enforce_authorization, _warn_authorization, client_state, schema, auth::permission::SELECT, _stats);
    co_await verify_object_storage_permission(_enforce_authorization, _warn_authorization, client_state, auth::permission::MODIFY, _stats);

    // Required parameter
    auto s3_bucket = get_non_empty_string_attribute(request, "S3Bucket");

    // Optional parameters
    auto s3_prefix = get_non_empty_string_attribute(request, "S3Prefix", "");
    auto export_format = get_non_empty_string_attribute(request, "ExportFormat", "DYNAMODB_JSON");
    auto export_type = get_non_empty_string_attribute(request, "ExportType", "FULL_EXPORT");
    // DynamoDB requires a ClientToken, although its API reference lists it as optional. The SDKs
    // add one to a request without it.
    auto client_token = sstring(get_non_empty_string_attribute(request, "ClientToken"));

    // Validate the parameters before the ClientToken lookup, the same as DynamoDB: an invalid
    // request with a used token gets the validation error, not ExportConflictException. Conditions
    // that can change after we accept a request (ExportTime, the configuration, the limit of
    // exports) are checked after the lookup, so that a retry finds its export.
    if (export_format != "DYNAMODB_JSON" && export_format != "ION") {
        co_return api_error::validation(
                fmt::format("ExportFormat attribute: must be DYNAMODB_JSON or ION, not `{}`", export_format));
    }
    if (export_type != "FULL_EXPORT") {
        co_return api_error::validation(
                fmt::format("ExportType attribute: must be FULL_EXPORT, not `{}`", export_type));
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
    if (!is_valid_client_token(client_token)) {
        co_return api_error::validation(fmt::format(
                "ClientToken attribute: must not contain '$', and must have at most {} characters", max_client_token_length));
    }
    if (!is_valid_s3_bucket_name(s3_bucket)) {
        co_return api_error::validation(fmt::format("S3Bucket attribute: `{}` is not a valid bucket name - "
                "it must have 3 to 255 characters, each of them a letter, a digit, '.', '-' or '_'", s3_bucket));
    }
    if (!is_valid_s3_prefix(s3_prefix)) {
        co_return api_error::validation(fmt::format("S3Prefix attribute: must have {} to {} characters, "
                "and no \".\" or \"..\" segment between slashes", min_s3_prefix_length, max_s3_prefix_length));
    }

    // The ExportTime of the request, rounded to the millisecond, as DynamoDB rounds it. Without it,
    // the export uses its accept time.
    std::optional<db_clock::time_point> requested_export_time;
    if (const rjson::value* export_time_v = rjson::find(request, "ExportTime")) {
        if (!export_time_v->IsNumber()) {
            co_return api_error::validation("Expected a number attribute ExportTime");
        }
        double seconds = export_time_v->GetDouble();
        // ExportTime becomes int64 milliseconds (db_clock). The cap, 9999-12-31T23:59:59Z, is far
        // below the limit of that type, so the conversion below cannot overflow.
        constexpr double max_export_time = 253402300799;
        if (std::isnan(seconds) || seconds < 0 || seconds > max_export_time) {
            co_return api_error::invalid_export_time("ExportTime number is out of range of valid values for this field");
        }
        requested_export_time = db_clock::time_point(std::chrono::round<db_clock::duration>(std::chrono::duration<double>(seconds)));
    }

    // The request that we store and compare on a retry: only the members which we support. We
    // validated each of them above, so the stored request is small.
    rjson::value request_to_compare = rjson::empty_object();
    for (std::string_view name : {"TableArn", "S3Bucket", "S3Prefix", "ExportFormat", "ExportType", "ExportTime"}) {
        if (const rjson::value* v = rjson::find(request, name)) {
            rjson::add_with_string_name(request_to_compare, name, rjson::copy(*v));
        }
    }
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
    // Answers a request with a ClientToken which an earlier export used: describes that export if
    // the requests are the same, as DynamoDB does.
    auto describe_earlier_export = [&] (utils::UUID export_id, const sstring& stored_request) -> future<executor::request_return_type> {
        auto stored = rjson::try_parse(stored_request);
        if (!stored || with_defaults(std::move(*stored)) != with_defaults(rjson::copy(request_to_compare))) {
            co_return api_error::export_conflict("Duplicate request detected - an export with this ClientToken already exists with different parameters");
        }
        auto exp = co_await get_export(_system_keyspace, _mm, export_id, _stop_as);
        if (!exp) {
            co_return api_error::internal(fmt::format("Export {} of ClientToken `{}` was not found", export_id, client_token));
        }
        co_return rjson::print(make_export_description_response(*exp));
    };

    // A retry does not start an export, so answer it before the checks below. A retry can fail a
    // check that its first request passed, for example the age of ExportTime. The token can be used
    // through another node, and this node may not have applied its group0 command yet, so a missing
    // token needs a read barrier. The group0 command that starts an export finds a token that a
    // concurrent request uses.
    auto token = co_await _system_keyspace.get_alternator_export_client_token(client_token);
    if (!token) {
        co_await _mm.get_group0_barrier().trigger(_stop_as);
        token = co_await _system_keyspace.get_alternator_export_client_token(client_token);
    }
    if (token) {
        co_return co_await describe_earlier_export(token->export_id, token->request);
    }

    if (!_proxy.features().alternator_export) {
        co_return api_error::validation("ExportTableToPointInTime needs all nodes of the cluster to support it. Upgrade all nodes first");
    }

    // Alternator has no point-in-time recovery data: it exports the table as it is when the export
    // takes its snapshot. ExportTime must be within the last 5 minutes. The clock of the client can be
    // ahead of the clock of this node, so ExportTime can be up to one minute after now.
    auto now = db_clock::now();
    if (requested_export_time) {
        constexpr auto max_export_time_age = std::chrono::minutes(5);
        constexpr auto max_clock_skew = std::chrono::minutes(1);
        if (*requested_export_time > now + max_clock_skew || now - *requested_export_time > max_export_time_age) {
            co_return api_error::invalid_export_time(fmt::format("ExportTime must be within the last 5 minutes, and at most 1 minute in the future: "
                    "Alternator exports the current state of the table. ExportTime: {} s, current time: {} s",
                    to_epoch_seconds(*requested_export_time), to_epoch_seconds(now)));
        }
    }

    // The configuration: exactly one S3 endpoint.
    if (auto endpoint = export_s3_endpoint(_proxy.local_db()); !endpoint) {
        co_return api_error::validation(endpoint.error());
    }

    // The export backs up and converts the tablets of the table in the datacenter of this node.
    // The table can be deleted during the checks above.
    auto exported_table = _proxy.local_db().get_tables_metadata().get_table_if_exists(schema->id());
    if (!exported_table) {
        co_return api_error::table_not_found(fmt::format("TableArn: Invalid table ARN `{}` - not found", table_arn));
    }
    auto erm = exported_table->get_effective_replication_map();
    const auto* rs = erm->get_replication_strategy().maybe_as_tablet_aware();
    if (!rs) {
        co_return api_error::validation(fmt::format("Table {} does not use tablets, which ExportTableToPointInTime needs", parts.table_name));
    }
    const auto& topology = erm->get_topology();
    auto dc = topology.get_datacenter();
    if (rs->get_replication_factor(dc) == 0) {
        co_return api_error::validation(fmt::format("Table {} has no replicas in datacenter {} of this node", parts.table_name, dc));
    }

    // The location of the backup. As cluster backup does, a table in object storage is backed up in
    // place: its SSTables stay in its own bucket. Another table is backed up to the backup bucket.
    sstring backup_bucket;
    sstring backup_prefix;
    sstring backup_endpoint;
    if (const auto* os = std::get_if<data_dictionary::storage_options::object_storage>(&exported_table->get_storage_options().value)) {
        backup_endpoint = os->endpoint;
        backup_bucket = os->bucket;
        backup_prefix = sstables::object_storage_prefix(*os);
    } else {
        auto backup_config = co_await _export_service.get_backup_config();
        if (backup_config.bucket.empty()) {
            co_return api_error::validation("Export to S3 needs the backup bucket of the exports in the alternator_export_backup_bucket "
                    "cluster configuration option");
        }
        backup_bucket = std::move(backup_config.bucket);
        backup_prefix = std::move(backup_config.prefix);
    }

    auto export_id = make_export_id(now);
    // The deletion of a backup deletes each object under its location, also the files of an export
    // there. So the export directory must not be in the backup location of this export, or of an
    // export in progress: only these still delete their backups. The request did a read barrier above,
    // so the local list of exports is current. A backup in place deletes only references.
    const auto export_directory = export_s3_key_prefix(s3_prefix, export_id);
    auto in_backup_location = [&] (const sstring& bucket, const sstring& prefix, utils::UUID id) {
        return bucket == s3_bucket && export_directory.starts_with(export_backup_prefix(prefix, id) + "/");
    };
    const auto exports = co_await _system_keyspace.get_alternator_exports();
    const bool in_backup = (backup_endpoint.empty() && in_backup_location(backup_bucket, backup_prefix, export_id))
            || std::ranges::any_of(exports, [&] (const export_entry& e) {
                return e.is_active() && e.backup_endpoint.empty() && in_backup_location(e.backup_bucket, e.backup_prefix, e.export_id);
            });
    if (in_backup) {
        co_return api_error::validation(fmt::format("The export directory s3://{}/{} is in the backup location of an export. "
                "Change S3Prefix", s3_bucket, export_directory));
    }
    export_entry entry{
        .export_id = export_id,
        .export_arn = fmt::format("{}/export/{}",
                rjson::to_string_view(generate_arn_for_table(parts.keyspace_name, parts.table_name)), export_id_to_string(export_id)),
        .client_token = client_token,
        .request = rjson::print(request_to_compare),
        .table_id = schema->id(),
        .dc = dc,
        .export_status = sstring(db::system_keyspace::alternator_export_status::in_progress),
        .phase = sstring(db::system_keyspace::alternator_export_phase::backup),
        .coordinator = topology.my_host_id(),
        .coordinator_generation = 1,
        .backup_bucket = std::move(backup_bucket),
        .backup_prefix = std::move(backup_prefix),
        .backup_endpoint = std::move(backup_endpoint),
        .export_time = requested_export_time.value_or(now),
        .accepted_at = now,
    };
    // If S3 refuses the nodes access to a location, the export is FAILED from the start.
    if (auto failure = co_await _export_service.check_locations(entry)) {
        entry.export_status = sstring(db::system_keyspace::alternator_export_status::failed);
        entry.failure_code = failure->code;
        entry.failure_message = failure->message;
        entry.completed_at = now;
        entry.coordinator = std::nullopt;
    }
    export_service::accept_result accepted;
    try {
        accepted = co_await _export_service.accept(entry);
    } catch (const export_service::limit_exceeded& e) {
        co_return api_error::limit_exceeded(e.what());
    }
    if (!accepted.created) {
        co_return co_await describe_earlier_export(accepted.export_id, accepted.request);
    }
    if (entry.export_status == db::system_keyspace::alternator_export_status::in_progress) {
        co_await _export_service.write_started(entry);
        xlogger.info("Started export {} of table {}.{} to s3://{}/{}", entry.export_arn, parts.keyspace_name, parts.table_name,
                s3_bucket, export_s3_key_prefix(s3_prefix, export_id));
    }
    co_return rjson::print(make_export_description_response(entry));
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

    // DynamoDB answers an export id of another shape than its own with ValidationException.
    auto export_id_string = std::string_view(parts.postfix).substr(std::string_view("/export/").size());
    auto export_id = export_id_from_string(export_id_string);
    if (!export_id) {
        co_return api_error::validation(fmt::format("ExportArn: Invalid Export ARN `{}` - malformed export id `{}`", export_arn, export_id_string));
    }
    // The export id finds the export, so the rest of the ARN must match too.
    auto exp = co_await get_export(_system_keyspace, _mm, *export_id, _stop_as);
    if (exp && exp->export_arn != export_arn) {
        exp.reset();
    }
    // DynamoDB answers ExportNotFoundException also when the ARN names a table it does not have,
    // but ValidationException when no table can have the name the ARN gives.
    if (!exp) {
        if (parts.keyspace_name.empty()) {
            co_return api_error::validation(fmt::format("ExportArn: Invalid Export ARN `{}` - empty keyspace name", export_arn));
        }
        validate_table_name(parts.table_name, "ExportArn: Invalid Export ARN - table name");
        co_return api_error::export_not_found(fmt::format("ExportArn: Export `{}` not found", export_arn));
    }
    co_return rjson::print(make_export_description_response(*exp));
}

// Throws std::runtime_error for a row whose request is not valid JSON.
static rjson::value make_export_summary(const export_entry& exp) {
    rjson::value summary = rjson::empty_object();
    rjson::add(summary, "ExportArn", rjson::from_string(exp.export_arn));
    rjson::add(summary, "ExportStatus", reported_export_status(exp.export_status));
    // ListExports always reports ExportType, also when the ExportTableToPointInTime request did not
    // specify ExportType. Then report the default value, FULL_EXPORT.
    try {
        auto exported_request = rjson::parse(exp.request);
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

    auto exports = co_await _system_keyspace.get_alternator_exports();

    // The exports table is partitioned by export ARN, so the TableArn filter is applied here, to the
    // table part of each export ARN. A row with a malformed ARN is skipped with a warning.
    std::vector<const export_entry*> listed;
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
    std::ranges::sort(listed, [] (const export_entry* lhs, const export_entry* rhs) {
        return lhs->export_arn > rhs->export_arn;
    });

    rjson::value response = rjson::empty_object();
    rjson::add(response, "ExportSummaries", rjson::empty_array());
    auto& export_summaries = response["ExportSummaries"];

    int emitted = 0;
    bool has_more = false;
    std::optional<sstring> last_export_arn;
    // Fill the page from the first export after NextToken. Only the exports on the page are turned
    // into summaries; a row with a malformed request is skipped with a warning.
    auto after_next_token = std::ranges::partition_point(listed, [&] (const export_entry* exp) {
        return !next_token.empty() && exp->export_arn >= next_token;
    });
    for (const export_entry* exp : std::ranges::subrange(after_next_token, listed.end())) {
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
} // namespace alternator
