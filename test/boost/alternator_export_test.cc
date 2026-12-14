/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "test/lib/scylla_test_case.hh"
#include "test/lib/cql_test_env.hh"
#include "test/lib/exception_utils.hh"

#include "alternator/export.hh"
#include "alternator/executor.hh"
#include "sstables/dictionary_service.hh"
#include "utils/alien_worker.hh"
#include "alternator/error.hh"
#include "alternator/rmw_operation.hh"
#include "cdc/metadata.hh"
#include "exceptions/exceptions.hh"
#include "service/storage_proxy.hh"
#include "service/client_state.hh"
#include "service_permit.hh"
#include "test/lib/s3_fixture.hh"
#include "test/lib/test_utils.hh"
#include "utils/base64.hh"
#include "utils/error_injection.hh"
#include "utils/hashers.hh"
#include "utils/rjson.hh"
#include "utils/s3/aws_error.hh"
#include "utils/s3/client.hh"

#include <seastar/core/abort_source.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/format.hh>
#include <seastar/core/loop.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/smp.hh>
#include <seastar/core/temporary_buffer.hh>
#include <seastar/core/timer.hh>
#include <seastar/util/defer.hh>
#include <seastar/testing/test_fixture.hh>

#include "utils/base64.hh"
#include "bytes.hh"
#include "utils/hashers.hh"

#include <chrono>
#include <cstdint>
#include <functional>
#include <initializer_list>
#include <map>
#include <optional>
#include <ranges>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <cstdlib>
#include <exception>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>
#include "replica/database.hh"

// Tests of the export (sink) and import (source) pipelines from alternator/export.hh.
// Except for the test_s3_* ones, which need an S3 server, they use the in-memory storage backend,
// so they exercise the serialization, framing and flushing logic of the pipelines themselves,
// without involving S3.
// The pipelines write lines of JSON, or of Ion for `ion_format`: one serialized item per line, each
// terminated by '\n'.
// A test usually writes items through a sink pipeline and reads them back with a source
// pipeline over the same storage, and expects to get exactly the items it wrote, in order.

// The basic happy path: a single item written through the sink comes back identical from the
// source. Also verifies that flush_and_close() (sink) and close() (source) reach down to the
// storage - a pipeline that never flushes its backend would silently lose the tail of the data,
// and with a single small item everything still sits in the pipeline's buffers until the flush.
SEASTAR_TEST_CASE(test_in_memory_roundtrip_single_item) {
    auto storage = std::make_shared<alternator::in_memory_test_storage>();
    auto sink = co_await alternator::create_sink_pipeline(alternator::in_memory_target_config{ storage }, alternator::no_compression{});

    auto item = rjson::parse("{\"key\": \"value\"}");
    co_await sink->process(item);
    co_await sink->flush_and_close();

    BOOST_CHECK(storage->is_write_flushed());

    std::vector<rjson::value> received;
    auto source = co_await alternator::create_source_pipeline(alternator::in_memory_target_config{ storage }, [&](rjson::value v) -> seastar::future<> {
        received.push_back(std::move(v));
        co_return;
    }, alternator::no_compression{});
    co_await source->read_all();
    co_await source->close();

    BOOST_CHECK(storage->is_read_flushed());
    BOOST_REQUIRE_EQUAL(received.size(), 1u);
    BOOST_CHECK_EQUAL(rjson::print(received[0]), rjson::print(item));
}

// The source must accept a last line that is not terminated by a newline. Our own sink always
// emits a trailing '\n', but a file produced by another writer (e.g. DynamoDB's export) or a
// truncated one may lack it, so the parser has to emit the pending line when the source is
// exhausted instead of waiting for a separator that never arrives. The storage is filled by hand
// here, since the sink cannot produce such a file.
SEASTAR_TEST_CASE(test_in_memory_line_without_newline) {
    auto storage = std::make_shared<alternator::in_memory_test_storage>();
    std::string line = "{\"key\": \"value\"}"; // Note: no newline at the end
    storage->append(std::as_bytes(std::span<const char>(line)));

    std::vector<rjson::value> received;
    auto source = co_await alternator::create_source_pipeline(alternator::in_memory_target_config{ storage }, [&](rjson::value v) -> seastar::future<> {
        received.push_back(std::move(v));
        co_return;
    }, alternator::no_compression{});
    co_await source->read_all();
    co_await source->close();

    BOOST_CHECK(storage->is_read_flushed());
    BOOST_REQUIRE_EQUAL(received.size(), 1u);
    BOOST_CHECK_EQUAL(rjson::print(received[0]), rjson::print(rjson::parse(line)));
}

// Several items in one file: checks the JSON-lines framing, i.e. that consecutive items are
// separated rather than concatenated or merged, and that the source returns them in the order
// they were passed to process().
SEASTAR_TEST_CASE(test_in_memory_roundtrip_multiple_items) {
    auto storage = std::make_shared<alternator::in_memory_test_storage>();
    auto sink = co_await alternator::create_sink_pipeline(alternator::in_memory_target_config{ storage }, alternator::no_compression{});

    auto item1 = rjson::parse("{\"id\": 1, \"name\": \"alice\"}");
    auto item2 = rjson::parse("{\"id\": 2, \"name\": \"bob\"}");
    auto item3 = rjson::parse("{\"id\": 3, \"name\": \"charlie\"}");
    co_await sink->process(item1);
    co_await sink->process(item2);
    co_await sink->process(item3);
    co_await sink->flush_and_close();

    std::vector<rjson::value> received;
    auto source = co_await alternator::create_source_pipeline(alternator::in_memory_target_config{ storage }, [&](rjson::value v) -> seastar::future<> {
        received.push_back(std::move(v));
        co_return;
    }, alternator::no_compression{});
    co_await source->read_all();
    co_await source->close();

    BOOST_REQUIRE_EQUAL(received.size(), 3u);
    BOOST_CHECK_EQUAL(rjson::print(received[0]), rjson::print(item1));
    BOOST_CHECK_EQUAL(rjson::print(received[1]), rjson::print(item2));
    BOOST_CHECK_EQUAL(rjson::print(received[2]), rjson::print(item3));
}

// The item is serialized as-is, with no flattening or type coercion: nested objects, arrays and
// booleans have to survive the roundtrip unchanged. Exported items are arbitrary DynamoDB JSON,
// which is nested by nature, so anything else would corrupt the exported data.
SEASTAR_TEST_CASE(test_in_memory_roundtrip_nested_json) {
    auto storage = std::make_shared<alternator::in_memory_test_storage>();
    auto sink = co_await alternator::create_sink_pipeline(alternator::in_memory_target_config{ storage }, alternator::no_compression{});

    auto item = rjson::parse("{\"nested\": {\"array\": [1, 2, 3], \"obj\": {\"a\": true}}}");
    co_await sink->process(item);
    co_await sink->flush_and_close();

    std::vector<rjson::value> received;
    auto source = co_await alternator::create_source_pipeline(alternator::in_memory_target_config{ storage }, [&](rjson::value v) -> seastar::future<> {
        received.push_back(std::move(v));
        co_return;
    }, alternator::no_compression{});
    co_await source->read_all();
    co_await source->close();

    BOOST_REQUIRE_EQUAL(received.size(), 1u);
    BOOST_CHECK_EQUAL(rjson::print(received[0]), rjson::print(item));
}

// Reading an empty file is a valid outcome, not an error - exporting an empty table produces one.
// read_all() is expected to complete normally without ever invoking the item callback, and close()
// still has to flush the storage.
SEASTAR_TEST_CASE(test_in_memory_roundtrip_empty_storage) {
    auto storage = std::make_shared<alternator::in_memory_test_storage>();

    std::vector<rjson::value> received;
    auto source = co_await  alternator::create_source_pipeline(alternator::in_memory_target_config{ storage }, [&](rjson::value v) -> seastar::future<> {
        received.push_back(std::move(v));
        co_return;
    }, alternator::no_compression{});
    co_await source->read_all();
    co_await source->close();

    BOOST_CHECK(storage->is_read_flushed());
    BOOST_CHECK(received.empty());
}

// Test that special characters in JSON strings are properly escaped and unescaped during export/import roundtrip,
// especially end of line character, which has additional meaning as item separator.
// Two items are written on purpose: if an embedded newline were emitted literally, it would split
// its item into two lines, so the failure shows up as a wrong item count and not merely as a
// mangled string value.
SEASTAR_TEST_CASE(test_in_memory_roundtrip_special_characters) {
    auto storage = std::make_shared<alternator::in_memory_test_storage>();
    auto sink = co_await alternator::create_sink_pipeline(alternator::in_memory_target_config{ storage }, alternator::no_compression{});

    auto item1 = rjson::parse("{\"msg\": \"hello\\nworld\\t\\\"quoted1\\\"\"}");
    auto item2 = rjson::parse("{\"msg\": \"hello\\nworld\\t\\\"quoted2\\\"\"}");

    co_await sink->process(item1);
    co_await sink->process(item2);
    co_await sink->flush_and_close();

    std::vector<rjson::value> received;
    auto source = co_await alternator::create_source_pipeline(alternator::in_memory_target_config{ storage }, [&](rjson::value v) -> seastar::future<> {
        received.push_back(std::move(v));
        co_return;
    }, alternator::no_compression{});
    co_await source->read_all();
    co_await source->close();

    BOOST_REQUIRE_EQUAL(received.size(), 2u);
    BOOST_CHECK_EQUAL(rjson::print(received[0]), rjson::print(item1));
    BOOST_CHECK_EQUAL(rjson::print(received[1]), rjson::print(item2));
}

// Writes a few items through `sink`, closes it and checks the size and md5 `flush_and_close()`
// reports against the payload it was given, one JSON line per item. Returns that payload and the
// reported etag, which each storage checks its own way.
static future<std::pair<std::string, sstring>> write_items_and_check_result(alternator::export_pipeline_interface& sink) {
    std::vector<rjson::value> items;
    items.push_back(rjson::parse("{\"id\": 1, \"name\": \"alice\"}"));
    items.push_back(rjson::parse("{\"id\": 2, \"nested\": {\"array\": [1, 2, 3]}}"));
    items.push_back(rjson::parse("{\"id\": 3, \"msg\": \"hello\\nworld\"}"));

    // The pipeline writes one JSON line per item, so this is exactly the payload we expect.
    std::string expected;
    for (auto& item : items) {
        co_await sink.process(item);
        expected += rjson::print(item);
        expected += "\n";
    }
    auto result = co_await sink.flush_and_close();

    BOOST_CHECK_EQUAL(result.size_in_bytes, expected.size());

    md5_hasher hasher;
    hasher.update(expected.data(), expected.size());
    BOOST_CHECK_EQUAL(result.md5, base64_encode(hasher.finalize()));

    co_return std::make_pair(std::move(expected), std::move(result.etag));
}

// Verify the summary `flush_and_close()` reports - size, etag and md5 - describes the bytes the
// pipeline actually wrote to the storage.
SEASTAR_TEST_CASE(test_in_memory_flush_and_close_result) {
    auto storage = std::make_shared<alternator::in_memory_test_storage>();
    auto sink = co_await alternator::create_sink_pipeline(alternator::in_memory_target_config{ storage }, alternator::no_compression{});

    auto [expected, etag] = co_await write_items_and_check_result(*sink);

    auto data = storage->data();
    BOOST_REQUIRE_EQUAL(std::string_view(reinterpret_cast<const char*>(data.data()), data.size()), expected);

    md5_hasher hasher;
    hasher.update(expected.data(), expected.size());
    // For a single part upload the etag is the object's md5 hash.
    BOOST_CHECK_EQUAL(etag, to_hex(hasher.finalize()));
}

static shared_ptr<s3::client> make_test_s3_client() {
    s3::endpoint_config cfg = {
        .port = static_cast<unsigned>(std::stoul(tests::getenv_safe("S3_SERVER_PORT_FOR_TEST"))),
        .use_https = ::getenv("AWS_DEFAULT_REGION") != nullptr,
        .region = ::getenv("AWS_DEFAULT_REGION") ? : "local",
    };
    return s3::client::make(tests::getenv_safe("S3_SERVER_ADDRESS_FOR_TEST"), make_lw_shared<s3::endpoint_config>(std::move(cfg)));
}

// The bucket belongs to the fixture and is dropped with its objects, so no test cleans up the
// objects it puts there.
static sstring test_s3_object_name(std::string_view key) {
    return seastar::format("/{}/{}", tests::getenv_safe("S3_BUCKET_FOR_TEST"), key);
}

// Runs `test` with a client of its own, and closes that client before it returns. The fixture's
// client must be the only one on this endpoint when it deletes the bucket: a second client on the
// same endpoint and shard fails to register its metrics.
static future<> with_test_s3_client(std::function<future<>(shared_ptr<s3::client>)> test) {
    auto client = make_test_s3_client();
    co_await futurize_invoke(test, client).finally([&client] { return client->close(); });
}

// test_in_memory_flush_and_close_result against a real S3 object: the etag the S3 sink reports
// is the one S3 assigned to the object, so it has to match what S3 says about that object
// afterwards - the point being that the sink passes the storage's etag through rather than
// computing one of its own, which for a multipart upload would not be the object's etag at all.
// Needs the S3 server test.py sets up, so the precondition skips the test when it runs outside
// test.py.
SEASTAR_TEST_CASE(test_s3_flush_and_close_result, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    co_await with_test_s3_client([](shared_ptr<s3::client> client) -> future<> {
        const sstring object_name = test_s3_object_name("alternator-export-test");

        auto sink = co_await alternator::create_sink_pipeline(alternator::s3_target_config{ client, object_name }, alternator::no_compression{});
        auto etag = (co_await write_items_and_check_result(*sink)).second;
        // S3 reports an etag as an RFC 9110 entity-tag, i.e. in double quotes, which the pipeline strips.
        BOOST_CHECK_EQUAL(seastar::format("\"{}\"", etag), (co_await client->get_object_info(object_name)).etag);
    });
}

// The gzip variant of the basic happy path: the item survives the roundtrip, and the bytes left in
// the storage are a real gzip stream rather than the plain JSON line.
SEASTAR_TEST_CASE(test_in_memory_roundtrip_gzip_single_item) {
    auto storage = std::make_shared<alternator::in_memory_test_storage>();
    auto sink = co_await alternator::create_sink_pipeline(alternator::in_memory_target_config{ storage }, alternator::gzip_compression{});

    auto item = rjson::parse("{\"key\": \"value\"}");
    co_await sink->process(item);
    co_await sink->flush_and_close();

    BOOST_CHECK(storage->is_write_flushed());

    // What the pipeline would have written without compression: one JSON line per item.
    auto uncompressed = rjson::print(item) + "\n";

    auto data = storage->data();
    auto bytes = std::span<const uint8_t>(reinterpret_cast<const uint8_t*>(data.data()), data.size());
    // A gzip member is at least a 10 byte header plus an 8 byte trailer.
    BOOST_REQUIRE_GE(bytes.size(), 18u);
    // The gzip magic number (RFC 1952: ID1, ID2) followed by the only compression method defined
    // for gzip, CM = 8 (deflate).
    BOOST_CHECK_EQUAL(unsigned(bytes[0]), 0x1fu);
    BOOST_CHECK_EQUAL(unsigned(bytes[1]), 0x8bu);
    BOOST_CHECK_EQUAL(unsigned(bytes[2]), 0x08u);
    // The stored bytes must not be the plain payload with a header glued in front of it.
    BOOST_CHECK(std::string_view(reinterpret_cast<const char*>(data.data()), data.size()).find(uncompressed) == std::string_view::npos);
    // The gzip trailer ends with ISIZE, the size of the uncompressed data, little endian.
    uint32_t isize = uint32_t(bytes[bytes.size() - 4])
            | (uint32_t(bytes[bytes.size() - 3]) << 8)
            | (uint32_t(bytes[bytes.size() - 2]) << 16)
            | (uint32_t(bytes[bytes.size() - 1]) << 24);
    BOOST_CHECK_EQUAL(isize, uncompressed.size());

    std::vector<rjson::value> received;
    auto source = co_await alternator::create_source_pipeline(alternator::in_memory_target_config{ storage }, [&](rjson::value v) -> seastar::future<> {
        received.push_back(std::move(v));
        co_return;
    }, alternator::gzip_compression{});
    co_await source->read_all();
    co_await source->close();

    BOOST_CHECK(storage->is_read_flushed());
    BOOST_REQUIRE_EQUAL(received.size(), 1u);
    BOOST_CHECK_EQUAL(rjson::print(received[0]), rjson::print(item));
}

// Same as test_in_memory_roundtrip_gzip_single_item, just multiple items.
SEASTAR_TEST_CASE(test_in_memory_roundtrip_gzip_multiple_items) {
    auto storage = std::make_shared<alternator::in_memory_test_storage>();
    auto sink = co_await alternator::create_sink_pipeline(alternator::in_memory_target_config{ storage }, alternator::gzip_compression{});

    auto item1 = rjson::parse("{\"id\": 1, \"name\": \"alice\"}");
    auto item2 = rjson::parse("{\"id\": 2, \"name\": \"bob\"}");
    auto item3 = rjson::parse("{\"id\": 3, \"name\": \"charlie\"}");
    co_await sink->process(item1);
    co_await sink->process(item2);
    co_await sink->process(item3);
    co_await sink->flush_and_close();

    std::vector<rjson::value> received;
    auto source = co_await alternator::create_source_pipeline(alternator::in_memory_target_config{ storage }, [&](rjson::value v) -> seastar::future<> {
        received.push_back(std::move(v));
        co_return;
    }, alternator::gzip_compression{});
    co_await source->read_all();
    co_await source->close();

    BOOST_REQUIRE_EQUAL(received.size(), 3u);
    BOOST_CHECK_EQUAL(rjson::print(received[0]), rjson::print(item1));
    BOOST_CHECK_EQUAL(rjson::print(received[1]), rjson::print(item2));
    BOOST_CHECK_EQUAL(rjson::print(received[2]), rjson::print(item3));
}

// Pseudo-random text made of characters that JSON does not escape. The LCG (the constants are the
// ones from Knuth's MMIX) keeps it reproducible, and drawing from a 64 character alphabet leaves
// it with 6 bits of entropy per byte, so no compressor can squeeze it below three quarters of its
// size. That is what makes it useful both as padding that moves a member's compressed size by a
// predictable amount, and as the payload that drives the compressor's output buffer further below.
static std::string make_incompressible_text(size_t size) {
    static constexpr std::string_view alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789+/";
    std::string result;
    result.reserve(size);
    uint64_t state = 0x2545f4914f6cdd1dull;
    for (size_t i = 0; i < size; ++i) {
        state = state * 6364136223846793005ull + 1442695040888963407ull;
        result += alphabet[(state >> 33) % alphabet.size()];
    }
    return result;
}

// A gzip file is allowed to hold several members concatenated (RFC 1952 2.2), and that is what a
// producer that compresses in chunks emits - pigz, `cat a.gz b.gz`, or an exporter that restarts
// its compressor partway through. zlib stops at the end of each member and has to be reset before
// it will look at the next one, so a decompressor that simply returns on Z_STREAM_END imports the
// first member and silently drops the rest, with read_all() and close() both succeeding. The two
// members are built with two separate sinks and their bytes glued together, which is exactly how
// such a file comes about.
//
// The decompressor reaches that reset by two different routes, depending on where the boundary
// falls in the chunks the source hands it. A boundary inside a chunk leaves zlib reporting
// Z_STREAM_END with input still unconsumed, and is reset on the spot; a boundary on the last byte
// of a chunk has to be remembered and acted on only once the next chunk arrives, because resetting
// it right away would restart into a member that may never come and turn a complete file into a
// truncated one. Getting the second route wrong drops everything past the first member of any file
// whose member happens to end on a chunk boundary - a one-in-sixteen file, not an exotic one.
// in_memory_source reads 16 bytes at a time, so which route is taken is decided by the compressed
// size of the first member, and the test pads the item in it until it has a size for each.
SEASTAR_TEST_CASE(test_in_memory_gzip_concatenated_members) {
    constexpr size_t source_chunk_size = 16; // what in_memory_source reads at a time

    // One standalone gzip member holding `items`, exactly as a complete exporter run would have
    // left it behind.
    auto make_member = [](const std::vector<rjson::value>& items) -> future<std::vector<std::byte>> {
        auto storage = std::make_shared<alternator::in_memory_test_storage>();
        auto sink = co_await alternator::create_sink_pipeline(alternator::in_memory_target_config{ storage }, alternator::gzip_compression{});
        for (const auto& item : items) {
            co_await sink->process(item);
        }
        co_await sink->flush_and_close();
        auto data = storage->data();
        co_return std::vector<std::byte>(data.begin(), data.end());
    };

    std::vector<rjson::value> second_items;
    second_items.push_back(rjson::parse("{\"id\": 2, \"name\": \"bob\"}"));
    second_items.push_back(rjson::parse("{\"id\": 3, \"name\": \"charlie\"}"));
    auto second_member = co_await make_member(second_items);

    // A byte of padding does not always add a byte to the compressed form, which is why the two
    // first-member sizes are searched for rather than calculated.
    bool boundary_on_chunk_end = false;
    bool boundary_inside_chunk = false;
    for (size_t padding = 0; padding <= 4 * source_chunk_size && !(boundary_on_chunk_end && boundary_inside_chunk); ++padding) {
        std::vector<rjson::value> first_items;
        first_items.push_back(rjson::parse("{\"id\": 1, \"name\": \"alice\", \"pad\": \"" + make_incompressible_text(padding) + "\"}"));
        auto first_member = co_await make_member(first_items);

        bool& covered = first_member.size() % source_chunk_size == 0 ? boundary_on_chunk_end : boundary_inside_chunk;
        if (covered) {
            continue;
        }
        covered = true;

        auto storage = std::make_shared<alternator::in_memory_test_storage>();
        storage->append(first_member);
        storage->append(second_member);

        std::vector<rjson::value> received;
        auto source = co_await alternator::create_source_pipeline(alternator::in_memory_target_config{ storage }, [&](rjson::value v) -> seastar::future<> {
            received.push_back(std::move(v));
            co_return;
        }, alternator::gzip_compression{});
        co_await source->read_all();
        co_await source->close();

        BOOST_REQUIRE_EQUAL(received.size(), 3u);
        BOOST_CHECK_EQUAL(rjson::print(received[0]), rjson::print(first_items[0]));
        BOOST_CHECK_EQUAL(rjson::print(received[1]), rjson::print(second_items[0]));
        BOOST_CHECK_EQUAL(rjson::print(received[2]), rjson::print(second_items[1]));
    }
    // Both routes have to have been taken: a change to the chunk size or to the compressor that
    // leaves one of them untested has to be noticed rather than silently tolerated.
    BOOST_REQUIRE(boundary_on_chunk_end);
    BOOST_REQUIRE(boundary_inside_chunk);
}

// An object that ends before its gzip trailer must be rejected rather than imported as whatever
// decoded successfully. gzip's only integrity check is the CRC32 and ISIZE trailer, which zlib
// verifies at the end of a member and nowhere else, so a partial download or an interrupted export
// decompresses cleanly up to the cut. Here the cut is placed after the last complete line, which is
// the dangerous case: the parser has nothing pending to choke on, so without an explicit
// end-of-stream check the import silently returns short data and reports success.
SEASTAR_TEST_CASE(test_in_memory_gzip_truncated_stream_is_rejected) {
    auto complete_storage = std::make_shared<alternator::in_memory_test_storage>();
    auto sink = co_await alternator::create_sink_pipeline(alternator::in_memory_target_config{ complete_storage }, alternator::gzip_compression{});

    auto item1 = rjson::parse("{\"id\": 1, \"name\": \"alice\"}");
    auto item2 = rjson::parse("{\"id\": 2, \"name\": \"bob\"}");
    co_await sink->process(item1);
    co_await sink->process(item2);
    co_await sink->flush_and_close();

    // Drop the 8 byte gzip trailer (CRC32 and ISIZE). Everything before it is a valid deflate
    // stream holding both complete lines, so the data itself still decodes without error.
    auto complete = complete_storage->data();
    BOOST_REQUIRE_GT(complete.size(), 8u);
    auto storage = std::make_shared<alternator::in_memory_test_storage>();
    storage->append(complete.subspan(0, complete.size() - 8));

    std::vector<rjson::value> received;
    auto source = co_await alternator::create_source_pipeline(alternator::in_memory_target_config{ storage }, [&](rjson::value v) -> seastar::future<> {
        received.push_back(std::move(v));
        co_return;
    }, alternator::gzip_compression{});
    // Reading succeeds - the bytes that are there are valid - the truncation is only detectable
    // once the source is exhausted without the stream having ended.
    co_await source->read_all();
    BOOST_CHECK_THROW(co_await source->close(), alternator::api_error);
}

// The complement of the truncation test: here the object is complete but its deflate data is
// corrupt, so inflate() fails in the middle of read_all() rather than at the end of the stream.
// The import has to surface that as an api_error, and close() still has to run cleanly afterwards -
// read_all() cancels the decompressor on the way out, so close() must not report the aborted
// stream as a truncated one on top of the error the caller already got.
SEASTAR_TEST_CASE(test_in_memory_gzip_corrupt_stream_is_rejected) {
    auto complete_storage = std::make_shared<alternator::in_memory_test_storage>();
    auto sink = co_await alternator::create_sink_pipeline(alternator::in_memory_target_config{ complete_storage }, alternator::gzip_compression{});

    auto item = rjson::parse("{\"id\": 1, \"name\": \"alice\"}");
    co_await sink->process(item);
    co_await sink->flush_and_close();

    // Byte 10 is the first byte of the deflate stream, right past the fixed 10 byte gzip header:
    // BFINAL in bit 0 and BTYPE in bits 1-2. Setting both BTYPE bits makes it 11, the reserved
    // value (RFC 1951 3.2.3), so inflate() rejects the very first block it looks at.
    auto complete = complete_storage->data();
    BOOST_REQUIRE_GT(complete.size(), 10u);
    std::vector<std::byte> corrupt(complete.begin(), complete.end());
    corrupt[10] |= std::byte{0x06};

    auto storage = std::make_shared<alternator::in_memory_test_storage>();
    storage->append(corrupt);

    std::vector<rjson::value> received;
    auto source = co_await alternator::create_source_pipeline(alternator::in_memory_target_config{ storage }, [&](rjson::value v) -> seastar::future<> {
        received.push_back(std::move(v));
        co_return;
    }, alternator::gzip_compression{});
    BOOST_CHECK_THROW(co_await source->read_all(), alternator::api_error);
    co_await source->close();

    BOOST_CHECK(received.empty());
}

// Thrown by the on_item callback of the test below. Any type distinct from api_error does, the
// point being that whatever the callback failed with is what the caller gets back from read_all().
struct on_item_error : public std::runtime_error {
    on_item_error() : std::runtime_error("on_item failed") {}
};

// The other way the decompressor gets cancelled in the middle of a member: the error comes from
// above it instead of from zlib. The object here is complete and valid - it is read_all()'s caller
// that fails, by throwing from the on_item callback for the very first item. The gzip member
// therefore never reaches its end, so without read_all() cancelling the decompressor close() would
// report a truncated stream on top of the callback's exception, hiding the real error behind a
// bogus complaint about the object.
SEASTAR_TEST_CASE(test_in_memory_gzip_throwing_callback_is_not_reported_as_truncation) {
    auto storage = std::make_shared<alternator::in_memory_test_storage>();
    auto sink = co_await alternator::create_sink_pipeline(alternator::in_memory_target_config{ storage }, alternator::gzip_compression{});

    auto item1 = rjson::parse("{\"id\": 1, \"name\": \"alice\"}");
    auto item2 = rjson::parse("{\"id\": 2, \"name\": \"bob\"}");
    co_await sink->process(item1);
    co_await sink->process(item2);
    co_await sink->flush_and_close();

    size_t calls = 0;
    auto source = co_await alternator::create_source_pipeline(alternator::in_memory_target_config{ storage }, [&](rjson::value) -> seastar::future<> {
        ++calls;
        return seastar::make_exception_future<>(on_item_error());
    }, alternator::gzip_compression{});
    BOOST_CHECK_THROW(co_await source->read_all(), on_item_error);
    co_await source->close();

    // The first failure stops the read - the second item is never handed to the callback.
    BOOST_CHECK_EQUAL(calls, 1u);
    BOOST_CHECK(storage->is_read_flushed());
}

SEASTAR_TEST_CASE(test_in_memory_roundtrip_gzip_empty_storage) {
    auto storage = std::make_shared<alternator::in_memory_test_storage>();
    auto sink = co_await alternator::create_sink_pipeline(alternator::in_memory_target_config{ storage }, alternator::gzip_compression{});
    co_await sink->flush_and_close();

    BOOST_CHECK(storage->is_write_flushed());

    std::vector<rjson::value> received;
    auto source = co_await alternator::create_source_pipeline(alternator::in_memory_target_config{ storage }, [&](rjson::value v) -> seastar::future<> {
        received.push_back(std::move(v));
        co_return;
    }, alternator::gzip_compression{});
    co_await source->read_all();
    co_await source->close();

    BOOST_CHECK(storage->is_read_flushed());
    BOOST_CHECK(received.empty());
}

// The test above goes through the gzip sink, so its object is a complete, if empty, gzip stream -
// a header plus a trailer. This one reads an object with no bytes at all, which is what AWS leaves
// behind for an empty partition. It is the one degenerate case that is accepted without a gzip
// member ever being seen, so it must not be mistaken for a truncated stream by close().
SEASTAR_TEST_CASE(test_in_memory_gzip_zero_byte_object_is_an_empty_stream) {
    auto storage = std::make_shared<alternator::in_memory_test_storage>();
    BOOST_REQUIRE(storage->data().empty());

    std::vector<rjson::value> received;
    auto source = co_await alternator::create_source_pipeline(alternator::in_memory_target_config{ storage }, [&](rjson::value v) -> seastar::future<> {
        received.push_back(std::move(v));
        co_return;
    }, alternator::gzip_compression{});
    co_await source->read_all();
    co_await source->close();

    BOOST_CHECK(storage->is_read_flushed());
    BOOST_CHECK(received.empty());
}

// Every gzip test above uses items of at most a few hundred bytes, which both the compressor and the
// decompressor turn into far less than the 4 KB buffer they hand to zlib: their do/while loops run
// a single iteration and never refill that buffer. With the compressor that also means the only
// bytes compress() writes to the storage are the gzip header, which deflate() emits on its first
// call whatever its input is - all the compressed data follows from flush_and_close().
// The two tests below force the loops to go around several times, which is where the delicate part
// of the code sits: the co_await in the middle of the loop suspends while zlib's next_in/next_out
// still point into the loop-local output buffer and into the caller's data. Covering both
// directions takes two payloads, since the compressor's loop needs data that stays large once
// compressed, and the decompressor's loop needs data that grows enormously when inflated.

// An item whose compressed form is far bigger than the compressor's 4 KB output buffer. zlib can
// hold back only its window and its pending output - some 128 KB together, with the window bits
// and memory level the compressor is initialized with - so of the ~384 KB this half megabyte of
// incompressible text has to compress to, the bulk must leave zlib while process() is still
// running. The storage is therefore inspected before flush_and_close(): every byte in it at that
// point was written from inside compress()'s loop, and since one iteration can write at most the
// 4 KB the buffer holds, more than 4 KB means the loop refilled it and came back for more.
// The same argument applied to how much the storage grows across flush_and_close() pins down the
// flush loop too, but there the margin is not something zlib guarantees: all it still holds at
// Z_FINISH is the partly filled deflate block plus the unprocessed lookahead, which is anywhere
// between a few hundred bytes and some kilobytes depending on where the last block boundary
// happened to fall - a function of the payload size and of the zlib version and build. So instead
// of trusting one payload size, the test walks a handful of them and keeps the first whose
// flush_and_close() writes more than one bufferful, failing if none of them does.
SEASTAR_TEST_CASE(test_in_memory_roundtrip_gzip_item_larger_than_buffer) {
    constexpr size_t compressor_buf_size = 4096; // the compressor's output buffer
    static constexpr size_t payload_sizes[] = {
        512 * 1024, 516 * 1024, 520 * 1024, 524 * 1024, 528 * 1024, 532 * 1024, 536 * 1024, 540 * 1024,
    };

    std::shared_ptr<alternator::in_memory_test_storage> storage;
    auto item = rjson::empty_object();

    for (size_t payload_size : payload_sizes) {
        auto candidate_storage = std::make_shared<alternator::in_memory_test_storage>();
        auto sink = co_await alternator::create_sink_pipeline(alternator::in_memory_target_config{ candidate_storage }, alternator::gzip_compression{});

        auto candidate = rjson::empty_object();
        rjson::add(candidate, "payload", rjson::from_string(make_incompressible_text(payload_size)));

        co_await sink->process(candidate);
        auto size_before_flush = candidate_storage->data().size();
        BOOST_REQUIRE_GT(size_before_flush, compressor_buf_size);
        co_await sink->flush_and_close();
        if (candidate_storage->data().size() - size_before_flush > compressor_buf_size) {
            storage = std::move(candidate_storage);
            item = std::move(candidate);
            break;
        }
    }
    // No payload size left zlib with more than one bufferful to emit on Z_FINISH, so the flush loop
    // would not be exercised - the test has lost its point and has to be given sizes that work.
    BOOST_REQUIRE(storage != nullptr);

    std::vector<rjson::value> received;
    auto source = co_await alternator::create_source_pipeline(alternator::in_memory_target_config{ storage }, [&](rjson::value v) -> seastar::future<> {
        received.push_back(std::move(v));
        co_return;
    }, alternator::gzip_compression{});
    co_await source->read_all();
    co_await source->close();

    BOOST_REQUIRE_EQUAL(received.size(), 1u);
    // Compared without BOOST_CHECK_EQUAL on purpose: a mismatch would print half a megabyte of JSON.
    BOOST_CHECK(rjson::print(received[0]) == rjson::print(item));
}

// The decompressor's mirror case. in_memory_source hands the pipeline 16 byte chunks, so reaching
// the loop's avail_out == 0 continuation needs a chunk that inflates to more than the 4 KB output
// buffer, i.e. data that expands by more than 256:1. A long run of one character does that: deflate
// encodes it as back references of up to 258 bytes apiece and shrinks it by roughly a thousand to
// one. The size check below makes that a guarantee instead of an expectation - had no chunk ever
// refilled the output buffer, the object could not have decoded to more than 4 KB per 16 bytes of
// it - and fails loudly if a future change to either buffer size takes the coverage away.
SEASTAR_TEST_CASE(test_in_memory_roundtrip_gzip_decompressed_larger_than_buffer) {
    auto storage = std::make_shared<alternator::in_memory_test_storage>();
    auto sink = co_await alternator::create_sink_pipeline(alternator::in_memory_target_config{ storage }, alternator::gzip_compression{});

    auto item = rjson::empty_object();
    rjson::add(item, "payload", rjson::from_string(std::string(1024 * 1024, 'a')));
    // What the decompressor has to produce: the JSON line plus the newline the formatter appends.
    auto decompressed_size = rjson::print(item).size() + 1;

    co_await sink->process(item);
    co_await sink->flush_and_close();

    constexpr size_t source_chunk_size = 16; // what in_memory_source reads at a time
    constexpr size_t decompressor_buf_size = 4096; // the decompressor's output buffer
    auto chunks = (storage->data().size() + source_chunk_size - 1) / source_chunk_size;
    BOOST_REQUIRE_GT(decompressed_size, decompressor_buf_size * chunks);

    std::vector<rjson::value> received;
    auto source = co_await alternator::create_source_pipeline(alternator::in_memory_target_config{ storage }, [&](rjson::value v) -> seastar::future<> {
        received.push_back(std::move(v));
        co_return;
    }, alternator::gzip_compression{});
    co_await source->read_all();
    co_await source->close();

    BOOST_REQUIRE_EQUAL(received.size(), 1u);
    // Compared without BOOST_CHECK_EQUAL on purpose: a mismatch would print a megabyte of JSON.
    BOOST_CHECK(rjson::print(received[0]) == rjson::print(item));
}

using target_config = std::variant<alternator::in_memory_target_config, alternator::s3_target_config>;

// Closes the sink also when process() throws: a sink that is destroyed without flush_and_close()
// is an internal error, and an S3 sink leaves its upload behind.
static future<> write_object(target_config target, const std::vector<rjson::value>& items, alternator::compression_type compression) {
    auto sink = co_await alternator::create_sink_pipeline(std::move(target), compression);
    co_await seastar::do_for_each(items, [&sink] (const rjson::value& item) { return sink->process(item); })
            .finally([&sink] { return sink->flush_and_close().discard_result(); });
}

// Runs `test` on a source pipeline over the object, and closes the pipeline also when `test`
// throws: a pipeline that is destroyed without close() asserts in its destructor.
static future<> with_source(target_config target, alternator::compression_type compression,
        std::function<future<>(rjson::value)> on_item,
        std::function<future<>(alternator::import_pipeline_interface&)> test) {
    auto source = co_await alternator::create_source_pipeline(std::move(target), std::move(on_item), compression);
    co_await futurize_invoke(test, *source).finally([&source] { return source->close(); });
}

static future<std::vector<rjson::value>> read_object(target_config target, alternator::compression_type compression,
        std::chrono::milliseconds delay_per_item = {}) {
    std::vector<rjson::value> items;
    co_await with_source(std::move(target), compression, [&items, delay_per_item](rjson::value item) -> future<> {
        items.push_back(std::move(item));
        if (delay_per_item.count()) {
            co_await seastar::sleep(delay_per_item);
        }
    }, [](alternator::import_pipeline_interface& source) -> future<> {
        co_await source.read_all();
    });
    co_return items;
}

static std::vector<rjson::value> parse_items(std::initializer_list<std::string_view> lines) {
    return lines | std::views::transform([] (std::string_view line) { return rjson::parse(line); }) | std::ranges::to<std::vector>();
}

// Compared without BOOST_CHECK_EQUAL on purpose: some tests use items of a megabyte each, and a
// mismatch would print megabytes of JSON.
static void require_same_items(const std::vector<rjson::value>& actual, const std::vector<rjson::value>& expected) {
    BOOST_REQUIRE_EQUAL(actual.size(), expected.size());
    for (size_t i = 0; i < actual.size(); ++i) {
        BOOST_CHECK(rjson::print(actual[i]) == rjson::print(expected[i]));
    }
}

static future<> check_s3_roundtrip(alternator::compression_type compression) {
    auto items = parse_items({
        R"({"id": 1, "name": "alice"})",
        R"({"id": 2, "name": "bob"})",
        R"({"id": 3, "name": "charlie"})",
    });
    co_await with_test_s3_client([&](shared_ptr<s3::client> client) -> future<> {
        alternator::s3_target_config target{ client, test_s3_object_name("roundtrip") };
        co_await write_object(target, items, compression);
        require_same_items(co_await read_object(target, compression), items);
    });
}

// The in-memory roundtrips again, now through the S3 sink and source, without and with gzip.
SEASTAR_TEST_CASE(test_s3_roundtrip_multiple_items, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    co_await check_s3_roundtrip(alternator::no_compression{});
}

SEASTAR_TEST_CASE(test_s3_roundtrip_gzip_multiple_items, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    co_await check_s3_roundtrip(alternator::gzip_compression{});
}

constexpr size_t item_payload_size = 1024 * 1024;

// Items of a megabyte each, so that each line is longer than any buffer the source hands out.
static std::vector<rjson::value> make_megabyte_items(size_t count) {
    const auto payload = make_incompressible_text(item_payload_size);
    std::vector<rjson::value> items;
    for (size_t i = 0; i < count; ++i) {
        auto item = rjson::empty_object();
        rjson::add(item, "id", i);
        rjson::add(item, "payload", rjson::from_string(payload));
        items.push_back(std::move(item));
    }
    return items;
}

// Enough megabyte items to make an object larger than twice the download buffers.
static std::vector<rjson::value> make_items_spanning_several_download_chunks() {
    return make_megabyte_items(2 * s3::max_download_buffers_size / item_payload_size + 1);
}

// An object larger than the download buffers cannot be held whole. The reader is slow, so the
// source very probably ends its first request when the buffers are full, and continues with
// ranged requests. The source must join the pieces with no byte lost or repeated. The size check
// fails if a change to the buffer size or to the items makes the object too small for this.
SEASTAR_TEST_CASE(test_s3_roundtrip_object_spanning_several_download_chunks, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    auto items = make_items_spanning_several_download_chunks();

    co_await with_test_s3_client([&](shared_ptr<s3::client> client) -> future<> {
        alternator::s3_target_config target{ client, test_s3_object_name("several-download-chunks") };
        co_await write_object(target, items, alternator::no_compression{});
        auto object_size = co_await client->get_object_size(target.object_name);
        BOOST_REQUIRE_GT(object_size, 2 * s3::max_download_buffers_size);
        // A slow reader on purpose, so that the download stops and continues.
        require_same_items(co_await read_object(target, alternator::no_compression{}, std::chrono::milliseconds(100)), items);
    });
}

// test_in_memory_line_without_newline against S3. The object is put by hand, since the sink
// cannot produce one without a trailing newline.
SEASTAR_TEST_CASE(test_s3_line_without_newline, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    co_await with_test_s3_client([](shared_ptr<s3::client> client) -> future<> {
        auto object_name = test_s3_object_name("line-without-newline");
        std::string_view content = "{\"id\": 1}\n{\"id\": 2}";
        co_await client->put_object(object_name, temporary_buffer<char>(content.data(), content.size()));

        auto items = co_await read_object(alternator::s3_target_config{ client, object_name }, alternator::no_compression{});

        require_same_items(items, parse_items({ R"({"id": 1})", R"({"id": 2})" }));
    });
}

// A zero-byte object reads as no items. Covers the download source, whose first request has no
// range for this very case: S3 answers a byte range of a zero-length object with 416.
static future<> check_s3_zero_byte_object_is_empty(alternator::compression_type compression) {
    co_await with_test_s3_client([compression](shared_ptr<s3::client> client) -> future<> {
        auto object_name = test_s3_object_name("zero-byte");
        co_await client->put_object(object_name, temporary_buffer<char>());
        BOOST_CHECK((co_await read_object(alternator::s3_target_config{ client, object_name }, compression)).empty());
    });
}

SEASTAR_TEST_CASE(test_s3_zero_byte_object_is_empty, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    co_await check_s3_zero_byte_object_is_empty(alternator::no_compression{});
}

// test_in_memory_gzip_zero_byte_object_is_an_empty_stream against S3, where such an object is
// what AWS leaves behind for an empty partition.
SEASTAR_TEST_CASE(test_s3_gzip_zero_byte_object_is_an_empty_stream, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    co_await check_s3_zero_byte_object_is_empty(alternator::gzip_compression{});
}

// test_in_memory_gzip_truncated_stream_is_rejected against S3. The sink cannot produce a truncated
// object, so a complete one is cut and put again under another name. The cut takes off exactly
// the 8 byte CRC32/ISIZE trailer, so all the deflate data is still there: every line decodes,
// read_all() succeeds, and only close() can report the truncation.
SEASTAR_TEST_CASE(test_s3_gzip_truncated_object_is_rejected, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    co_await with_test_s3_client([](shared_ptr<s3::client> client) -> future<> {
        constexpr size_t gzip_trailer_size = 8;
        auto complete_object_name = test_s3_object_name("complete.gz");
        auto truncated_object_name = test_s3_object_name("truncated.gz");
        auto items = parse_items({ R"({"id": 1})", R"({"id": 2})" });
        co_await write_object(alternator::s3_target_config{ client, complete_object_name }, items, alternator::gzip_compression{});

        auto complete = co_await client->get_object_contiguous(complete_object_name);
        BOOST_REQUIRE_GT(complete.size(), gzip_trailer_size);
        complete.trim(complete.size() - gzip_trailer_size);
        co_await client->put_object(truncated_object_name, std::move(complete));

        std::vector<rjson::value> received;
        co_await with_source(alternator::s3_target_config{ client, truncated_object_name }, alternator::gzip_compression{}, [&received](rjson::value item) -> future<> {
            received.push_back(std::move(item));
            co_return;
        }, [](alternator::import_pipeline_interface& source) -> future<> {
            co_await source.read_all();
            BOOST_CHECK_THROW(co_await source.close(), alternator::api_error);
        });
        require_same_items(received, items);
    });
}

// A GET of a missing key fails with a 404. AWS puts a NoSuchKey error body in it, which the client
// maps to NO_SUCH_KEY; a 404 without such a body maps to HTTP_NOT_FOUND. Both mean that the object
// is not there, and which one comes depends on the server.
SEASTAR_TEST_CASE(test_s3_missing_object_is_rejected, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    co_await with_test_s3_client([](shared_ptr<s3::client> client) -> future<> {
        BOOST_REQUIRE_EXCEPTION(
            co_await read_object(alternator::s3_target_config{ client, test_s3_object_name("missing") }, alternator::no_compression{}),
            aws::aws_exception, [](const aws::aws_exception& e) {
                auto type = e.error().get_error_type();
                return type == aws::aws_error_type::NO_SUCH_KEY || type == aws::aws_error_type::HTTP_NOT_FOUND;
            });
    });
}

// Passed to request_abort_ex() by the tests below, so that read_all() is seen to fail with the
// abort itself and not with some other error.
struct s3_read_aborted : public std::runtime_error {
    s3_read_aborted() : std::runtime_error("s3 read aborted") {}
};

enum class abort_point { before_read_all, in_first_item };

// An abort must stop read_all() with the abort's exception, before the end of the object. The
// abort cuts the request in flight, but the download source still holds data, and the connection
// still delivers what it received before the cut: in a fast run, the rest of the object. The source
// must fail the read after the abort anyway. An abort in the callback of item 1 lets no other item
// through: each line is longer than a download buffer, and than what one decompresses to, so the
// next read is the one that fails. An abort before read_all() lets no item through.
static future<> check_s3_aborted_read_is_rejected(alternator::compression_type compression, abort_point point) {
    co_await with_test_s3_client([compression, point](shared_ptr<s3::client> client) -> future<> {
        auto object_name = test_s3_object_name("aborted");
        co_await write_object(alternator::s3_target_config{ client, object_name }, make_megabyte_items(3), compression);

        abort_source as;
        if (point == abort_point::before_read_all) {
            as.request_abort_ex(s3_read_aborted{});
        }
        size_t received = 0;
        co_await with_source(alternator::s3_target_config{ client, object_name, &as }, compression, [&](rjson::value) -> future<> {
            if (++received == 1 && point == abort_point::in_first_item) {
                as.request_abort_ex(s3_read_aborted{});
            }
            co_return;
        }, [](alternator::import_pipeline_interface& source) -> future<> {
            BOOST_CHECK_THROW(co_await source.read_all(), s3_read_aborted);
        });
        const size_t expected = point == abort_point::in_first_item ? 1 : 0;
        BOOST_CHECK_EQUAL(received, expected);
    });
}

SEASTAR_TEST_CASE(test_s3_aborted_read_is_rejected, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    co_await check_s3_aborted_read_is_rejected(alternator::no_compression{}, abort_point::in_first_item);
}

// With gzip, read_all() cancels the decompressor, so close() must not report a truncated stream.
SEASTAR_TEST_CASE(test_s3_gzip_aborted_read_is_rejected, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    co_await check_s3_aborted_read_is_rejected(alternator::gzip_compression{}, abort_point::in_first_item);
}

SEASTAR_TEST_CASE(test_s3_abort_before_read_all_is_rejected, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    co_await check_s3_aborted_read_is_rejected(alternator::no_compression{}, abort_point::before_read_all);
}

// close() without read_all(). The download source starts its fetching fiber when it is
// constructed. The object is larger than the download buffers, so without a reader the fiber
// cannot finish: it waits for the reader. close() must stop it, and no item may reach the callback.
SEASTAR_TEST_CASE(test_s3_close_without_read_all, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    co_await with_test_s3_client([](shared_ptr<s3::client> client) -> future<> {
        alternator::s3_target_config target{ client, test_s3_object_name("closed-without-reading") };
        co_await write_object(target, make_items_spanning_several_download_chunks(), alternator::no_compression{});

        size_t received = 0;
        co_await with_source(target, alternator::no_compression{}, [&](rjson::value) -> future<> {
            ++received;
            co_return;
        }, [](alternator::import_pipeline_interface&) -> future<> {
            co_return;
        });
        BOOST_CHECK_EQUAL(received, 0u);
    });
}

// Writes `items`, each the text of a JSON object, through a sink pipeline in the Ion format, and
// returns the text it wrote.
static future<std::string> write_ion(std::vector<std::string> items) {
    auto storage = std::make_shared<alternator::in_memory_test_storage>();
    auto sink = co_await alternator::create_sink_pipeline(alternator::in_memory_target_config{ storage }, alternator::no_compression{},
            alternator::ion_format{});
    for (const auto& item : items) {
        auto value = rjson::parse(item);
        co_await sink->process(value);
    }
    co_await sink->flush_and_close();
    auto data = storage->data();
    co_return std::string(reinterpret_cast<const char*>(data.data()), data.size());
}

// The Ion format writes each item on its own line, after an Ion version marker, as DynamoDB writes
// an export in the ION format. Each type of DynamoDB becomes the Ion type that DynamoDB documents
// for it: a set is a list with an annotation of its type, a map a struct, a binary a blob. NULL
// becomes null.
SEASTAR_TEST_CASE(test_ion_format_all_types) {
    auto text = co_await write_ion({
        R"({"Item": {"p": {"S": "k"}, "s": {"S": "text"}, "n": {"N": "600"}, "b": {"B": "cXdlcnR5"},
                     "t": {"BOOL": true}, "f": {"BOOL": false}, "z": {"NULL": true},
                     "ss": {"SS": ["a", "b"]}, "ns": {"NS": ["1", "2.5"]}, "bs": {"BS": ["YQ==", "Yg=="]},
                     "l": {"L": [{"N": "1"}, {"S": "x"}, {"L": []}, {"M": {}}]},
                     "m": {"M": {"a": {"N": "-3"}, "e": {"M": {"f": {"BOOL": true}}}}}}})",
        R"({"Item": {"p": {"S": "k2"}}})",
    });
    BOOST_CHECK_EQUAL(text,
        "$ion_1_0 {Item:{p:\"k\",s:\"text\",n:6d2,b:{{cXdlcnR5}},t:true,f:false,z:null,"
        "ss:$dynamodb_SS::[\"a\",\"b\"],ns:$dynamodb_NS::[1.,2.5],bs:$dynamodb_BS::[{{YQ==}},{{Yg==}}],"
        "l:[1.,\"x\",[],{}],m:{a:-3.,e:{f:true}}}}\n"
        "$ion_1_0 {Item:{p:\"k2\"}}\n");
}

// A number is an Ion decimal, with the trailing zeros of its digits in the exponent, and written
// as ion-java writes a decimal: the digits with the point among them, after "0." and up to 5
// zeros, or else with an exponent. A decimal always has a point or an exponent, otherwise Ion
// reads it as an integer. Other spellings of a number, and numbers outside the range that
// Alternator accepts on write, are written in the same form.
SEASTAR_TEST_CASE(test_ion_format_numbers) {
    const std::vector<std::pair<std::string, std::string>> numbers = {
        {"103", "103."},
        {"600", "6d2"},
        {"1000.0", "1d3"},
        {"1.5", "1.5"},
        {"1.50", "1.5"},
        {"100.5", "100.5"},
        {"-12.75", "-12.75"},
        {"0", "0."},
        {"0.00", "0."},
        {"-0", "0."},
        {"0.001", "0.001"},
        {"0.000001", "0.000001"},
        {"0.0000001", "1d-7"},
        {"0.00000012", "12d-8"},
        {"1E+125", "1d125"},
        {"-1.23E-130", "-123d-132"},
        {"12345678901234567890123456789012345678", "12345678901234567890123456789012345678."},
        {"+5", "5."},
        {".5", "0.5"},
        {"5.", "5."},
        {"007", "7."},
        {"-0.00", "0."},
        {"0e5", "0."},
        {"1E+3", "1d3"},
        {"123e-2", "1.23"},
        {"1.5e-7", "15d-8"},
        {"1E-130", "1d-130"},
        {"-9.9999E+125", "-99999d121"},
        {"1.8E+126", "18d125"},
        {"1E-131", "1d-131"},
        {"1E+1000", "1d1000"},
        {"-1E-1000", "-1d-1000"},
        {std::string(1000, '7'), std::string(1000, '7') + "."},
    };
    std::string item = R"({"Item": {"n": {"NS": [)";
    std::string expected = "$ion_1_0 {Item:{n:$dynamodb_NS::[";
    for (const auto& [number, ion] : numbers) {
        if (&number != &numbers.front().first) {
            item += ',';
            expected += ',';
        }
        item += fmt::format("\"{}\"", number);
        expected += ion;
    }
    item += "]}}}";
    expected += "]}}\n";
    BOOST_CHECK_EQUAL(co_await write_ion({item}), expected);
}

// A name that is an Ion identifier is written as it is, any other name is quoted. Strings and
// quoted names are UTF-8, with the quote, the backslash and the control characters escaped.
SEASTAR_TEST_CASE(test_ion_format_names_and_strings) {
    auto text = co_await write_ion({
        R"({"Item": {"a_B$9": {"S": "q\"b\\'é\n\t\r\u0000\u0001\u007f\u0085"}, "with space": {"N": "1"},
                     "null": {"N": "1"}, "nan": {"N": "1"}, "$12": {"N": "1"}, "$": {"N": "1"}, "1st": {"N": "1"},
                     "it's": {"N": "1"}, "zażółć": {"N": "1"}}})",
    });
    BOOST_CHECK_EQUAL(text,
        "$ion_1_0 {Item:{a_B$9:\"q\\\"b\\\\'é\\n\\t\\r\\0\\x01\\x7f\\x85\",'with space':1.,"
        "'null':1.,'nan':1.,'$12':1.,$:1.,'1st':1.,'it\\'s':1.,'zażółć':1.}}\n");
}

// A byte 0xC2 that no byte 0x80 to 0x9F follows starts no C1 control character. The writer copies
// it and the next byte as they are.
SEASTAR_TEST_CASE(test_ion_format_invalid_utf8) {
    auto text = co_await write_ion({"{\"Item\": {\"s\": {\"S\": \"a\xc2" "Ab\"}}}"});
    BOOST_CHECK_EQUAL(text, "$ion_1_0 {Item:{s:\"a\xc2" "Ab\"}}\n");
}

// Alternator does not check the value of NULL on write, so {"NULL": false} can be stored.
SEASTAR_TEST_CASE(test_ion_format_null_false) {
    BOOST_CHECK_EQUAL(co_await write_ion({R"({"Item": {"z": {"NULL": false}}})"}), "$ion_1_0 {Item:{z:null}}\n");
}

// Checks that the Ion format refuses `item` with unsupported_item_error, and writes no part of it.
static future<> check_ion_refuses(std::string item) {
    auto storage = std::make_shared<alternator::in_memory_test_storage>();
    auto sink = co_await alternator::create_sink_pipeline(alternator::in_memory_target_config{ storage }, alternator::no_compression{},
            alternator::ion_format{});
    auto value = rjson::parse(item);
    BOOST_TEST_INFO("item: " << item);
    BOOST_CHECK_THROW(co_await sink->process(value), alternator::unsupported_item_error);
    co_await sink->flush_and_close();
    BOOST_CHECK_EQUAL(storage->data().size(), 0u);
}

// The Ion format refuses values that it cannot write: a FLOAT32VECTOR, values that are not in the
// DynamoDB JSON format, numbers beyond its limits and text that is not base64. Alternator does not
// validate the values inside L, M and sets on write, so a stored item can hold such values.
SEASTAR_TEST_CASE(test_ion_format_refuses_unsupported_values) {
    for (const std::string& value : std::vector<std::string>{
            R"({"FLOAT32VECTOR": [1.0, 2.5]})",
            R"({"M": {"dog": "cat"}})",
            R"({"M": {"a": {"L": 5}}})",
            R"({"M": 5})",
            R"({"L": [{"FOO": "x"}]})",
            R"({"L": [{"S": "a", "N": "1"}]})",
            R"({"L": [{"BOOL": "true"}]})",
            R"({"L": [{"NULL": {"S": "x"}}]})",
            R"({"L": [{"N": 3}]})",
            R"({"L": [{"N": "abc"}]})",
            R"({"L": [{"N": ""}]})",
            R"({"L": [{"N": "1e"}]})",
            R"({"L": [{"N": "1e2147483648"}]})",
            R"({"L": [{"N": "1e-2147483649"}]})",
            R"({"L": [{"N": "1e1001"}]})",
            R"({"NS": ["1e-1001"]})",
            fmt::format(R"({{"NS": ["{}"]}})", std::string(1001, '7')),
            R"({"SS": [1, 2]})",
            R"({"SS": "a"})",
            R"({"L": [{"B": "YQ"}]})",
            R"({"BS": ["YQ==", "!!!!"]})",
            // A copy of this text would end the blob and add a field.
            R"({"M": {"a": {"B": "}},x:{{"}}})",
    }) {
        co_await check_ion_refuses(fmt::format(R"({{"Item": {{"p": {{"S": "k"}}, "v": {}}}}})", value));
    }
}
