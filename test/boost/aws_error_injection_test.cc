/*
 * Copyright (C) 2024-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "test/lib/log.hh"
#include "test/lib/random_utils.hh"
#include "test/lib/scylla_test_case.hh"
#include "test/lib/test_utils.hh"
#include "test/lib/tmpdir.hh"
#include "utils/exceptions.hh"
#include "utils/s3/client.hh"
#include <cstdlib>
#include <seastar/core/fstream.hh>
#include <seastar/core/units.hh>
#include <seastar/http/httpd.hh>
#include <seastar/util/closeable.hh>

using namespace seastar;
using namespace std::string_view_literals;

enum class failure_policy : uint8_t {
    SUCCESS = 0,
    RETRYABLE_FAILURE = 1,
    NONRETRYABLE_FAILURE = 2,
    NEVERENDING_RETRYABLE_FAILURE = 3,
    INITIATE_FAILURE = 4,
};

static uint16_t get_port() {
    return std::stoi(tests::getenv_safe("MOCK_S3_SERVER_PORT"));
}

static std::string get_address() {
    return tests::getenv_safe("MOCK_S3_SERVER_HOST");
}

static s3::endpoint_config_ptr make_mock_config() {
    s3::endpoint_config cfg = {
        .port = get_port(),
        .use_https = false,
        .region = "us-east-1",
    };
    return make_lw_shared<s3::endpoint_config>(std::move(cfg));
}

static void register_policy(const std::string& key, failure_policy policy) {
    auto cln = http::client(socket_address(net::inet_address(get_address()), get_port()));
    auto close_client = deferred_close(cln);
    auto req = http::request::make("PUT", get_address(), "/");
    req._headers["Content-Length"] = "0";
    req.set_query_param("Key", key);
    req.set_query_param("Policy", std::to_string(std::to_underlying(policy)));
    cln.make_request(std::move(req), [](const http::reply&, input_stream<char>&&) -> future<> { return seastar::make_ready_future(); }).get();
}

void test_client_upload_file(std::string_view test_name, failure_policy policy, size_t total_size) {
    tmpdir tmp;
    const auto file_path = tmp.path() / fmt::format("test-{}", ::getpid());
    {
        file f = open_file_dma(file_path.native(), open_flags::create | open_flags::wo).get();
        auto output = make_file_output_stream(std::move(f)).get();
        auto close_file = deferred_close(output);
        std::string_view data = "1234567890ABCDEF";
        // so we can test !with_remainder case properly with multiple writes
        SCYLLA_ASSERT(total_size % data.size() == 0);

        for (size_t bytes_written = 0; bytes_written < total_size; bytes_written += data.size()) {
            output.write(data.data(), data.size()).get();
        }
    }

    const auto object_name = fmt::format("/{}/{}-{}", "test", test_name, ::getpid());
    register_policy(object_name, policy);

    auto client = s3::client::make(get_address(), make_mock_config());
    auto client_shutdown = deferred_close(*client);
    client->upload_file(file_path, object_name).get();
}

SEASTAR_THREAD_TEST_CASE(test_multipart_upload_file_success) {
    const size_t part_size = 5_MiB;
    const size_t remainder_size = part_size / 2;
    const size_t total_size = 4 * part_size + remainder_size;
    BOOST_REQUIRE_NO_THROW(test_client_upload_file(seastar_test::get_name(), failure_policy::SUCCESS, total_size));
}

SEASTAR_THREAD_TEST_CASE(test_multipart_upload_file_retryable_success) {
    const size_t part_size = 5_MiB;
    const size_t remainder_size = part_size / 2;
    const size_t total_size = 4 * part_size + remainder_size;
    BOOST_REQUIRE_NO_THROW(test_client_upload_file(seastar_test::get_name(), failure_policy::RETRYABLE_FAILURE, total_size));
}

SEASTAR_THREAD_TEST_CASE(test_multipart_upload_file_failure_1) {
    const size_t part_size = 5_MiB;
    const size_t remainder_size = part_size / 2;
    const size_t total_size = 4 * part_size + remainder_size;
    BOOST_REQUIRE_EXCEPTION(test_client_upload_file(seastar_test::get_name(), failure_policy::NEVERENDING_RETRYABLE_FAILURE, total_size),
            storage_io_error, [](const storage_io_error& e) {
                return e.code().value() == EIO && e.what() == "S3 request failed. Code: 1. Reason: We encountered an internal error. Please try again."sv;
            });
}

SEASTAR_THREAD_TEST_CASE(test_multipart_upload_file_failure_2) {
    const size_t part_size = 5_MiB;
    const size_t remainder_size = part_size / 2;
    const size_t total_size = 4 * part_size + remainder_size;
    BOOST_REQUIRE_EXCEPTION(test_client_upload_file(seastar_test::get_name(), failure_policy::NONRETRYABLE_FAILURE, total_size), storage_io_error,
            [](const storage_io_error& e) {
                return e.code().value() == EIO && e.what() == "S3 request failed. Code: 2. Reason: Something went terribly wrong"sv;
            });
}

void do_test_client_multipart_upload(failure_policy policy, bool is_jumbo = false) {
    const sstring name(fmt::format("/{}/testobject-{}-{}", "test", is_jumbo ? "jumbo" : "large", ::getpid()));

    register_policy(name, policy);
    testlog.info("Make client");
    auto cln = s3::client::make(get_address(), make_mock_config());
    auto close_client = deferred_close(*cln);

    testlog.info("Upload object");
    auto [sink, etag] = is_jumbo ? cln->make_upload_jumbo_sink_and_get_etag(name, s3::object_metadata{}, 3)
                                 : cln->make_upload_sink_and_get_etag(name);
    // The callers decide whether the upload must fail; the etag has to agree either way.
    std::exception_ptr ex;
    {
        auto out = output_stream<char>(std::move(sink));
        auto close_stream = deferred_close(out);

        static constexpr unsigned chunk_size = 1000;
        auto rnd = tests::random::get_bytes(chunk_size);
        try {
            for (unsigned ch = 0; ch < 128_KiB; ch++) {
                out.write(reinterpret_cast<char*>(rnd.begin()), rnd.size()).get();
            }
            testlog.info("Flush multipart upload");
            out.flush().get();
        } catch (...) {
            ex = std::current_exception();
        }
    }
    // The sink is closed and gone by now, so the etag future is resolved whatever happened
    // above, and can be inspected without hanging.
    if (ex) {
        // A failed upload fails the etag future too. The only failure the mock lets through to
        // the sink is the CompleteMultipartUpload one, which the sink sends from its own
        // flush(), so the etag is resolved by that flush and carries the very exception caught
        // above. (The mock also answers the abort-upload request with 404 under the
        // NONRETRYABLE_FAILURE policy, but abort_upload() swallows that one.) The close() the
        // scope above ended with flushed the sink a second time, but that flush had nothing
        // left to do: the first one took the etag promise out of the sink, so there was no
        // second resolve, and finalize_upload() had set _object_produced before sending its
        // request, which keeps this flush out of the plain-PUT fallback that would otherwise
        // overwrite the object with an empty one.
        BOOST_REQUIRE(etag.failed());
        etag.ignore_ready_future();
        std::rethrow_exception(ex);
    }
    // A successful upload resolves it with the tag of the completed upload.
    BOOST_REQUIRE(etag.available());
    BOOST_REQUIRE(!etag.get().empty());
}

SEASTAR_THREAD_TEST_CASE(test_multipart_upload_sink_success) {
    BOOST_REQUIRE_NO_THROW(do_test_client_multipart_upload(failure_policy::SUCCESS));
}

SEASTAR_THREAD_TEST_CASE(test_multipart_upload_sink_retryable_success) {
    BOOST_REQUIRE_NO_THROW(do_test_client_multipart_upload(failure_policy::RETRYABLE_FAILURE));
}

SEASTAR_THREAD_TEST_CASE(test_multipart_upload_sink_failure_1) {
    BOOST_REQUIRE_EXCEPTION(do_test_client_multipart_upload(failure_policy::NEVERENDING_RETRYABLE_FAILURE), storage_io_error, [](const storage_io_error& e) {
        return e.code().value() == EIO && e.what() == "S3 request failed. Code: 1. Reason: We encountered an internal error. Please try again."sv;
    });
}

SEASTAR_THREAD_TEST_CASE(test_multipart_upload_sink_failure_2) {
    BOOST_REQUIRE_EXCEPTION(do_test_client_multipart_upload(failure_policy::NONRETRYABLE_FAILURE), storage_io_error, [](const storage_io_error& e) {
        return e.code().value() == EIO && e.what() == "S3 request failed. Code: 2. Reason: Something went terribly wrong"sv;
    });
}

SEASTAR_THREAD_TEST_CASE(test_multipart_upload_jumbo_sink_success) {
    BOOST_REQUIRE_NO_THROW(do_test_client_multipart_upload(failure_policy::SUCCESS, true));
}

SEASTAR_THREAD_TEST_CASE(test_multipart_upload_jumbo_sink_retryable_success) {
    BOOST_REQUIRE_NO_THROW(do_test_client_multipart_upload(failure_policy::RETRYABLE_FAILURE, true));
}

SEASTAR_THREAD_TEST_CASE(test_multipart_upload_jumbo_sink_failure_1) {
    BOOST_REQUIRE_EXCEPTION(
            do_test_client_multipart_upload(failure_policy::NEVERENDING_RETRYABLE_FAILURE, true), storage_io_error, [](const storage_io_error& e) {
                return e.code().value() == EIO && e.what() == "S3 request failed. Code: 1. Reason: We encountered an internal error. Please try again."sv;
            });
}

SEASTAR_THREAD_TEST_CASE(test_multipart_upload_jumbo_sink_failure_2) {
    BOOST_REQUIRE_EXCEPTION(do_test_client_multipart_upload(failure_policy::NONRETRYABLE_FAILURE, true), storage_io_error, [](const storage_io_error& e) {
        return e.code().value() == EIO && e.what() == "S3 request failed. Code: 2. Reason: Something went terribly wrong"sv;
    });
}

// A DeleteObjects reply that succeeds as a whole can still fail some keys. The middle
// key of three fails according to the policy: a transient failure is retried, any other
// one fails the call and names the key.
void test_client_delete_objects(std::string_view test_name, failure_policy policy) {
    const sstring bucket = "test";
    std::vector<sstring> keys;
    for (int i = 0; i < 3; i++) {
        keys.push_back(fmt::format("{}-{}-{}", test_name, ::getpid(), i));
    }
    register_policy(fmt::format("/{}/{}", bucket, keys[1]), policy);

    auto client = s3::client::make(get_address(), make_mock_config());
    auto client_shutdown = deferred_close(*client);
    client->delete_objects(bucket, keys).get();
}

// A non-retryable failure is reported as is, a retryable one once the retries
// run out, through the same path as any failed request, which adds a prefix
static auto delete_objects_failed_with(std::string_view reason) {
    return [reason] (const std::exception& e) {
        return std::string_view(e.what()).contains("Failed to delete 1 of 3 objects from bucket test: ")
                && std::string_view(e.what()).ends_with(reason);
    };
}

SEASTAR_THREAD_TEST_CASE(test_delete_objects_success) {
    BOOST_REQUIRE_NO_THROW(test_client_delete_objects(seastar_test::get_name(), failure_policy::SUCCESS));
}

SEASTAR_THREAD_TEST_CASE(test_delete_objects_retryable_success) {
    BOOST_REQUIRE_NO_THROW(test_client_delete_objects(seastar_test::get_name(), failure_policy::RETRYABLE_FAILURE));
}

SEASTAR_THREAD_TEST_CASE(test_delete_objects_failure_1) {
    BOOST_REQUIRE_EXCEPTION(test_client_delete_objects(seastar_test::get_name(), failure_policy::NEVERENDING_RETRYABLE_FAILURE),
            std::exception, delete_objects_failed_with("-1 (InternalError: We encountered an internal error. Please try again.)"));
}

SEASTAR_THREAD_TEST_CASE(test_delete_objects_failure_2) {
    BOOST_REQUIRE_EXCEPTION(test_client_delete_objects(seastar_test::get_name(), failure_policy::NONRETRYABLE_FAILURE),
            std::exception, delete_objects_failed_with("-1 (AccessDenied: Access Denied)"));
}

// After a put() fails, its caller cannot tell which data the sink holds (output_stream drops the
// buffers queued behind the failed one), so the sink has to stay failed: a flush that wrote what it
// has would leave a truncated object under the target name. The failed write and the flush after
// it report the error; close() after them succeeds, since cleanup must not throw, but there is no
// object and so no etag. A jumbo sink fails the same way when its piece's upload cannot start.
static void do_test_sink_stays_failed_after_initiate_failure(bool is_jumbo) {
    const sstring name(fmt::format("/test/initiate-failure-{}-{}", is_jumbo ? "jumbo" : "plain", ::getpid()));
    register_policy(is_jumbo ? name + "_0" : name, failure_policy::INITIATE_FAILURE);
    auto cln = s3::client::make(get_address(), make_mock_config());
    auto close_client = deferred_close(*cln);

    auto [sink, etag] = is_jumbo ? cln->make_upload_jumbo_sink_and_get_etag(name) : cln->make_upload_sink_and_get_etag(name);
    auto out = output_stream<char>(std::move(sink));
    // Small writes, so that the failing put() is the one of a buffer the stream filled.
    const std::vector<char> chunk(1000);
    BOOST_REQUIRE_THROW(([&] {
        for (size_t written = 0; written < 6_MiB; written += chunk.size()) {
            out.write(chunk.data(), chunk.size()).get();
        }
    })(), std::exception);
    // The stream puts what the failed write left, which the sink drops, then flushes the sink.
    BOOST_REQUIRE_THROW(out.flush().get(), std::exception);
    out.close().get();
    BOOST_REQUIRE_THROW(etag.get(), std::exception);
}

SEASTAR_THREAD_TEST_CASE(test_upload_sink_stays_failed_after_initiate_failure) {
    do_test_sink_stays_failed_after_initiate_failure(false);
}

SEASTAR_THREAD_TEST_CASE(test_upload_jumbo_sink_stays_failed_after_initiate_failure) {
    do_test_sink_stays_failed_after_initiate_failure(true);
}

// A sink wrapping this one may not close it when its flush fails (encrypted_data_sink does not), so
// the failing flush has to clean up itself: wait for the copy of the earlier piece still running in
// the background and abort the upload, rather than leave them to a close() that never comes.
SEASTAR_THREAD_TEST_CASE(test_upload_jumbo_sink_failed_flush_cleans_up) {
    const sstring name(fmt::format("/test/piece-initiate-failure-{}", ::getpid()));
    register_policy(name + "_1", failure_policy::INITIATE_FAILURE);
    auto cln = s3::client::make(get_address(), make_mock_config());
    auto close_client = deferred_close(*cln);

    {
        // One part per piece: the first part hands piece 0 over to the upload, the second starts piece 1.
        auto sink = cln->make_upload_jumbo_sink(name, s3::object_metadata{}, 1);
        sink.put(temporary_buffer<char>(6_MiB)).get();
        BOOST_REQUIRE_THROW(sink.put(temporary_buffer<char>(6_MiB)).get(), std::exception);
        BOOST_REQUIRE_THROW(sink.flush().get(), std::exception);
        // Dropped without close().
    }
}
