/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "utils/gcp/object_storage.hh"
#include "utils/gcp/gcp_credentials.hh"

#include <list>
#include <ranges>
#include <map>
#include <sstream>
#include <unordered_set>
#include <filesystem>
#include <boost/test/unit_test.hpp>
#include <boost/algorithm/string/split.hpp>
#include <boost/algorithm/string/classification.hpp>

#include <seastar/coroutine/parallel_for_each.hh>
#include <seastar/core/thread.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/file.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/with_timeout.hh>
#include <seastar/core/when_all.hh>
#include <seastar/net/api.hh>
#include <seastar/http/client.hh>
#include <seastar/http/reply.hh>
#include <seastar/http/request.hh>
#include <seastar/util/short_streams.hh>
#include <seastar/util/log.hh>

#include "ent/encryption/symmetric_key.hh"
#include "ent/encryption/encrypted_file_impl.hh"
#include "test/lib/scylla_test_case.hh"
#include "test/lib/log.hh"
#include "test/lib/random_utils.hh"
#include "test/lib/test_utils.hh"
#include "test/lib/tmpdir.hh"
#include "test/lib/gcs_fixture.hh"
#include "db/object_storage_endpoint_param.hh"
#include "sstables/object_storage_client.hh"
#include "test/lib/test_utils.hh"
#include "utils/assert.hh"
#include "utils/UUID_gen.hh"
#include "utils/io-wrappers.hh"
#include "utils/http.hh"
#include "utils/error_injection.hh"
#include "utils/rjson.hh"
#include "utils/exceptions.hh"

#include <seastar/core/metrics_api.hh>
#include <seastar/util/defer.hh>
#include <seastar/testing/test_fixture.hh>

using namespace std::string_view_literals;
using namespace std::chrono_literals;
using namespace utils::gcp;

/*
    Simple test of GCP object storage provider. Uses either real or local, fake, endpoint.

    Note: the above text blobs are service account credentials, including private keys. 
    _Never_ give any real priviledges to these accounts, as we are obviously exposing them here.

    User1 is assumed to have permissions to read/write the bucket
    User2 is assumed to only have permissions to read the bucket, but permission to 
    impersonate User1.

    Note: fake gcp storage does not have any credentials or permissions, so
    for testing with such, leave them unset to skip those tests.

    This test is parameterized with env vars:
    * ENABLE_GCP_STORAGE_TEST - set to non-zero (1/true) to run
    * GCP_STORAGE_ENDPOINT - set to endpoint host. default is https://storage.googleapis.com
    * GCP_STORAGE_PROJECT - project in which to create bucket (if not specified)
    * GCP_STORAGE_USER_1_CREDENTIALS - set to credentials file for user1
    * GCP_STORAGE_USER_2_CREDENTIALS - set to credentials file for user2
    * GCP_STORAGE_BUCKET - set to test bucket
*/

static auto check_gcp_storage_test_enabled() {
    return tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true);
}

static future<> write_object_of_size(data_sink& sink
                                      , size_t dest_size
                                      , std::vector<temporary_buffer<char>>* buffer_store = nullptr
                                      , std::optional<size_t> specific_buffer_size = std::nullopt
                                      , bool can_share = true
                                    ) 
{
    size_t done = 0;
    while (done < dest_size) {
        auto rem = dest_size - done;
        auto len = std::min(rem, specific_buffer_size.value_or(tests::random::get_int(size_t(1), size_t(4*1024*1024))));
        auto rnd = tests::random::get_bytes(len);
        temporary_buffer<char> buf(reinterpret_cast<char*>(rnd.data()), rnd.size());
        if (buffer_store) {
            // maybe don't use share. if sink is encrypted, it will do in-place transforms
            buffer_store->emplace_back(can_share 
                ? buf.share()
                : temporary_buffer<char>(buf.get(), len)
            );
        }
        co_await sink.put(std::move(buf));
        done += len;
    }
}

static future<> create_object_of_size(storage::client& c
                                      , std::string_view bucket
                                      , std::string_view name
                                      , size_t dest_size
                                      , std::vector<temporary_buffer<char>>* buffer_store = nullptr
                                      , std::optional<size_t> specific_buffer_size = std::nullopt
                                    ) 
{
    auto sink = c.create_upload_sink(bucket, name);
    co_await write_object_of_size(sink, dest_size, buffer_store, specific_buffer_size);
    co_await sink.flush();
    co_await sink.close();
}

static future<> compare_stream_data(seastar::input_stream<char>& is1, seastar::input_stream<char>& is2, size_t total) {
    uint64_t read = 0;
    while (!is1.eof()) {
        auto buf = co_await is1.read();
        if (buf.empty()) {
            break;
        }
        auto buf2 = co_await is2.read_exactly(buf.size());
        BOOST_REQUIRE_EQUAL(buf, buf2);
        read += buf.size();
    }

    BOOST_REQUIRE_EQUAL(read, total);
}

static size_t total_size(const std::vector<temporary_buffer<char>>& bufs) {
    auto total = std::accumulate(bufs.begin(), bufs.end(), size_t{}, [](size_t s, auto& buf) {
        return s + buf.size();
    });
    return total;
}

static std::tuple<seastar::input_stream<char>, size_t> stream_from_buffers(std::vector<temporary_buffer<char>>&& bufs) {
    auto total = total_size(bufs);
    auto is = seastar::input_stream<char>(create_memory_source(std::move(bufs)));
    return std::make_tuple(std::move(is), total);
}

static future<> compare_object_data(const local_gcs_wrapper& env, std::string_view object_name, std::vector<temporary_buffer<char>>&& bufs) {
    auto& c = env.client();
    auto source = c.create_download_source(env.bucket, object_name);
    auto is1 = seastar::input_stream<char>(std::move(source));
    auto [is2, total] = stream_from_buffers(std::move(bufs));

    co_await compare_stream_data(is1, is2, total);
}

using namespace std::string_literals;
static constexpr auto prefix = "bork/ninja/"s;

// #28398 include a prefix in all names. 
static std::string make_name() {
    return fmt::format("{}{}", prefix, utils::UUID_gen::get_time_UUID());
}

using fault_counts = std::map<sstring, unsigned>;

// Talk to the control path of the validator sitting in front of the mock, and return
// the faults still armed afterwards. Only reachable when the validator is running -
// see local_gcs_wrapper::validating_uploads().
// See test/pylib/gcs_upload_validator.py for the fault names.
static future<fault_counts> control(const local_gcs_wrapper& env, std::vector<std::pair<sstring, sstring>> params) {
    auto url = utils::http::parse_simple_url(env.endpoint);
    auto cln = seastar::http::client(socket_address(net::inet_address(url.host), url.port));

    fault_counts left;
    std::exception_ptr ex;
    try {
        auto req = seastar::http::request::make("PUT", url.host, "/__inject");
        req._headers["Content-Length"] = "0";
        for (auto& [name, value] : params) {
            req.set_query_param(name, value);
        }
        co_await cln.make_request(std::move(req), [&left](const seastar::http::reply&, seastar::input_stream<char>&& in) -> future<> {
            auto body = std::move(in);
            auto text = co_await util::read_entire_stream_contiguous(body);
            auto counts = rjson::parse(std::string_view(text));
            for (auto it = counts.MemberBegin(); it != counts.MemberEnd(); ++it) {
                left.emplace(sstring(rjson::to_string_view(it->name)), it->value.GetUint());
            }
        }, seastar::http::reply::status_type::ok);
    } catch (...) {
        ex = std::current_exception();
    }
    co_await cln.close();
    if (ex) {
        std::rethrow_exception(ex);
    }
    co_return left;
}

static future<> inject(const local_gcs_wrapper& env, std::string_view fault, unsigned count) {
    co_await control(env, {{sstring(fault), std::to_string(count)}});
}

// What is still armed. A fault the test expected to fire must be back to zero: an
// injection that never took effect otherwise leaves the test green over an upload it
// did not fault at all.
static future<fault_counts> faults_left(const local_gcs_wrapper& env) {
    return control(env, {});
}

// Faults are process-global in the validator and it serves the whole suite, so a test
// that arms more than it consumes has to take the rest back down.
static future<> disarm_faults(const local_gcs_wrapper& env) {
    co_await control(env, {{"reset", "1"}});
}

// The faults are armed over the validator's control path, so there is nothing to
// exercise when uploads are not going through it: GCP_STORAGE_SKIP_UPLOAD_VALIDATOR
// is set, or the test is pointed at a real GCS endpoint.
static bool needs_upload_validator(const local_gcs_wrapper& env) {
    if (env.validating_uploads()) {
        return true;
    }
    BOOST_TEST_MESSAGE("Skipping: uploads are not going through the validator");
    return false;
}

static future<> test_read_write_helper(const local_gcs_wrapper& env, size_t dest_size, std::optional<size_t> specific_buffer_size = std::nullopt) {
    auto& c = env.client();
    auto name = make_name();
    std::vector<temporary_buffer<char>> written;

    // ensure we remove the object
    env.objects_to_delete.emplace_back(name);
    co_await create_object_of_size(c, env.bucket, name, dest_size, &written, specific_buffer_size);
    co_await compare_object_data(env, name, std::move(written));
}

// Sums an object_storage metric across the metrics registered for the GCS backend.
static uint64_t gs_metric(std::string_view name) {
    auto all_metrics = seastar::metrics::impl::get_values();
    const auto& all_metadata = *all_metrics->metadata;
    auto family_name = seastar::sstring(fmt::format("object_storage_{}", name));
    auto family = std::ranges::find_if(all_metadata, [&](const auto& x) { return x.mf.name == family_name; });
    BOOST_REQUIRE(family != all_metadata.end());
    const auto& values = all_metrics->values[std::distance(all_metadata.begin(), family)];
    uint64_t total = 0;
    for (size_t i = 0; i < family->metrics.size(); ++i) {
        const auto& labels = family->metrics[i].labels();
        auto type = labels.find("type");
        BOOST_REQUIRE(type != labels.end());
        if (type->second.value() == "gs") {
            total += values[i].ui();
        }
    }
    return total;
}

BOOST_AUTO_TEST_SUITE(gcs_tests, *seastar::testing::async_fixture<gcs_fixture>())

SEASTAR_FIXTURE_TEST_CASE(test_gcp_storage_create_small_object, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
    co_await test_read_write_helper(*this, 8*4);
}

SEASTAR_FIXTURE_TEST_CASE(test_gcp_storage_create_large_object, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
    co_await test_read_write_helper(*this, 32*1024*1024 + 357 + 1022*67);
}

// make_readable_file() is how the sstable layer opens every component it does
// not stream -- TOC, Statistics, Summary, Filter, Scylla metadata -- and had no
// coverage at all.
SEASTAR_FIXTURE_TEST_CASE(test_gcp_storage_readable_file, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
    auto& c = client();
    auto name = make_name();
    constexpr size_t object_size = 8192;

    objects_to_delete.emplace_back(name);
    co_await create_object_of_size(c, bucket, name, object_size);

    auto f = c.make_readable_file(bucket, name);
    BOOST_REQUIRE_EQUAL(co_await f.size(), object_size);

    auto buf = temporary_buffer<char>::aligned(f.memory_dma_alignment(), 4096);
    BOOST_REQUIRE_EQUAL(co_await f.dma_read(0, buf.get_write(), buf.size()), buf.size());

    // A range running past the end of the object is answered short by design.
    BOOST_REQUIRE_EQUAL(co_await f.dma_read(object_size - 100, buf.get_write(), buf.size()), 100);

    co_await f.close();
}

// The download source is the path Data and Index reads take on a gs cluster:
// object_storage_base::make_source() ignores the file it is handed and always
// builds one of these. Sized to need two ranged GETs, so the short range is not
// the only one the stream has to get through. Only error injection can produce
// one -- fake-gcs answers the range it was asked for.
SEASTAR_FIXTURE_TEST_CASE(test_gcp_storage_download_source_short_range, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    testlog.debug("Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).\n");
    co_return;
#endif
    auto& c = client();
    auto name = make_name();
    std::vector<temporary_buffer<char>> written;
    constexpr size_t object_size = 8*1024*1024 + 1024;

    objects_to_delete.emplace_back(name);
    co_await create_object_of_size(c, bucket, name, object_size, &written);

    testlog.info("Every byte arrives when the ranges are answered whole");
    co_await compare_object_data(*this, name, std::move(written));

    testlog.info("A range answered short fails the read rather than ending the stream");
    utils::get_local_injector().enable("gcp_source_short_range");
    auto disable = seastar::defer([] () noexcept {
        utils::get_local_injector().disable("gcp_source_short_range");
    });
    try {
        auto is = seastar::input_stream<char>(c.create_download_source(bucket, name));
        while (!(co_await is.read()).empty()) {
        }
        BOOST_ERROR("a short range should not have produced a complete stream");
    } catch (const storage_io_error& e) {
        // Check which error it is - a bare type check would also pass for a
        // missing bucket or a refused credential.
        BOOST_REQUIRE_EQUAL(e.code().value(), EIO);
        BOOST_REQUIRE(std::string(e.what()).contains("bytes asked for at offset"));
    }
}

// A reply carrying the whole object has to be refused before its body is read,
// so the check has to be tested through what it prevents rather than through the
// count that follows it. The object is one byte-range chunk plus a little, so the
// first GET names a strict sub-range.
SEASTAR_FIXTURE_TEST_CASE(test_gcp_storage_download_source_whole_object_reply, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    testlog.debug("Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).\n");
    co_return;
#endif
    auto& c = client();
    auto name = make_name();
    constexpr size_t object_size = 8*1024*1024 + 1024;

    objects_to_delete.emplace_back(name);
    co_await create_object_of_size(c, bucket, name, object_size);

    utils::get_local_injector().enable("gcp_source_whole_object_reply");
    auto disable = seastar::defer([] () noexcept {
        utils::get_local_injector().disable("gcp_source_whole_object_reply");
    });
    try {
        auto is = seastar::input_stream<char>(c.create_download_source(bucket, name));
        while (!(co_await is.read()).empty()) {
        }
        BOOST_ERROR("a whole-object reply to a sub-range should not have produced a complete stream");
    } catch (const storage_io_error& e) {
        // Check which error it is - a bare type check would also pass for a
        // missing bucket or a refused credential, and would not distinguish this
        // from the length check that runs after the body has been read.
        BOOST_REQUIRE_EQUAL(e.code().value(), EIO);
        BOOST_REQUIRE(std::string(e.what()).contains("answered the whole object"));
    }
}

// create_ranged_download_source() reads exactly the requested range, and
// checks the reply: a reply which carries the whole object rather than the
// range, or which is shorter than the range, fails the read, rather than
// returning the wrong bytes or ending the data early. Only error injection can
// produce such replies -- fake-gcs answers the range it was asked for.
SEASTAR_FIXTURE_TEST_CASE(test_gcp_storage_ranged_download_source, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
    auto& c = client();
    auto name = make_name();
    std::vector<temporary_buffer<char>> written;
    constexpr size_t object_size = 8*1024*1024 + 1024;

    objects_to_delete.emplace_back(name);
    co_await create_object_of_size(c, bucket, name, object_size, &written);
    std::string content;
    for (auto& buf : written) {
        content.append(buf.get(), buf.size());
    }
    auto read_range = [&] (uint64_t offset, uint64_t length) -> future<std::string> {
        auto is = seastar::input_stream<char>(c.create_ranged_download_source(bucket, name, offset, length));
        std::string result;
        std::exception_ptr ex;
        try {
            while (auto buf = co_await is.read()) {
                result.append(buf.get(), buf.size());
            }
        } catch (...) {
            ex = std::current_exception();
        }
        // A source must be closed even after it failed, to wait for its request.
        co_await is.close();
        if (ex) {
            std::rethrow_exception(ex);
        }
        co_return result;
    };

    testlog.info("A range is read exactly");
    BOOST_REQUIRE(co_await read_range(1000, object_size - 2000) == content.substr(1000, object_size - 2000));
    BOOST_REQUIRE(co_await read_range(0, 5000) == content.substr(0, 5000));
    BOOST_REQUIRE(co_await read_range(5000, 0) == "");

#ifdef SCYLLA_ENABLE_ERROR_INJECTION
    for (auto [injection, error] : {std::pair{"gcp_source_whole_object_reply", "answered the whole object"},
                                    std::pair{"gcp_source_short_range", "answered fewer bytes"}}) {
        testlog.info("A read fails with injection {}", injection);
        utils::get_local_injector().enable(injection);
        auto disable = seastar::defer([injection] () noexcept {
            utils::get_local_injector().disable(injection);
        });
        try {
            co_await read_range(1000, 5000);
            BOOST_ERROR(fmt::format("the read should have failed with injection {}", injection));
        } catch (const storage_io_error& e) {
            // Check which error it is - a bare type check would also pass for
            // a missing bucket or a refused credential.
            BOOST_REQUIRE_EQUAL(e.code().value(), EIO);
            BOOST_REQUIRE(std::string(e.what()).contains(error));
        }
    }
#endif
}

// A proxy between a GCS client and the GCS server, which cuts the reply on its
// first connection after its first cut_after bytes. Unless it holds the rest,
// it closes the connection then, as a connection which broke in the middle of
// a reply would end; if it holds the rest, it waits for reset(), which resets
// the connection. It passes everything else on as it is.
class reply_cutting_proxy {
    server_socket _listener;
    socket_address _server;
    size_t _cut_after;
    bool _hold;
    unsigned _connections = 0;
    bool _cut = false;
    std::list<connected_socket> _sockets;
    // The first connection's socket to the client, and its pipes.
    std::list<connected_socket>::iterator _first_client;
    future<> _first_pipes = make_ready_future<>();
    // Releases the pipe which holds the rest of the first reply.
    promise<> _release;
    bool _released = false;
    future<> _accepting;

    future<> pipe(connected_socket& from, connected_socket& to, std::optional<size_t> limit) {
        auto in = from.input();
        auto out = to.output();
        try {
            size_t forwarded = 0;
            while (true) {
                auto buf = co_await in.read();
                if (buf.empty()) {
                    break;
                }
                if (limit && forwarded + buf.size() >= *limit) {
                    buf.trim(*limit - forwarded);
                    co_await out.write(std::move(buf));
                    co_await out.flush();
                    _cut = true;
                    if (_hold) {
                        co_await _release.get_future();
                        // Not closing the output stream, which would end the
                        // reply before reset() resets the connection.
                        co_await in.close();
                        co_return;
                    }
                    break;
                }
                forwarded += buf.size();
                co_await out.write(std::move(buf));
                co_await out.flush();
            }
        } catch (...) {
            testlog.debug("Proxy connection failed: {}", std::current_exception());
        }
        // Closing the output stream flushes it, and shuts down the socket's
        // sending side, so the other side reads the end of the stream.
        try {
            co_await out.close();
        } catch (...) {
        }
        co_await in.close();
    }

    future<> accept() {
        std::vector<future<>> pipes;
        while (true) {
            accept_result client;
            try {
                client = co_await _listener.accept();
            } catch (...) {
                // stop() aborted accept().
                break;
            }
            auto c = _sockets.emplace(_sockets.end(), std::move(client.connection));
            connected_socket server;
            try {
                server = co_await seastar::connect(_server);
            } catch (...) {
                // Close the client's connection, so it doesn't wait forever
                // for a reply, and go on accepting.
                testlog.debug("Proxy failed to connect to the server: {}", std::current_exception());
                c->shutdown_input();
                c->shutdown_output();
                continue;
            }
            auto& s = _sockets.emplace_back(std::move(server));
            if (_connections++ == 0) {
                _first_client = c;
                _first_pipes = when_all(pipe(*c, s, std::nullopt), pipe(s, *c, _cut_after)).discard_result();
            } else {
                pipes.push_back(pipe(*c, s, std::nullopt));
                pipes.push_back(pipe(s, *c, std::nullopt));
            }
        }
        co_await when_all(pipes.begin(), pipes.end());
    }

    void release() {
        if (!std::exchange(_released, true)) {
            _release.set_value();
        }
    }

public:
    reply_cutting_proxy(net::inet_address address, socket_address server, size_t cut_after, bool hold)
        // By default, the connections would be distributed between the shards,
        // but the proxy accepts them only on this one.
        : _listener(seastar::listen(socket_address(address, 0), listen_options{
                .lba = server_socket::load_balancing_algorithm::fixed,
                .fixed_cpu = this_shard_id()}))
        , _server(server)
        , _cut_after(cut_after)
        , _hold(hold)
        , _accepting(accept())
    {}

    uint16_t port() const {
        return _listener.local_address().port();
    }
    unsigned connections() const {
        return _connections;
    }
    bool cut() const {
        return _cut;
    }

    // Resets the first connection, whose reply the proxy holds: the client
    // reads an error, rather than the end of the reply.
    future<> reset() {
        // With a zero linger time, closing the socket resets the connection.
        struct linger l = {.l_onoff = 1, .l_linger = 0};
        _first_client->set_sockopt(SOL_SOCKET, SO_LINGER, &l, sizeof(l));
        // Ends the pipe from the client - shutting down the receiving side
        // sends nothing to the client.
        _first_client->shutdown_input();
        release();
        co_await std::exchange(_first_pipes, make_ready_future<>());
        _sockets.erase(_first_client);
    }

    future<> stop() noexcept {
        _listener.abort_accept();
        for (auto& s : _sockets) {
            s.shutdown_input();
            s.shutdown_output();
        }
        release();
        co_await std::move(_first_pipes);
        co_await std::move(_accepting);
    }
};

// Whether the tests can reach the GCS server through a reply_cutting_proxy,
// which doesn't speak HTTPS, which GCS needs.
static bool proxy_can_reach(const local_gcs_wrapper& gcs) {
    if (gcs.endpoint.starts_with("https:")) {
        testlog.info("Skipping the test, which runs only with a local GCS server");
        return false;
    }
    return true;
}

// Creates an object of 1 MiB for a test, and returns its name and content.
static future<std::pair<std::string, std::string>> create_test_object(const local_gcs_wrapper& gcs) {
    auto name = make_name();
    std::vector<temporary_buffer<char>> written;
    gcs.objects_to_delete.emplace_back(name);
    co_await create_object_of_size(gcs.client(), gcs.bucket, name, 1024*1024, &written);
    std::string content;
    for (auto& buf : written) {
        content.append(buf.get(), buf.size());
    }
    co_return std::pair(std::move(name), std::move(content));
}

// Runs func with a client which reaches the GCS server through a
// reply_cutting_proxy.
static future<> with_proxy(const local_gcs_wrapper& gcs, size_t cut_after, bool hold,
        std::function<future<>(storage::client&, reply_cutting_proxy&)> func) {
    auto server = utils::http::parse_simple_url(gcs.endpoint);
    auto server_address = net::inet_address(server.host);
    // A client registers metrics labeled with its server's address, so the
    // proxy's must differ from the server's, whose client the fixture has.
    auto proxy_address = net::inet_address(server_address == net::inet_address("127.0.0.1") ? "127.0.0.2" : "127.0.0.1");
    reply_cutting_proxy proxy(proxy_address, socket_address(server_address, server.port), cut_after, hold);
    std::exception_ptr ex;
    try {
        storage::client c(fmt::format("http://{}:{}", proxy_address, proxy.port()), std::nullopt);
        try {
            co_await func(c, proxy);
        } catch (...) {
            ex = std::current_exception();
        }
        co_await c.close();
    } catch (...) {
        ex = std::current_exception();
    }
    co_await proxy.stop();
    if (ex) {
        std::rethrow_exception(ex);
    }
}

// Reads a range of an object through a proxy which cuts the first reply after
// its first cut_after bytes, and checks that the source reads the whole range
// anyway, with one more request, and closes.
static future<> test_ranged_download_source_reply_cut(const local_gcs_wrapper& gcs, size_t cut_after) {
    auto [name, content] = co_await create_test_object(gcs);
    co_await with_proxy(gcs, cut_after, false, [&] (storage::client& c, reply_cutting_proxy& proxy) -> future<> {
        auto is = input_stream<char>(c.create_ranged_download_source(gcs.bucket, name, 1000, content.size() - 2000));
        std::string result;
        while (auto buf = co_await is.read()) {
            result.append(buf.get(), buf.size());
        }
        co_await is.close();
        // Check that the first reply was cut short, and that the source read
        // the whole range anyway.
        BOOST_REQUIRE(proxy.cut());
        BOOST_REQUIRE(result == content.substr(1000, content.size() - 2000));
        // Check that only one request followed the first one.
        BOOST_REQUIRE_EQUAL(proxy.connections(), 2);
    });
}

// When the body of the reply ends in the middle, the source sends a new
// request for the rest of the range.
SEASTAR_FIXTURE_TEST_CASE(test_gcp_storage_ranged_download_source_reply_cut_short, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
    if (proxy_can_reach(*this)) {
        co_await test_ranged_download_source_reply_cut(*this, 512*1024);
    }
}

// When a request fails before its reply arrives - here, its connection closes
// before the reply begins - the source sends it again, as the transport
// doesn't retry its requests.
SEASTAR_FIXTURE_TEST_CASE(test_gcp_storage_ranged_download_source_reply_cut_before_reply, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
    if (proxy_can_reach(*this)) {
        co_await test_ranged_download_source_reply_cut(*this, 0);
    }
}

// When the source is closed before it read its whole range, the transport
// reads the rest of a short reply, to keep using its connection. If the
// connection breaks then, the transport mustn't send the request again: that
// would run its reply handler again, after the handler handed the reply's body
// out - and the handler would use the empty optional through which it hands
// the body out.
SEASTAR_FIXTURE_TEST_CASE(test_gcp_storage_ranged_download_source_reset_after_close, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
    if (!proxy_can_reach(*this)) {
        co_return;
    }
    auto [name, content] = co_await create_test_object(*this);
    // The proxy passes on the reply's headers, and the beginning of its body,
    // and holds the rest - which is short enough for the transport to read
    // after the source is closed, rather than to close the connection.
    co_await with_proxy(*this, 16*1024, true, [&] (storage::client& c, reply_cutting_proxy& proxy) -> future<> {
        auto is = input_stream<char>(c.create_ranged_download_source(bucket, name, 1000, 64*1024));
        auto buf = co_await is.read();
        BOOST_REQUIRE(!buf.empty());
        auto closed = is.close();
        co_await proxy.reset();
        // Check that closing the source finishes. with_timeout() doesn't stop
        // the close, and a stuck request would keep using the source and the
        // client - so if the close hangs, the test can't destroy them, nor
        // close the client, to fail normally: it aborts.
        try {
            co_await with_timeout(lowres_clock::now() + 60s, std::move(closed));
        } catch (const timed_out_error&) {
            testlog.error("Closing the ranged download source didn't finish in 60 seconds");
            abort();
        }
        // Check that the transport didn't send the request again.
        BOOST_REQUIRE_EQUAL(proxy.connections(), 1);
    });
}

// A reply that carried the whole object instead of the range delivers the right
// number of bytes from offset zero, so no byte count can tell it apart. Only
// error injection can produce one -- fake-gcs answers the range it was asked for.
SEASTAR_FIXTURE_TEST_CASE(test_gcp_storage_readable_file_whole_object_reply, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    testlog.debug("Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).\n");
    co_return;
#endif
    auto& c = client();
    auto name = make_name();
    constexpr size_t object_size = 8192;

    objects_to_delete.emplace_back(name);
    co_await create_object_of_size(c, bucket, name, object_size);

    auto f = c.make_readable_file(bucket, name);
    auto buf = temporary_buffer<char>::aligned(f.memory_dma_alignment(), 4096);

    testlog.info("A whole-object reply to a strict sub-range must fail");
    utils::get_local_injector().enable("gcp_client_whole_object_reply");
    auto disable_whole = seastar::defer([] () noexcept {
        utils::get_local_injector().disable("gcp_client_whole_object_reply");
    });
    try {
        co_await f.dma_read(0, buf.get_write(), buf.size());
        BOOST_ERROR("a whole-object reply to a sub-range should not have produced a successful read");
    } catch (const storage_io_error& e) {
        // Check which error it is - a bare type check would also pass for a
        // missing bucket or a refused credential.
        BOOST_REQUIRE_EQUAL(e.code().value(), EIO);
        BOOST_REQUIRE(std::string(e.what()).contains("answered the whole object"));
    }

    // The same reply to a request that already covers the whole object carries
    // exactly the bytes that were asked for, so it has to keep working.
    testlog.info("A whole-object reply to a whole-object request must succeed");
    auto whole = temporary_buffer<char>::aligned(f.memory_dma_alignment(), object_size);
    BOOST_REQUIRE_EQUAL(co_await f.dma_read(0, whole.get_write(), whole.size()), object_size);

    co_await f.close();
}

// SCYLLADB-3889: a zero-length object must finalize the resumable upload with
// "bytes */0". Emitting "bytes 0-0/0" claims a byte that cannot exist in a
// zero-byte object and real GCS rejects it with 400. Zero-length objects are
// not exotic here -- every object-storage sstable starts by writing an empty
// refs/nodes/<host_id>/<gen> marker, so this breaks every memtable flush.
SEASTAR_FIXTURE_TEST_CASE(test_gcp_storage_create_empty_object, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
    co_await test_read_write_helper(*this, 0);
}

// SCYLLADB-3889: same malformed range, reached from the other direction. The
// sink only uploads whole multiples of 256k while the stream is open, so an
// object whose size is an exact multiple of the chunk size leaves nothing
// buffered at close() and finalizes with a zero-length chunk at a non-zero
// offset ("bytes N-N/N").
SEASTAR_FIXTURE_TEST_CASE(test_gcp_storage_create_chunk_aligned_object, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
    co_await test_read_write_helper(*this, 8*1024*1024, 256*1024);
}

SEASTAR_FIXTURE_TEST_CASE(test_gcp_storage_create_small_object_64kbuf, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
    co_await test_read_write_helper(*this, 618480, 64*1024);
}

SEASTAR_FIXTURE_TEST_CASE(test_gcp_storage_create_large_object_64kbuf, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
    co_await test_read_write_helper(*this, 32*1024*1024 + 357 + 1022*67, 64*1024);
}

// A 308 with no Range header does not describe the chunk, so the client asks the session
// where it stands; here it holds nothing, and the chunk goes again. Treating the reply as
// an acknowledgement instead skips those bytes and the object ends up short of what was
// written.
//
// https://scylladb.atlassian.net/browse/SCYLLADB-4027
SEASTAR_FIXTURE_TEST_CASE(test_gcp_storage_resend_unacknowledged_chunk, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
    // Big enough that the flush in create_object_of_size() writes a whole 256k chunk
    // and leaves a tail for the final one - only a non-final chunk can be answered
    // with a 308.
    constexpr size_t dest_size = 300*1024;

    if (!needs_upload_validator(*this)) {
        co_return;
    }

    co_await inject(*this, "unacknowledged_chunks", 1);

    auto name = make_name();
    objects_to_delete.emplace_back(name);

    std::vector<temporary_buffer<char>> written;
    co_await create_object_of_size(client(), bucket, name, dest_size, &written);
    co_await compare_object_data(*this, name, std::move(written));

    // without this the upload simply succeeds and the comparison passes, so the test
    // would report nothing whether the 308 was ever answered or not
    auto left = co_await faults_left(*this);
    BOOST_REQUIRE_EQUAL(left["unacknowledged_chunks"], 0u);
}

// Cancelling a failed upload is best effort, and its reply - 499 when it works, an
// error when it does not - must never take the place of the reason the upload failed.
//
// https://scylladb.atlassian.net/browse/SCYLLADB-4027
SEASTAR_FIXTURE_TEST_CASE(test_gcp_storage_failed_upload_error_survives_cancel, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
    if (!needs_upload_validator(*this)) {
        co_return;
    }

    auto name = make_name();
    objects_to_delete.emplace_back(name);

    co_await inject(*this, "failed_chunks", 1);
    // more cancel failures than the sink can issue, so none of them is the last word
    co_await inject(*this, "failed_cancels", 8);

    std::string what;
    try {
        co_await create_object_of_size(client(), bucket, name, 300*1024);
        BOOST_FAIL("upload of a rejected chunk should have thrown");
    } catch (const storage_io_error& e) {
        what = e.what();
    }

    auto left = co_await faults_left(*this);
    co_await disarm_faults(*this);

    BOOST_TEST_MESSAGE(fmt::format("upload failed with: {}", what));
    // the chunk's own 400, not 403 from the cancel and not 499 from a cancel that worked
    BOOST_REQUIRE(what.contains("400"));
    BOOST_REQUIRE(!what.contains("403"));
    BOOST_REQUIRE(!what.contains("499"));
    BOOST_REQUIRE_EQUAL(left["failed_chunks"], 0u);
}

// The other half of the same rule: 499 is how GCS reports a cancel that worked, so the
// cancel must be treated as done rather than failed. Only the validator can produce it -
// fake-gcs-server answers the DELETE with a 2xx.
//
// The caller cannot see the difference: close() swallows whatever the cancel raises, so
// the chunk's 400 comes out either way. What does change is the log - a recognized 499
// reaches "Upload ... removed", an unrecognized one throws and is reported as a cancel
// that failed - so that is what this asserts. Verified to fail with the 499 handling
// reverted: the debug line is absent and the warning is present.
//
// https://scylladb.atlassian.net/browse/SCYLLADB-4027
SEASTAR_FIXTURE_TEST_CASE(test_gcp_storage_cancelled_upload_is_not_an_error, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
    if (!needs_upload_validator(*this)) {
        co_return;
    }

    auto name = make_name();
    objects_to_delete.emplace_back(name);

    co_await inject(*this, "failed_chunks", 1);
    co_await inject(*this, "cancelled_uploads", 1);

    // The line this test reads is a debug one; the level comes from custom_args in
    // test/boost/test_config.yaml.
    std::ostringstream captured;
    seastar::logger::set_ostream(captured);
    // The logger keeps a raw pointer to the stream, and it is process-wide. Put it
    // back before `captured` dies, whatever happens in between, or every later test
    // in this binary logs into a destroyed object.
    auto restore_ostream = defer([] () noexcept {
        seastar::logger::set_ostream(std::cerr);
    });

    std::string what;
    try {
        co_await create_object_of_size(client(), bucket, name, 300*1024);
    } catch (const storage_io_error& e) {
        what = e.what();
    }

    auto log = captured.str();
    auto left = co_await faults_left(*this);
    co_await disarm_faults(*this);

    BOOST_TEST_MESSAGE(fmt::format("upload failed with: {}", what));
    BOOST_REQUIRE(!what.empty());
    // the chunk's own 400 still reaches the caller, not the 499 from the cancel
    BOOST_REQUIRE(what.contains("400"));
    BOOST_REQUIRE(!what.contains("499"));
    // the cancel was accepted...
    BOOST_REQUIRE(log.contains(fmt::format("Upload of {}:{} removed", bucket, name)));
    // ...and never reported as one that failed
    BOOST_REQUIRE(!log.contains("Could not cancel upload"));
    BOOST_REQUIRE_EQUAL(left["failed_chunks"], 0u);
    BOOST_REQUIRE_EQUAL(left["cancelled_uploads"], 0u);
}

// A server that keeps reporting no progress must fail the upload rather than spin. The
// bound covers the whole retry loop, so it also catches the partial-progress path, where
// a non-final chunk rounded down to a 256k boundary can advance by nothing.
//
// https://scylladb.atlassian.net/browse/SCYLLADB-4027
SEASTAR_FIXTURE_TEST_CASE(test_gcp_storage_stalled_upload_gives_up, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
    if (!needs_upload_validator(*this)) {
        co_return;
    }

    auto name = make_name();
    objects_to_delete.emplace_back(name);

    // more than the loop will attempt, so it is the bound that ends the upload
    co_await inject(*this, "unacknowledged_chunks", 12);

    std::string what;
    try {
        co_await create_object_of_size(client(), bucket, name, 300*1024);
    } catch (const storage::failed_upload_error& e) {
        what = e.what();
    }

    co_await disarm_faults(*this);

    BOOST_TEST_MESSAGE(fmt::format("upload failed with: {}", what));
    BOOST_REQUIRE(what.contains("made no progress at offset 0"));
}

// A session reporting fewer bytes than the chunk already sent has lost data the sink no
// longer holds - maybe_do_upload() released those buffers - so no amount of resending can
// make the upload contiguous again. Fail at once, naming both numbers.
//
// https://scylladb.atlassian.net/browse/SCYLLADB-4027
SEASTAR_FIXTURE_TEST_CASE(test_gcp_storage_upload_fails_when_session_falls_behind, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
    if (!needs_upload_validator(*this)) {
        co_return;
    }

    auto name = make_name();
    objects_to_delete.emplace_back(name);

    // Uploads are serialized, and a chunk goes out once 8M has accumulated, so a 9M
    // object sends one at 0 and one at 8M. Drop the second and answer the query that
    // follows with a session that is behind it.
    constexpr size_t second_chunk = 8*1024*1024;
    co_await control(*this, {{"unacknowledged_at", std::to_string(second_chunk)}});
    co_await control(*this, {{"status_answers", std::to_string(second_chunk / 2)}});

    std::string what;
    try {
        co_await create_object_of_size(client(), bucket, name, 9*1024*1024, nullptr, 256*1024);
    } catch (const storage::failed_upload_error& e) {
        what = e.what();
    }

    auto left = co_await faults_left(*this);
    co_await disarm_faults(*this);

    BOOST_TEST_MESSAGE(fmt::format("upload failed with: {}", what));
    BOOST_REQUIRE(what.contains(fmt::format("session holds {} bytes", second_chunk / 2)));
    BOOST_REQUIRE(what.contains(fmt::format("behind the chunk at offset {}", second_chunk)));
    // both the drop and the scripted answer were used
    BOOST_REQUIRE_EQUAL(left["unacknowledged_at"], 0u);
    BOOST_REQUIRE_EQUAL(left["status_answers"], 0u);
}

SEASTAR_FIXTURE_TEST_CASE(test_gcp_storage_list_objects, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
    auto& env = *this;
    auto& c = env.client();
    std::unordered_map<std::string, uint64_t> names;
    for (size_t i = 0; i < 50; ++i) {
        auto name = make_name();
        auto size = tests::random::get_int(size_t(1), size_t(2*1024*1024));
        env.objects_to_delete.emplace_back(name);
        co_await create_object_of_size(c, env.bucket, name, size);
        names.emplace(name, size);
    }


    for (size_t page_size = 4;; page_size *= 2) {
        utils::gcp::storage::bucket_paging paging{page_size};
        size_t n_found = 0;

        for (;;) {
            auto infos = co_await c.list_objects(env.bucket, "", paging);

            for (auto& info : infos) {
                auto i = names.find(info.name);
                if (i != names.end()) {
                    BOOST_REQUIRE_EQUAL(info.size, i->second);
                    ++n_found;
                }
            }
            if (infos.empty()) {
                break;
            }
        }

        BOOST_REQUIRE_EQUAL(n_found, names.size());

        if (page_size >= names.size()) {
            break;
        }
    }
}

SEASTAR_FIXTURE_TEST_CASE(test_gcp_storage_delete_object, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
    auto& env = *this;
    auto& c = env.client();
    auto name = make_name();
    env.objects_to_delete.emplace_back(name);
    co_await create_object_of_size(c, env.bucket, name, 128);
    {
        // validate object was created.
        auto infos = co_await c.list_objects(env.bucket, name);
        BOOST_REQUIRE(std::find_if(infos.begin(), infos.end(), [&](auto& info) {
            return info.name == name;
        }) != infos.end());
    }

    co_await c.delete_object(env.bucket, name);

    auto infos = co_await c.list_objects(env.bucket, name);
    BOOST_REQUIRE(infos.empty());
}

SEASTAR_FIXTURE_TEST_CASE(test_gcp_storage_skip_read, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
    auto& env = *this;
    auto& c = env.client();
    auto name = make_name();
    std::vector<temporary_buffer<char>> bufs;
    constexpr size_t file_size = 12*1024*1024 + 384*7 + 31;

    co_await create_object_of_size(c, env.bucket, name, 12*1024*1024, &bufs);
    for (size_t i = 0; i < 20; ++i) {
        auto source = c.create_download_source(env.bucket, name);
        auto copy = bufs | std::views::transform([](auto& buf) { return buf.share(); });
        auto is1 = seastar::input_stream<char>(std::move(source));
        auto is2 = seastar::input_stream<char>(create_memory_source(std::vector<temporary_buffer<char>>(copy.begin(), copy.end())));

        std::exception_ptr p;
        try {

            size_t pos = 0; 
            while (pos < file_size) {
                auto rem = file_size - pos;
                auto skip = tests::random::get_int(std::min(rem, size_t(100)), rem);
                auto read = std::min(rem - skip, size_t(tests::random::get_int(31, 2048)));

                // Both streams may throw "premature end of stream" when
                // skipping past EOF. Verify they agree and exit the loop.
                auto is_premature_eof = [] (seastar::future<>&& f) {
                    try {
                        f.get();
                        return false;
                    } catch (const std::runtime_error& e) {
                        if (std::string_view(e.what()).find("premature end of stream") != std::string_view::npos) {
                            return true;
                        }
                        throw;
                    }
                };
                bool is1_eof = co_await is1.skip(skip).then_wrapped(is_premature_eof);
                bool is2_eof = co_await is2.skip(skip).then_wrapped(is_premature_eof);
                BOOST_REQUIRE_EQUAL(is1_eof, is2_eof);
                if (is1_eof) {
                    break;
                }

                auto b1 = co_await is1.read_exactly(read);
                auto b2 = co_await is2.read_exactly(read);

                BOOST_REQUIRE_EQUAL(b1.size(), b2.size());
                if (b1 != b2) {
                    BOOST_TEST_MESSAGE(fmt::format("diff at {} ({} bytes)", pos + skip, read));
                    auto i = std::mismatch(b1.begin(), b1.end(), b2.begin());
                    BOOST_TEST_MESSAGE(fmt::format("offset {}", std::distance(b1.begin(), i.first)));
                }
                BOOST_REQUIRE_EQUAL(b1, b2);
                pos += (skip + read);
            }
        } catch (...) {
            p = std::current_exception();
        }
        co_await is1.close();
        co_await is2.close();
        if (p) {
            std::rethrow_exception(p);
        }
    }
}

SEASTAR_FIXTURE_TEST_CASE(test_merge_objects, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
    auto& env = *this;
    auto& c = env.client();
    std::vector<temporary_buffer<char>> bufs;
    std::vector<std::string> names;

    size_t total = 0; 
    for (size_t i = 0; i < 32; ++i) {
        auto name = make_name();
        auto size = tests::random::get_int(size_t(1), size_t(2*1024*1024));
        env.objects_to_delete.emplace_back(name);
        co_await create_object_of_size(c, env.bucket, name, size, &bufs);
        names.emplace_back(name);
        total += size;
    }

    auto name = make_name();
    env.objects_to_delete.emplace_back(name);

    auto info = co_await c.merge_objects(env.bucket, name, names);

    BOOST_REQUIRE_EQUAL(info.name, name);
    BOOST_REQUIRE_EQUAL(info.size, total);

    co_await compare_object_data(env, name, std::move(bufs));
}


SEASTAR_FIXTURE_TEST_CASE(test_gcp_storage_read_large_object_iov, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
    auto& c = client();
    auto name = make_name();
    std::vector<temporary_buffer<char>> written;

    auto dest_size = 32*1024*1024 + 357 + 1022*67;

    // ensure we remove the object
    objects_to_delete.emplace_back(name);
    co_await create_object_of_size(c, bucket, name, dest_size, &written);
    auto source = c.create_download_source(bucket, name);
    auto f = create_file_for_seekable_source(std::move(source));
    auto [is2, total] = stream_from_buffers(std::move(std::move(written)));
    std::vector<temporary_buffer<char>> bufs;
    std::vector<iovec> vecs;
    // Large and unaligned iovs exercise the inner get_at loop and the position advance
    // across iovs with few requests.
    constexpr size_t iov_sizes[] = { 8192, 357, 1024*1024 + 5, 8*1024*1024, 9*1024*1024 + 13 };
    for (size_t i = 0, k = 0; i < total; ++k) {
        auto n = std::min(total - i, iov_sizes[k % std::ranges::size(iov_sizes)]);
        bufs.emplace_back(n);
        vecs.emplace_back(iovec{ .iov_base = bufs.back().get_write(), .iov_len = n });
        i += n;
    }
    auto read = co_await f.dma_read(0, std::move(vecs));
    BOOST_REQUIRE_EQUAL(read, total);
    auto [is1, total2] = stream_from_buffers(std::move(std::move(bufs)));
    BOOST_REQUIRE_EQUAL(total, total2);
    co_await compare_stream_data(is1, is2, total);

}

// A download source keeps its position across calls, whatever else is happening on
// the shard. hold_state gave the state back only when std::uncaught_exceptions()
// was zero, and that count is per OS thread: a seastar::thread that blocks while
// unwinding - a compaction stopped for tablet cleanup, closing its writer in
// ~mc::writer - makes it non-zero for every task on the shard. A get() that
// succeeded in that window dropped the position, and the next one started the
// object again from zero.
//
// https://scylladb.atlassian.net/browse/SCYLLADB-5259
SEASTAR_FIXTURE_TEST_CASE(test_gcp_storage_download_source_keeps_position_while_unwinding, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
    auto& c = client();
    auto name = make_name();
    std::vector<temporary_buffer<char>> written;
    // Each get(read_size) is its own ranged GET, so a few of them cover the object.
    constexpr size_t object_size = 4096;
    constexpr size_t read_size = 1024;

    objects_to_delete.emplace_back(name);
    co_await create_object_of_size(c, bucket, name, object_size, &written);
    auto [expected, total] = stream_from_buffers(std::move(written));
    auto src = c.create_download_source(bucket, name);

    co_await seastar::async([&] {
        // A reply can come back in several buffers, so each check compares whatever
        // get() returned against the same length of the reference stream.
        auto check_next = [&] (temporary_buffer<char> buf) {
            BOOST_REQUIRE(!buf.empty());
            BOOST_REQUIRE_EQUAL(buf, expected.read_exactly(buf.size()).get());
        };

        check_next(src.get(read_size).get());

        // Blocks in a destructor while the exception unwinds past it, as
        // ~mc::writer does, so this get() runs with std::uncaught_exceptions() == 1.
        struct get_while_unwinding {
            seekable_data_source& src;
            size_t limit;
            temporary_buffer<char>& out;
            ~get_while_unwinding() {
                out = src.get(limit).get();
            }
        };
        temporary_buffer<char> unwinding_read;
        try {
            get_while_unwinding g{src, read_size, unwinding_read};
            throw std::runtime_error("unwinding");
        } catch (const std::runtime_error&) {
        }
        check_next(std::move(unwinding_read));

        // The next read continues from there, not from the start of the object.
        check_next(src.get(read_size).get());
    });

    co_await src.close();
    co_await expected.close();
}

SEASTAR_FIXTURE_TEST_CASE(test_gcp_storage_read_in_parallel, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
    auto& c = client();
    auto name = make_name();
    std::vector<temporary_buffer<char>> written;

    // just a random number reasonably large size that is not a
    // even sector size or anything. 32mb + change
    auto dest_size = 32*1024*1024 + 357 + 1022*67 + 23324;

    // ensure we remove the object
    objects_to_delete.emplace_back(name);
    co_await create_object_of_size(c, bucket, name, dest_size, &written);
    auto source = c.create_download_source(bucket, name);
    auto f = create_file_for_seekable_source(std::move(source));
    auto total = total_size(written);

    utils::get_local_injector().enable("gcp_storage_stall_requests", true);
    auto def = defer([]() noexcept {
        utils::get_local_injector().disable("gcp_storage_stall_requests");
    });

    auto read_file = [&]() -> future<std::tuple<seastar::input_stream<char>, size_t>> {
        std::vector<temporary_buffer<char>> bufs;
        for (size_t i = 0; i < total; ) {
            auto n = std::min(total - i, size_t(64*1024));
            auto buf = co_await f.dma_read_bulk<char>(i, n);
            i += buf.size();
            bufs.emplace_back(std::move(buf));
        }
        co_return stream_from_buffers(std::move(std::move(bufs)));
    };

    auto fut = read_file();
    BOOST_REQUIRE(!fut.available());
    auto [is1, t1] = co_await read_file();
    auto [is2, t2] = co_await std::move(fut);

    co_await f.close();

    auto written2 = written | std::views::transform([](auto& buf) {
        return buf.share();
    }) | std::ranges::to<std::vector>();

    {
        BOOST_TEST_MESSAGE("Check stream 1");
        auto [is_ref, total] = stream_from_buffers(std::move(written));
        BOOST_REQUIRE_EQUAL(t1, total);
        co_await compare_stream_data(is1, is_ref, total);
    }
    {
        BOOST_TEST_MESSAGE("Check stream 2");
        auto [is_ref, total] = stream_from_buffers(std::move(written2));
        BOOST_REQUIRE_EQUAL(t2, total);
        co_await compare_stream_data(is2, is_ref, total);
    }
}

static future<> chunked_read_helper(const local_gcs_wrapper& w, bool do_ranged, bool encrypt, bool do_additional_skip) {
    auto& c = w.client();
    auto name = make_name();
    std::vector<temporary_buffer<char>> written;

    auto dest_size = 56*1024*1024 + 357 + 1022*67;

    // ensure we remove the object
    w.objects_to_delete.emplace_back(name);

    auto k = make_shared<encryption::symmetric_key>(encryption::key_info{ "AES", 128 });

    {
        data_sink sink = c.create_upload_sink(w.bucket, name);
        if (encrypt) {
            sink = data_sink(encryption::make_encrypted_sink(std::move(sink), k));
        }
        co_await write_object_of_size(sink, dest_size, &written, std::nullopt, !encrypt);
        co_await sink.flush();
        co_await sink.close();
    }

    auto [is_ref, total] = stream_from_buffers(std::move(std::move(written)));

    auto chunk_size = 64 * 1024;
    auto start = do_ranged ? 48*1024*1024 + 6 * chunk_size : 0;
    auto len = dest_size - start;
    auto skip = do_additional_skip ? chunk_size : 0;

    co_await is_ref.skip(start + skip);

    data_source source = c.create_download_source(w.bucket, name);
    if (encrypt) {
        source = data_source(encryption::make_encrypted_source(std::move(source), k));
    }
    if (do_ranged) {
        source = create_ranged_source(std::move(source), start, len);
    }

    input_stream<char> is(std::move(source));

    if (skip) {
        co_await is.skip(chunk_size);
    }

    for (auto rem = len - skip; rem > 0;) {
        auto chunk = std::min(rem, chunk_size);

        auto buf1 = co_await is_ref.read_exactly(chunk_size);
        auto buf2 = co_await is.read_exactly(chunk_size);

        BOOST_REQUIRE_EQUAL(buf1.size(), chunk);
        BOOST_REQUIRE_EQUAL(buf2.size(), chunk);

        BOOST_REQUIRE_EQUAL(buf1, buf2);

        rem -= chunk;
    }
}

SEASTAR_FIXTURE_TEST_CASE(test_gcp_storage_read_chunked_partial, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
    co_await chunked_read_helper(*this, true, false, false);
}

SEASTAR_FIXTURE_TEST_CASE(test_gcp_storage_read_chunked_partial_with_skip, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
    co_await chunked_read_helper(*this, true, false, true);
}

SEASTAR_FIXTURE_TEST_CASE(test_gcp_storage_read_chunked_fully_encrypted, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
    co_await chunked_read_helper(*this, false, true, false);
}

SEASTAR_FIXTURE_TEST_CASE(test_gcp_storage_read_chunked_partial_encrypted, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
    co_await chunked_read_helper(*this, true, true, false);
}

SEASTAR_FIXTURE_TEST_CASE(test_gcp_storage_read_chunked_partial_encrypted_with_skip, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
    co_await chunked_read_helper(*this, true, true, true);
}

// The client reports its http metrics only under labels an owner supplies. In
// production that owner is the sstables object storage client, which also reports
// the bytes; the fixture's client is created directly, so the test names it.
SEASTAR_FIXTURE_TEST_CASE(test_gcp_storage_metrics, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
    auto& env = *this;
    auto& c = env.client();
    c.register_metrics({.type = "gs", .endpoint = "test", .class_name = "all"});

    auto puts = gs_metric("total_put_requests");
    auto gets = gs_metric("total_get_requests");
    auto bytes_before = c.bytes();

    constexpr size_t object_size = 1024 * 1024;
    co_await test_read_write_helper(env, object_size);

    BOOST_REQUIRE_GT(gs_metric("total_put_requests"), puts);
    BOOST_REQUIRE_GT(gs_metric("total_get_requests"), gets);
    auto bytes_after = c.bytes();
    BOOST_REQUIRE_GE(bytes_after.written - bytes_before.written, object_size);
    BOOST_REQUIRE_GE(bytes_after.read - bytes_before.read, object_size);
}

// A config update replaces the GCS client, and its counters start at zero, so
// the wrapper carries what the replaced client moved. The replaced client is
// closed in the background, and until that close completes the reported total
// must not fall below what it already reported.
SEASTAR_FIXTURE_TEST_CASE(test_gcp_storage_metrics_across_config_update, local_gcs_wrapper, *check_gcp_storage_test_enabled()) {
    auto& env = *this;
    auto ep = db::object_storage_endpoint_param(db::object_storage_endpoint_param::gs_storage{
        .endpoint = env.endpoint,
        .credentials_file = "none",
    });

    seastar::semaphore memory{16 * 1024 * 1024};
    auto client = sstables::make_object_storage_client(ep, memory, [] {
        return seastar::shared_ptr<sstables::object_storage_client>{};
    });

    auto name = make_name();
    env.objects_to_delete.emplace_back(name);
    constexpr size_t object_size = 1024 * 1024;
    auto out = seastar::output_stream<char>(client->make_upload_sink(sstables::object_name(env.bucket, name), {}));
    co_await out.write(seastar::temporary_buffer<char>(object_size).share());
    co_await out.flush();
    co_await out.close();

    auto written = gs_metric("total_write_bytes");
    BOOST_REQUIRE_GE(written, object_size);

    // Hold a request in flight: the client's gate, which its close() waits on,
    // cannot be closed while it runs, so the replaced client stays alive and
    // the window this test is about stays open.
    utils::get_local_injector().enable("gcp_storage_stall_requests", true);
    auto stop_stalling = defer([]() noexcept {
        utils::get_local_injector().disable("gcp_storage_stall_requests");
    });
    auto stalled = client->object_exists(sstables::object_name(env.bucket, name));
    BOOST_REQUIRE(!stalled.available());

    client->update_config_sync(ep);

    // Sampled before the replaced client has drained, which is what makes this
    // observable: nothing has yielded since update_config_sync() returned.
    BOOST_REQUIRE_GE(gs_metric("total_write_bytes"), written);

    BOOST_REQUIRE(co_await std::move(stalled));
    BOOST_REQUIRE_GE(gs_metric("total_write_bytes"), written);

    co_await client->close();
}

BOOST_AUTO_TEST_SUITE_END()
