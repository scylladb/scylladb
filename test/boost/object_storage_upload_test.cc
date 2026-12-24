/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "utils/assert.hh"
#include <seastar/core/sstring.hh>
#include <fmt/ranges.h>
#include <fmt/format.h>

#include <seastar/core/future.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/sleep.hh>
#include <seastar/testing/test_fixture.hh>
#include <seastar/testing/thread_test_case.hh>
#include <seastar/util/defer.hh>
#include <seastar/http/httpd.hh>
#include <seastar/http/function_handlers.hh>
#include <seastar/core/metrics_api.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/units.hh>

#include "db/config.hh"
#include "sstables/sstables_manager.hh"
#include "sstables/object_storage_client.hh"
#include "utils/error_injection.hh"
#include "utils/gcp/gcp_credentials.hh"
#include "utils/memory_data_sink.hh"
#include "utils/gcp/object_storage.hh"
#include "sstables/storage.hh"
#include "sstables/sstable_version.hh"
#include "utils/upload_progress.hh"

#include "test/lib/test_utils.hh"
#include "test/lib/s3_fixture.hh"
#include "test/lib/random_utils.hh"
#include "test/lib/sstable_test_env.hh"
#include "test/lib/sstable_utils.hh"
#include "test/lib/simple_schema.hh"
#include "test/lib/key_utils.hh"
#include "test/lib/gcs_fixture.hh"
#include "test/lib/eventually.hh"

namespace fs = std::filesystem;

using namespace sstables;
using namespace tests;

static future<> create_file_of_size(fs::path file, size_t dest_size) {
    auto f = co_await seastar::open_file_dma(file.string(), open_flags::wo|open_flags::create);
    auto os = co_await make_file_output_stream(std::move(f));
    size_t done = 0;
    while (done < dest_size) {
        auto rem = dest_size - done;
        auto len = std::min(rem, size_t(8*1024));
        auto rnd = tests::random::get_bytes(len);
        for (size_t i = 0; i < rnd.size(); ++i) {
            //rnd[i] = "ABCDEFGHIJKLMNO"[i % 16];
        }
        auto data = reinterpret_cast<char*>(rnd.data());
        co_await os.write(data, len);
        done += len;
    }
    co_await os.flush();
    co_await os.close();
}

static future<> compare_streams(input_stream<char>& is1, input_stream<char>& is2, size_t total) {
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
    BOOST_REQUIRE((co_await is1.read()).empty());
    BOOST_REQUIRE((co_await is2.read()).empty());
    BOOST_REQUIRE_EQUAL(read, total);
}

future<> test_file_upload(test_env_config cfg, size_t size) {
    auto bucket = cfg.storage.to_map()["bucket"];

    return test_env::do_with_async([size, bucket] (test_env& env) {
        auto ep = env.db_config().object_storage_endpoints().front().key();
        auto client = env.manager().get_endpoint_client(ep);

        tmpdir tmp;
        //for multiple tests that may run in CI in the same time we want different files to be used in each test
        sstring test_file_name = fmt::format("testfile-{}-{}", std::chrono::system_clock::now().time_since_epoch().count(), tests::random::get_int(0, 1000000));
        auto path = tmp.path() / test_file_name;
        object_name name(bucket, test_file_name);
        utils::upload_progress up;
        create_file_of_size(path, size).get();

        client->upload_file(path, name, up).get();

        auto source = client->make_download_source(name);
        auto is1 = make_file_input_stream(seastar::open_file_dma(path.string(), open_flags::ro).get());
        auto is2 = input_stream<char>(std::move(source));

        compare_streams(is1, is2, size).get();

        is1.close().get();
        is2.close().get();

    }, std::move(cfg));
}

future<> test_sstable_attributes(test_env_config cfg) {
    auto cfg_map = cfg.storage.to_map();
    auto bucket = cfg_map["bucket"];
    auto prefix = cfg_map.contains("prefix") ? cfg_map["prefix"] : "sstables";

    return test_env::do_with_async([bucket, prefix] (test_env& env) {
        auto ep = env.db_config().object_storage_endpoints().front().key();
        auto client = env.manager().get_endpoint_client(ep);
        simple_schema ss;
        auto schema = ss.schema();
        auto pk = tests::generate_partition_key(schema).key();
        auto mut = mutation(schema, pk);
        mut.partition().apply_insert(*schema, ss.make_ckey(0), ss.new_timestamp());

        auto sst = make_sstable_containing(env.make_sstable(schema), {std::move(mut)}).get();
        auto sid = sst->sstable_identifier();
        BOOST_REQUIRE(sid);
        auto object = sstables::object_name(bucket, prefix, *sid, sstable_version_constants::TOC_SUFFIX);
        auto attributes = client->get_object_metadata(object).get();
        BOOST_REQUIRE_EQUAL(attributes.at(sstring(object_storage_sstable_version_attribute)), fmt::format("{}", sst->get_version()));
        BOOST_REQUIRE_EQUAL(attributes.at(sstring(object_storage_sstable_format_attribute)), fmt::format("{}", sst->get_format()));
    }, std::move(cfg));
}

constexpr auto large_size = 256 * 1024 * 1024 + 351;

SEASTAR_TEST_CASE(test_large_file_upload_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_file_upload(test_env_config{ .storage = make_test_object_storage_options("S3") }, large_size);
}

SEASTAR_TEST_CASE(test_sstable_object_attributes_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_sstable_attributes(test_env_config{ .storage = make_test_object_storage_options("S3") });
}

SEASTAR_FIXTURE_TEST_CASE(test_large_file_upload_gs, gcs_fixture, *check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_file_upload(test_env_config{ .storage = make_test_object_storage_options("GS") }, large_size);
}

SEASTAR_FIXTURE_TEST_CASE(test_sstable_object_attributes_gs, gcs_fixture, *check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_sstable_attributes(test_env_config{ .storage = make_test_object_storage_options("GS") });
}

// Reproducer for https://scylladb.atlassian.net/browse/SCYLLADB-7322: a local read error
// after a piece's first 8 MiB chunk went to the background must fail the upload, not
// destroy the sink while that chunk is still uploading.
SEASTAR_FIXTURE_TEST_CASE(test_large_file_upload_read_error_gs, gcs_fixture, *check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    BOOST_TEST_MESSAGE("Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).");
    return make_ready_future<>();
#else
    auto cfg = test_env_config{ .storage = make_test_object_storage_options("GS") };
    auto bucket = cfg.storage.to_map()["bucket"];
    return test_env::do_with_async([bucket] (test_env& env) {
        auto ep = env.db_config().object_storage_endpoints().front().key();
        auto client = env.manager().get_endpoint_client(ep);

        tmpdir tmp;
        sstring test_file_name = fmt::format("testfile-read-error-{}-{}", std::chrono::system_clock::now().time_since_epoch().count(), tests::random::get_int(0, 1000000));
        auto path = tmp.path() / test_file_name;
        create_file_of_size(path, large_size).get();

        constexpr auto injection = "gcs_upload_file_read_error";
        utils::get_local_injector().enable(injection);
        auto disable = defer([&] () noexcept { utils::get_local_injector().disable(injection); });

        utils::upload_progress up;
        BOOST_REQUIRE_THROW(client->upload_file(path, object_name(bucket, test_file_name), up).get(), std::system_error);

        // A piece cut short by the error must not be committed: uploading the same file
        // again skips the pieces it finds by name and would merge a truncated one.
        auto prefix = test_file_name + "-temp-";
        auto lister = client->make_object_lister(bucket, prefix, {});
        auto close_lister = defer([&] () noexcept { lister.close().get(); });
        while (auto e = lister.get().get()) {
            auto dash = e->name.find('-');
            auto off = std::stoull(e->name.substr(0, dash));
            auto end = std::stoull(e->name.substr(dash + 1));
            auto f = client->make_readable_file(object_name(bucket, prefix + e->name));
            auto size = f.size().get();
            f.close().get();
            BOOST_REQUIRE_EQUAL(size, end - off);
        }
    }, std::move(cfg));
#endif
}

#ifdef SCYLLA_ENABLE_ERROR_INJECTION
// Dropping an endpoint from the config erases its client without close(), while the
// client's background credentials refresh may still be in flight.
SEASTAR_THREAD_TEST_CASE(test_dropped_s3_endpoint_with_inflight_credentials_refresh) {
    // Static credentials keep the provider chain off IMDS/STS.
    tests::tmp_set_env access_key("AWS_ACCESS_KEY_ID", "test");
    tests::tmp_set_env secret_key("AWS_SECRET_ACCESS_KEY", "test");
    constexpr auto injection = "s3_client_update_credentials_wait";
    auto& injector = utils::get_local_injector();
    injector.enable(injection, true);
    auto disable = defer([&] () noexcept { injector.disable(injection); });

    db::config cfg;
    const db::object_storage_endpoint_param ep(db::object_storage_endpoint_param::s3_storage{
            .endpoint = "http://dropped.s3.test:9000", .region = "us-east-1", .iam_role_arn = "", .legacy_format = false});
    cfg.object_storage_endpoints({ep});

    sharded<sstables::storage_manager> sstm;
    sstm.start(std::ref(cfg), sstables::storage_manager::config{.skip_metrics_registration = true}).get();
    auto stop_sstm = deferred_stop(sstm);

    // Instantiate the client; its constructor arms the credentials refresh to fire immediately.
    sstm.local().get_endpoint_client(ep.key());
    for (int tries = 0; injector.waiters(injection) == 0; ++tries) {
        if (tries >= 3000) {
            BOOST_FAIL("the credentials refresh did not reach the injection point within 30s");
        }
        seastar::sleep(std::chrono::milliseconds(10)).get();
    }

    // The storage manager held the only reference: this destroys the client.
    cfg.object_storage_endpoints({});
    BOOST_REQUIRE(!sstm.local().is_known_endpoint(ep.key()));

    injector.receive_message(injection);
    seastar::sleep(std::chrono::seconds(1)).get();
}
#endif

// Answers every request, so object_exists() returns true for both backends.
struct test_object_server {
    httpd::function_handler handler{[] (httpd::const_req req, http::reply&) -> sstring {
        return req._method == "HEAD" ? "" : "{}";
    }, "json"};
    httpd::http_server server;

    explicit test_object_server(sstring name) : server(std::move(name)) {
        server._routes.add_default_handler(&handler);
        listen_options lo;
        lo.set_fixed_cpu(this_shard_id());
        server.listen(socket_address(net::inet_address("127.0.0.1"), 0), lo).get();
    }
    uint16_t port() const {
        return server.listening_addresses().at(0).port();
    }
};

using make_endpoint_fn = std::function<db::object_storage_endpoint_param(std::string name, uint16_t port)>;

static db::object_storage_endpoint_param make_s3_endpoint(std::string name, uint16_t port) {
    return db::object_storage_endpoint_param(db::object_storage_endpoint_param::s3_storage{
            .endpoint = fmt::format("http://127.0.0.1:{}", port), .region = "us-east-1", .iam_role_arn = "", .legacy_format = false, .name = std::move(name)});
}

static db::object_storage_endpoint_param make_gs_endpoint(std::string name, uint16_t port) {
    return db::object_storage_endpoint_param(db::object_storage_endpoint_param::gs_storage{
            .endpoint = fmt::format("http://127.0.0.1:{}", port), .credentials_file = "none", .name = std::move(name)});
}

// SCYLLADB-6881: dropping an endpoint from the config destroyed its client without
// close(). The connections in the client's pool outlived it, and the first one the
// server shut down wrote into the destroyed http client.
static void test_dropped_endpoint_client_is_closed(make_endpoint_fn make_endpoint) {
    // Static credentials keep the S3 provider chain off IMDS/STS.
    tests::tmp_set_env access_key("AWS_ACCESS_KEY_ID", "test");
    tests::tmp_set_env secret_key("AWS_SECRET_ACCESS_KEY", "test");

    test_object_server server("dropped_endpoint_test");
    auto stop_server = defer([&] () noexcept { server.server.stop().get(); });

    db::config cfg;
    auto ep = make_endpoint("", server.port());
    cfg.object_storage_endpoints({ep});

    sharded<sstables::storage_manager> sstm;
    sstm.start(std::ref(cfg), sstables::storage_manager::config{.skip_metrics_registration = true}).get();
    bool sstm_stopped = false;
    auto stop_sstm = defer([&] () noexcept {
        if (!sstm_stopped) {
            sstm.stop().get();
        }
    });

    // The request leaves its connection in the client's pool.
    BOOST_REQUIRE(sstm.local().get_endpoint_client(ep.key())->object_exists(object_name("bucket", "object")).get());
    BOOST_REQUIRE_EQUAL(server.server.current_connections(), 1);

    cfg.object_storage_endpoints({});
    BOOST_REQUIRE(!sstm.local().is_known_endpoint(ep.key()));

    sstm_stopped = true;
    sstm.stop().get();
    // A closed client has closed its connections.
    BOOST_CHECK(eventually_true([&] { return server.server.current_connections() == 0; }));
}

// SCYLLADB-6881: a name dropped and added back at another address must get a new
// client, while whoever took the old client before the drop keeps using it.
static void test_readded_endpoint_gets_new_client(make_endpoint_fn make_endpoint) {
    tests::tmp_set_env access_key("AWS_ACCESS_KEY_ID", "test");
    tests::tmp_set_env secret_key("AWS_SECRET_ACCESS_KEY", "test");

    test_object_server old_server("readded_endpoint_old");
    auto stop_old_server = defer([&] () noexcept { old_server.server.stop().get(); });
    test_object_server new_server("readded_endpoint_new");
    auto stop_new_server = defer([&] () noexcept { new_server.server.stop().get(); });

    db::config cfg;
    cfg.object_storage_endpoints({make_endpoint("store", old_server.port())});

    sharded<sstables::storage_manager> sstm;
    sstm.start(std::ref(cfg), sstables::storage_manager::config{.skip_metrics_registration = true}).get();
    bool sstm_stopped = false;
    auto stop_sstm = defer([&] () noexcept {
        if (!sstm_stopped) {
            sstm.stop().get();
        }
    });

    const object_name object("bucket", "object");
    // Stands for an sstable opened before the drop.
    auto old_client = sstm.local().get_endpoint_client("store");
    BOOST_REQUIRE(old_client->object_exists(object).get());

    cfg.object_storage_endpoints({});
    cfg.object_storage_endpoints({make_endpoint("store", new_server.port())});

    auto new_client = sstm.local().get_endpoint_client("store");
    BOOST_REQUIRE(new_client != old_client);
    BOOST_REQUIRE(new_client->object_exists(object).get());
    BOOST_REQUIRE_EQUAL(new_server.server.current_connections(), 1);
    BOOST_REQUIRE(old_client->object_exists(object).get());
    BOOST_REQUIRE_EQUAL(old_server.server.current_connections(), 1);

    old_client = {};
    new_client = {};
    sstm_stopped = true;
    sstm.stop().get();
    BOOST_CHECK(eventually_true([&] {
        return old_server.server.current_connections() == 0 && new_server.server.current_connections() == 0;
    }));
}

SEASTAR_THREAD_TEST_CASE(test_dropped_s3_endpoint_client_is_closed) {
    test_dropped_endpoint_client_is_closed(make_s3_endpoint);
}

SEASTAR_THREAD_TEST_CASE(test_dropped_gs_endpoint_client_is_closed) {
    test_dropped_endpoint_client_is_closed(make_gs_endpoint);
}

SEASTAR_THREAD_TEST_CASE(test_readded_s3_endpoint_gets_new_client) {
    test_readded_endpoint_gets_new_client(make_s3_endpoint);
}

SEASTAR_THREAD_TEST_CASE(test_readded_gs_endpoint_gets_new_client) {
    test_readded_endpoint_gets_new_client(make_gs_endpoint);
}

// The number of series of an object_storage metric for one endpoint.
static size_t object_storage_series(const sstring& metric, const sstring& type, const sstring& endpoint) {
    size_t series = 0;
    const auto& value_map = seastar::metrics::impl::get_value_map();
    auto family = value_map.find(metric);
    if (family == value_map.end()) {
        return series;
    }
    for (const auto& [holder, reg] : family->second) {
        if (!reg || !reg->is_enabled()) {
            continue;
        }
        const auto& labels = reg->get_id().labels();
        if (labels.at("type").value() == type && labels.at("endpoint").value() == endpoint) {
            ++series;
        }
    }
    return series;
}

// Two clients of one endpoint on a shard both report their metrics, as the client of
// a dropped endpoint and the one made after the endpoint is added back must.
static void test_two_clients_of_one_endpoint_report_metrics(make_endpoint_fn make_endpoint) {
    tests::tmp_set_env access_key("AWS_ACCESS_KEY_ID", "test");
    tests::tmp_set_env secret_key("AWS_SECRET_ACCESS_KEY", "test");

    test_object_server server("two_clients_test");
    auto stop_server = defer([&] () noexcept { server.server.stop().get(); });

    auto ep = make_endpoint("", server.port());
    semaphore memory(16 << 20);
    std::vector<shared_ptr<sstables::object_storage_client>> clients;
    auto close_clients = defer([&] () noexcept {
        for (auto& c : clients) {
            c->close().get();
        }
    });
    for (int i = 0; i < 2; ++i) {
        clients.push_back(sstables::make_object_storage_client(ep, memory, [] { return shared_ptr<sstables::object_storage_client>(); }));
    }
    // The S3 client registers the http metrics of a pool when the pool serves its
    // first request.
    for (auto& c : clients) {
        BOOST_REQUIRE(c->object_exists(object_name("bucket", "object")).get());
    }

    const auto endpoint = fmt::format("127.0.0.1:{}", server.port());
    for (const auto* metric : {"object_storage_total_read_bytes", "object_storage_nr_connections"}) {
        BOOST_CHECK_EQUAL(object_storage_series(metric, ep.type(), endpoint), 2);
    }
}

SEASTAR_THREAD_TEST_CASE(test_two_s3_clients_of_one_endpoint_report_metrics) {
    test_two_clients_of_one_endpoint_report_metrics(make_s3_endpoint);
}

SEASTAR_THREAD_TEST_CASE(test_two_gs_clients_of_one_endpoint_report_metrics) {
    test_two_clients_of_one_endpoint_report_metrics(make_gs_endpoint);
}

// A GCS stand-in which holds the replies to one kind of request until told to let
// them go, so that a test can tell how many of them the client sends at a time.
struct holding_gcs_server {
    size_t object_size = 1_MiB;

    sstring held_method;
    semaphore replies{0};
    size_t held = 0;
    std::vector<size_t> read_sizes;
    httpd::function_handler handler{httpd::future_handler_function([this] (std::unique_ptr<http::request> req, std::unique_ptr<http::reply> rep) {
        return handle(std::move(req), std::move(rep));
    }), "json"};
    httpd::http_server server{"holding_gcs_server"};

    explicit holding_gcs_server(sstring method = "") : held_method(std::move(method)) {
        server._routes.add_default_handler(&handler);
        listen_options lo;
        lo.set_fixed_cpu(this_shard_id());
        server.listen(socket_address(net::inet_address("127.0.0.1"), 0), lo).get();
    }
    std::string url() const {
        return fmt::format("http://127.0.0.1:{}", server.listening_addresses().at(0).port());
    }
    void let_go() {
        held_method = "";
        replies.signal(1'000'000);
    }
    future<std::unique_ptr<http::reply>> handle(std::unique_ptr<http::request> req, std::unique_ptr<http::reply> rep) {
        if (req->_method == held_method) {
            ++held;
            co_await replies.wait();
        }
        rep->_content = "{}";
        if (req->_method == "POST") {
            rep->add_header("Location", url() + "/session");
        } else if (req->_method == "PUT") {
            // "bytes <first>-<last>/<total or *>", or "bytes */<total>"
            const std::string range = req->get_header("Content-Range");
            if (range.ends_with("/*")) {
                rep->set_status(http::reply::status_type::permanent_redirect);
                const auto dash = range.find('-');
                rep->add_header("Range", fmt::format("bytes=0-{}", range.substr(dash + 1, range.size() - dash - 3)));
            }
        } else if (req->_method == "GET" && req->get_query_param("alt") == "media") {
            const std::string range = req->get_header("Range"); // "bytes=<first>-<last>"
            const auto dash = range.find('-');
            const auto first = std::stoull(range.substr(6, dash - 6));
            const auto last = std::stoull(range.substr(dash + 1));
            read_sizes.push_back(last - first + 1);
            rep->set_status(http::reply::status_type::partial_content);
            rep->add_header("Content-Range", fmt::format("bytes {}-{}/{}", first, last, object_size));
            rep->_content = sstring(last - first + 1, 'x');
        } else if (req->_method == "GET" && req->get_url().find("/o/") != sstring::npos) {
            rep->_content = fmt::format(R"({{"kind":"storage#object","size":"{}","generation":"1","updated":"2026-01-01T00:00:00Z"}})", object_size);
        } else if (req->_method == "GET") {
            rep->_content = R"({"kind":"storage#objects"})";
        }
        co_return std::move(rep);
    }
};

using gcs_client = utils::gcp::storage::client;

// The smallest chunk a sink sends before it is closed.
constexpr size_t min_gcs_chunk = 256_KiB;

static std::vector<data_sink> make_sinks_with_chunk_in_flight(size_t count, holding_gcs_server& server, std::function<data_sink(size_t)> make_sink) {
    std::vector<data_sink> sinks;
    for (size_t i = 0; i < count; ++i) {
        sinks.push_back(make_sink(i));
        sinks.back().put(temporary_buffer<char>(min_gcs_chunk)).get();
        sinks.back().flush().get();
    }
    BOOST_REQUIRE(eventually_true([&] { return server.held == count; }));
    return sinks;
}

// SCYLLADB-3973: a client limits the chunks it uploads at a time, over all of its sinks.
SEASTAR_THREAD_TEST_CASE(test_gs_upload_chunks_in_flight_are_limited) {
    holding_gcs_server server("PUT");
    auto stop_server = defer([&] () noexcept { server.let_go(); server.server.stop().get(); });
    gcs_client client(server.url(), std::nullopt);
    auto close_client = defer([&] () noexcept { client.close().get(); });

    auto sinks = make_sinks_with_chunk_in_flight(gcs_client::max_upload_chunks_in_flight, server, [&] (size_t i) {
        return client.create_upload_sink("bucket", fmt::format("object-{}", i));
    });

    auto extra = client.create_upload_sink("bucket", "extra");
    // A chunk which isn't full yet takes no unit.
    extra.put(temporary_buffer<char>(min_gcs_chunk)).get();
    auto flushed = extra.flush();
    BOOST_CHECK(!flushed.available());

    server.let_go();
    flushed.get();
    extra.close().get();
    for (auto& sink : sinks) {
        sink.close().get();
    }
}

// SCYLLADB-3973: the chunks of one object are sent one at a time, so a sink waits for its
// previous chunk before it takes a unit, and leaves the other units to the other sinks.
SEASTAR_THREAD_TEST_CASE(test_gs_upload_sink_takes_one_unit_at_a_time) {
    holding_gcs_server server("PUT");
    auto stop_server = defer([&] () noexcept { server.let_go(); server.server.stop().get(); });
    gcs_client client(server.url(), std::nullopt);
    auto close_client = defer([&] () noexcept { client.close().get(); });

    auto busy = client.create_upload_sink("bucket", "busy");
    busy.put(temporary_buffer<char>(min_gcs_chunk)).get();
    busy.flush().get();
    busy.put(temporary_buffer<char>(min_gcs_chunk)).get();
    auto flushed = busy.flush();
    BOOST_CHECK(!flushed.available());

    std::vector<data_sink> others;
    std::vector<future<>> others_flushed;
    for (size_t i = 1; i < gcs_client::max_upload_chunks_in_flight; ++i) {
        others.push_back(client.create_upload_sink("bucket", fmt::format("object-{}", i)));
        others.back().put(temporary_buffer<char>(min_gcs_chunk)).get();
        others_flushed.push_back(others.back().flush());
    }
    BOOST_CHECK(eventually_true([&] { return server.held == gcs_client::max_upload_chunks_in_flight; }));

    server.let_go();
    flushed.get();
    when_all_succeed(others_flushed.begin(), others_flushed.end()).get();
    busy.close().get();
    for (auto& sink : others) {
        sink.close().get();
    }
}

// SCYLLADB-3973: a small object doesn't wait for the big ones.
SEASTAR_THREAD_TEST_CASE(test_gs_small_upload_takes_no_unit) {
    holding_gcs_server server("PUT");
    auto stop_server = defer([&] () noexcept { server.let_go(); server.server.stop().get(); });
    gcs_client client(server.url(), std::nullopt);
    auto close_client = defer([&] () noexcept { client.close().get(); });

    auto sinks = make_sinks_with_chunk_in_flight(gcs_client::max_upload_chunks_in_flight, server, [&] (size_t i) {
        return client.create_upload_sink("bucket", fmt::format("object-{}", i));
    });

    auto small = client.create_upload_sink("bucket", "small");
    small.put(temporary_buffer<char>(min_gcs_chunk - 1)).get();
    auto closed = small.close();
    BOOST_CHECK(eventually_true([&] { return server.held == gcs_client::max_upload_chunks_in_flight + 1; }));

    server.let_go();
    closed.get();
    for (auto& sink : sinks) {
        sink.close().get();
    }
}

// SCYLLADB-3973: a sink whose wait for its turn is aborted still drains the chunk it
// has in flight when it is closed.
SEASTAR_THREAD_TEST_CASE(test_gs_upload_aborted_while_waiting_for_its_turn) {
    holding_gcs_server server("PUT");
    auto stop_server = defer([&] () noexcept { server.let_go(); server.server.stop().get(); });
    gcs_client client(server.url(), std::nullopt);
    auto close_client = defer([&] () noexcept { client.close().get(); });

    abort_source as;
    auto sinks = make_sinks_with_chunk_in_flight(gcs_client::max_upload_chunks_in_flight, server, [&] (size_t i) {
        return client.create_upload_sink("bucket", fmt::format("object-{}", i), {}, i == 0 ? &as : nullptr);
    });

    sinks[0].put(temporary_buffer<char>(min_gcs_chunk)).get();
    auto flushed = sinks[0].flush();
    BOOST_CHECK(!flushed.available());

    as.request_abort();
    BOOST_CHECK_THROW(flushed.get(), abort_requested_exception);
    BOOST_CHECK_THROW(sinks[0].close().get(), std::exception);
    sinks.erase(sinks.begin());

    server.let_go();
    for (auto& sink : sinks) {
        sink.close().get();
    }
}

// SCYLLADB-3973: put_object() drains the chunk it has in flight when its wait for the next
// one is aborted.
SEASTAR_THREAD_TEST_CASE(test_gs_put_object_aborted_while_waiting_for_its_turn) {
    holding_gcs_server server("PUT");
    auto stop_server = defer([&] () noexcept { server.let_go(); server.server.stop().get(); });
    semaphore memory(16 << 20);
    auto client = sstables::make_object_storage_client(make_gs_endpoint("", server.server.listening_addresses().at(0).port()), memory,
            [] { return shared_ptr<sstables::object_storage_client>(); });
    auto close_client = defer([&] () noexcept { client->close().get(); });

    auto sinks = make_sinks_with_chunk_in_flight(gcs_client::max_upload_chunks_in_flight - 1, server, [&] (size_t i) {
        return client->make_upload_sink(object_name("bucket", fmt::format("object-{}", i)), sstables::object_storage_attributes{}, nullptr);
    });

    // The first chunk takes the last unit, so the rest of the object has to wait.
    ::memory_data_sink_buffers bufs;
    for (size_t size = 0; size < 8_MiB + min_gcs_chunk; size += min_gcs_chunk) {
        bufs.push_back(temporary_buffer<char>(min_gcs_chunk));
    }
    abort_source as;
    auto put = client->put_object(object_name("bucket", "object"), std::move(bufs), sstables::object_storage_attributes{}, &as);
    BOOST_CHECK(eventually_true([&] { return server.held == gcs_client::max_upload_chunks_in_flight; }));
    BOOST_CHECK(!put.available());

    as.request_abort();
    BOOST_CHECK_THROW(put.get(), std::exception);

    server.let_go();
    for (auto& sink : sinks) {
        sink.close().get();
    }
}

// SCYLLADB-3973: past the limit of buffered downloads a source reads less at a time,
// but it never waits for the others.
SEASTAR_THREAD_TEST_CASE(test_gs_buffered_downloads_are_limited) {
    holding_gcs_server server;
    auto stop_server = defer([&] () noexcept { server.server.stop().get(); });
    gcs_client client(server.url(), std::nullopt);
    auto close_client = defer([&] () noexcept { client.close().get(); });

    auto read_rest = [&] (seekable_data_source& source) {
        size_t size = 0;
        while (auto buf = source.get(server.object_size).get()) {
            size += buf.size();
        }
        return size;
    };

    std::vector<seekable_data_source> sources;
    for (size_t i = 0; i < gcs_client::max_buffered_downloads_in_flight; ++i) {
        sources.push_back(client.create_download_source("bucket", "object"));
        // Leaves the rest of the object in the source's buffers.
        BOOST_REQUIRE_LT(sources.back().get(server.object_size).get().size(), server.object_size);
        BOOST_REQUIRE_EQUAL(server.read_sizes.back(), server.object_size);
    }

    auto extra = client.create_download_source("bucket", "object");
    server.read_sizes.clear();
    BOOST_REQUIRE_EQUAL(read_rest(extra), server.object_size);
    BOOST_REQUIRE_EQUAL(server.read_sizes.size(), server.object_size / min_gcs_chunk);
    BOOST_REQUIRE(std::ranges::all_of(server.read_sizes, [] (size_t size) { return size == min_gcs_chunk; }));

    // A source which has drained its buffers makes room for another one.
    read_rest(sources.front());
    auto next = client.create_download_source("bucket", "object");
    server.read_sizes.clear();
    BOOST_REQUIRE_EQUAL(read_rest(next), server.object_size);
    BOOST_REQUIRE_EQUAL(server.read_sizes.front(), server.object_size);
}

// SCYLLADB-3973: a unit covers 8 MiB, however much the caller asks for.
SEASTAR_THREAD_TEST_CASE(test_gs_buffered_download_size_is_limited) {
    holding_gcs_server server;
    server.object_size = 17_MiB;
    auto stop_server = defer([&] () noexcept { server.server.stop().get(); });
    gcs_client client(server.url(), std::nullopt);
    auto close_client = defer([&] () noexcept { client.close().get(); });

    auto source = client.create_download_source("bucket", "object");
    BOOST_REQUIRE(!source.get_at(0, server.object_size).get().empty());
    // Drops the buffered data, but the source still holds its unit.
    BOOST_REQUIRE(!source.get_at(8_MiB, server.object_size).get().empty());
    BOOST_REQUIRE_EQUAL(fmt::to_string(server.read_sizes), fmt::to_string(std::vector<size_t>{8_MiB, 8_MiB}));
}

// SCYLLADB-3973: upload_file() limits the pieces it reads into memory at a time.
SEASTAR_THREAD_TEST_CASE(test_gs_upload_file_pieces_are_limited) {
    constexpr size_t piece_size = 8_MiB;
    constexpr size_t limit = gcs_client::max_upload_chunks_in_flight;
    constexpr size_t pieces = 32;
    static_assert(pieces > limit);

    tmpdir tmp;
    const auto path = tmp.path() / "file";
    auto f = open_file_dma(path.string(), open_flags::wo | open_flags::create).get();
    f.truncate(pieces * piece_size).get();
    f.close().get();

    // Holds the requests which start an upload, before any data is sent.
    holding_gcs_server server("POST");
    auto stop_server = defer([&] () noexcept { server.let_go(); server.server.stop().get(); });
    semaphore memory(16 << 20);
    auto client = sstables::make_object_storage_client(make_gs_endpoint("", server.server.listening_addresses().at(0).port()), memory,
            [] { return shared_ptr<sstables::object_storage_client>(); });
    auto close_client = defer([&] () noexcept { client->close().get(); });

    abort_source as;
    utils::upload_progress up;
    auto uploaded = client->upload_file(path, object_name("bucket", "file"), up, &as);
    BOOST_CHECK(eventually_true([&] { return server.held == limit; }));

    // Wait for the reads to settle. Stopping too early can only hide a failure.
    for (size_t idle = 0, seen = up.uploaded; idle < 20; ++idle) {
        seastar::sleep(std::chrono::milliseconds(10)).get();
        if (std::exchange(seen, up.uploaded) != up.uploaded) {
            idle = 0;
        }
    }
    BOOST_CHECK_LE(up.uploaded, limit * piece_size);

    as.request_abort();
    BOOST_CHECK_THROW(uploaded.get(), std::exception);
}
