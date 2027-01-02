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
#include <seastar/core/metrics_api.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/loop.hh>
#include <seastar/core/sleep.hh>
#include <seastar/testing/test_fixture.hh>
#include <seastar/testing/thread_test_case.hh>
#include <seastar/util/closeable.hh>
#include <seastar/util/defer.hh>
#include <seastar/http/httpd.hh>
#include <seastar/http/function_handlers.hh>
#include <seastar/core/metrics_api.hh>

#include "db/config.hh"
#include "sstables/sstables_manager.hh"
#include "sstables/object_storage_client.hh"
#include "utils/error_injection.hh"
#include "utils/memory_data_sink.hh"
#include "sstables/storage.hh"
#include "sstables/sstable_version.hh"
#include "utils/upload_progress.hh"

#include "test/lib/log.hh"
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
        BOOST_REQUIRE_EQUAL(attributes.at(sstring(object_storage_sstable_version_attribute)), fmt::format("{}", sst->get_disk_version()));
        BOOST_REQUIRE_EQUAL(attributes.at(sstring(object_storage_sstable_format_attribute)), fmt::format("{}", sst->get_format()));
    }, std::move(cfg));
}

class reference_listing_cancelled : public std::exception {
public:
    const char* what() const noexcept override { return "reference_listing_cancelled"; }
};

// An abort stops the listing of the references of an SSTable.
future<> test_reference_listing_aborted(test_env_config cfg) {
    auto cfg_map = cfg.storage.to_map();
    auto bucket = cfg_map["bucket"];
    auto prefix = cfg_map.contains("prefix") ? cfg_map["prefix"] : "sstables";

    return test_env::do_with_async([bucket, prefix] (test_env& env) {
        auto ep = env.db_config().object_storage_endpoints().front().key();
        auto client = env.manager().get_endpoint_client(ep);
        simple_schema ss;
        auto schema = ss.schema();
        auto mut = mutation(schema, tests::generate_partition_key(schema).key());
        mut.partition().apply_insert(*schema, ss.make_ckey(0), ss.new_timestamp());

        auto sst = make_sstable_containing(env.make_sstable(schema), {std::move(mut)}).get();
        auto sid = sst->sstable_identifier();
        BOOST_REQUIRE(sid);
        // The SSTable has the reference of its node.
        BOOST_REQUIRE(!list_object_storage_references(*client, bucket, prefix, *sid).get().empty());
        abort_source as;
        as.request_abort_ex(reference_listing_cancelled{});
        BOOST_REQUIRE_THROW(list_object_storage_references(*client, bucket, prefix, *sid, &as).get(), reference_listing_cancelled);
    }, std::move(cfg));
}

constexpr auto large_size = 256 * 1024 * 1024 + 351;

// The number of read requests that the object storage clients of the given
// type ("s3" or "gs") have sent.
static uint64_t read_requests(std::string_view type) {
    auto all_metrics = seastar::metrics::impl::get_values();
    const auto& all_metadata = *all_metrics->metadata;
    auto family = std::ranges::find_if(all_metadata, [] (const auto& x) { return x.mf.name == "object_storage_total_read_requests"; });
    BOOST_REQUIRE(family != all_metadata.end());
    const auto& values = all_metrics->values[std::distance(all_metadata.begin(), family)];
    uint64_t total = 0;
    for (size_t i = 0; i < family->metrics.size(); ++i) {
        auto label = family->metrics[i].labels().find("type");
        if (label != family->metrics[i].labels().end() && label->second.value() == type) {
            total += values[i].ui();
        }
    }
    return total;
}

// make_ranged_download_source() reads exactly the requested range, with a
// single request.
future<> test_ranged_download(test_env_config cfg, sstring type) {
    auto bucket = cfg.storage.to_map()["bucket"];

    return test_env::do_with_async([bucket, type] (test_env& env) {
        auto ep = env.db_config().object_storage_endpoints().front().key();
        auto client = env.manager().get_endpoint_client(ep);
        object_name name(bucket, fmt::format("ranged-download-{}", tests::random::get_int(0, 1000000)));
        // A different byte at every offset (mod 251), so data read from the
        // wrong offset is noticed.
        constexpr size_t size = 20 * 1024 * 1024 + 123;
        sstring content(sstring::initialized_later(), size);
        for (size_t i = 0; i < size; i++) {
            content[i] = char(i % 251);
        }
        auto out = output_stream<char>(client->make_upload_sink(name, {}));
        out.write(content.data(), content.size()).get();
        out.flush().get();
        out.close().get();
        auto delete_object = defer([&] () noexcept {
            try {
                client->delete_object(name).get();
            } catch (...) {
                testlog.warn("Failed to delete {}: {}", name, std::current_exception());
            }
        });

        auto check_range = [&] (uint64_t offset, uint64_t length) {
            auto requests_before = read_requests(type);
            sstring result;
            {
                auto in = input_stream<char>(client->make_ranged_download_source(name, offset, length));
                auto close = seastar::deferred_close(in);
                while (auto buf = in.read().get()) {
                    result += sstring(buf.get(), buf.size());
                }
            }
            BOOST_REQUIRE_EQUAL(result, content.substr(offset, length));
            BOOST_REQUIRE_EQUAL(read_requests(type) - requests_before, length ? 1 : 0);
        };
        // Check a short range, in the middle of the object.
        check_range(1000, 5000);
        // Check a range at the end of the object.
        check_range(size - 300, 300);
        // Check a long range, longer than a GCS download source's request.
        check_range(3 * 1024 * 1024 + 7, 12 * 1024 * 1024);
        // Check that an empty range sends no request.
        check_range(5000, 0);
    }, std::move(cfg));
}

// make_object_lister() with start_after lists only the objects after this name,
// also when there are several pages.
future<> test_list_start_after(test_env_config cfg) {
    auto bucket = cfg.storage.to_map()["bucket"];

    return test_env::do_with_async([bucket] (test_env& env) {
        auto ep = env.db_config().object_storage_endpoints().front().key();
        auto client = env.manager().get_endpoint_client(ep);
        const auto prefix = fmt::format("list-start-after-{}/", tests::random::get_int(0, 1000000));
        std::vector<sstring> names;
        // More than an S3 page, which has 100 names.
        for (int i = 0; i < 130; i++) {
            names.push_back(fmt::format("{:03}", i));
        }
        const auto objects = names | std::views::transform([&] (const sstring& name) { return sstring(prefix + name); }) | std::ranges::to<std::vector>();
        auto delete_objects = defer([&] () noexcept {
            try {
                client->delete_objects(bucket, objects).get();
            } catch (...) {
                testlog.warn("Failed to delete the objects in {}: {}", prefix, std::current_exception());
            }
        });
        max_concurrent_for_each(objects, 10, [&] (const sstring& object) {
            memory_data_sink_buffers data;
            data.push_back(temporary_buffer<char>("x", 1));
            return client->put_object(object_name(bucket, object), std::move(data), {});
        }).get();

        auto check = [&] (std::string start_after, size_t first) {
            std::vector<sstring> found;
            auto lister = client->make_object_lister(bucket, prefix, [] (const std::filesystem::path&, const directory_entry&) { return true; },
                    nullptr, std::move(start_after));
            auto close = seastar::deferred_close(lister);
            while (auto entry = lister.get().get()) {
                found.push_back(entry->name);
            }
            BOOST_REQUIRE_EQUAL(found, std::vector<sstring>(names.begin() + first, names.end()));
        };
        check("", 0);
        // After an existing name, which isn't listed itself.
        check(prefix + "009", 10);
        check(prefix + "0999", 100);
        check(prefix + "129", 130);
        // Before the prefix.
        check("a", 0);
    }, std::move(cfg));
}

SEASTAR_TEST_CASE(test_list_start_after_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_list_start_after(test_env_config{ .storage = make_test_object_storage_options("S3") });
}

SEASTAR_FIXTURE_TEST_CASE(test_list_start_after_gs, gcs_fixture, *check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_list_start_after(test_env_config{ .storage = make_test_object_storage_options("GS") });
}

SEASTAR_TEST_CASE(test_ranged_download_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_ranged_download(test_env_config{ .storage = make_test_object_storage_options("S3") }, "s3");
}

SEASTAR_FIXTURE_TEST_CASE(test_ranged_download_gs, gcs_fixture, *check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_ranged_download(test_env_config{ .storage = make_test_object_storage_options("GS") }, "gs");
}

SEASTAR_TEST_CASE(test_large_file_upload_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_file_upload(test_env_config{ .storage = make_test_object_storage_options("S3") }, large_size);
}

SEASTAR_TEST_CASE(test_sstable_object_attributes_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_sstable_attributes(test_env_config{ .storage = make_test_object_storage_options("S3") });
}

SEASTAR_TEST_CASE(test_reference_listing_aborted_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_reference_listing_aborted(test_env_config{ .storage = make_test_object_storage_options("S3") });
}

SEASTAR_FIXTURE_TEST_CASE(test_large_file_upload_gs, gcs_fixture, *check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_file_upload(test_env_config{ .storage = make_test_object_storage_options("GS") }, large_size);
}

SEASTAR_FIXTURE_TEST_CASE(test_sstable_object_attributes_gs, gcs_fixture, *check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_sstable_attributes(test_env_config{ .storage = make_test_object_storage_options("GS") });
}

SEASTAR_FIXTURE_TEST_CASE(test_reference_listing_aborted_gs, gcs_fixture, *check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_reference_listing_aborted(test_env_config{ .storage = make_test_object_storage_options("GS") });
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
