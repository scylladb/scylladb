/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <string>
#include <memory>

#include <seastar/core/shared_ptr.hh>
#include <seastar/http/client.hh>
#include <seastar/http/reply.hh>
#include <seastar/http/request.hh>
#include <seastar/net/dns.hh>
#include <seastar/util/short_streams.hh>

#include "gcs_fixture.hh"
#include "test_utils.hh"

#include "utils/gcp/gcp_credentials.hh"
#include "utils/UUID_gen.hh"
#include "utils/http.hh"
#include "utils/rjson.hh"
#include "utils/assert.hh"

using namespace utils::gcp;
using namespace tests;
using namespace std::chrono_literals;
using namespace std::string_view_literals;

static future<std::optional<google_credentials>> credentials(const std::string& source) {
    try {
        if (!source.empty()) {
            BOOST_TEST_MESSAGE(fmt::format("Loading credentials from {}", source));
            co_return co_await google_credentials::from_file(source);
        }
        BOOST_TEST_MESSAGE("Loading default credentials");
        co_return co_await google_credentials::get_default_credentials();
    } catch (...) {    
        BOOST_TEST_MESSAGE(fmt::format("Warning: could not load {} credentials: {}", source, std::current_exception()));
    }
    co_return std::nullopt; // empty, useless. will work on the test server
}

class gcs_fixture::impl {
public:
    std::optional<google_credentials> creds;

    std::vector<std::string> objects_to_delete;
    // Testing against the test environment's server, not a GCS that
    // GCP_STORAGE_* describe.
    bool test_server;
    std::string endpoint;
    std::string project;
    std::string bucket; 
    std::string user_1_creds;
    std::string user_2_creds;

    bool created_bucket = false;
    std::unique_ptr<storage::client> client;

    std::vector<tmp_set_env> variables;

    impl();

    seastar::future<> setup();
    seastar::future<> teardown();
};

// Whether a GCS to test against is described with GCP_STORAGE_*. If it is,
// the test environment's GS_* (which test.py exports) are not looked at, so
// that what GCP_STORAGE_* leave out gets its default, not the test server's
// value.
static bool gcp_storage_configured() {
    for (auto name : {"GCP_STORAGE_ENDPOINT"sv, "GCP_STORAGE_PROJECT"sv, "GCP_STORAGE_BUCKET"sv,
                      "GCP_STORAGE_USER_1_CREDENTIALS"sv, "GCP_STORAGE_USER_2_CREDENTIALS"sv}) {
        if (!getenv_or_default(name).empty()) {
            return true;
        }
    }
    return false;
}

gcs_fixture::impl::impl()
    : test_server(!gcp_storage_configured())
    , endpoint(getenv_or_default(test_server ? "GS_SERVER_ADDRESS_FOR_TEST"sv : "GCP_STORAGE_ENDPOINT"sv))
    // The test server may want a project to create buckets in, as GCS does;
    // any one will do.
    , project(test_server ? "testproject" : getenv_or_default("GCP_STORAGE_PROJECT"))
    , bucket(getenv_or_default(test_server ? "GS_BUCKET_FOR_TEST"sv : "GCP_STORAGE_BUCKET"sv))
    , user_1_creds(getenv_or_default(test_server ? "GS_CREDENTIALS_FILE"sv : "GCP_STORAGE_USER_1_CREDENTIALS"sv))
    , user_2_creds(getenv_or_default("GCP_STORAGE_USER_2_CREDENTIALS"))
{}

seastar::future<> gcs_fixture::impl::setup() {
    if (endpoint.empty()) {
        if (test_server) {
            throw std::runtime_error("No GCS server to test against: set GS_SERVER_ADDRESS_FOR_TEST (test.py does) "
                                     "or GCP_STORAGE_* (see gcs_fixture.hh)");
        }
        endpoint = storage::client::DEFAULT_ENDPOINT;
    }
    creds = co_await credentials(user_1_creds);

    client = std::make_unique<storage::client>(endpoint, std::move(creds));
    std::exception_ptr p;

    try {
        if (bucket.empty()) {
            bucket = "test-" + fmt::format("{}", utils::UUID_gen::get_time_UUID());
            co_await client->create_bucket(project, bucket);
            created_bucket = true;
            BOOST_TEST_MESSAGE(fmt::format("Created test bucket {}", bucket));
        }
    } catch (...) {
        p = std::current_exception();
    }

    if (p) {
        try {
            co_await teardown();
        } catch (...) {
        }
        std::rethrow_exception(p);
    }

    variables.emplace_back("GS_SERVER_ADDRESS_FOR_TEST", endpoint);
    variables.emplace_back("GS_BUCKET_FOR_TEST", bucket);
    variables.emplace_back("GS_CREDENTIALS_FILE", user_1_creds);
}

seastar::future<> gcs_fixture::impl::teardown() {
    variables.clear();

    if (client) {
        for (auto& name : objects_to_delete) {
            try {
                co_await client->delete_object(bucket, name);
            } catch (...) {
                BOOST_TEST_MESSAGE(fmt::format("Warning: could not delete object: {}", name, std::current_exception()));
            }
        }

        if (created_bucket) {
            try {
                auto objects = co_await client->list_objects(bucket);
                for (auto& o : objects) {
                    co_await client->delete_object(bucket, o.name);
                }
                co_await client->delete_bucket(bucket);
            } catch (...) {
                BOOST_TEST_MESSAGE(fmt::format("Warning: could not delete bucket: {}", bucket, std::current_exception()));
            }
        }
    }

    if (client) {
        co_await client->close();
        client = {};
    }
}

static thread_local gcs_fixture* active_gcs_fixture = nullptr;

gcs_fixture::gcs_fixture() 
    : _impl(std::make_unique<impl>())
{}

gcs_fixture::~gcs_fixture() = default;

utils::gcp::storage::client& gcs_fixture::client() const {
    return *_impl->client;
}

const std::string& gcs_fixture::endpoint() const {
    return _impl->endpoint;
}
const std::string& gcs_fixture::project() const {
    return _impl->project;
}
const std::string& gcs_fixture::bucket() const {
    return _impl->bucket;
}

bool gcs_fixture::takes_faults() const {
    return _impl->test_server;
}

seastar::future<> gcs_fixture::request_faults(seastar::sstring method, seastar::sstring query, seastar::sstring body,
        std::function<void(std::string_view)> on_state) {
    auto url = utils::http::parse_simple_url(_impl->endpoint);
    auto hent = co_await net::dns::get_host_by_name(url.host, net::inet_address::family::INET);
    auto cln = seastar::http::client(socket_address(hent.addr_entries.front().addr, url.port));

    std::exception_ptr ex;
    try {
        auto req = seastar::http::request::make(method, url.host, seastar::sstring("/__labaz/faults") + query);
        req.write_body("json", std::move(body));
        co_await cln.make_request(std::move(req), [&on_state](const seastar::http::reply&, seastar::input_stream<char>&& in) -> future<> {
            auto stream = std::move(in);
            auto state = co_await util::read_entire_stream_contiguous(stream);
            if (on_state) {
                on_state(state);
            }
        }, seastar::http::reply::status_type::ok);
    } catch (...) {
        ex = std::current_exception();
    }
    co_await cln.close();
    if (ex) {
        std::rethrow_exception(ex);
    }
}

seastar::future<> gcs_fixture::reset_faults() {
    if (!takes_faults()) {
        co_return;
    }
    try {
        // Only this fixture's, as the server serves every test at once.
        std::vector<seastar::sstring> groups;
        co_await request_faults("GET", "", "", [&] (std::string_view state) {
            auto json = rjson::parse(state);
            for (auto& r : json["rules"].GetArray()) {
                if (auto g = rjson::find(r, "group"); g && rjson::to_string_view(*g).starts_with(bucket() + "/")) {
                    groups.emplace_back(rjson::to_string_view(*g));
                }
            }
        });
        for (auto& g : groups) {
            co_await request_faults("DELETE", seastar::sstring("?group=") + g, "", {});
        }
    } catch (...) {
        // teardown must not fail the test over this
        BOOST_TEST_MESSAGE(fmt::format("Warning: could not disarm faults: {}", std::current_exception()));
    }
}

void gcs_fixture::add_object_to_delete(const std::string& name) {
    _impl->objects_to_delete.emplace_back(name);
}

seastar::future<> gcs_fixture::setup() {
    co_await _impl->setup();
    active_gcs_fixture = this;
}

seastar::future<> gcs_fixture::teardown() {
    active_gcs_fixture = nullptr;
    return _impl->teardown();
}

gcs_fixture* gcs_fixture::active() {
    return active_gcs_fixture;
}

local_gcs_wrapper::local_gcs_wrapper() = default;
local_gcs_wrapper::~local_gcs_wrapper() = default;

utils::gcp::storage::client& local_gcs_wrapper::client() const {
    return gcs_fixture::active()->client();
}

bool local_gcs_wrapper::takes_faults() const {
    return gcs_fixture::active()->takes_faults();
}

seastar::future<> local_gcs_wrapper::setup() {
    auto f = gcs_fixture::active();
    if (!f) {
        _local = std::make_unique<gcs_fixture>();
        co_await _local->setup();
        f = gcs_fixture::active();
    }

    endpoint = f->endpoint();
    project = f->project();
    bucket = f->bucket();
}

seastar::future<> local_gcs_wrapper::teardown() {
    auto f = gcs_fixture::active();
    SCYLLA_ASSERT(f);

    co_await f->reset_faults();

    auto& c = client();
    for (auto& name : objects_to_delete) {
        try {
            co_await c.delete_object(bucket, name);
        } catch (...) {
            BOOST_TEST_MESSAGE(fmt::format("Warning: could not delete object: {}", name, std::current_exception()));
        }
    }

    if (_local) {
        co_await _local->teardown();
        _local = {};
    }
}
