/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */


#include "utils/rest/client.hh"
#include "test/lib/scylla_test_case.hh"
#include "test/lib/test_utils.hh"

#include <seastar/http/client.hh>
#include <seastar/http/connection_factory.hh>
#include <seastar/http/exception.hh>
#include <seastar/http/httpd.hh>
#include <seastar/http/retry_strategy.hh>
#include <seastar/net/api.hh>
#include <seastar/util/closeable.hh>
#include <seastar/util/defer.hh>
#include <seastar/util/short_streams.hh>

void simple_rest_client() {
    auto host = tests::getenv_safe("MOCK_S3_SERVER_HOST");
    auto port = std::stoul(tests::getenv_safe("MOCK_S3_SERVER_PORT"));
    rest::httpclient client(host, port);
    for ([[maybe_unused]] auto i : {1, 2}) {
        BOOST_REQUIRE_NO_THROW([&] {
            client.add_header("host", host);
            client.add_header("X-aws-ec2-metadata-token-ttl-seconds", "21600");
            client.method(rest::httpclient::method_type::PUT);
            client.target("/latest/api/token");
            [[maybe_unused]] auto res = client.send().get();
        }());
    }
}

SEASTAR_THREAD_TEST_CASE(test_simple_rest_client) {
    simple_rest_client();
}

namespace {

// Answers 401 unless the request carries the refreshed token.
class token_checking_handler : public httpd::handler_base {
    unsigned& _requests;
public:
    explicit token_checking_handler(unsigned& requests) : _requests(requests) {}
    future<std::unique_ptr<http::reply>> handle(const sstring&, std::unique_ptr<http::request> req, std::unique_ptr<http::reply> rep) override {
        ++_requests;
        if (req->get_header("Authorization") != "Bearer new") {
            rep->set_status(http::reply::status_type::unauthorized);
        }
        return make_ready_future<std::unique_ptr<http::reply>>(std::move(rep));
    }
};

class retry_without_sleep : public http::retry_strategy {
public:
    future<bool> should_retry(std::exception_ptr, unsigned attempted_retries) const override {
        return make_ready_future<bool>(attempted_retries < 3);
    }
};

} // namespace

// A reply handler that refreshes the token in the request must make the retry
// send the refreshed token. The GCS client relies on this to recover from 401.
// Reproduces https://scylladb.atlassian.net/browse/SCYLLADB-7044
SEASTAR_THREAD_TEST_CASE(test_simple_send_retry_sends_updated_request) {
    unsigned requests = 0;
    // add_default_handler() does not take ownership, so the handler must outlive the server.
    token_checking_handler handler(requests);
    httpd::http_server server("token_checking_server");
    auto stop_server = defer([&] () noexcept { server.stop().get(); });
    server._routes.add_default_handler(&handler);
    listen_options lo;
    lo.reuse_address = true;
    // Only this shard accepts; the default spreads connections over all shards.
    lo.set_fixed_cpu(this_shard_id());
    auto ss = seastar::listen(socket_address(net::inet_address("127.0.0.1"), 0), lo);
    const auto addr = ss.local_address();
    server.listen(std::move(ss)).get();

    http::client client(std::make_unique<http::basic_connection_factory>(addr));
    auto close_client = deferred_close(client);

    auto req = http::request::make("GET", "localhost", "/");
    req._headers["Authorization"] = "Bearer old";
    retry_without_sleep strategy;
    rest::simple_send(client, req, [&req](const http::reply& rep, input_stream<char>&) -> future<> {
        if (rep._status == http::reply::status_type::unauthorized) {
            req._headers["Authorization"] = "Bearer new";
            return make_exception_future<>(httpd::unexpected_status_error(rep._status));
        }
        return make_ready_future<>();
    }, &strategy).get();

    BOOST_REQUIRE_EQUAL(requests, 2);
}

namespace {

// Answers 503 to the first request, then 200. Records the bodies it received.
class fail_first_handler : public httpd::handler_base {
    std::vector<sstring>& _bodies;
public:
    explicit fail_first_handler(std::vector<sstring>& bodies) : _bodies(bodies) {}
    future<std::unique_ptr<http::reply>> handle(const sstring&, std::unique_ptr<http::request> req, std::unique_ptr<http::reply> rep) override {
        _bodies.push_back(co_await util::read_entire_stream_contiguous(*req->content_stream));
        if (_bodies.size() == 1) {
            rep->set_status(http::reply::status_type::service_unavailable);
        }
        co_return std::move(rep);
    }
};

} // namespace

// A retry of a request whose body was set with request_wrapper::content(string)
// must send the body again. The GCS client sends its JSON requests this way.
SEASTAR_THREAD_TEST_CASE(test_simple_send_retry_resends_string_body) {
    std::vector<sstring> bodies;
    fail_first_handler handler(bodies);
    httpd::http_server server("fail_first_server");
    server.set_content_streaming(true);
    auto stop_server = defer([&] () noexcept { server.stop().get(); });
    server._routes.add_default_handler(&handler);
    listen_options lo;
    lo.reuse_address = true;
    lo.set_fixed_cpu(this_shard_id());
    auto ss = seastar::listen(socket_address(net::inet_address("127.0.0.1"), 0), lo);
    const auto addr = ss.local_address();
    server.listen(std::move(ss)).get();

    http::client client(std::make_unique<http::basic_connection_factory>(addr));
    auto close_client = deferred_close(client);

    const sstring body = R"({"name":"object"})";
    rest::request_wrapper req("localhost");
    req.method(rest::httpclient::method_type::POST);
    req.target("/upload");
    req.content("application/json", body);
    retry_without_sleep strategy;
    rest::simple_send(client, req.request(), [](const http::reply& rep, input_stream<char>&) -> future<> {
        if (rep._status != http::reply::status_type::ok) {
            return make_exception_future<>(httpd::unexpected_status_error(rep._status));
        }
        return make_ready_future<>();
    }, &strategy).get();

    BOOST_REQUIRE_EQUAL(bodies.size(), 2);
    BOOST_REQUIRE_EQUAL(bodies[0], body);
    BOOST_REQUIRE_EQUAL(bodies[1], body);
}
