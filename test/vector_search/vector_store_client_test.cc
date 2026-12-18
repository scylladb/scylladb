/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "cql3/expr/expression.hh"
#include "types/types.hh"
#include "utils/rjson.hh"
#include "vector_search/vector_store_client.hh"
#include "utils.hh"
#include "vs_mock_server.hh"
#include "unavailable_server.hh"
#include "certificates.hh"
#include "configure.hh"
#include <seastar/core/future.hh>
#include <seastar/core/when_all.hh>
#include "db/config.hh"
#include "exceptions/exceptions.hh"
#include "cql3/statements/select_statement.hh"
#include "test/lib/cql_test_env.hh"
#include "test/lib/cql_assertions.hh"
#include "test/lib/log.hh"
#include "cql3/query_processor.hh"
#include <cstdio>
#include <functional>
#include <chrono>
#include <memory>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/metrics_api.hh>
#include <seastar/net/api.hh>
#include <seastar/http/function_handlers.hh>
#include <seastar/http/httpd.hh>
#include <seastar/json/json_elements.hh>
#include <seastar/net/dns.hh>
#include <seastar/net/inet_address.hh>
#include <seastar/net/socket_defs.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/testing/thread_test_case.hh>
#include <seastar/util/short_streams.hh>
#include <seastar/net/tcp.hh>
#include <tuple>
#include <variant>
#include <vector>
#include <algorithm>
#include <ranges>
#include <filesystem>
#include <fstream>

namespace {

using namespace seastar;
using namespace test::vector_search;

using vector_store_client = vector_search::vector_store_client;
using vector_store_client_tester = vector_search::vector_store_client_tester;
using config = vector_store_client::config;
using configuration_exception = exceptions::configuration_exception;
using inet_address = seastar::net::inet_address;
using milliseconds = std::chrono::milliseconds;
using seconds = std::chrono::seconds;
using status_type = http::reply::status_type;

auto print_addr(const inet_address& addr) -> sstring {
    return format("{}", addr);
}

auto get_metrics_value(sstring metric_name, const auto& all_metrics) {
    const auto& all_metadata = *all_metrics->metadata;
    const auto m = find_if(cbegin(all_metadata), cend(all_metadata), [&metric_name](const auto& x) {
        return x.mf.name == metric_name;
    });
    return all_metrics->values[distance(cbegin(all_metadata), m)].cbegin();
}

timeout_config make_query_timeout(std::chrono::seconds timeout) {
    timeout_config cfg{};
    cfg.read_timeout = timeout;
    cfg.write_timeout = timeout;
    cfg.range_read_timeout = timeout;
    cfg.counter_write_timeout = timeout;
    cfg.truncate_timeout = timeout;
    cfg.cas_timeout = timeout;
    cfg.other_timeout = timeout;
    return cfg;
}

/// The size a TCP socket's send buffer can grow to on its own: the last of the three numbers in
/// net.ipv4.tcp_wmem.
std::size_t max_send_buffer_size() {
    // Read in one go: a sysctl file gives nothing to a read that does not start at its beginning.
    auto sizes = std::ifstream("/proc/sys/net/ipv4/tcp_wmem");
    std::size_t min = 0, initial = 0, max = 0;
    sizes >> min >> initial >> max;
    BOOST_REQUIRE(sizes && max > 0);
    return max;
}

} // namespace

BOOST_AUTO_TEST_CASE(vector_store_client_test_ctor) {
    auto cfg = config();
    cfg.vector_store_primary_uri.set("http://bad,authority.com:6080");
    BOOST_CHECK_THROW(vector_store_client{cfg}, configuration_exception);
    cfg.vector_store_primary_uri.set("bad-schema://authority.com:6080");
    BOOST_CHECK_THROW(vector_store_client{cfg}, configuration_exception);
    cfg.vector_store_primary_uri.set("http://bad.port.com:a6080");
    BOOST_CHECK_THROW(vector_store_client{cfg}, configuration_exception);
    cfg.vector_store_primary_uri.set("http://bad.port.com:60806080");
    BOOST_CHECK_THROW(vector_store_client{cfg}, configuration_exception);
    cfg.vector_store_primary_uri.set("http://bad.format.com:60:80");
    BOOST_CHECK_THROW(vector_store_client{cfg}, configuration_exception);
    cfg.vector_store_primary_uri.set("http://authority.com:6080/bad/path");
    BOOST_CHECK_THROW(vector_store_client{cfg}, configuration_exception);
}

/// Resolving of the hostname is started in start_background_tasks()
SEASTAR_TEST_CASE(vector_store_client_test_dns_started) {
    auto cfg = config();
    cfg.vector_store_primary_uri.set("http://good.authority.here:6080");
    auto vs = vector_store_client{cfg};
    configure(vs).with_dns({{"good.authority.here", "127.0.0.1"}});
    auto as = abort_source_timeout();

    vs.start_background_tasks();

    auto addr = co_await vector_store_client_tester::resolve_hostname(vs, as.reset());
    BOOST_REQUIRE(!addr.empty());
    BOOST_CHECK_EQUAL(print_addr(addr[0]), "127.0.0.1");

    co_await vs.stop();
}

/// Unable to resolve the hostname
SEASTAR_TEST_CASE(vector_store_client_test_dns_resolve_failure) {
    auto cfg = config();
    cfg.vector_store_primary_uri.set("http://good.authority.here:6080");
    auto as = abort_source_timeout();
    auto vs = vector_store_client{cfg};
    configure(vs).with_dns({{"good.authority.here", std::nullopt}});

    vs.start_background_tasks();

    auto addrs = co_await vector_store_client_tester::resolve_hostname(vs, as.reset());

    BOOST_CHECK(addrs.empty());

    co_await vs.stop();
}

/// Resolving of the hostname is repeated after errors
SEASTAR_TEST_CASE(vector_store_client_test_dns_resolving_repeated) {
    auto cfg = config();
    cfg.vector_store_primary_uri.set("http://good.authority.here:6080");
    auto vs = vector_store_client{cfg};
    bool fail_dns_resolution = true;
    auto as = abort_source_timeout();
    auto address = inet_address("127.0.0.1");
    configure(vs)
            .with_dns_refresh_interval(milliseconds(10))
            .with_wait_for_client_timeout(milliseconds(20))
            .with_dns_resolver([&](auto const& host) -> future<std::optional<inet_address>> {
                BOOST_CHECK_EQUAL(host, "good.authority.here");
                if (fail_dns_resolution) {
                    co_return std::nullopt;
                }
                co_return address;
            });

    vs.start_background_tasks();

    // Wait for the DNS resolution to fail
    BOOST_CHECK(co_await repeat_until([&vs, &as]() -> future<bool> {
        auto addrs = co_await vector_store_client_tester::resolve_hostname(vs, as.reset());
        co_return addrs.empty();
    }));

    fail_dns_resolution = false;

    // Wait for the DNS resolution to succeed
    BOOST_CHECK(co_await repeat_until([&vs, &as]() -> future<bool> {
        auto addrs = co_await vector_store_client_tester::resolve_hostname(vs, as.reset());
        co_return addrs.size() == 1;
    }));
    auto addrs1 = co_await vector_store_client_tester::resolve_hostname(vs, as.reset());
    BOOST_REQUIRE_EQUAL(addrs1.size(), 1);
    BOOST_CHECK_EQUAL(print_addr(addrs1[0]), "127.0.0.1");

    fail_dns_resolution = true;

    // Wait for the DNS resolution to fail again.
    // Trigger is called inside the loop to mitigate SCYLLADB-1794.
    BOOST_CHECK(co_await repeat_until([&vs, &as]() -> future<bool> {
        vector_store_client_tester::trigger_dns_resolver(vs);
        auto addrs = co_await vector_store_client_tester::resolve_hostname(vs, as.reset());
        co_return addrs.empty();
    }));

    // Resolve to a different address
    address = inet_address("127.0.0.2");
    fail_dns_resolution = false;

    // Wait for the DNS resolution to succeed
    BOOST_CHECK(co_await repeat_until([&vs, &as]() -> future<bool> {
        auto addrs = co_await vector_store_client_tester::resolve_hostname(vs, as.reset());
        co_return addrs.size() == 1;
    }));
    auto addrs2 = co_await vector_store_client_tester::resolve_hostname(vs, as.reset());
    BOOST_REQUIRE_EQUAL(addrs2.size(), 1);
    BOOST_CHECK_EQUAL(print_addr(addrs2[0]), "127.0.0.2");

    co_await vs.stop();
}

/// Minimal interval between DNS refreshes is respected
SEASTAR_TEST_CASE(vector_store_client_test_dns_refresh_respects_interval) {
    auto cfg = config();
    cfg.vector_store_primary_uri.set("http://good.authority.here:6080");
    auto vs = vector_store_client{cfg};
    auto count = 0;
    auto as = abort_source_timeout();
    configure(vs).with_dns_refresh_interval(milliseconds(10)).with_dns_resolver([&count](auto const& host) -> future<std::optional<inet_address>> {
        BOOST_CHECK_EQUAL(host, "good.authority.here");
        count++;
        co_return inet_address("127.0.0.1");
    });

    vs.start_background_tasks();
    co_await sleep(milliseconds(20)); // wait for the first DNS refresh

    auto addrs = co_await vector_store_client_tester::resolve_hostname(vs, as.reset());
    BOOST_REQUIRE_EQUAL(addrs.size(), 1);
    BOOST_CHECK_EQUAL(print_addr(addrs[0]), "127.0.0.1");
    BOOST_CHECK_EQUAL(count, 1);
    count = 0;
    vector_store_client_tester::trigger_dns_resolver(vs);
    vector_store_client_tester::trigger_dns_resolver(vs);
    vector_store_client_tester::trigger_dns_resolver(vs);
    vector_store_client_tester::trigger_dns_resolver(vs);
    vector_store_client_tester::trigger_dns_resolver(vs);
    co_await sleep(milliseconds(100)); // wait for the next DNS refresh

    addrs = co_await vector_store_client_tester::resolve_hostname(vs, as.reset());
    BOOST_REQUIRE_EQUAL(addrs.size(), 1);
    BOOST_CHECK_EQUAL(print_addr(addrs[0]), "127.0.0.1");
    BOOST_CHECK_GE(count, 1);
    BOOST_CHECK_LE(count, 2);

    co_await vs.stop();
}

/// DNS refresh could be aborted
SEASTAR_TEST_CASE(vector_store_client_test_dns_refresh_aborted) {
    auto cfg = config();
    cfg.vector_store_primary_uri.set("http://good.authority.here:6080");
    seastar::condition_variable wait_for_abort;
    auto as = abort_source_timeout(milliseconds(10));
    auto vs = vector_store_client{cfg};
    auto should_wait = true;
    configure(vs).with_dns_refresh_interval(milliseconds(10)).with_dns_resolver([&](auto const& host) -> future<std::optional<inet_address>> {
        BOOST_CHECK_EQUAL(host, "good.authority.here");
        if (should_wait) {
            should_wait = false;
            co_await wait_for_abort.when();
        }
        co_return inet_address("127.0.0.1");
    });

    vs.start_background_tasks();

    auto addrs = co_await vector_store_client_tester::resolve_hostname(vs, as.get());
    BOOST_CHECK(addrs.empty());
    wait_for_abort.signal();

    co_await vs.stop();
}

SEASTAR_TEST_CASE(vector_store_client_ann_test_disabled) {
    co_await do_with_cql_env([](cql_test_env& env) -> future<> {
        auto as = abort_source_timeout();
        auto schema = co_await create_test_table(env, "ks", "vs");
        auto& vs = env.vector_store_client().local();

        auto keys = co_await vs.ann("ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, rjson::empty_object(), as.reset());
        BOOST_REQUIRE(!keys);
        BOOST_CHECK(std::holds_alternative<vector_store_client::disabled>(keys.error()));
    });
}

SEASTAR_TEST_CASE(vector_store_client_test_ann_addr_unavailable) {
    auto cfg = make_config();
    cfg.db_config->vector_store_primary_uri.set("http://bad.authority.here:6080");
    co_await do_with_cql_env(
            [](cql_test_env& env) -> future<> {
                auto schema = co_await create_test_table(env, "ks", "vs");
                auto as = abort_source_timeout();
                auto& vs = env.vector_store_client().local();
                configure(vs)
                        .with_dns_refresh_interval(seconds(1))
                        .with_dns({{"bad.authority.here", std::nullopt}})
                        .with_wait_for_client_timeout(milliseconds(100));

                vs.start_background_tasks();

                auto keys = co_await vs.ann("ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, rjson::empty_object(), as.reset());
                BOOST_REQUIRE(!keys);
                BOOST_CHECK(std::holds_alternative<vector_store_client::addr_unavailable>(keys.error()));
            },
            cfg);
}

SEASTAR_TEST_CASE(vector_store_client_test_ann_service_unavailable) {
    auto cfg = make_config();
    auto server = co_await make_unavailable_server();
    cfg.db_config->vector_store_primary_uri.set(format("http://good.authority.here:{}", server->port()));
    co_await do_with_cql_env(
            [&server](cql_test_env& env) -> future<> {
                auto schema = co_await create_test_table(env, "ks", "vs");
                auto as = abort_source_timeout();
                auto& vs = env.vector_store_client().local();
                configure(vs).with_dns_refresh_interval(seconds(1)).with_dns({{"good.authority.here", server->host()}});

                vs.start_background_tasks();

                auto keys = co_await vs.ann("ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, rjson::empty_object(), as.reset());
                BOOST_REQUIRE(!keys);
                BOOST_CHECK(std::holds_alternative<vector_store_client::service_unavailable>(keys.error()));
            },
            cfg)
            .finally([&server] {
                return server->stop();
            });
}

SEASTAR_TEST_CASE(vector_store_client_test_ann_service_aborted) {
    auto cfg = make_config();
    auto server = co_await make_unavailable_server();
    cfg.db_config->vector_store_primary_uri.set(format("http://good.authority.here:{}", server->port()));
    co_await do_with_cql_env(
            [&server](cql_test_env& env) -> future<> {
                auto schema = co_await create_test_table(env, "ks", "vs");
                auto as = abort_source_timeout();
                auto& vs = env.vector_store_client().local();
                configure(vs).with_dns_refresh_interval(milliseconds(10)).with_dns_resolver([&server](auto const& host) -> future<std::optional<inet_address>> {
                    BOOST_CHECK_EQUAL(host, "good.authority.here");
                    co_await sleep(milliseconds(100));
                    co_return inet_address(server->host());
                });

                vs.start_background_tasks();

                auto keys = co_await vs.ann("ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, rjson::empty_object(), as.reset(milliseconds(10)));

                BOOST_REQUIRE(!keys);
                BOOST_CHECK(std::holds_alternative<vector_store_client::aborted>(keys.error()));
            },
            cfg)
            .finally([&server] {
                return server->stop();
            });
}

SEASTAR_TEST_CASE(vector_store_client_test_ann_request) {
    auto server = co_await make_vs_mock_server();
    auto cfg = make_config();
    cfg.db_config->vector_store_primary_uri.set(format("http://good.authority.here:{}", server->port()));
    co_await do_with_cql_env(
            [&server](cql_test_env& env) -> future<> {
                auto schema = co_await create_test_table(env, "ks", "idx");
                auto as = abort_source_timeout();
                auto& vs = env.vector_store_client().local();
                configure(vs).with_dns_refresh_interval(seconds(1)).with_dns({{"good.authority.here", "127.0.0.1"}});

                vs.start_background_tasks();

                // server responds with 404 - client should return service_error
                server->next_ann_response({status_type::not_found, R"("idx2 not found")"});
                auto keys = co_await vs.ann("ks", "idx2", schema, std::vector<float>{0.3, 0.2, 0.1}, 1, rjson::empty_object(), as.reset());
                BOOST_REQUIRE(!server->ann_requests().empty());
                BOOST_REQUIRE_EQUAL(server->ann_requests().back().body, R"({"vector":[0.3,0.2,0.1],"limit":1})");
                BOOST_REQUIRE_EQUAL(server->ann_requests().back().path, "/api/v1/indexes/ks/idx2/ann");
                BOOST_REQUIRE(!keys);
                auto* err = std::get_if<vector_store_client::service_error>(&keys.error());
                BOOST_CHECK(err != nullptr);
                BOOST_CHECK_EQUAL(err->status, status_type::not_found);
                BOOST_CHECK_EQUAL(err->message, "idx2 not found");

                // missing primary_keys in the reply - service should return format error
                server->next_ann_response({status_type::ok, R"({"primary_keys1":{"pk1":[5,6],"pk2":[7,8],"ck1":[9,1],"ck2":[2,3]},"similarity_scores":[0.1,0.2]})"});
                keys = co_await vs.ann("ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, rjson::empty_object(), as.reset());
                BOOST_REQUIRE(!server->ann_requests().empty());
                BOOST_REQUIRE_EQUAL(server->ann_requests().back().body, R"({"vector":[0.1,0.2,0.3],"limit":2})");
                BOOST_REQUIRE_EQUAL(server->ann_requests().back().path, "/api/v1/indexes/ks/idx/ann");
                BOOST_REQUIRE(!keys);
                BOOST_CHECK(std::holds_alternative<vector_store_client::service_reply_format_error>(keys.error()));

                // with routing explicitly disabled (as Alternator does), "routing":false
                // must be sent; with the default (routing enabled, as CQL relies on),
                // the field is omitted entirely, as checked above.
                keys = co_await vs.ann(
                        "ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, rjson::empty_object(), as.reset(), /*routing=*/false);
                BOOST_REQUIRE(!server->ann_requests().empty());
                BOOST_REQUIRE_EQUAL(server->ann_requests().back().body, R"({"vector":[0.1,0.2,0.3],"limit":2,"routing":false})");
                BOOST_REQUIRE(!keys);
                BOOST_CHECK(std::holds_alternative<vector_store_client::service_reply_format_error>(keys.error()));

                // missing similarity_scores in the reply - service should return format error
                server->next_ann_response({status_type::ok, R"({"primary_keys":{"pk1":[5,6],"pk2":[7,8],"ck1":[9,1],"ck2":[2,3]},"similarity_scores1":[0.1,0.2]})"});
                keys = co_await vs.ann("ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, rjson::empty_object(), as.reset());
                BOOST_REQUIRE(!keys);
                BOOST_CHECK(std::holds_alternative<vector_store_client::service_reply_format_error>(keys.error()));

                // missing pk1 key in the reply - service should return format error
                server->next_ann_response({status_type::ok, R"({"primary_keys":{"pk11":[5,6],"pk2":[7,8],"ck1":[9,1],"ck2":[2,3]},"similarity_scores":[0.1,0.2]})"});
                keys = co_await vs.ann("ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, rjson::empty_object(), as.reset());
                BOOST_REQUIRE(!keys);
                BOOST_CHECK(std::holds_alternative<vector_store_client::service_reply_format_error>(keys.error()));

                // missing ck1 key in the reply - service should return format error
                server->next_ann_response({status_type::ok, R"({"primary_keys":{"pk1":[5,6],"pk2":[7,8],"ck11":[9,1],"ck2":[2,3]},"similarity_scores":[0.1,0.2]})"});
                keys = co_await vs.ann("ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, rjson::empty_object(), as.reset());
                BOOST_REQUIRE(!keys);
                BOOST_CHECK(std::holds_alternative<vector_store_client::service_reply_format_error>(keys.error()));

                // wrong size of pk2 key in the reply - service should return format error
                server->next_ann_response({status_type::ok, R"({"primary_keys":{"pk1":[5,6],"pk2":[7],"ck1":[9,1],"ck2":[2,3]},"similarity_scores":[0.1,0.2]})"});
                keys = co_await vs.ann("ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, rjson::empty_object(), as.reset());
                BOOST_REQUIRE(!keys);
                BOOST_CHECK(std::holds_alternative<vector_store_client::service_reply_format_error>(keys.error()));

                // wrong size of ck2 key in the reply - service should return format error
                server->next_ann_response({status_type::ok, R"({"primary_keys":{"pk1":[5,6],"pk2":[7,8],"ck1":[9,1],"ck2":[2]},"similarity_scores":[0.1,0.2]})"});
                keys = co_await vs.ann("ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, rjson::empty_object(), as.reset());
                BOOST_REQUIRE(!keys);
                BOOST_CHECK(std::holds_alternative<vector_store_client::service_reply_format_error>(keys.error()));

                // wrong size of similarity_scores in the reply - service should return format error
                server->next_ann_response({status_type::ok, R"({"primary_keys":{"pk1":[5,6],"pk2":[7,8],"ck1":[9,1],"ck2":[2,3]},"similarity_scores":[0.1,0.2,0.3]})"});
                keys = co_await vs.ann("ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, rjson::empty_object(), as.reset());
                BOOST_REQUIRE(!keys);
                BOOST_CHECK(std::holds_alternative<vector_store_client::service_reply_format_error>(keys.error()));

                // correct reply - service should return keys
                server->next_ann_response({status_type::ok, CORRECT_RESPONSE_FOR_TEST_TABLE});
                keys = co_await vs.ann("ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, rjson::empty_object(), as.reset());
                BOOST_REQUIRE(keys);
                BOOST_REQUIRE_EQUAL(keys->size(), 2);
                BOOST_CHECK_EQUAL(seastar::format("{}", keys->at(0).partition.key().explode()), "[05, 07]");
                BOOST_CHECK_EQUAL(seastar::format("{}", keys->at(0).clustering.explode()), "[09, 02]");
                BOOST_CHECK_EQUAL(seastar::format("{}", keys->at(1).partition.key().explode()), "[06, 08]");
                BOOST_CHECK_EQUAL(seastar::format("{}", keys->at(1).clustering.explode()), "[01, 03]");
            },
            cfg)
            .finally([&server] {
                return server->stop();
            });
}

/// ann()'s return_columns parameter, and the "column_values" member the
/// vector store replies with for it.
SEASTAR_TEST_CASE(vector_store_client_test_ann_column_values) {
    auto server = co_await make_vs_mock_server();
    auto cfg = make_config();
    cfg.db_config->vector_store_primary_uri.set(format("http://good.authority.here:{}", server->port()));
    co_await do_with_cql_env(
            [&server](cql_test_env& env) -> future<> {
                auto schema = co_await create_test_table(env, "ks", "idx");
                auto as = abort_source_timeout();
                auto& vs = env.vector_store_client().local();
                configure(vs).with_dns_refresh_interval(seconds(1)).with_dns({{"good.authority.here", "127.0.0.1"}});

                vs.start_background_tasks();

                // The two-row "primary_keys"/"similarity_scores" part shared by
                // all the replies below - only their "column_values" differs.
                constexpr auto KEYS_AND_SCORES = R"("primary_keys":{"pk1":[5,6],"pk2":[7,8],"ck1":[9,1],"ck2":[2,3]},"similarity_scores":[0.1,0.2])";
                auto const return_columns = std::vector<std::string>{"a", "b"};
                auto ann = [&](const sstring& column_values) {
                    server->next_ann_response({status_type::ok, format("{{{},{}}}", KEYS_AND_SCORES, column_values)});
                    return vs.ann("ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, rjson::empty_object(), as.reset(),
                            /*routing=*/false, return_columns);
                };

                // correct reply - the requested columns are sent in the request,
                // and their values returned in each key's column_values. A null
                // (here, "a" in the second row) means the column had no stored
                // value for that row, and is left out of the map.
                auto keys = co_await ann(R"("column_values":{"a":["x",null],"b":[1,2]})");
                BOOST_REQUIRE(!server->ann_requests().empty());
                BOOST_REQUIRE_EQUAL(
                        server->ann_requests().back().body, R"({"vector":[0.1,0.2,0.3],"limit":2,"routing":false,"return_columns":["a","b"]})");
                BOOST_REQUIRE(keys);
                BOOST_REQUIRE_EQUAL(keys->size(), 2);
                BOOST_REQUIRE_EQUAL(keys->at(0).column_values.size(), 2);
                BOOST_CHECK_EQUAL(rjson::print(keys->at(0).column_values.at("a")), R"("x")");
                BOOST_CHECK_EQUAL(rjson::print(keys->at(0).column_values.at("b")), "1");
                BOOST_REQUIRE_EQUAL(keys->at(1).column_values.size(), 1);
                BOOST_CHECK_EQUAL(rjson::print(keys->at(1).column_values.at("b")), "2");

                // a requested column missing from "column_values" entirely means
                // it had no stored value in any of the rows - not an error.
                keys = co_await ann(R"("column_values":{"b":[1,2]})");
                BOOST_REQUIRE(keys);
                BOOST_REQUIRE_EQUAL(keys->size(), 2);
                BOOST_REQUIRE_EQUAL(keys->at(0).column_values.size(), 1);
                BOOST_CHECK_EQUAL(rjson::print(keys->at(0).column_values.at("b")), "1");

                // but a column which *is* there must be an array with an entry
                // for every row - anything else is a malformed reply, and must
                // not be silently read as "no value for this row".
                keys = co_await ann(R"("column_values":{"a":42,"b":[1,2]})");
                BOOST_REQUIRE(!keys);
                BOOST_CHECK(std::holds_alternative<vector_store_client::service_reply_format_error>(keys.error()));

                keys = co_await ann(R"("column_values":{"a":{"x":1},"b":[1,2]})");
                BOOST_REQUIRE(!keys);
                BOOST_CHECK(std::holds_alternative<vector_store_client::service_reply_format_error>(keys.error()));

                keys = co_await ann(R"("column_values":{"a":["x"],"b":[1,2]})");
                BOOST_REQUIRE(!keys);
                BOOST_CHECK(std::holds_alternative<vector_store_client::service_reply_format_error>(keys.error()));

                // "column_values" is required when return_columns isn't empty,
                // and must be an object
                keys = co_await ann(R"("column_values1":{"a":["x","y"],"b":[1,2]})");
                BOOST_REQUIRE(!keys);
                BOOST_CHECK(std::holds_alternative<vector_store_client::service_reply_format_error>(keys.error()));

                keys = co_await ann(R"("column_values":[])");
                BOOST_REQUIRE(!keys);
                BOOST_CHECK(std::holds_alternative<vector_store_client::service_reply_format_error>(keys.error()));

                // with no return_columns (CQL's use of ann()) nothing is asked
                // for and nothing is parsed, even if the reply does have a
                // (here, malformed) "column_values"
                server->next_ann_response({status_type::ok, format(R"({{{},"column_values":{{"a":42}}}})", KEYS_AND_SCORES)});
                keys = co_await vs.ann("ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, rjson::empty_object(), as.reset());
                BOOST_REQUIRE_EQUAL(server->ann_requests().back().body, R"({"vector":[0.1,0.2,0.3],"limit":2})");
                BOOST_REQUIRE(keys);
                BOOST_REQUIRE_EQUAL(keys->size(), 2);
                BOOST_CHECK(keys->at(0).column_values.empty());
                BOOST_CHECK(keys->at(1).column_values.empty());
            },
            cfg)
            .finally([&server] {
                return server->stop();
            });
}

SEASTAR_TEST_CASE(vector_store_client_test_filtering_ann_request) {
    auto server = co_await make_vs_mock_server();
    auto cfg = make_config();
    cfg.db_config->vector_store_primary_uri.set(format("http://good.authority.here:{}", server->port()));
    co_await do_with_cql_env(
            [&server](cql_test_env& env) -> future<> {
                auto schema = co_await create_test_table(env, "ks", "idx");
                auto as = abort_source_timeout();
                auto& vs = env.vector_store_client().local();
                configure(vs).with_dns_refresh_interval(seconds(1)).with_dns({{"good.authority.here", "127.0.0.1"}});

                vs.start_background_tasks();

                // correct reply - service should return keys
                server->next_ann_response({status_type::ok, R"({"primary_keys":{"pk1":[5],"pk2":[7],"ck1":[9],"ck2":[2]},"similarity_scores":[0.1]})"});
                auto filter = rjson::parse(R"({"restrictions":[{"type":"==","lhs":"pk1","rhs":5}],"allow_filtering":false})");
                auto keys = co_await vs.ann("ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, filter, as.reset());
                BOOST_REQUIRE(keys);
                BOOST_REQUIRE_EQUAL(keys->size(), 1);
                BOOST_CHECK_EQUAL(seastar::format("{}", keys->at(0).partition.key().explode()), "[05, 07]");
                BOOST_CHECK_EQUAL(seastar::format("{}", keys->at(0).clustering.explode()), "[09, 02]");
            },
            cfg)
            .finally([&server] {
                return server->stop();
            });
}

SEASTAR_TEST_CASE(vector_store_client_test_filtering_ann_cql) {
    // Similar to `vector_store_client_test_filtering_ann_request`,
    // but uses CQL query to verify that the WHERE clause expression (this time with IN operator) is handled correctly.
    using namespace test::vector_search;
    auto server = co_await make_vs_mock_server();
    auto cfg = make_config();
    cfg.db_config->vector_store_primary_uri.set(format("http://good.authority.here:{}", server->port()));
    co_await do_with_cql_env(
            [&server](cql_test_env& env) -> future<> {
                auto schema = co_await create_test_table(env, "ks", "idx");
                // Create the vector index and insert test data
                co_await env.execute_cql("CREATE CUSTOM INDEX embedding_idx ON ks.idx (embedding) USING 'vector_index'");
                co_await env.execute_cql("INSERT INTO ks.idx (pk1, pk2, ck1, ck2, embedding) VALUES (5, 7, 9, 2, [0.1, 0.2, 0.3])");

                auto& vs = env.vector_store_client().local();
                configure(vs).with_dns({{"good.authority.here", "127.0.0.1"}});
                vs.start_background_tasks();

                // Mock response - service should return keys matching the WHERE filter
                server->next_ann_response({http::reply::status_type::ok, R"({"primary_keys":{"pk1":[5],"pk2":[7],"ck1":[9],"ck2":[2]},"similarity_scores":[0.1]})"});

                // Execute CQL query with WHERE clause filter
                auto msg = co_await env.execute_cql("SELECT pk1, pk2, ck1, ck2 FROM ks.idx WHERE pk1 IN (5, 6) ORDER BY embedding ANN OF [0.1, 0.2, 0.3] LIMIT 2");

                // Process results - expect 1 row with values [5, 7, 9, 2]
                assert_that(msg).is_rows().with_rows({{
                    {byte_type->decompose(int8_t(5))},
                    {byte_type->decompose(int8_t(7))},
                    {byte_type->decompose(int8_t(9))},
                    {byte_type->decompose(int8_t(2))},
                }});
            },
            cfg)
            .finally([&server] {
                return server->stop();
            });
}

SEASTAR_TEST_CASE(vector_store_client_uri_update_to_empty) {
    auto cfg = config();
    auto count = 0;
    cfg.vector_store_primary_uri.set("http://good.authority.here:6080");
    auto vs = vector_store_client{cfg};
    auto DNS_REFRESH_INTERVAL = milliseconds(5);
    configure(vs).with_dns_refresh_interval(DNS_REFRESH_INTERVAL).with_dns_resolver([&count](auto const& host) -> future<std::optional<inet_address>> {
        count++;
        co_return inet_address(format("127.0.0.0"));
    });
    vs.start_background_tasks();

    // Wait for initial DNS resolution
    BOOST_CHECK(co_await repeat_until([&]() -> future<bool> {
        co_return count > 0;
    }));

    cfg.vector_store_primary_uri.set("");
    vector_store_client_tester::trigger_dns_resolver(vs);
    co_await sleep(DNS_REFRESH_INTERVAL * 2); // wait for the next DNS refresh

    BOOST_CHECK(vs.is_disabled());
    // DNS is not resolved again, after URI is set to empty
    BOOST_CHECK_EQUAL(count, 1);

    co_await vs.stop();
}

SEASTAR_TEST_CASE(vector_store_client_uri_update_to_non_empty) {
    auto cfg = config();
    std::vector<std::string> resolved;
    auto vs = vector_store_client{cfg};
    configure(vs).with_dns_refresh_interval(milliseconds(10)).with_dns_resolver([&resolved](auto const& host) -> future<std::optional<inet_address>> {
        resolved.push_back(host);
        co_return inet_address("127.0.0.1");
    });

    vs.start_background_tasks();

    cfg.vector_store_primary_uri.set("http://good.authority.here:6080");

    BOOST_CHECK(!vs.is_disabled());
    // Wait for the DNS resolver to be called
    BOOST_CHECK(co_await repeat_until(std::chrono::seconds(1), [&]() -> future<bool> {
        co_return resolved.size() > 0;
    }));
    BOOST_CHECK_EQUAL(resolved.back(), "good.authority.here");
    co_await vs.stop();
}

SEASTAR_TEST_CASE(vector_store_client_uri_update_to_invalid) {
    auto cfg = config();
    cfg.vector_store_primary_uri.set("http://good.authority.here:6080");
    auto vs = vector_store_client{cfg};
    configure{vs};

    vs.start_background_tasks();

    cfg.vector_store_primary_uri.set("invalid-uri");

    // vs becomes disabled
    BOOST_CHECK(vs.is_disabled());
    co_await vs.stop();
}

SEASTAR_TEST_CASE(vector_store_client_uri_update) {
    // Test verifies that when vector store uri is update, the client
    // will switch to the new uri within the DNS refresh interval.
    auto s1 = co_await make_vs_mock_server();
    auto s2 = co_await make_vs_mock_server();

    auto cfg = make_config();
    cfg.db_config->vector_store_primary_uri.set(format("http://good.authority.here:{}", s1->port()));
    co_await do_with_cql_env(
            [&](cql_test_env& env) -> future<> {
                auto as = abort_source_timeout();
                auto schema = co_await create_test_table(env, "ks", "idx");
                auto& vs = env.vector_store_client().local();
                constexpr auto DNS_REFRESH_INTERVAL = std::chrono::milliseconds(10);
                configure(vs).with_dns_refresh_interval(DNS_REFRESH_INTERVAL).with_dns({{"good.authority.here", "127.0.0.1"}});

                vs.start_background_tasks();

                // Change URI setting to point to s2
                env.db_config().vector_store_primary_uri.set(format("http://good.authority.here:{}", s2->port()));

                // Wait until requests are handled by s2
                // To avoid race condition we wait twice long as DNS refresh interval before checking the result.
                BOOST_CHECK(co_await repeat_until(DNS_REFRESH_INTERVAL * 2, [&]() -> future<bool> {
                    auto keys = co_await vs.ann("ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, rjson::empty_object(), as.reset());
                    BOOST_CHECK(keys);
                    co_return s2->ann_requests().size() > 0;
                }));
            },
            cfg)
            .finally(seastar::coroutine::lambda([&s1, &s2] -> future<> {
                co_await s1->stop();
                co_await s2->stop();
            }));
}

SEASTAR_TEST_CASE(vector_store_client_multiple_ips_high_availability) {

    auto responding_s = co_await make_vs_mock_server();
    auto unavail_s = co_await make_unavailable_server(responding_s->port());

    auto cfg = make_config();
    cfg.db_config->vector_store_primary_uri.set(format("http://good.authority.here:{}", responding_s->port()));
    co_await do_with_cql_env(
            [&](cql_test_env& env) -> future<> {
                auto as = abort_source_timeout();
                auto schema = co_await create_test_table(env, "ks", "idx");
                auto& vs = env.vector_store_client().local();
                configure(vs).with_dns({{"good.authority.here", std::vector<std::string>{unavail_s->host(), responding_s->host()}}});
                vs.start_background_tasks();
                std::expected<vector_store_client::primary_keys, vector_store_client::ann_error> keys;

                // Because requests are distributed in random order due to load balancing,
                // repeat the ANN query until the unavailable server is queried.
                BOOST_CHECK(co_await repeat_until([&]() -> future<bool> {
                    keys = co_await vs.ann("ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, rjson::empty_object(), as.reset());
                    co_return unavail_s->connections().size() > 1;
                }));

                // The query is successful because the client falls back to the available server
                // when the attempt to connect to the unavailable one fails.
                BOOST_CHECK(keys);
            },
            cfg)
            .finally(seastar::coroutine::lambda([&responding_s, &unavail_s] -> future<> {
                co_await responding_s->stop();
                co_await unavail_s->stop();
            }));
}

SEASTAR_TEST_CASE(vector_store_client_multiple_ips_load_balancing) {

    auto s1 = co_await make_vs_mock_server();
    auto s2 = co_await make_vs_mock_server(s1->port());

    auto cfg = make_config();
    cfg.db_config->vector_store_primary_uri.set(format("http://good.authority.here:{}", s1->port()));
    co_await do_with_cql_env(
            [&](cql_test_env& env) -> future<> {
                auto as = abort_source_timeout();
                auto schema = co_await create_test_table(env, "ks", "idx");
                auto& vs = env.vector_store_client().local();
                configure(vs).with_dns({{"good.authority.here", std::vector<std::string>{s1->host(), s2->host()}}});
                vs.start_background_tasks();

                // Wait until requests are handled by both servers.
                // The load balancing algorithm is random, so we send requests in a loop
                // until both servers have received at least one, verifying that load is distributed.
                BOOST_CHECK(co_await repeat_until([&]() -> future<bool> {
                    auto keys = co_await vs.ann("ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, rjson::empty_object(), as.reset());
                    BOOST_CHECK(keys);
                    co_return !s1->ann_requests().empty() && !s2->ann_requests().empty();
                }));
            },
            cfg)
            .finally(seastar::coroutine::lambda([&s1, &s2] -> future<> {
                co_await s1->stop();
                co_await s2->stop();
            }));
}

SEASTAR_TEST_CASE(vector_store_client_multiple_uris_high_availability) {

    auto responding_s = co_await make_vs_mock_server();
    auto unavail_s = co_await make_unavailable_server();

    auto cfg = make_config();
    cfg.db_config->vector_store_primary_uri.set(format("http://s1.node:{},http://s2.node:{}", unavail_s->port(), responding_s->port()));
    co_await do_with_cql_env(
            [&](cql_test_env& env) -> future<> {
                auto as = abort_source_timeout();
                auto schema = co_await create_test_table(env, "ks", "idx");
                auto& vs = env.vector_store_client().local();
                configure(vs).with_dns({{"s1.node", std::vector<std::string>{unavail_s->host()}}, {"s2.node", std::vector<std::string>{responding_s->host()}}});
                vs.start_background_tasks();
                std::expected<vector_store_client::primary_keys, vector_store_client::ann_error> keys;

                // Because requests are distributed in random order due to load balancing,
                // repeat the ANN query until the unavailable server is queried.
                BOOST_CHECK(co_await repeat_until([&]() -> future<bool> {
                    keys = co_await vs.ann("ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, rjson::empty_object(), as.reset());
                    co_return unavail_s->connections().size() > 1;
                }));

                // The query is successful because the client falls back to the available server
                // when the attempt to connect to the unavailable one fails.
                BOOST_CHECK(keys);
            },
            cfg)
            .finally(seastar::coroutine::lambda([&responding_s, &unavail_s] -> future<> {
                co_await responding_s->stop();
                co_await unavail_s->stop();
            }));
}

SEASTAR_TEST_CASE(vector_store_client_multiple_uris_load_balancing) {

    auto s1 = co_await make_vs_mock_server();
    auto s2 = co_await make_vs_mock_server();

    auto cfg = make_config();
    cfg.db_config->vector_store_primary_uri.set(format("http://s1.node:{},http://s2.node:{}", s1->port(), s2->port()));
    co_await do_with_cql_env(
            [&](cql_test_env& env) -> future<> {
                auto as = abort_source_timeout();
                auto schema = co_await create_test_table(env, "ks", "idx");
                auto& vs = env.vector_store_client().local();
                configure(vs).with_dns({{"s1.node", std::vector<std::string>{s1->host()}}, {"s2.node", std::vector<std::string>{s2->host()}}});
                vs.start_background_tasks();

                // Wait until requests are handled by both servers.
                // The load balancing algorithm is random, so we send requests in a loop
                // until both servers have received at least one, verifying that load is distributed.
                BOOST_CHECK(co_await repeat_until([&]() -> future<bool> {
                    auto keys = co_await vs.ann("ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, rjson::empty_object(), as.reset());
                    BOOST_CHECK(keys);
                    co_return !s1->ann_requests().empty() && !s2->ann_requests().empty();
                }));
            },
            cfg)
            .finally(seastar::coroutine::lambda([&s1, &s2] -> future<> {
                co_await s1->stop();
                co_await s2->stop();
            }));
}

SEASTAR_TEST_CASE(vector_search_metrics_test) {

    auto cfg = make_config();
    cfg.db_config->vector_store_primary_uri.set("http://good.authority.here:6080");
    co_await do_with_cql_env(
            [](cql_test_env& env) -> future<> {
                auto as = abort_source_timeout();
                auto schema = co_await create_test_table(env, "ks", "test");
                auto result = co_await env.execute_cql("CREATE CUSTOM INDEX idx ON ks.test (embedding) USING 'vector_index'");
                result.get()->throw_if_exception();
                auto& vs = env.vector_store_client().local();
                configure{vs};
                vs.start_background_tasks();

                co_await vector_store_client_tester::resolve_hostname(vs, as.reset());

                auto metrics = seastar::metrics::impl::get_values();
                BOOST_CHECK_EQUAL(get_metrics_value("vector_store_dns_refreshes", metrics)->i(), 1);
            },
            cfg);
}

SEASTAR_TEST_CASE(vector_store_client_node_recovery_after_backoff) {
    auto unavail_server = co_await make_unavailable_server();
    std::unique_ptr<vs_mock_server> avail_server;
    constexpr auto HOSTNAME = "server.node";

    auto cfg = make_config();
    cfg.db_config->vector_store_primary_uri.set(format("http://{}:{}", HOSTNAME, unavail_server->port()));
    co_await do_with_cql_env(
            [&](cql_test_env& env) -> future<> {
                auto as = abort_source_timeout();
                auto schema = co_await create_test_table(env, "ks", "idx");
                auto& vs = env.vector_store_client().local();
                configure(vs).with_dns({{HOSTNAME, std::vector<std::string>{unavail_server->host()}}});
                vs.start_background_tasks();

                // Send request to unavailable node - this will put the node to backoff.
                auto result = co_await vs.ann("ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, rjson::empty_object(), as.reset());

                BOOST_CHECK(!result);
                BOOST_CHECK(std::holds_alternative<vector_store_client::service_unavailable>(result.error()));

                // Replace the unavailable server with an available one.
                avail_server = std::make_unique<vs_mock_server>();
                co_await avail_server->start(co_await unavail_server->take_socket());

                // Wait until node is taken out of the backoff state and used for requests again.
                BOOST_CHECK(co_await repeat_until([&]() -> future<bool> {
                    auto result = co_await vs.ann("ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, rjson::empty_object(), as.reset());
                    co_return result.has_value();
                }));
            },
            cfg)
            .finally(coroutine::lambda([&] -> future<> {
                co_await unavail_server->stop();
                if (avail_server) {
                    co_await avail_server->stop();
                }
            }));
}

SEASTAR_TEST_CASE(vector_store_client_single_status_check_after_concurrent_failures) {
    using keys = std::expected<vector_store_client::primary_keys, vector_store_client::ann_error>;

    auto unavail_s = co_await make_unavailable_server();
    auto cfg = make_config();
    cfg.db_config->vector_store_primary_uri.set(format("http://unavail.node:{}", unavail_s->port()));
    co_await do_with_cql_env(
            [&](cql_test_env& env) -> future<> {
                std::vector<future<keys>> requests;
                unavail_s->auto_shutdown_off();
                constexpr auto NUM_OF_PARALLEL_REQUESTS = 50;
                auto as = abort_source_timeout();
                auto schema = co_await create_test_table(env, "ks", "idx");
                auto& vs = env.vector_store_client().local();
                configure(vs).with_dns({{"unavail.node", std::vector<std::string>{unavail_s->host()}}});
                vs.start_background_tasks();

                for (int i = 0; i < NUM_OF_PARALLEL_REQUESTS; ++i) {
                    requests.push_back(vs.ann("ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, rjson::empty_object(), as.reset()));
                }
                // Wait for all requests to establish a connection with the server.
                co_await repeat_until([&unavail_s]() -> future<bool> {
                    co_return unavail_s->connections().size() == NUM_OF_PARALLEL_REQUESTS;
                });
                // Shutdown all connections, causing all requests to fail.
                // The number of connections will drop to zero.
                co_await unavail_s->shutdown_all_and_clear();
                // Wait for all requests to complete.
                co_await when_all(requests.begin(), requests.end());

                // After the backoff period, a single status check is expected to verify node recovery.
                // The test server keeps the subsequent status check connection open (auto_shutdown_off()).
                // This prevents the client's backoff mechanism from sending another status request
                // while the first one is pending, ensuring that exactly one new connection is made.
                // This makes the test assertion deterministic.
                BOOST_CHECK(co_await repeat_until([&]() -> future<bool> {
                    co_return unavail_s->connections().size() == 1;
                }));
            },
            cfg)
            .finally(coroutine::lambda([&] -> future<> {
                co_await unavail_s->stop();
            }));
}

SEASTAR_TEST_CASE(vector_store_client_updates_backoff_max_time_from_read_connection_timeout_cfg) {
    auto unavail_s = co_await make_unavailable_server();
    auto cfg = make_config();
    cfg.db_config->vector_store_primary_uri.set(format("http://unavail.node:{}", unavail_s->port()));
    co_await do_with_cql_env(
            [&](cql_test_env& env) -> future<> {
                auto as = abort_source_timeout();
                auto schema = co_await create_test_table(env, "ks", "idx");
                auto& vs = env.vector_store_client().local();
                configure(vs).with_dns({{"unavail.node", std::vector<std::string>{unavail_s->host()}}});
                vs.start_background_tasks();

                // Set request timeout to 100ms, hence max backoff time is 2x100ms = 200ms.
                cfg.db_config->vector_store_unreachable_node_detection_time_in_ms.set(100);
                // Trigger status checking by making ANN request to unavailable server.
                auto result = co_await vs.ann("ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, rjson::empty_object(), as.reset());
                BOOST_CHECK(!result);
                co_await repeat_until([&unavail_s]() -> future<bool> {
                    // Wait for 1 ANN request + 4 status check connections (5 total)
                    co_return unavail_s->connections().size() > 4;
                });

                // Verify backoff timing between status check connections.
                // Skip the first connection (ANN request) and analyze status check intervals.
                // The server timestamps a connection before it shuts it down, and the client sleeps
                // only after it sees the shutdown, so an interval is never shorter than the sleep.
                auto duration_between_1st_and_2nd_status_check = std::chrono::duration_cast<std::chrono::milliseconds>(
                        unavail_s->connections().at(2).timestamp - unavail_s->connections().at(1).timestamp);
                BOOST_CHECK_GE(duration_between_1st_and_2nd_status_check, std::chrono::milliseconds(100));
                BOOST_CHECK_LT(duration_between_1st_and_2nd_status_check, std::chrono::milliseconds(200));
                auto duration_between_2nd_and_3rd_status_check = std::chrono::duration_cast<std::chrono::milliseconds>(
                        unavail_s->connections().at(3).timestamp - unavail_s->connections().at(2).timestamp);
                // Max backoff time reached at 200ms, so subsequent status checks use fixed 200ms intervals.
                BOOST_CHECK_GE(duration_between_2nd_and_3rd_status_check, std::chrono::milliseconds(200)); // 200ms = 100ms * 2
                BOOST_CHECK_LT(duration_between_2nd_and_3rd_status_check, std::chrono::milliseconds(400));
                auto duration_between_3rd_and_4th_status_check = std::chrono::duration_cast<std::chrono::milliseconds>(
                        unavail_s->connections().at(4).timestamp - unavail_s->connections().at(3).timestamp);
                BOOST_CHECK_GE(duration_between_3rd_and_4th_status_check, std::chrono::milliseconds(200));
                BOOST_CHECK_LT(duration_between_3rd_and_4th_status_check, std::chrono::milliseconds(400));
            },
            cfg)
            .finally(coroutine::lambda([&] -> future<> {
                co_await unavail_s->stop();
            }));
}

SEASTAR_TEST_CASE(vector_store_client_secondary_uri) {
    auto primary = co_await make_unavailable_server();
    auto secondary = co_await make_vs_mock_server();
    auto cfg = make_config();
    cfg.db_config->vector_store_primary_uri.set(format("http://primary.node:{}", primary->port()));
    cfg.db_config->vector_store_secondary_uri.set(format("http://secondary.node:{}", secondary->port()));
    co_await do_with_cql_env(
            [&](cql_test_env& env) -> future<> {
                auto as = abort_source_timeout();
                auto schema = co_await create_test_table(env, "ks", "idx");
                auto& vs = env.vector_store_client().local();
                configure(vs).with_dns(
                        {{"primary.node", std::vector<std::string>{primary->host()}}, {"secondary.node", std::vector<std::string>{secondary->host()}}});
                vs.start_background_tasks();

                auto keys = co_await vs.ann("ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, rjson::empty_object(), as.reset());

                BOOST_CHECK(keys);
            },
            cfg)
            .finally(coroutine::lambda([&] -> future<> {
                co_await primary->stop();
                co_await secondary->stop();
            }));
}

SEASTAR_TEST_CASE(vector_store_client_secondary_uri_only) {
    auto secondary = co_await make_vs_mock_server();
    auto cfg = make_config();
    cfg.db_config->vector_store_secondary_uri.set(format("http://secondary.node:{}", secondary->port()));
    co_await do_with_cql_env(
            [&](cql_test_env& env) -> future<> {
                auto as = abort_source_timeout();
                auto schema = co_await create_test_table(env, "ks", "idx");
                auto& vs = env.vector_store_client().local();
                configure(vs).with_dns({{"secondary.node", std::vector<std::string>{secondary->host()}}});
                vs.start_background_tasks();

                auto keys = co_await vs.ann("ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, rjson::empty_object(), as.reset());

                BOOST_CHECK(keys);
            },
            cfg)
            .finally(coroutine::lambda([&] -> future<> {
                co_await secondary->stop();
            }));
}

SEASTAR_TEST_CASE(vector_store_client_https) {
    certificates certs;
    auto server = co_await make_vs_mock_server(co_await make_server_credentials(certs));
    auto cfg = make_config();
    cfg.db_config->vector_store_primary_uri.set(format("https://{}:{}", certs.server_cert_cn(), server->port()));
    cfg.db_config->vector_store_encryption_options.set({{"truststore", certs.ca_cert_file()}});
    co_await do_with_cql_env(
            [&](cql_test_env& env) -> future<> {
                auto as = abort_source_timeout();
                auto schema = co_await create_test_table(env, "ks", "idx");
                auto& vs = env.vector_store_client().local();
                configure(vs).with_dns({{certs.server_cert_cn(), std::vector<std::string>{server->host()}}});
                vs.start_background_tasks();

                auto keys = co_await vs.ann("ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, rjson::empty_object(), as.reset());

                if (!keys) {
                    BOOST_FAIL("Expected successful ANN result, but got error: " << std::visit(vector_search::error_visitor{}, keys.error()));
                }
            },
            cfg)
            .finally(seastar::coroutine::lambda([&] -> future<> {
                co_await server->stop();
            }));
}

SEASTAR_TEST_CASE(vector_store_client_https_rewrite_ca_cert) {
    auto broken_cert = co_await seastar::make_tmp_file();
    certificates certs;
    auto server = co_await make_vs_mock_server(co_await make_server_credentials(certs));
    auto cfg = make_config();
    cfg.db_config->vector_store_primary_uri.set(format("https://{}:{}", certs.server_cert_cn(), server->port()));
    cfg.db_config->vector_store_encryption_options.set({{"truststore", broken_cert.get_path().string()}});
    co_await do_with_cql_env(
            [&](cql_test_env& env) -> future<> {
                co_await create_test_table(env, "ks", "idx");
                co_await env.vector_store_client().invoke_on_all([&](this auto, vector_store_client& vs) -> future<> {
                    configure(vs).with_dns({{certs.server_cert_cn(), std::vector<std::string>{server->host()}}});
                    vs.start_background_tasks();
                    co_return;
                });
                // Ensure using wrong CA cert
                co_await env.vector_store_client().invoke_on_all([&](this auto, vector_store_client& vs) -> future<> {
                    auto schema = env.local_db().find_schema("ks", "idx");
                    auto as = abort_source_timeout();
                    auto keys = co_await vs.ann("ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, rjson::empty_object(), as.reset());
                    BOOST_REQUIRE(!keys);
                });

                // Copy good cert file to wrong cert file to simulate cert update/rewrite
                std::filesystem::copy_file(
                        std::string(certs.ca_cert_file()), std::string(broken_cert.get_path().string()), std::filesystem::copy_options::overwrite_existing);

                // Wait for the truststore to reload the updated cert on all shards before attempting ANN requests.
                // This avoids a race where an ANN request initiates a TLS handshake using the old (broken) credentials
                // while the reload is still in progress, which can cause a long hang due to TLS handshake timeout.
                co_await env.vector_store_client().invoke_on_all([&](this auto, vector_store_client& vs) -> future<> {
                    BOOST_CHECK(co_await repeat_until([&]() -> future<bool> {
                        co_return vector_store_client_tester::truststore_reload_count(vs) >= 1;
                    }));
                });

                // Wait for the client to succeed with the reloaded CA cert
                co_await env.vector_store_client().invoke_on_all([&](this auto, vector_store_client& vs) -> future<> {
                    auto schema = env.local_db().find_schema("ks", "idx");
                    auto as = abort_source_timeout();
                    BOOST_CHECK(co_await repeat_until([&]() -> future<bool> {
                        auto keys = co_await vs.ann("ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, rjson::empty_object(), as.reset());
                        co_return keys.has_value();
                    }));
                });

                BOOST_CHECK(!server->status_requests().empty());
            },
            cfg)
            .finally(seastar::coroutine::lambda([&] -> future<> {
                co_await server->stop();
                co_await remove(broken_cert);
            }));
}

SEASTAR_TEST_CASE(vector_store_client_https_wrong_hostname) {
    certificates certs;
    auto server = co_await make_vs_mock_server(co_await make_server_credentials(certs));
    const auto hostname = fmt::format("wrong.{}", certs.server_cert_cn());
    auto cfg = make_config();
    cfg.db_config->vector_store_primary_uri.set(format("https://{}:{}", hostname, server->port()));
    cfg.db_config->vector_store_encryption_options.set({{"truststore", certs.ca_cert_file()}});
    co_await do_with_cql_env(
            [&](cql_test_env& env) -> future<> {
                auto as = abort_source_timeout();
                auto schema = co_await create_test_table(env, "ks", "idx");
                auto& vs = env.vector_store_client().local();
                configure(vs).with_dns({{hostname, std::vector<std::string>{server->host()}}});
                vs.start_background_tasks();

                auto keys = co_await vs.ann("ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, rjson::empty_object(), as.reset());

                BOOST_REQUIRE(!keys);
                BOOST_CHECK(std::holds_alternative<vector_store_client::service_unavailable>(keys.error()));
            },
            cfg)
            .finally(seastar::coroutine::lambda([&] -> future<> {
                co_await server->stop();
            }));
}

SEASTAR_TEST_CASE(vector_store_client_https_wrong_cacert_verification_error) {
    auto broken_cert = co_await seastar::make_tmp_file();
    certificates certs;
    auto server = co_await make_vs_mock_server(co_await make_server_credentials(certs));
    auto cfg = make_config();
    cfg.db_config->vector_store_primary_uri.set(format("https://{}:{}", certs.server_cert_cn(), server->port()));
    cfg.db_config->vector_store_encryption_options.set({{"truststore", broken_cert.get_path().string()}});
    co_await do_with_cql_env(
            [&](cql_test_env& env) -> future<> {
                auto as = abort_source_timeout();
                auto schema = co_await create_test_table(env, "ks", "idx");
                auto& vs = env.vector_store_client().local();
                configure(vs).with_dns({{certs.server_cert_cn(), std::vector<std::string>{server->host()}}});
                vs.start_background_tasks();

                auto keys = co_await vs.ann("ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, rjson::empty_object(), as.reset());

                BOOST_REQUIRE(!keys);
                BOOST_CHECK(std::holds_alternative<vector_store_client::service_unavailable>(keys.error()));
            },
            cfg)
            .finally(seastar::coroutine::lambda([&] -> future<> {
                co_await server->stop();
                co_await remove(broken_cert);
            }));
}

SEASTAR_TEST_CASE(vector_store_client_https_wrong_cacert_verification_error_host_is_ip) {
    auto broken_cert = co_await seastar::make_tmp_file();
    certificates certs;
    auto server = co_await make_vs_mock_server(co_await make_server_credentials(certs));
    auto cfg = make_config();
    cfg.db_config->vector_store_primary_uri.set(format("https://{}:{}", server->host(), server->port()));
    cfg.db_config->vector_store_encryption_options.set({{"truststore", broken_cert.get_path().string()}});
    co_await do_with_cql_env(
            [&](cql_test_env& env) -> future<> {
                auto as = abort_source_timeout();
                auto schema = co_await create_test_table(env, "ks", "idx");
                auto& vs = env.vector_store_client().local();
                configure(vs).with_dns({{server->host(), std::vector<std::string>{server->host()}}});
                vs.start_background_tasks();

                auto keys = co_await vs.ann("ks", "idx", schema, std::vector<float>{0.1, 0.2, 0.3}, 2, rjson::empty_object(), as.reset());

                BOOST_REQUIRE(!keys);
                BOOST_CHECK(std::holds_alternative<vector_store_client::service_unavailable>(keys.error()));
            },
            cfg)
            .finally(seastar::coroutine::lambda([&] -> future<> {
                co_await server->stop();
                co_await remove(broken_cert);
            }));
}

SEASTAR_TEST_CASE(vector_store_client_high_availability_unreachable) {
    auto server = co_await make_vs_mock_server();
    auto unreachable = co_await make_unreachable_socket();

    auto cfg = make_config();
    cfg.db_config->vector_store_primary_uri.set(format("http://unreachable.node:{}", unreachable.port));
    cfg.db_config->vector_store_secondary_uri.set(format("http://server.node:{}", server->port()));
    cfg.db_config->vector_store_unreachable_node_detection_time_in_ms.set(3000); // unreachable node detection time for vector store
    cfg.query_timeout = make_query_timeout(
            std::chrono::seconds(4)); // CQL query timeout longer than vector store unreachable node detection time, to allow for fallback to secondary URI
    co_await do_with_cql_env(
            [&](cql_test_env& env) -> future<> {
                auto schema = co_await create_test_table(env, "ks", "test");
                auto& vs = env.vector_store_client().local();
                configure(vs).with_dns(
                        {{"unreachable.node", std::vector<std::string>{unreachable.host}}, {"server.node", std::vector<std::string>{server->host()}}});
                vs.start_background_tasks();
                auto result = co_await env.execute_cql("CREATE CUSTOM INDEX idx ON ks.test (embedding) USING 'vector_index'");

                // Execute an ANN SELECT. The primary URI points to an unreachable socket,
                // so the client's connection attempt to the primary will fail (vector_store_unreachable_node_detection_time_in_ms = 3000).
                // The client is expected to transparently fall back to the secondary URI and
                // complete the request successfully. The entire operation must complete within
                // the configured CQL query timeout (4s: 3s for the timeout on primary + 1s buffer for the request to the secondary),
                // so the test expects a normal rows result.
                auto msg = co_await env.execute_cql("SELECT * FROM ks.test ORDER BY embedding ANN OF [0.1, 0.2, 0.3] LIMIT 5;");

                BOOST_CHECK(dynamic_pointer_cast<cql_transport::messages::result_message::rows>(msg));
            },
            cfg)
            .finally(seastar::coroutine::lambda([&] -> future<> {
                co_await unreachable.close();
                co_await server->stop();
            }));
}

SEASTAR_TEST_CASE(vector_store_client_abort_due_to_query_timeout) {
    auto server = co_await make_vs_mock_server();
    server->ann_response_delay(std::chrono::seconds(10));

    auto cfg = make_config();
    cfg.db_config->vector_store_primary_uri.set(format("http://server.node:{}", server->port()));
    cfg.query_timeout = make_query_timeout(std::chrono::seconds(1)); // CQL SELECT query timeout shorter than response delay
    co_await do_with_cql_env(
            [&](cql_test_env& env) -> future<> {
                auto schema = co_await create_test_table(env, "ks", "test");
                auto& vs = env.vector_store_client().local();
                configure(vs).with_dns({{"server.node", std::vector<std::string>{server->host()}}});
                vs.start_background_tasks();
                auto result = co_await env.execute_cql("CREATE CUSTOM INDEX idx ON ks.test (embedding) USING 'vector_index'");

                BOOST_CHECK_EXCEPTION(co_await env.execute_cql("SELECT * FROM ks.test ORDER BY embedding ANN OF [0.1, 0.2, 0.3] LIMIT 5;"),
                        exceptions::invalid_request_exception, [](const exceptions::invalid_request_exception& ex) {
                            return ex.what() == std::string("Vector Store request was aborted");
                        });
            },
            cfg)
            .finally(seastar::coroutine::lambda([&] -> future<> {
                co_await server->stop();
            }));
}

SEASTAR_TEST_CASE(vector_store_client_test_bm25_aborted) {
    auto server = co_await make_unavailable_server();
    auto cfg = config();
    cfg.vector_store_primary_uri.set(format("http://good.authority.here:{}", server->port()));
    auto vs = vector_store_client{cfg};
    auto schema = make_test_schema();
    auto as = abort_source_timeout();
    configure(vs).with_dns_refresh_interval(milliseconds(10)).with_dns_resolver([&server](auto const& host) -> future<std::optional<inet_address>> {
        BOOST_CHECK_EQUAL(host, "good.authority.here");
        co_await sleep(milliseconds(100));
        co_return inet_address(server->host());
    });

    vs.start_background_tasks();

    auto keys = co_await vs.bm25("ks", "idx", schema, "hello world", 2, as.reset(milliseconds(10)));
    BOOST_REQUIRE(!keys);
    BOOST_CHECK(std::holds_alternative<vector_store_client::aborted>(keys.error()));

    co_await vs.stop();
    co_await server->stop();
}

SEASTAR_TEST_CASE(vector_store_client_test_bm25_request) {
    auto server = co_await make_vs_mock_server(vs_mock_server::mode::bm25);
    auto cfg = config();
    cfg.vector_store_primary_uri.set(format("http://good.authority.here:{}", server->port()));
    auto vs = vector_store_client{cfg};
    auto schema = make_test_schema();
    auto as = abort_source_timeout();
    configure(vs).with_dns_refresh_interval(seconds(1)).with_dns({{"good.authority.here", "127.0.0.1"}});

    vs.start_background_tasks();

    // server responds with 404 - client should return service_error
    server->next_search_response({status_type::not_found, "idx2 not found"});
    auto keys = co_await vs.bm25("ks", "idx2", schema, "quote\"back\\slash\nnewline", 1, as.reset());
    BOOST_REQUIRE(!server->search_requests().empty());
    BOOST_REQUIRE_EQUAL(server->search_requests().back().body, R"({"query":"quote\"back\\slash\nnewline","limit":1})");
    BOOST_REQUIRE_EQUAL(server->search_requests().back().path, "/api/v1/indexes/ks/idx2/bm25");
    BOOST_REQUIRE(!keys);
    auto* err = std::get_if<vector_store_client::service_error>(&keys.error());
    BOOST_CHECK(err != nullptr);
    BOOST_CHECK_EQUAL(err->status, status_type::not_found);
    BOOST_CHECK_EQUAL(err->message, "idx2 not found");

    // the reply is not an object - service should return format error
    server->next_search_response({status_type::ok, R"([])"});
    keys = co_await vs.bm25("ks", "idx", schema, "hello world", 2, as.reset());
    BOOST_REQUIRE(!keys);
    BOOST_CHECK(std::holds_alternative<vector_store_client::service_reply_format_error>(keys.error()));

    // missing primary_keys in the reply - service should return format error
    server->next_search_response({status_type::ok, R"({"primary_keys1":{"pk1":[5,6],"pk2":[7,8],"ck1":[9,1],"ck2":[2,3]},"scores":[0.1,0.2]})"});
    keys = co_await vs.bm25("ks", "idx", schema, "hello world", 2, as.reset());
    BOOST_REQUIRE(!keys);
    BOOST_CHECK(std::holds_alternative<vector_store_client::service_reply_format_error>(keys.error()));

    // missing scores in the reply - service should return format error
    server->next_search_response({status_type::ok, R"({"primary_keys":{"pk1":[5,6],"pk2":[7,8],"ck1":[9,1],"ck2":[2,3]},"scores1":[0.1,0.2]})"});
    keys = co_await vs.bm25("ks", "idx", schema, "hello world", 2, as.reset());
    BOOST_REQUIRE(!keys);
    BOOST_CHECK(std::holds_alternative<vector_store_client::service_reply_format_error>(keys.error()));

    // missing pk1 key in the reply - service should return format error
    server->next_search_response({status_type::ok, R"({"primary_keys":{"pk11":[5,6],"pk2":[7,8],"ck1":[9,1],"ck2":[2,3]},"scores":[0.1,0.2]})"});
    keys = co_await vs.bm25("ks", "idx", schema, "hello world", 2, as.reset());
    BOOST_REQUIRE(!keys);
    BOOST_CHECK(std::holds_alternative<vector_store_client::service_reply_format_error>(keys.error()));

    // missing ck1 key in the reply - service should return format error
    server->next_search_response({status_type::ok, R"({"primary_keys":{"pk1":[5,6],"pk2":[7,8],"ck11":[9,1],"ck2":[2,3]},"scores":[0.1,0.2]})"});
    keys = co_await vs.bm25("ks", "idx", schema, "hello world", 2, as.reset());
    BOOST_REQUIRE(!keys);
    BOOST_CHECK(std::holds_alternative<vector_store_client::service_reply_format_error>(keys.error()));

    // wrong size of pk2 key in the reply - service should return format error
    server->next_search_response({status_type::ok, R"({"primary_keys":{"pk1":[5,6],"pk2":[7],"ck1":[9,1],"ck2":[2,3]},"scores":[0.1,0.2]})"});
    keys = co_await vs.bm25("ks", "idx", schema, "hello world", 2, as.reset());
    BOOST_REQUIRE(!keys);
    BOOST_CHECK(std::holds_alternative<vector_store_client::service_reply_format_error>(keys.error()));

    // wrong size of ck2 key in the reply - service should return format error
    server->next_search_response({status_type::ok, R"({"primary_keys":{"pk1":[5,6],"pk2":[7,8],"ck1":[9,1],"ck2":[2]},"scores":[0.1,0.2]})"});
    keys = co_await vs.bm25("ks", "idx", schema, "hello world", 2, as.reset());
    BOOST_REQUIRE(!keys);
    BOOST_CHECK(std::holds_alternative<vector_store_client::service_reply_format_error>(keys.error()));

    // wrong size of scores in the reply - service should return format error
    server->next_search_response({status_type::ok, R"({"primary_keys":{"pk1":[5,6],"pk2":[7,8],"ck1":[9,1],"ck2":[2,3]},"scores":[0.1,0.2,0.3]})"});
    keys = co_await vs.bm25("ks", "idx", schema, "hello world", 2, as.reset());
    BOOST_REQUIRE(!keys);
    BOOST_CHECK(std::holds_alternative<vector_store_client::service_reply_format_error>(keys.error()));

    // non-numeric scores element in the reply - service should return format error
    server->next_search_response({status_type::ok, R"({"primary_keys":{"pk1":[5,6],"pk2":[7,8],"ck1":[9,1],"ck2":[2,3]},"scores":[null,0.2]})"});
    keys = co_await vs.bm25("ks", "idx", schema, "hello world", 2, as.reset());
    BOOST_REQUIRE(!keys);
    BOOST_CHECK(std::holds_alternative<vector_store_client::service_reply_format_error>(keys.error()));

    // correct reply - service should return keys with relevance scores
    server->next_search_response({status_type::ok, CORRECT_BM25_RESPONSE_FOR_TEST_TABLE});
    keys = co_await vs.bm25("ks", "idx", schema, "hello world", 2, as.reset());
    BOOST_REQUIRE(keys);
    BOOST_REQUIRE_EQUAL(keys->size(), 2);
    BOOST_CHECK_EQUAL(seastar::format("{}", keys->at(0).partition.key().explode()), "[05, 07]");
    BOOST_CHECK_EQUAL(seastar::format("{}", keys->at(0).clustering.explode()), "[09, 02]");
    BOOST_CHECK_EQUAL(seastar::format("{}", keys->at(1).partition.key().explode()), "[06, 08]");
    BOOST_CHECK_EQUAL(seastar::format("{}", keys->at(1).clustering.explode()), "[01, 03]");

    co_await vs.stop();
    co_await server->stop();
}

SEASTAR_TEST_CASE(vector_store_client_test_highlight_aborted) {
    auto server = co_await make_unavailable_server();
    auto cfg = config();
    cfg.vector_store_primary_uri.set(format("http://good.authority.here:{}", server->port()));
    auto vs = vector_store_client{cfg};
    auto as = abort_source_timeout();
    configure(vs).with_dns_refresh_interval(milliseconds(10)).with_dns_resolver([&server](auto const& host) -> future<std::optional<inet_address>> {
        BOOST_CHECK_EQUAL(host, "good.authority.here");
        co_await sleep(milliseconds(100));
        co_return inet_address(server->host());
    });

    vs.start_background_tasks();

    auto fragments = co_await vs.highlight("ks", "idx", "hello world", {"hello there", "world at large"}, as.reset(milliseconds(10)));
    BOOST_REQUIRE(!fragments);
    BOOST_CHECK(std::holds_alternative<vector_store_client::aborted>(fragments.error()));

    co_await vs.stop();
    co_await server->stop();
}

SEASTAR_TEST_CASE(vector_store_client_test_highlight_request) {
    auto server = co_await make_vs_mock_server(vs_mock_server::mode::highlight);
    auto cfg = config();
    cfg.vector_store_primary_uri.set(format("http://good.authority.here:{}", server->port()));
    auto vs = vector_store_client{cfg};
    auto as = abort_source_timeout();
    configure(vs).with_dns_refresh_interval(seconds(1)).with_dns({{"good.authority.here", "127.0.0.1"}});

    vs.start_background_tasks();

    // the query and every document must reach the request JSON-escaped - the C++ literals below
    // hold real quote, backslash and newline characters
    auto fragments = co_await vs.highlight("ks", "idx", "quote\"back\\slash\nnewline", {"a \"quoted\" doc", "second"}, as.reset());
    BOOST_REQUIRE(!server->search_requests().empty());
    BOOST_REQUIRE_EQUAL(server->search_requests().back().body,
            R"({"query":"quote\"back\\slash\nnewline","documents":["a \"quoted\" doc","second"]})");
    BOOST_REQUIRE(fragments);

    // server responds with 404 - client should return service_error
    server->next_search_response({status_type::not_found, "idx2 not found"});
    fragments = co_await vs.highlight("ks", "idx2", "fox", {"a fox jumped", "second"}, as.reset());
    BOOST_REQUIRE_EQUAL(server->search_requests().back().path, "/api/v1/indexes/ks/idx2/highlight");
    BOOST_REQUIRE(!fragments);
    auto* err = std::get_if<vector_store_client::service_error>(&fragments.error());
    BOOST_CHECK(err != nullptr);
    BOOST_CHECK_EQUAL(err->status, status_type::not_found);
    BOOST_CHECK_EQUAL(err->message, "idx2 not found");

    // a reply that is not JSON at all - service should return format error
    server->next_search_response({status_type::ok, "not json"});
    fragments = co_await vs.highlight("ks", "idx", "fox", {"a fox jumped", "second"}, as.reset());
    BOOST_REQUIRE(!fragments);
    BOOST_CHECK(std::holds_alternative<vector_store_client::service_reply_format_error>(fragments.error()));

    // the reply is not an object - service should return format error
    server->next_search_response({status_type::ok, R"([])"});
    fragments = co_await vs.highlight("ks", "idx", "fox", {"a fox jumped", "second"}, as.reset());
    BOOST_REQUIRE(!fragments);
    BOOST_CHECK(std::holds_alternative<vector_store_client::service_reply_format_error>(fragments.error()));

    // no 'highlights' member in the reply - service should return format error
    server->next_search_response({status_type::ok, R"({"highlights1":["a <b>fox</b> jumped",null]})"});
    fragments = co_await vs.highlight("ks", "idx", "fox", {"a fox jumped", "second"}, as.reset());
    BOOST_REQUIRE(!fragments);
    BOOST_CHECK(std::holds_alternative<vector_store_client::service_reply_format_error>(fragments.error()));

    // highlights is not an array - service should return format error
    server->next_search_response({status_type::ok, R"({"highlights":"a <b>fox</b> jumped"})"});
    fragments = co_await vs.highlight("ks", "idx", "fox", {"a fox jumped", "second"}, as.reset());
    BOOST_REQUIRE(!fragments);
    BOOST_CHECK(std::holds_alternative<vector_store_client::service_reply_format_error>(fragments.error()));

    // fewer fragments than documents sent - the two are matched by position and by nothing else,
    // so a reply of a different length says nothing about which document each one came from
    server->next_search_response({status_type::ok, R"({"highlights":["a <b>fox</b> jumped"]})"});
    fragments = co_await vs.highlight("ks", "idx", "fox", {"a fox jumped", "second"}, as.reset());
    BOOST_REQUIRE(!fragments);
    BOOST_CHECK(std::holds_alternative<vector_store_client::service_reply_format_error>(fragments.error()));

    // more fragments than documents sent - likewise
    server->next_search_response({status_type::ok, R"({"highlights":["a <b>fox</b> jumped",null,null]})"});
    fragments = co_await vs.highlight("ks", "idx", "fox", {"a fox jumped", "second"}, as.reset());
    BOOST_REQUIRE(!fragments);
    BOOST_CHECK(std::holds_alternative<vector_store_client::service_reply_format_error>(fragments.error()));

    // a fragment that is neither a string nor null - service should return format error
    server->next_search_response({status_type::ok, R"({"highlights":["a <b>fox</b> jumped",7]})"});
    fragments = co_await vs.highlight("ks", "idx", "fox", {"a fox jumped", "second"}, as.reset());
    BOOST_REQUIRE(!fragments);
    BOOST_CHECK(std::holds_alternative<vector_store_client::service_reply_format_error>(fragments.error()));

    // correct reply - a fragment for the document that matched, and an absent one for the document
    // the index found nothing worth marking in
    server->next_search_response({status_type::ok, CORRECT_HIGHLIGHT_RESPONSE});
    fragments = co_await vs.highlight("ks", "idx", "fox", {"a fox jumped", "second"}, as.reset());
    BOOST_REQUIRE(fragments);
    BOOST_REQUIRE_EQUAL(fragments->size(), 2);
    BOOST_REQUIRE(fragments->at(0).has_value());
    BOOST_CHECK_EQUAL(*fragments->at(0), "a <b>fox</b> jumped");
    BOOST_CHECK(!fragments->at(1).has_value());

    // an empty document list is still a well-formed request, answered with no fragments
    server->next_search_response({status_type::ok, R"({"highlights":[]})"});
    fragments = co_await vs.highlight("ks", "idx", "fox", {}, as.reset());
    BOOST_REQUIRE(fragments);
    BOOST_CHECK(fragments->empty());
    BOOST_CHECK_EQUAL(server->search_requests().back().body, R"({"query":"fox","documents":[]})");

    co_await vs.stop();
    co_await server->stop();
}

// SCYLLADB-4871: the documents of one call are spread over requests that each keep within a budget of
// text, so that they can go to different Vector Store nodes.
SEASTAR_TEST_CASE(vector_store_client_test_highlight_split_into_requests) {
    auto server = co_await make_vs_mock_server(vs_mock_server::mode::highlight);
    server->echo_highlight_documents();
    auto cfg = config();
    cfg.vector_store_primary_uri.set(format("http://good.authority.here:{}", server->port()));
    auto vs = vector_store_client{cfg};
    auto as = abort_source_timeout();
    // The budget counts the documents' text: two documents of 10 bytes fit, three don't.
    constexpr std::size_t budget = 25;
    configure(vs).with_dns_refresh_interval(seconds(1)).with_dns({{"good.authority.here", "127.0.0.1"}}).with_highlight_request_budget(budget);

    vs.start_background_tasks();

    // The requests of one call may be in flight together, so they are compared in no particular order.
    auto bodies_since = [&](std::size_t first) {
        auto bodies = server->search_requests() | std::views::drop(first) | std::views::transform(&vs_mock_server::request::body) |
                      std::ranges::to<std::vector<sstring>>();
        std::ranges::sort(bodies);
        return bodies;
    };
    auto as_fragments = [](std::vector<sstring> const& docs) {
        return docs | std::ranges::to<vector_store_client::highlights>();
    };

    // documents that fit together go in one request
    auto docs = std::vector<sstring>{"a", "b", "c"};
    auto first = server->search_requests().size();
    auto fragments = co_await vs.highlight("ks", "idx", "fox", docs, as.reset());
    BOOST_REQUIRE(fragments);
    BOOST_CHECK(*fragments == as_fragments(docs));
    BOOST_CHECK(bodies_since(first) == std::vector<sstring>{R"({"query":"fox","documents":["a","b","c"]})"});

    // documents that don't are split into runs of neighbours whose text is within the budget, and
    // the fragments come back in the order of the documents
    docs = {"aaaaaaaaaa", "bbbbbbbbbb", "cccccccccc", "dddddddddd", "eeeeeeeeee"};
    first = server->search_requests().size();
    fragments = co_await vs.highlight("ks", "idx", "fox", docs, as.reset());
    BOOST_REQUIRE(fragments);
    BOOST_CHECK(*fragments == as_fragments(docs));
    BOOST_CHECK(bodies_since(first) == (std::vector<sstring>{
            R"({"query":"fox","documents":["aaaaaaaaaa","bbbbbbbbbb"]})",
            R"({"query":"fox","documents":["cccccccccc","dddddddddd"]})",
            R"({"query":"fox","documents":["eeeeeeeeee"]})",
    }));

    // the budget counts the documents' text, not their escaped form: the two take 12 bytes each, so
    // they go together, although escaping their quotes takes them to 16 bytes each
    docs = {R"(a"b"c"d"efgh)", R"(i"j"k"l"mnop)"};
    first = server->search_requests().size();
    fragments = co_await vs.highlight("ks", "idx", "fox", docs, as.reset());
    BOOST_REQUIRE(fragments);
    BOOST_CHECK(*fragments == as_fragments(docs));
    BOOST_CHECK(bodies_since(first) == std::vector<sstring>{R"({"query":"fox","documents":["a\"b\"c\"d\"efgh","i\"j\"k\"l\"mnop"]})"});

    // a document over the budget on its own is sent alone, for the Vector Store to accept or reject,
    // and doesn't take its neighbours with it
    auto oversized = sstring(40, 'x');
    docs = {"a", oversized, "b"};
    first = server->search_requests().size();
    fragments = co_await vs.highlight("ks", "idx", "fox", docs, as.reset());
    BOOST_REQUIRE(fragments);
    BOOST_CHECK(*fragments == as_fragments(docs));
    BOOST_CHECK(bodies_since(first) == (std::vector<sstring>{
            R"({"query":"fox","documents":["a"]})",
            R"({"query":"fox","documents":["b"]})",
            seastar::format(R"({{"query":"fox","documents":["{}"]}})", oversized),
    }));

    co_await vs.stop();
    co_await server->stop();
}

/// The Vector Store rejecting one of a call's requests fails the whole call with its error.
SEASTAR_TEST_CASE(vector_store_client_test_highlight_rejected_request_fails_the_call) {
    auto server = co_await make_vs_mock_server(vs_mock_server::mode::highlight);
    // Only the request with the oversized document is rejected; the other two succeed.
    auto oversized = sstring(40, 'x');
    server->echo_highlight_documents();
    server->respond_to_requests_containing(oversized, {status_type::payload_too_large, "payload too large"});
    auto cfg = config();
    cfg.vector_store_primary_uri.set(format("http://good.authority.here:{}", server->port()));
    auto vs = vector_store_client{cfg};
    auto as = abort_source_timeout();
    configure(vs).with_dns_refresh_interval(seconds(1)).with_dns({{"good.authority.here", "127.0.0.1"}}).with_highlight_request_budget(25);

    vs.start_background_tasks();

    auto fragments = co_await vs.highlight("ks", "idx", "fox", {"a", oversized, "b"}, as.reset());

    BOOST_REQUIRE(!fragments);
    auto* err = std::get_if<vector_store_client::service_error>(&fragments.error());
    BOOST_REQUIRE(err != nullptr);
    BOOST_CHECK_EQUAL(err->status, status_type::payload_too_large);

    co_await vs.stop();
    co_await server->stop();
}

/// Once a request has failed, the runs not started yet never reach the server.
SEASTAR_TEST_CASE(vector_store_client_test_highlight_failure_sends_no_further_requests) {
    auto server = co_await make_vs_mock_server(vs_mock_server::mode::highlight);
    server->next_search_response({status_type::payload_too_large, "payload too large"});
    auto cfg = config();
    cfg.vector_store_primary_uri.set(format("http://good.authority.here:{}", server->port()));
    auto vs = vector_store_client{cfg};
    auto as = abort_source_timeout();
    constexpr std::size_t requests_in_flight = 2;
    configure(vs)
            .with_dns_refresh_interval(seconds(1))
            .with_dns({{"good.authority.here", "127.0.0.1"}})
            .with_highlight_request_budget(25)
            .with_highlight_request_concurrency(requests_in_flight);

    vs.start_background_tasks();

    // Documents of 10 bytes go two to a run under the budget of 25, so twelve of them make six runs. The
    // first two are in flight at once, and the first rejection aborts the call before any other is sent, so
    // the server sees at most two.
    constexpr std::size_t documents = 12;
    constexpr std::size_t runs = documents / 2;
    static_assert(requests_in_flight < runs);
    auto fragments = co_await vs.highlight("ks", "idx", "fox", std::vector<sstring>(documents, sstring(10, 'z')), as.reset());

    BOOST_REQUIRE(!fragments);
    BOOST_CHECK(std::holds_alternative<vector_store_client::service_error>(fragments.error()));
    BOOST_CHECK_LE(server->search_requests().size(), requests_in_flight);

    co_await vs.stop();
    co_await server->stop();
}

/// A reply of the wrong length to any one request fails the whole call.
SEASTAR_TEST_CASE(vector_store_client_test_highlight_reply_of_wrong_length_fails_the_call) {
    auto server = co_await make_vs_mock_server(vs_mock_server::mode::highlight);
    // Every reply carries two fragments, and the runs hold two, two and one documents.
    server->next_search_response({status_type::ok, R"({"highlights":["x","y"]})"});
    auto cfg = config();
    cfg.vector_store_primary_uri.set(format("http://good.authority.here:{}", server->port()));
    auto vs = vector_store_client{cfg};
    auto as = abort_source_timeout();
    configure(vs).with_dns_refresh_interval(seconds(1)).with_dns({{"good.authority.here", "127.0.0.1"}}).with_highlight_request_budget(25);

    vs.start_background_tasks();

    auto fragments = co_await vs.highlight("ks", "idx", "fox", {"aaaaaaaaaa", "bbbbbbbbbb", "cccccccccc", "dddddddddd", "eeeeeeeeee"}, as.reset());

    BOOST_REQUIRE(!fragments);
    BOOST_CHECK(std::holds_alternative<vector_store_client::service_reply_format_error>(fragments.error()));

    co_await vs.stop();
    co_await server->stop();
}

/// A failed request fails the call at once: the requests still in flight are aborted, also one whose
/// body is still being written.
SEASTAR_TEST_CASE(vector_store_client_test_highlight_failure_aborts_requests_in_flight) {
    // The large body has to outgrow the buffers on its way to the server, or the client could write it whole
    // before the rejection comes back and leave nothing to abort. The server's receive buffer is kept small,
    // and the client's send buffer grows on its own up to the system's limit, 4 MiB by default. 1 MiB more
    // covers the rest: the receive buffer, the slice being escaped, and what the server reads.
    constexpr std::size_t expected_large = 8 * 1024 * 1024;
    auto const large = std::max(expected_large, max_send_buffer_size() + 1024 * 1024);
    if (large > expected_large) {
        testlog.warn("net.ipv4.tcp_wmem lets the send buffer grow past what this test expects: the large body grows "
                     "from {} to {} bytes",
                expected_large, large);
    }
    auto opts = listen_options{};
    opts.set_fixed_cpu(this_shard_id());
    opts.so_rcvbuf = 64 * 1024;
    auto server = std::make_unique<vs_mock_server>(vs_mock_server::mode::highlight);
    co_await server->start(seastar::listen(socket_address(inet_address("127.0.0.1"), 0), opts));
    // The rejection comes back only once the large request has reached the server too.
    constexpr std::size_t requests_started = 2;
    server->respond_to_requests_containing("rejected", {status_type::bad_request, "bad request"}, requests_started);
    auto cfg = config();
    cfg.vector_store_primary_uri.set(format("http://good.authority.here:{}", server->port()));
    auto vs = vector_store_client{cfg};
    auto as = abort_source_timeout();
    // The small and the large request have to be in flight at once.
    configure(vs)
            .with_dns_refresh_interval(seconds(1))
            .with_dns({{"good.authority.here", "127.0.0.1"}})
            .with_highlight_request_budget(25)
            .with_highlight_request_concurrency(2);

    // Read in 8000 pieces 2 ms apart: reading the large body whole would take about 16 s, longer than the call's
    // timeout, so it is still being written when the rejection comes back. The server echoes the documents
    // too, which has to cope with the large body being cut short.
    server->read_search_bodies_slowly(large / 8000, std::chrono::milliseconds(2));
    server->echo_highlight_documents();

    vs.start_background_tasks();

    // Two requests: a small one that the server rejects, and a large one still being written then.
    auto fragments = co_await vs.highlight("ks", "idx", "fox", {"rejected", sstring(large, 'x')}, as.reset());
    BOOST_REQUIRE(!fragments);
    auto* err = std::get_if<vector_store_client::service_error>(&fragments.error());
    BOOST_REQUIRE(err != nullptr);
    BOOST_CHECK_EQUAL(err->status, status_type::bad_request);
    // The rejection stopped the large body, not the call's timeout.
    BOOST_CHECK(!as.get().abort_requested());

    // The call returns only once the large body is no longer being written, so the server can read the rest
    // of it at full speed. It reads on to the end of what the client sent before it records a request, so
    // that the check below sees the whole of the large body if the client wrote all of it.
    server->read_search_bodies_at_full_speed();
    co_await vs.stop();
    BOOST_REQUIRE(co_await repeat_until([&] {
        return make_ready_future<bool>(server->search_requests().size() == 2);
    }));
    co_await server->stop();

    // The large body was cut short, so the server never read it whole.
    for (auto const& request : server->search_requests()) {
        BOOST_CHECK_LT(request.body.size(), large);
    }
}

// get_index_status_per_node() reports every configured node with its role and
// connectivity, and the state the reachable ones report for the index. A host
// that cannot be resolved is reported once as `unknown`, and is not queried.
SEASTAR_TEST_CASE(vector_store_client_get_index_status_per_node) {
    using index_status = vector_store_client::index_status;
    using node_role = vector_store_client::node_role;
    using node_connectivity = vector_store_client::node_connectivity;
    auto primary = co_await make_vs_mock_server();
    auto secondary = co_await make_vs_mock_server();
    auto cfg = make_config();
    cfg.db_config->vector_store_primary_uri.set(format("http://primary.node:{},http://unresolved.node:6080", primary->port()));
    cfg.db_config->vector_store_secondary_uri.set(format("http://secondary.node:{}", secondary->port()));
    co_await do_with_cql_env(
            [&](cql_test_env& env) -> future<> {
                auto as = abort_source_timeout();
                co_await create_test_table(env, "ks", "idx");
                auto& vs = env.local_qp().vector_store_client();
                configure(vs).with_dns({{"primary.node", std::vector<std::string>{primary->host()}},
                        {"unresolved.node", std::vector<std::string>{}},
                        {"secondary.node", std::vector<std::string>{secondary->host()}}});
                vs.start_background_tasks();

                primary->next_index_status_response({status_type::ok, R"({"status":"BOOTSTRAPPING","count":7,"build_progress":42.5})"});
                secondary->next_index_status_response({status_type::ok, R"({"status":"SERVING","count":9,"build_progress":100.0})"});

                // Wait until both reachable nodes are resolved and answer.
                std::vector<vector_store_client::index_node_status> nodes;
                BOOST_CHECK(co_await repeat_until([&]() -> future<bool> {
                    nodes = co_await vs.get_index_status_per_node("ks", "idx", as.reset());
                    auto up = std::ranges::count_if(nodes, [](const auto& n) {
                        return n.endpoint && n.endpoint->connectivity == node_connectivity::up;
                    });
                    co_return up == 2;
                }));

                auto find = [&](const sstring& host) -> std::optional<vector_store_client::index_node_status> {
                    for (const auto& n : nodes) {
                        if (n.host == host) {
                            return n;
                        }
                    }
                    return std::nullopt;
                };

                auto p = find("primary.node");
                BOOST_REQUIRE(p.has_value());
                BOOST_CHECK(p->role == node_role::primary);
                BOOST_REQUIRE(p->endpoint.has_value());
                BOOST_CHECK(p->endpoint->connectivity == node_connectivity::up);
                BOOST_CHECK_EQUAL(p->port, primary->port());
                BOOST_CHECK(p->state.status == index_status::bootstrapping);
                BOOST_CHECK(p->state.count == 7);
                BOOST_REQUIRE(p->state.build_progress.has_value());
                BOOST_CHECK_CLOSE(*p->state.build_progress, 42.5, 0.001);
                BOOST_REQUIRE(!primary->index_status_requests().empty());
                BOOST_CHECK_EQUAL(primary->index_status_requests().back().path, "/api/v1/indexes/ks/idx/status");

                auto s = find("secondary.node");
                BOOST_REQUIRE(s.has_value());
                BOOST_CHECK(s->role == node_role::secondary);
                BOOST_REQUIRE(s->endpoint.has_value());
                BOOST_CHECK(s->endpoint->connectivity == node_connectivity::up);
                BOOST_CHECK(s->state.status == index_status::serving);
                BOOST_CHECK(s->state.count == 9);

                // An unresolved node is reported, but not queried: no address,
                // hence unknown connectivity, and no index state.
                auto u = find("unresolved.node");
                BOOST_REQUIRE(u.has_value());
                BOOST_CHECK(u->role == node_role::primary);
                BOOST_CHECK(!u->endpoint.has_value());
                BOOST_CHECK(u->state.status == index_status::unknown);
                BOOST_CHECK(!u->state.count.has_value());
                BOOST_CHECK(!u->state.build_progress.has_value());
            },
            cfg)
            .finally(seastar::coroutine::lambda([&] -> future<> {
                co_await primary->stop();
                co_await secondary->stop();
            }));
}
