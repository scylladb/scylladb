/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 */

/*
 * Modified by ScyllaDB
 * Copyright (C) 2021-present ScyllaDB
 */

#include "locator/production_snitch_base.hh"
#include "utils/exponential_backoff_retry.hh"

#include <seastar/core/coroutine.hh>
#include <seastar/core/seastar.hh>
#include <seastar/http/response_parser.hh>
#include <seastar/http/reply.hh>
#include <seastar/net/api.hh>
#include <seastar/net/dns.hh>
#include <seastar/util/closeable.hh>

#include <boost/algorithm/string/classification.hpp>
#include <boost/algorithm/string/split.hpp>
#include <fmt/format.h>


namespace locator {

static future<sstring> azure_api_call(sstring path);

namespace azure_snitch {

static constexpr auto AZURE_SERVER_ADDR = "169.254.169.254";
static constexpr auto AZURE_QUERY_PATH_TEMPLATE = "/metadata/instance/compute/{}?api-version=2020-09-01&format=text";
static constexpr int AZURE_API_CALL_RETRIES = 10;

static const std::string REGION_NAME_QUERY_PATH = fmt::format(AZURE_QUERY_PATH_TEMPLATE, "location");
static const std::string ZONE_NAME_QUERY_PATH = fmt::format(AZURE_QUERY_PATH_TEMPLATE, "zone");

} // namespace azure_snitch

future<snitch> load_azure_snitch(const snitch_config& cfg) {
    sstring region = co_await azure_api_call(azure_snitch::REGION_NAME_QUERY_PATH);
    sstring azure_zone = co_await azure_api_call(azure_snitch::ZONE_NAME_QUERY_PATH);

    sstring datacenter_suffix = (co_await load_property_file(cfg)).dc_suffix();

    sstring azure_region = region + datacenter_suffix;

    snitch_logger().info("AzureSnitch using region: {}, zone: {}.", azure_region, azure_zone);

    // Zoneless regions return empty zone
    sstring my_rack = (azure_zone != "" ? azure_zone : azure_region);
    sstring my_dc = azure_region;

    snitch s;
    s.location = endpoint_dc_rack{.dc = my_dc, .rack = my_rack};
    co_return s;
}

static future<sstring> azure_api_call_once(sstring path);

static future<sstring> azure_api_call(sstring path) {
    return do_with(int(0), exponential_backoff_retry(std::chrono::seconds(5), std::chrono::seconds(2560)),
            [path] (int& i, exponential_backoff_retry& backoff) {
        return repeat_until_value([path, &i, &backoff]() -> future<std::optional<sstring>> {
            ++i;
            return azure_api_call_once(path).then([] (auto res) {
                return make_ready_future<std::optional<sstring>>(std::move(res));
            }).handle_exception([&i, &backoff] (auto ep) {
                try {
                    std::rethrow_exception(ep);
                } catch (const std::system_error &e) {
                    if (i >= azure_snitch::AZURE_API_CALL_RETRIES - 1) {
                        snitch_logger().error("Azure API call failed: {}. Maximum number of retries exceeded", e.what());
                        throw e;
                    } else {
                        snitch_logger().error("Azure API call failed: {}. Will retry in {} seconds", e.what(), std::chrono::duration_cast<std::chrono::seconds>(backoff.sleep_time()).count());
                    }
                }
                return backoff.retry().then([] {
                    return make_ready_future<std::optional<sstring>>(std::nullopt);
                });
            });
        });
    });
}

static future<sstring> azure_api_call_once(sstring path) {
    return seastar::async([path = std::move(path)] () -> sstring {
        using namespace boost::algorithm;

        net::inet_address a = seastar::net::dns::resolve_name(azure_snitch::AZURE_SERVER_ADDR, net::inet_address::family::INET).get();
        connected_socket sd(connect(socket_address(a, 80)).get());
        input_stream<char> in(sd.input());
        output_stream<char> out(sd.output());
        auto close_in = deferred_close(in);
        auto close_out = deferred_close(out);
        sstring request(seastar::format("GET {} HTTP/1.1\r\nHost: {}\r\nMetadata: True\r\n\r\n", path, azure_snitch::AZURE_SERVER_ADDR));

        out.write(request).get();
        out.flush().get();

        http_response_parser parser;
        parser.init();
        in.consume(parser).get();

        if (parser.eof()) {
            throw std::runtime_error("Bad HTTP response");
        }

        // Read HTTP response header first
        auto rsp = parser.get_parsed_response();
        if (rsp->_status != http::reply::status_type::ok) {
            throw std::runtime_error(format("Error: HTTP response status {}", rsp->_status));
        }

        auto it = rsp->_headers.find("Content-Length");
        if (it == rsp->_headers.end()) {
            throw std::runtime_error("Error: HTTP response does not contain: Content-Length\n");
        }

        auto content_len = std::stoi(it->second);

        // Read HTTP response body
        temporary_buffer<char> buf = in.read_exactly(content_len).get();

        return sstring(buf.get(), buf.size());
    });
}

} // namespace locator
