/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "error.hh"
#include "utils/log.hh"
#include "utils/updateable_value.hh"
#include "utils/chunked_vector.hh"
#include <chrono>
#include <seastar/core/future.hh>
#include <seastar/core/iostream.hh>
#include <seastar/core/sstring.hh>
#include <seastar/core/abort_source.hh>
#include <seastar/http/client.hh>
#include <seastar/http/common.hh>
#include <seastar/http/request.hh>
#include <seastar/net/tls.hh>
#include <functional>
#include <optional>
#include <expected>
#include <variant>

namespace vector_search {

/// The body of a request to the Vector Store: a string, or a function that writes a large body as it
/// is sent, so that it is never held in memory whole.
class request_body {
public:
    /// Writes the body to `out`, without closing it. Runs again for every node the request is sent to.
    using writer = std::function<seastar::future<>(seastar::output_stream<char>& out)>;

    explicit request_body(writer write);
    request_body(seastar::sstring json);

    /// Makes this the body of `req`. A written body goes with chunked transfer encoding.
    void write_to(seastar::http::request& req) &&;

private:
    std::variant<seastar::sstring, writer> _data;
};

class client {
public:
    struct response {
        seastar::http::reply::status_type status;
        utils::chunked_vector<seastar::temporary_buffer<char>> content;
    };

    struct endpoint_type {
        seastar::sstring host;
        std::uint16_t port;
        seastar::net::inet_address ip;
    };

    using request_error = std::variant<aborted_error, service_unavailable_error>;
    using request_result = std::expected<response, request_error>;

    explicit client(logging::logger& logger, endpoint_type endpoint_, utils::updateable_value<uint32_t> unreachable_node_detection_time_in_ms,
            ::shared_ptr<seastar::tls::certificate_credentials> credentials);

    seastar::future<request_result> request(
            seastar::httpd::operation_type method, seastar::sstring path, std::optional<request_body> content, seastar::abort_source& as);

    seastar::future<> close();

    const endpoint_type& endpoint() const {
        return _endpoint;
    }

    bool is_up() const {
        return !is_checking_status_in_progress();
    }

private:
    seastar::future<response> request_impl(seastar::httpd::operation_type method, seastar::sstring path, std::optional<request_body> content,
            std::optional<seastar::http::reply::status_type>&& expected, seastar::abort_source& as);
    seastar::future<bool> check_status();
    void handle_server_unavailable(const seastar::sstring& reason);
    seastar::future<> run_checking_status();
    bool is_checking_status_in_progress() const;
    std::chrono::milliseconds backoff_retry_max() const;

    endpoint_type _endpoint;
    seastar::http::client _http_client;
    seastar::future<> _checking_status_future = seastar::make_ready_future();
    seastar::abort_source _as;
    logging::logger& _logger;
    utils::updateable_value<uint32_t> _unreachable_node_detection_time_in_ms;
};

} // namespace vector_search
