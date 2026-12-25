/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "client.hh"
#include "utils.hh"
#include "utils/chain_abort_source.hh"
#include "utils/exceptions.hh"
#include "utils/exponential_backoff_retry.hh"
#include "utils/rjson.hh"
#include <seastar/http/request.hh>
#include <seastar/util/short_streams.hh>
#include <seastar/net/socket_defs.hh>
#include <seastar/net/api.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/core/on_internal_error.hh>
#include <seastar/core/with_timeout.hh>
#include <seastar/core/abort_on_expiry.hh>
#include <seastar/coroutine/try_future.hh>
#include <algorithm>
#include <chrono>
#include <variant>
#include <vector>
#include <fmt/format.h>
#include <netinet/tcp.h>
#include <seastar/net/inet_address.hh>

using namespace seastar;
using namespace std::chrono_literals;

namespace vector_search {
namespace {

bool is_server_unavailable(std::exception_ptr& err) {
    return try_catch<std::system_error>(err) != nullptr;
}

bool is_server_problem(std::exception_ptr& err) {
    return is_server_unavailable(err) || try_catch<tls::verification_error>(err) != nullptr || try_catch<timed_out_error>(err) != nullptr;
}

bool has_ip_address(const std::vector<tls::subject_alt_name>& names, const net::inet_address& ip) {
    return std::ranges::any_of(names, [&ip](const tls::subject_alt_name& name) {
        const auto* addr = std::get_if<net::inet_address>(&name.value);
        return addr && *addr == ip;
    });
}

template <typename T>
future<T> fail_if_aborted(future<T> f, abort_source& as) {
    return f.then_wrapped([&as](future<T> f) {
        if (as.abort_requested()) {
            f.ignore_ready_future();
            return make_exception_future<T>(abort_requested_exception());
        }
        return f;
    });
}

future<connected_socket> connect_with_as(socket_address addr, shared_ptr<tls::certificate_credentials> creds, sstring host, abort_source& as) {
    as.check();
    auto sock = make_socket();
    auto sub = as.subscribe([&sock]() noexcept {
        sock.shutdown();
    });
    auto cs = co_await coroutine::try_future(fail_if_aborted(sock.connect(addr), as));
    if (creds) {
        tls::tls_options opts;
        const auto ip = net::inet_address::parse_numerical(host);
        if (!ip) {
            opts.server_name = host;
        }
        auto tls_cs = co_await tls::wrap_client(creds, std::move(cs), std::move(opts));
        if (ip) {
            // SNI doesn't allow an IP address, and without server_name only the certificate's issuer is verified.
            auto f = co_await coroutine::as_future(fail_if_aborted(tls::get_alt_name_information(tls_cs, {tls::subject_alt_name_type::ipaddress}), as));
            if (f.failed()) {
                auto err = f.get_exception();
                // A malformed address in the certificate is a plain runtime_error.
                if (try_catch<std::runtime_error>(err) && !is_server_problem(err)) {
                    err = std::make_exception_ptr(tls::verification_error(fmt::format("Can't read the IP addresses in the server's certificate: {}", err)));
                }
                co_await coroutine::return_exception_ptr(std::move(err));
            }
            if (!has_ip_address(f.get(), *ip)) {
                throw tls::verification_error(fmt::format("The server's certificate is not valid for IP address {}", host));
            }
        }
        co_return tls_cs;
    }
    co_return cs;
}


bool is_request_aborted(std::exception_ptr& err) {
    return try_catch<abort_requested_exception>(err) != nullptr;
}

class client_connection_factory : public http::connection_factory {
    client::endpoint_type _endpoint;
    shared_ptr<tls::certificate_credentials> _creds;

public:
    explicit client_connection_factory(client::endpoint_type endpoint, shared_ptr<tls::certificate_credentials> creds,
            utils::updateable_value<uint32_t> unreachable_node_detection_time_in_ms)
        : _endpoint(std::move(endpoint))
        , _creds(std::move(creds))
        , _unreachable_node_detection_time_in_ms(std::move(unreachable_node_detection_time_in_ms)) {
    }

    future<connected_socket> make([[maybe_unused]] abort_source* as) override {
        auto t = std::chrono::milliseconds(_unreachable_node_detection_time_in_ms.get());
        auto socket = co_await connect(t, as);
        socket.set_nodelay(true);
        socket.set_keepalive_parameters(get_keepalive_parameters(t));
        socket.set_keepalive(true);
        unsigned int timeout_ms = t.count();
        socket.set_sockopt(IPPROTO_TCP, TCP_USER_TIMEOUT, &timeout_ms, sizeof(timeout_ms));
        co_return socket;
    }

private:
    future<connected_socket> connect(std::chrono::milliseconds timeout, abort_source* as) {
        abort_source operation_as;

        abort_on_expiry timeout_as(seastar::lowres_clock::now() + timeout);
        const auto timeout_sub = utils::chain_abort_source(operation_as, timeout_as.abort_source());
        const auto as_sub = utils::chain_abort_source(operation_as, as);

        auto f = co_await coroutine::as_future(
                connect_with_as(socket_address(_endpoint.ip, _endpoint.port), _creds, _endpoint.host, operation_as));
        if (f.failed()) {
            auto err = f.get_exception();
            // When the connection abort was triggered by our own deadline rethrow as timed_out_error.
            if (is_request_aborted(err) && timeout_as.abort_source().abort_requested()) {
                co_await coroutine::return_exception(timed_out_error{});
            }
            co_await coroutine::return_exception_ptr(std::move(err));
        }
        co_return co_await std::move(f);
    }

    utils::updateable_value<uint32_t> _unreachable_node_detection_time_in_ms;
};

bool is_service_unavailable(http::reply::status_type status) {
    return status == http::reply::status_type::service_unavailable;
}

enum class service_unavailable_reason { node_bootstrapping, index_building };

std::optional<service_unavailable_reason> parse_service_unavailable_reason(std::string_view body) {
    auto maybe_json = rjson::try_parse(body);
    if (maybe_json) {
        const auto* reason = rjson::find(*maybe_json, "reason");
        if (reason && reason->IsString()) {
            auto reason_str = rjson::to_string_view(*reason);
            if (reason_str == "NODE_BOOTSTRAPPING") {
                return service_unavailable_reason::node_bootstrapping;
            }
            if (reason_str == "INDEX_BUILDING") {
                return service_unavailable_reason::index_building;
            }
        }
    }
    return std::nullopt;
}

future<client::request_error> map_err(std::exception_ptr& err) {
    if (is_server_problem(err)) {
        co_return service_unavailable_error{};
    }
    if (is_request_aborted(err)) {
        co_return aborted_error{};
    }
    co_await coroutine::return_exception_ptr(err); // rethrow
    co_return client::request_error{};             // unreachable
}

auto constexpr BACKOFF_RETRY_MIN_TIME = 100ms;

} // namespace

client::client(logging::logger& logger, endpoint_type endpoint_, utils::updateable_value<uint32_t> unreachable_node_detection_time_in_ms,
        ::shared_ptr<seastar::tls::certificate_credentials> credentials)
    : _endpoint(std::move(endpoint_))
    , _http_client(std::make_unique<client_connection_factory>(_endpoint, std::move(credentials), unreachable_node_detection_time_in_ms))
    , _logger(logger)
    , _unreachable_node_detection_time_in_ms(std::move(unreachable_node_detection_time_in_ms)) {
}

seastar::future<client::request_result> client::request(
        seastar::httpd::operation_type method, seastar::sstring path, std::optional<seastar::sstring> content, seastar::abort_source& as) {
    if (is_checking_status_in_progress()) {
        co_return std::unexpected(service_unavailable_error{});
    }

    auto f = co_await seastar::coroutine::as_future(request_impl(method, std::move(path), std::move(content), std::nullopt, as));
    if (f.failed()) {
        auto err = f.get_exception();
        if (as.abort_requested()) {
            co_return std::unexpected{aborted_error{}};
        }
        if (is_server_problem(err)) {
            handle_server_unavailable(fmt::format("{}", err));
        }
        co_return std::unexpected{co_await map_err(err)};
    }
    auto resp = co_await std::move(f);
    if (is_service_unavailable(resp.status)) {
        auto body = response_content_to_sstring(resp.content);
        auto reason = parse_service_unavailable_reason(body);
        if (reason == service_unavailable_reason::node_bootstrapping) {
            handle_server_unavailable(fmt::format("received HTTP status {}: {}", static_cast<int>(resp.status), body));
            co_return std::unexpected{service_unavailable_error{}};
        }
    }
    co_return resp;
}

seastar::future<client::response> client::request_impl(seastar::httpd::operation_type method, seastar::sstring path, std::optional<seastar::sstring> content,
        std::optional<seastar::http::reply::status_type>&& expected_status, seastar::abort_source& as) {

    auto req = http::request::make(method, _endpoint.host, std::move(path));
    if (content) {
        req.write_body("json", std::move(*content));
    }
    auto resp = response{seastar::http::reply::status_type::ok, rjson::chunked_content()};
    auto handler = [&resp](http::reply const& reply, input_stream<char> body) -> future<> {
        resp.status = reply._status;
        resp.content = co_await rjson::read_entire_stream(body);
    };

    co_await _http_client.make_request(std::move(req), std::move(handler), std::move(expected_status), &as);
    co_return resp;
}

seastar::future<bool> client::check_status() {
    auto timeout = std::chrono::milliseconds(_unreachable_node_detection_time_in_ms.get());
    abort_source operation_as;
    abort_on_expiry timeout_as(seastar::lowres_clock::now() + timeout);
    const auto timeout_sub = utils::chain_abort_source(operation_as, timeout_as.abort_source());
    const auto as_sub = utils::chain_abort_source(operation_as, _as);

    auto f =
            co_await coroutine::as_future(request_impl(httpd::operation_type::GET, "/api/v1/status", std::nullopt, http::reply::status_type::ok, operation_as));
    if (f.failed()) {
        f.ignore_ready_future();
        co_return false;
    }
    auto resp = co_await std::move(f);
    auto json = rjson::parse(std::move(resp.content));
    co_return json.IsString() && rjson::to_string_view(json) == "SERVING";
}

seastar::future<> client::close() {
    _as.request_abort();
    co_await std::exchange(_checking_status_future, make_ready_future());
    co_await _http_client.close();
}

void client::handle_server_unavailable(const seastar::sstring& reason) {
    if (!is_checking_status_in_progress()) {
        _logger.warn("Request to vector store {} {}:{} failed: {}", _endpoint.host, _endpoint.ip, _endpoint.port, reason);
        _checking_status_future = run_checking_status();
    }
}

seastar::future<> client::run_checking_status() {
    struct stop_retry {};
    auto f = co_await coroutine::as_future(
            exponential_backoff_retry::do_until_value(BACKOFF_RETRY_MIN_TIME, backoff_retry_max(), _as, [this] -> future<std::optional<stop_retry>> {
                auto success = co_await check_status();
                if (success) {
                    co_return stop_retry{};
                }
                co_return std::nullopt;
            }));
    if (f.failed()) {
        if (auto err = f.get_exception(); !is_request_aborted(err)) {
            // Report internal error for exceptions other than abort
            on_internal_error_noexcept(_logger, fmt::format("exception while checking status: {}", err));
        }
    }
    co_return;
}

bool client::is_checking_status_in_progress() const {
    return !_checking_status_future.available();
}

std::chrono::milliseconds client::backoff_retry_max() const {
    std::chrono::milliseconds ret{_unreachable_node_detection_time_in_ms.get()};
    return ret * 2;
}

} // namespace vector_search
