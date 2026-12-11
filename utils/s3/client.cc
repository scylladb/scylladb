/*
 * Copyright (C) 2022-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <fmt/format.h>
#include <exception>
#include <algorithm>
#include <cctype>
#include <initializer_list>
#include <memory>
#include <ranges>
#include <span>
#include <stdexcept>
#if __has_include(<rapidxml.h>)
#include <rapidxml.h>
#else
#include <rapidxml/rapidxml.hpp>
#endif
#include <seastar/core/coroutine.hh>
#include <seastar/core/fstream.hh>
#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/iostream.hh>
#include <seastar/core/metrics.hh>
#include <seastar/core/on_internal_error.hh>
#include <seastar/core/pipe.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/units.hh>
#include <seastar/core/temporary_buffer.hh>
#include <seastar/coroutine/exception.hh>
#include <seastar/coroutine/parallel_for_each.hh>
#include <seastar/util/short_streams.hh>
#include <seastar/util/lazy.hh>
#include <seastar/http/request.hh>
#include <seastar/http/url.hh>
#include <seastar/http/exception.hh>
#include <boost/algorithm/string/replace.hpp>
#include "default_aws_retry_strategy.hh"
#include "utils/s3/aws_throttling_controller.hh"
#include "utils/s3/noop_throttling_controller.hh"
#include "db/config.hh"
#include "utils/exceptions.hh"
#include "utils/assert.hh"
#include "utils/s3/aws_error.hh"
#include "utils/s3/client.hh"
#include "utils/s3/credentials_providers/environment_aws_credentials_provider.hh"
#include "utils/s3/credentials_providers/instance_profile_credentials_provider.hh"
#include "utils/s3/credentials_providers/sts_assume_role_credentials_provider.hh"
#include "utils/div_ceil.hh"
#include "utils/error_injection.hh"
#include "utils/http.hh"
#include "utils/memory_data_sink.hh"
#include "utils/chunked_vector.hh"
#include "utils/aws_sigv4.hh"
#include "utils/hashers.hh"
#include "utils/base64.hh"
#include "db_clock.hh"
#include "utils/log.hh"

using namespace std::chrono_literals;
using namespace aws;
template <>
struct fmt::formatter<s3::tag> {
    constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }
    auto format(const s3::tag& tag, fmt::format_context& ctx) const {
        return fmt::format_to(ctx.out(), "<Tag><Key>{}</Key><Value>{}</Value></Tag>",
                              tag.key, tag.value);
    }
};

namespace utils {

inline size_t iovec_len(const std::vector<iovec>& iov)
{
    size_t ret = 0;
    for (auto&& e : iov) {
        ret += e.iov_len;
    }
    return ret;
}

}

namespace s3 {

logging::logger s3l("s3");

future<> ignore_reply(const http::reply& rep, input_stream<char>&& in_) {
    auto in = std::move(in_);
    co_await util::skip_entire_stream(in);
}

static constexpr expected_status whole_or_ranged_object = {http::reply::status_type::ok, http::reply::status_type::partial_content};

// A client always has a table to look a pool up in, so looking one up needs no special
// cases. Nothing but the storage manager hands a client a table - every other client is a
// test - and one built without it shares a single pool. Every table caps the pools of
// streaming downloads, by default with the large default_stream_connections, which the
// storage manager's table leaves out: the deprecated per-shard budget, which scales that
// table, would hand it nearly all the connections. endpoint_config::max_connections caps
// every pool alike, so it is folded in here rather than tested on each lookup.
static group_connections resolve_group_connections(group_connections connections, const endpoint_config& cfg) {
    if (connections.empty()) {
        connections.emplace(general_pool_name, endpoint_config::default_max_connections);
    }
    connections.try_emplace(std::string(stream_pool_name), utils::http::default_stream_connections);
    if (cfg.max_connections) {
        for (auto& limit : connections | std::views::values) {
            limit = *cfg.max_connections;
        }
    }
    return connections;
}

client::client(std::string host, endpoint_config_ptr cfg, global_factory gf, private_tag, std::unique_ptr<http::retry_strategy> rs,
               std::unique_ptr<throttling_controller> tc)
        : _host(std::move(host))
        , _cfg(std::move(cfg))
        , _creds_sem(1)
        , _creds_invalidation_timer([this] {
            std::ignore = invalidate_expired_credentials(shared_from_this());
        })
        , _creds_update_timer([this] {
            std::ignore = update_credentials_in_background(shared_from_this());
        })
        , _request_limiter(std::move(tc))
        , _gf(std::move(gf))
        , _retry_strategy(std::move(rs)) {
    _creds_provider_chain
        .add_credentials_provider(std::make_unique<aws::environment_aws_credentials_provider>())
        .add_credentials_provider(std::make_unique<aws::instance_profile_credentials_provider>())
        .add_credentials_provider(std::make_unique<aws::sts_assume_role_credentials_provider>(_cfg->region, _cfg->role_arn));

    _group_connections = resolve_group_connections({}, *_cfg);
    _creds_update_timer.arm(lowres_clock::now());
    register_client_metrics();
}

void client::update_config_sync(std::string region, std::string ira) {
    if (_config_update_gate.is_closed()) {
        s3l.info("config update gate is closed");
        return;
    }
    auto holder = _config_update_gate.hold();

    endpoint_config new_cfg = *_cfg;
    new_cfg.region = std::move(region);
    new_cfg.role_arn = std::move(ira);
    _cfg = make_lw_shared<endpoint_config>(std::move(new_cfg));

    (void)get_units(_creds_sem, 1).then_wrapped([this, self = shared_from_this(), h = std::move(holder)](future<semaphore_units<>> f) {
        try {
            s3l.info("Invalidating credentials");
            
            auto units = f.get();
            _creds_provider_chain.invalidate_credentials();
            _credentials = {};
            _creds_update_timer.rearm(lowres_clock::now());
        } catch (...) {
            s3l.error("Failed to refresh credentials during config update: {:t}", std::current_exception());
        }
    });
}

void client::update_group_connections(group_connections connections) {
    if (_config_update_gate.is_closed()) {
        s3l.info("config update gate is closed");
        return;
    }
    _group_connections = resolve_group_connections(std::move(connections), *_cfg);
    for (auto& [name, gc] : _pools) {
        auto max_conn = max_connections(gc.streams ? stream_pool_name : std::string_view(name));
        if (!max_conn) {
            s3l.warn("Connection pool '{}' has no entry in the new configuration, keeping its current limit of {:d}", name, gc.max_connections);
            continue;
        }
        s3l.debug("Updating connection pool '{}': max_connections={}", name, *max_conn);
        gc.max_connections = *max_conn;
        // Not awaited: lowering a cap waits for the pool's busy connections to return.
        (void)gc.http.set_maximum_connections(*max_conn).handle_exception([holder = _config_update_gate.hold(), &name] (auto ex) {
            s3l.warn("Failed to update connection pool '{}': {}", name, ex);
        });
    }
}

utils::object_storage_bytes client::bytes() const {
    utils::object_storage_bytes total;
    for (auto& [name, gc] : _pools) {
        total.read += gc.read_bytes;
        total.written += gc.write_bytes;
    }
    return total;
}

void client::report_object_storage_metrics(utils::object_storage_metrics_labels labels) {
    _object_storage_metrics_labels = std::move(labels);
    for (auto& [name, gc] : _pools) {
        auto group_labels = *_object_storage_metrics_labels;
        group_labels.class_name = name;
        gc.object_storage_metrics.emplace(gc.http, std::move(group_labels));
    }
}

static std::unique_ptr<throttling_controller> make_default_throttling_controller() {
    return std::make_unique<aws_throttling_controller>();
}

shared_ptr<client> client::make(std::string endpoint, endpoint_config_ptr cfg, global_factory gf) {
    return make(std::move(endpoint), std::move(cfg), nullptr, nullptr, std::move(gf));
}

shared_ptr<client> client::make(std::string endpoint, endpoint_config_ptr cfg, std::unique_ptr<http::retry_strategy> rs, global_factory gf) {
    return make(std::move(endpoint), std::move(cfg), std::move(rs), nullptr, std::move(gf));
}

shared_ptr<client> client::make(std::string endpoint, endpoint_config_ptr cfg, std::unique_ptr<http::retry_strategy> rs,
                                std::unique_ptr<throttling_controller> tc, global_factory gf) {
    if (!tc) {
        tc = make_default_throttling_controller();
    }
    // After the controller, which the default strategy takes a reference to. The client
    // owns both and destroys the strategy first, since _retry_strategy is declared after
    // _request_limiter.
    if (!rs) {
        rs = std::make_unique<aws::default_aws_retry_strategy>(aws::default_aws_retry_strategy::default_max_retries, *tc);
    }
    return seastar::make_shared<client>(std::move(endpoint), std::move(cfg), std::move(gf), private_tag{}, std::move(rs), std::move(tc));
}

shared_ptr<client> client::make(std::string ep, std::string region, std::string iam_role_arn, global_factory gf, group_connections connections) {
    auto url = utils::http::parse_simple_url(ep);
    endpoint_config cfg = {
        .port = url.port,
        .use_https = url.is_https(),
        .region = std::move(region),
        .role_arn = std::move(iam_role_arn),
    };
    auto c = make(url.host, make_lw_shared<endpoint_config>(std::move(cfg)), gf);
    c->_group_connections = resolve_group_connections(std::move(connections), *c->_cfg);
    return c;
}

future<> client::update_credentials_and_rearm() {
    _credentials = co_await _creds_provider_chain.get_aws_credentials();
    if (_credentials) {
        _creds_invalidation_timer.rearm(_credentials.expires_at);
        _creds_update_timer.rearm(_credentials.expires_at - 1h);
    }
}

future<> client::invalidate_expired_credentials(shared_ptr<client>) {
    auto units = co_await get_units(_creds_sem, 1);
    if (_requests_gate.is_closed()) { // close() already cancelled the timers
        co_return;
    }
    s3l.info("Credentials update attempt in background failed. Outdated credentials will be discarded, triggering synchronous re-obtainment"
             " attempts for future requests.");
    _credentials = {};
}

future<> client::update_credentials_in_background(shared_ptr<client>) {
    auto units = co_await get_units(_creds_sem, 1);
    if (_requests_gate.is_closed()) { // close() already cancelled the timers
        co_return;
    }
    s3l.info("Update creds in the background");
    try {
        // Stands in for a slow provider fetch (IMDS/STS round trip).
        co_await utils::get_local_injector().inject("s3_client_update_credentials_wait", utils::wait_for_message(std::chrono::seconds(60)));
        co_await update_credentials_and_rearm();
    } catch (...) {
        _credentials = {};
    }
}

// URI-encodes a request path ("/bucket/key") the way SigV4 does it for S3: every
// byte except the unreserved characters and '/' becomes %XX. S3 signs the encoded
// path, so the request line must carry it encoded too, or the signature of a key
// with e.g. '(' or '!' in it does not match. x-amz-copy-source takes the same form.
static sstring uri_encode_path(std::string_view path) {
    // url_encode() encodes each '%' as "%25", so "%2F" in its result is always a '/'.
    return boost::replace_all_copy(http::internal::url_encode(path), "%2F", "/");
}

future<> client::authorize(http::request& req) {
    if (!_credentials) [[unlikely]] {
        auto units = co_await get_units(_creds_sem, 1);
        if (!_credentials) {
            s3l.info("Update creds synchronously");
            co_await update_credentials_and_rearm();
        }
    }

    auto time_point_str = utils::aws::format_time_point(lowres_system_clock::now());
    auto time_point_st = time_point_str.substr(0, 8);
    req._headers["x-amz-date"] = time_point_str;
    req._headers["x-amz-content-sha256"] = "UNSIGNED-PAYLOAD";
    if (!_credentials.session_token.empty()) {
        req._headers["x-amz-security-token"] = _credentials.session_token;
    }
    std::map<std::string_view, std::string_view> signed_headers;
    sstring signed_headers_list = "";
    // AWS requires all x-... and Host: headers to be signed, and Content-MD5 too if
    // the request has it (DeleteObjects does): S3 rejects the request otherwise
    signed_headers["host"] = req._headers["Host"];
    if (auto it = req._headers.find("Content-MD5"); it != req._headers.end()) {
        signed_headers["content-md5"] = it->second;
    }
    for (const auto& [name, value] : req._headers) {
        if (name.starts_with("x-")) {
            signed_headers[name] = value;
        }
    }
    unsigned header_nr = signed_headers.size();
    for (const auto& h : signed_headers) {
        signed_headers_list += seastar::format("{}{}", h.first, header_nr == 1 ? "" : ";");
        header_nr--;
    }
    sstring query_string = "";
    std::map<std::string_view, std::string_view> query_parameters;
    for (const auto& q : req.get_query_params()) {
        query_parameters[q.first] = q.second.back();
    }
    unsigned query_nr = query_parameters.size();
    for (const auto& q : query_parameters) {
        query_string += seastar::format("{}={}{}", http::internal::url_encode(q.first), http::internal::url_encode(q.second), query_nr == 1 ? "" : "&");
        query_nr--;
    }
    auto sig = utils::aws::get_signature(
        _credentials.access_key_id, _credentials.secret_access_key,
        _host, req._url, req._method,
        utils::aws::omit_datestamp_expiration_check,
        signed_headers_list, signed_headers,
        utils::aws::unsigned_content,
        _cfg->region, "s3", query_string);
    req._headers["Authorization"] = seastar::format("AWS4-HMAC-SHA256 Credential={}/{}/{}/s3/aws4_request,SignedHeaders={},Signature={}", _credentials.access_key_id, time_point_st, _cfg->region, signed_headers_list, sig);
}

static future<semaphore_units<>> claim_unit(semaphore& sem, seastar::abort_source* as) {
    return as ? get_units(sem, 1, *as) : get_units(sem, 1);
}

client::group_client::group_client(std::unique_ptr<http::connection_factory> f, unsigned max_conn) : http(std::move(f), max_conn), max_connections(max_conn) {
}

void client::group_client::register_metrics(std::string class_name, std::string host) {
    namespace sm = seastar::metrics;
    auto ep_label = sm::label("endpoint")(host);
    auto sg_label = sm::label("class")(class_name);
    auto method_label = sm::label("method");

    std::vector<sm::metric_definition> defs;

    defs.emplace_back(sm::make_gauge("nr_connections", [this] { return http.connections_nr(); },
            sm::description("Total number of connections"), {ep_label, sg_label}));
    defs.emplace_back(sm::make_gauge("nr_active_connections", [this] { return http.connections_nr() - http.idle_connections_nr(); },
            sm::description("Total number of connections with running requests"), {ep_label, sg_label}));
    defs.emplace_back(sm::make_counter("total_new_connections", [this] { return http.total_new_connections_nr(); },
            sm::description("Total number of new connections created so far"), {ep_label, sg_label}));
    defs.emplace_back(sm::make_counter("evicted_downloads", [this] { return idle_downloads.evicted(); },
            sm::description("Total number of downloads whose responses were ended while their readers didn't read them, to free their connections for other requests"), {ep_label, sg_label}));
    defs.emplace_back(sm::make_counter("total_read_requests", [this] { return http.get_stats()[httpd::GET].ops; },
            sm::description("Total number of object read requests"), {ep_label, sg_label}));
    defs.emplace_back(sm::make_counter("total_write_requests",
            [this] { return http.get_stats()[httpd::PUT].ops; },
            sm::description("Total number of object write requests"), {ep_label, sg_label}));
    defs.emplace_back(sm::make_counter("total_read_bytes", [this] { return read_bytes; },
            sm::description("Total number of bytes read from objects"), {ep_label, sg_label}));
    defs.emplace_back(sm::make_counter("total_write_bytes",
            [this] { return write_bytes; },
            sm::description("Total number of bytes written to objects"), {ep_label, sg_label}));
    defs.emplace_back(sm::make_counter("total_read_latency_sec", [this] { return http.get_stats()[httpd::GET].latency.count(); },
            sm::description("Total time spent reading data from objects"), {ep_label, sg_label}));
    defs.emplace_back(sm::make_counter("total_write_latency_sec",
            [this] { return http.get_stats()[httpd::PUT].latency.count(); },
            sm::description("Total time spend writing data to objects"), {ep_label, sg_label}));
    defs.emplace_back(sm::make_counter("total_read_prefetch_bytes", [this] { return prefetch_bytes; },
            sm::description("Total number of bytes requested from object"), {ep_label, sg_label}));
    defs.emplace_back(sm::make_counter("downloads_starving_on_max_concurrency",
                      [this] { return downloads_starving_on_max_concurrency; },
                      sm::description("Counts the number of times S3 client downloads were starving on max concurrency limit"),
                      {ep_label, sg_label}));
    defs.emplace_back(sm::make_counter("integrated_request_queue_length",
                          [this] { return http.integrated_requests_queued().integral(); },
                          sm::description("The number of queued HTTP requests integrated over time (measured in request-seconds)"),
                          {ep_label, sg_label}));

    // Per HTTP method metrics
    for (size_t i = 0; i < httpd::operation_type::NUM_OPERATION; ++i) {
        auto method = static_cast<httpd::operation_type>(i);
        auto method_name = httpd::type2str(method);
        auto lower_method_name = method_name;
        std::ranges::transform(method_name, lower_method_name.begin(), ::tolower);
        auto ml = method_label(method_name);
        defs.emplace_back(sm::make_counter(format("total_{}_requests", lower_method_name),
                [this, method] { return http.get_stats()[method].ops; },
                sm::description(format("Total number of HTTP {} requests", method_name)), {ep_label, sg_label, ml})
                (sm::skip_when_empty::yes));
        defs.emplace_back(sm::make_counter(format("total_{}_latency_sec", lower_method_name),
                [this, method] { return http.get_stats()[method].latency.count(); },
                sm::description(format("Total time in seconds spent in HTTP {} requests", method_name)), {ep_label, sg_label, ml})
                (sm::skip_when_empty::yes));
        defs.emplace_back(sm::make_counter(format("total_{}_retries", lower_method_name),
                [this, method] { return http.get_stats()[method].retries; },
                sm::description(format("Total number of HTTP {} retries", method_name)), {ep_label, sg_label, ml})
                (sm::skip_when_empty::yes));
    }

    // TODO: every metric here except total_read_prefetch_bytes and
    // downloads_starving_on_max_concurrency now has a counterpart in the
    // object_storage group. Once the dashboards read that group, shrink this one
    // to those two, which describe the S3 client alone. Note that the bytes lose
    // the class label on the way, being reported above the scheduling groups.
    try {
        metrics.add_group("s3", defs);
    } catch (const seastar::metrics::double_registration& e) {
        // Reached when a second client serves one endpoint on this shard, which
        // happens while an endpoint dropped from the configuration is still
        // referenced. This runs on the request path, so it must not throw.
        s3l.warn("Not reporting s3 metrics for {}: {}", host, e.what());
    }
}

// Per-client metrics, as opposed to the per-scheduling-group ones in
// group_client::register_metrics. The send brake is shared by every scheduling
// group on the shard, so registering its numbers per group would produce one
// series per group all reporting the same thing.
void client::register_client_metrics() {
    namespace sm = seastar::metrics;
    auto ep_label = sm::label("endpoint")(_host);
    auto op_label = sm::label("operation");
    auto request_op = op_label("request");

    std::vector<sm::metric_definition> defs;
    defs.emplace_back(sm::make_counter("throttles", [this] { return _request_limiter->throttles(); },
            sm::description("Total number of throttling responses (503 SlowDown etc.) from S3"), {ep_label, request_op})
            (sm::skip_when_empty::yes));
    defs.emplace_back(sm::make_counter("send_freezes", [this] { return _request_limiter->freezes(); },
            sm::description("Times sending was held back after a throttling response"), {ep_label, request_op})
            (sm::skip_when_empty::yes));
    // The input the brake decides on, so that the threshold it is compared against can
    // be checked against a real workload.
    defs.emplace_back(sm::make_gauge("refused_request_ratio", [this] { return _request_limiter->refused_ratio(); },
            sm::description("Smoothed share of S3 requests the endpoint is refusing"), {ep_label, request_op}));
    // Deliberately not skip_when_empty: monitoring alerts on this leaving zero, so it
    // has to be exported while it still is zero.
    defs.emplace_back(sm::make_counter("unclassified_groups", [this] { return _unclassified_groups; },
            sm::description("Scheduling groups with no object_storage_connections entry, which fell back to the shared pool"), {ep_label}));

    _client_metrics.add_group("s3", defs);
}

client::group_client& client::find_or_create_client(for_streams streams) {
    auto sg = current_scheduling_group();
    auto& https = streams ? _stream_https : _https;
    if (const auto it = https.find(sg); it != https.end()) [[likely]] {
        return *it->second;
    }
    return find_or_create_client_slow(streams);
}

// Every service-level group shares one pool, including a group renamed by DROP SERVICE LEVEL
// while its queries still run. The prefixes follow the name patterns in service_level_controller.cc.
static std::string_view pool_name(const scheduling_group& sg) {
    std::string_view name = sg.name();
    if (name.starts_with("sl:") || name.starts_with("sl_deleted:")) {
        return "service_levels";
    }
    return name;
}

std::optional<unsigned> client::max_connections(std::string_view name) const {
    auto it = _group_connections.find(std::string(name));
    if (it == _group_connections.end()) {
        return std::nullopt;
    }
    return it->second;
}

client::group_client& client::find_or_create_client_slow(for_streams streams) {
    auto sg = current_scheduling_group();
    auto name = pool_name(sg);
    if (!max_connections(name)) {
        // Runs once per scheduling group and kind of pool, because _https and _stream_https
        // cache the group's pools below, so warn only on the first of the two.
        if (!_https.contains(sg) && !_stream_https.contains(sg)) {
            _unclassified_groups++;
            s3l.warn("S3 request from scheduling group '{}', which has no object_storage_connections entry; "
                    "it shares the '{}' pool. Give it an entry, or find out why it reaches object storage.",
                    sg.name(), general_pool_name);
        }
        name = general_pool_name;
    }
    // Every table carries both entries, so the lookup cannot come back empty.
    auto max_conn = max_connections(streams ? stream_pool_name : name);
    auto key = streams ? seastar::format("{}:{}", name, stream_pool_name) : sstring(name);
    auto it = _pools.find(key);
    if (it == _pools.end()) {
        auto factory = std::make_unique<utils::http::dns_connection_factory>(_host, _cfg->port, _cfg->use_https, s3l);
        it = _pools.emplace(std::piecewise_construct,
            std::forward_as_tuple(key),
            std::forward_as_tuple(std::move(factory), *max_conn)
        ).first;
        it->second.streams = bool(streams);
        it->second.register_metrics(it->first, _host);
        if (_object_storage_metrics_labels) {
            auto labels = *_object_storage_metrics_labels;
            labels.class_name = it->first;
            it->second.object_storage_metrics.emplace(it->second.http, std::move(labels));
        }
        s3l.debug("Created connection pool '{}' for scheduling group '{}': max_connections={}", it->first, sg.name(), *max_conn);
    }
    (streams ? _stream_https : _https).emplace(sg, &it->second);
    return it->second;
}

[[noreturn]] void map_s3_client_exception(std::exception_ptr ex) {
    seastar::memory::scoped_critical_alloc_section alloc;

    try {
        std::rethrow_exception(std::move(ex));
    } catch (const aws::aws_exception& e) {
        int error_code;
        switch (e.error().get_error_type()) {
        case aws::aws_error_type::HTTP_NOT_FOUND:
        case aws::aws_error_type::RESOURCE_NOT_FOUND:
        case aws::aws_error_type::NO_SUCH_BUCKET:
        case aws::aws_error_type::NO_SUCH_KEY:
        case aws::aws_error_type::NO_SUCH_UPLOAD:
            error_code = ENOENT;
            break;
        case aws::aws_error_type::HTTP_FORBIDDEN:
        case aws::aws_error_type::HTTP_UNAUTHORIZED:
        case aws::aws_error_type::ACCESS_DENIED:
            error_code = EACCES;
            break;
        default:
            error_code = EIO;
        }
        throw storage_io_error{error_code, format("S3 request failed. Code: {}. Reason: {}", e.error().get_error_type(), e.what())};
    } catch (const httpd::unexpected_status_error& e) {
        auto status = e.status();

        if (http::reply::classify_status(status) == http::reply::status_class::redirection || status == http::reply::status_type::not_found) {
            throw storage_io_error {ENOENT, format("S3 object doesn't exist ({})", status)};
        }
        if (status == http::reply::status_type::forbidden || status == http::reply::status_type::unauthorized) {
            throw storage_io_error {EACCES, format("S3 access denied ({})", status)};
        }

        throw storage_io_error {EIO, format("S3 request failed with ({})", status)};
    } catch (...) {
        auto e = std::current_exception();
        throw storage_io_error {EIO, format("S3 error ({:t})", e)};
    }
}

http::client::reply_handler client::wrap_handler(http::request& request,
                                                               http::client::reply_handler handler,
                                                               expected_status expected) {
    return [this, &request, expected, handler = std::move(handler)](const http::reply& rep, input_stream<char>&& in) -> future<> {
        auto _in = std::move(in);
        // An accepted status reaches the handler even when it is an error class, and
        // nothing is thrown, so the connection goes back to the pool instead of dropped.
        const bool accepted = expected.accepts(rep._status);
        auto status_class = seastar::http::reply::classify_status(rep._status);
        std::optional<aws_error> possible_error;
        if (!accepted && status_class != seastar::http::reply::status_class::informational && status_class != seastar::http::reply::status_class::success) {
            possible_error = aws_error::parse(co_await seastar::util::read_entire_stream_contiguous(_in));
            if (!possible_error || possible_error->get_error_type() == aws_error_type::UNKNOWN) {
                // The parsed error carries no useful classification. Adopt the HTTP-derived error
                // unconditionally: even when it too is UNKNOWN it may carry a more accurate
                // retryability (e.g. 502 → retryable::yes) than the parsed UNKNOWN default, and
                // adopting it also ensures possible_error stays populated so the failure path
                // below produces an aws_exception rather than an unexpected_status_error.
                auto another_error = aws_error::from_http_code(rep._status);
                // Preserve the server's original <Message> (if any) so diagnostics are not lost
                // when the HTTP-derived error replaces the parsed one.
                if (possible_error && !possible_error->get_error_message().empty()) {
                    another_error = aws_error(another_error.get_error_type(),
                                              seastar::format("{} ({})", possible_error->get_error_message(), another_error.get_error_message()),
                                              another_error.is_retryable());
                }
                possible_error = another_error;
            }
        }

        if (possible_error) {
            auto should_retry = possible_error->is_retryable();
            if (possible_error->get_error_type() == aws::aws_error_type::REQUEST_TIME_TOO_SKEWED) {
                s3l.warn("Request failed with REQUEST_TIME_TOO_SKEWED. Machine time: {}, request timestamp: {}",
                         utils::aws::format_time_point(lowres_system_clock::now()),
                         request.get_header("x-amz-date"));
                should_retry = utils::http::retryable::yes;
                co_await authorize(request);
            }
            if (possible_error->get_error_type() == aws::aws_error_type::EXPIRED_TOKEN) {
                s3l.warn("Request failed with EXPIRED_TOKEN. Resetting credentials");
                {
                    auto units = co_await get_units(_creds_sem, 1);
                    _credentials = {};
                }
                should_retry = utils::http::retryable::yes;
                co_await authorize(request);
            }
            co_await coroutine::return_exception_ptr(std::make_exception_ptr(
                aws::aws_exception(aws_error(possible_error->get_error_type(), possible_error->get_error_message().c_str(), should_retry))));
        }

        if (!accepted) {
            throw seastar::httpd::unexpected_status_error(rep._status);
        }
        std::exception_ptr eptr;
        try {
            // We need to be able to simulate a retry in s3 tests
            if (utils::get_local_injector().enter("s3_client_fail_authorization")) {
                throw aws::aws_exception(
                    aws::aws_error{aws::aws_error_type::HTTP_UNAUTHORIZED, "EACCESS fault injected to simulate authorization failure", utils::http::retryable::no});
            }
            co_await handler(rep, std::move(_in));
        } catch (...) {
            eptr = std::current_exception();
        }
        if (eptr) {
            co_await coroutine::return_exception_ptr(std::make_exception_ptr(aws::aws_exception(aws_error::from_exception_ptr(eptr))));
        }

        // The only exit from this handler that is not an exception, so the only place a
        // successful attempt can be reported. Every failure above leaves through the
        // retry strategy, which reports it there instead.
        _request_limiter->on_not_throttled();
    };
}

future<> client::make_request(http::request req,
                              http::client::reply_handler handle,
                              expected_status expected,
                              seastar::abort_source* as) {
    return make_request(
        std::move(req), std::move(handle), *_retry_strategy, [](std::exception_ptr ex) {
            map_s3_client_exception(std::move(ex));
        }, expected, as);
}

future<> client::make_request(http::request req,
                              http::client::reply_handler handle,
                              const http::retry_strategy& rs,
                              error_handler err_handler,
                              expected_status expected,
                              seastar::abort_source* as) {
    // Held for the whole request. close() waits for the gate before closing
    // the http clients, so no http connection can outlive them. Held across the
    // lookup too, which can create a pool: close() closes this gate and only then
    // walks _pools, so an insertion after that would rehash the map it is walking.
    auto holder = _requests_gate.hold();
    co_await make_request(find_or_create_client(), std::move(req), std::move(handle), rs, std::move(err_handler), expected, as);
}

future<> client::make_request(group_client& gc,
                              http::request req,
                              http::client::reply_handler handle,
                              const http::retry_strategy& rs,
                              error_handler err_handler,
                              expected_status expected,
                              seastar::abort_source* as) {
    auto request = std::move(req);
    // Encoded here, once, rather than in authorize(): a request can be signed
    // again on retry, and its path must not be encoded twice.
    request._url = uri_encode_path(request._url);
    auto handler = wrap_handler(request, std::move(handle), expected);

    co_await _request_limiter->acquire(as);

    // Signed after the brake releases the request, not before it: a freeze holds the
    // request for seconds, and the signature carries a timestamp. Retries re-send an
    // already signed request from inside http::client, so this only keeps the first
    // dispatch fresh; a stale one there is caught by the REQUEST_TIME_TOO_SKEWED path.
    co_await authorize(request);

    // A connection may be held by a download whose reader doesn't read it
    // (see download_source). If no connection is free, end such a download,
    // rather than wait for its reader, which may itself wait for a connection.
    // After authorize(), which may wait for new credentials: a download which
    // became idle meanwhile ends only if a request is queued for a connection
    // then, and this one isn't until it is made - and nothing waits between
    // here and then.
    gc.idle_downloads.make_room(gc.max_connections);

    co_await gc.http.make_request(request, handler, rs, std::nullopt, as).handle_exception([err_handler = std::move(err_handler)](auto ex) {
        err_handler(std::move(ex));
    });
}

future<> client::make_request(http::request req,
                              reply_handler_ext handle_ex,
                              const http::retry_strategy& rs,
                              error_handler err_handler,
                              expected_status expected,
                              seastar::abort_source* as,
                              for_streams streams) {
    // Held for the whole request, and across the lookup, as in the overload above.
    auto holder = _requests_gate.hold();
    auto& gc = find_or_create_client(streams);
    auto handle = [&gc, handle = std::move(handle_ex)] (const http::reply& rep, input_stream<char>&& in) {
        return handle(gc, rep, std::move(in));
    };
    co_await make_request(gc, std::move(req), std::move(handle), rs, std::move(err_handler), expected, as);
}

future<> client::make_request(http::request req, reply_handler_ext handle_ex, expected_status expected, seastar::abort_source* as) {
    return make_request(
        std::move(req), std::move(handle_ex), *_retry_strategy, [](std::exception_ptr ex) {
            map_s3_client_exception(std::move(ex));
        }, expected, as);
}

future<> client::get_object_header(sstring object_name, http::client::reply_handler handler, seastar::abort_source* as) {
    s3l.trace("HEAD {}", object_name);
    auto req = http::request::make("HEAD", _host, object_name);
    return make_request(std::move(req), std::move(handler), http::reply::status_type::ok, as);
}

future<uint64_t> client::get_object_size(sstring object_name, seastar::abort_source* as) {
    uint64_t len = 0;
    co_await get_object_header(std::move(object_name), [&len] (const http::reply& rep, input_stream<char>&& in_) mutable -> future<> {
        len = rep.content_length;
        return make_ready_future<>(); // it's HEAD with no body
    }, as);
    co_return len;
}

// TODO: possibly move this to seastar's http subsystem.
static std::time_t parse_http_last_modified_time(const sstring& object_name, sstring last_modified) {
    std::tm tm = {0};

    // format conforms to HTTP-date, defined in the specification (RFC 7231).
    if (strptime(last_modified.c_str(), "%a, %d %b %Y %H:%M:%S %Z", &tm) == nullptr) {
        s3l.warn("Unable to parse {} as Last-Modified for {}", last_modified, object_name);
    } else {
        s3l.trace("Successfully parsed {} as Last-modified for {}", last_modified, object_name);
    }
    return std::mktime(&tm);
}

future<stats> client::get_object_stats(sstring object_name, seastar::abort_source* as) {
    struct stats st{};
    co_await get_object_header(object_name, [&] (const http::reply& rep, input_stream<char>&& in_) mutable -> future<> {
        st.size = rep.content_length;
        st.last_modified = parse_http_last_modified_time(object_name, rep.get_header("Last-Modified"));
        return make_ready_future<>();
    }, as);
    co_return st;
}

static constexpr std::string_view object_metadata_header_prefix = "x-amz-meta-";

static void add_object_metadata_headers(http::request& req, const object_metadata& metadata) {
    for (const auto& [key, value] : metadata) {
        req._headers[fmt::format("{}{}", object_metadata_header_prefix, key)] = value;
    }
}

static bool has_object_metadata_header_prefix(std::string_view name) {
    return name.size() >= object_metadata_header_prefix.size()
            && std::equal(object_metadata_header_prefix.begin(), object_metadata_header_prefix.end(), name.begin(), [] (char lhs, char rhs) {
                return std::tolower(lhs) == std::tolower(rhs);
            });
}

future<object_info> client::get_object_info(sstring object_name, seastar::abort_source* as) {
    object_info info;
    co_await get_object_header(std::move(object_name), [&info] (const http::reply& rep, input_stream<char>&& in_) mutable -> future<> {
        for (const auto& [name, value] : rep._headers) {
            if (has_object_metadata_header_prefix(name)) {
                auto key = name.substr(object_metadata_header_prefix.size());
                std::ranges::transform(key, key.begin(), ::tolower);
                info.metadata.emplace(std::move(key), value);
            }
        }
        info.etag = rep.get_header("ETag");
        return make_ready_future<>();
    }, as);
    co_return info;
}

future<bool> client::object_exists(sstring object_name, seastar::abort_source* as) {
    using status_type = http::reply::status_type;
    constexpr expected_status exists_or_not = {status_type::ok, status_type::not_found};
    s3l.trace("HEAD {}", object_name);
    auto req = http::request::make("HEAD", _host, object_name);
    bool exists = false;
    co_await make_request(std::move(req), [&exists] (const http::reply& rep, input_stream<char>&& in) {
        exists = rep._status == status_type::ok;
        return ignore_reply(rep, std::move(in));
    }, exists_or_not, as);
    co_return exists;
}

static tag_set parse_tagging(sstring& body) {
    auto doc = std::make_unique<rapidxml::xml_document<>>();
    try {
        doc->parse<0>(body.data());
    } catch (const rapidxml::parse_error& e) {
        s3l.warn("cannot parse tagging response: {}", e.what());
        throw std::runtime_error("cannot parse tagging response");
    }
    auto tagging_node = doc->first_node("Tagging");
    if (!tagging_node) {
        throw std::runtime_error("'Tagging' missing in tagging response");
    }
    auto tagset_node = tagging_node->first_node("TagSet");
    if (!tagset_node) {
        throw std::runtime_error("'TagSet' missing in 'Tagging'");
    }
    tag_set tags;
    for (auto tag_node = tagset_node->first_node("Tag"); tag_node; tag_node = tag_node->next_sibling("Tag")) {
        // See https://docs.aws.amazon.com/AmazonS3/latest/API/API_Tag.html,
        // both "Key" and "Value" are required, but we still need to check them.
        auto key = tag_node->first_node("Key");
        if (!key) {
            throw std::runtime_error("'Key' missing in 'Tag'");
        }
        auto value = tag_node->first_node("Value");
        if (!value) {
            throw std::runtime_error("'Value' missing in 'Tag'");
        }
        tags.emplace_back(tag{key->value(), value->value()});
    }
    return tags;
}

future<tag_set> client::get_object_tagging(sstring object_name, seastar::abort_source* as) {
    // see https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObjectTagging.html
    auto req = http::request::make("GET", _host, object_name);
    req.set_query_param("tagging", "");
    s3l.trace("GET {} tagging", object_name);
    tag_set tags;
    co_await make_request(std::move(req),
                          [&tags] (const http::reply& reply, input_stream<char>&& in) mutable -> future<> {
        auto& retval = tags;
        auto input = std::move(in);
        auto body = co_await util::read_entire_stream_contiguous(input);
        retval = parse_tagging(body);
    }, http::reply::status_type::ok, as);
    co_return tags;
}

static auto dump_tagging(const tag_set& tags) {
    // print the tags as an XML as defined by the API definition.
    fmt::memory_buffer body;
    fmt::format_to(fmt::appender(body), "<Tagging><TagSet>{}</TagSet></Tagging>", fmt::join(tags, ""));
    return body;
}

future<> client::put_object_tagging(sstring object_name, tag_set tagging, seastar::abort_source* as) {
    // see https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObjectTagging.html
    auto req = http::request::make("PUT", _host, object_name);
    req.set_query_param("tagging", "");
    s3l.trace("PUT {} tagging", object_name);
    auto body = dump_tagging(tagging);
    size_t body_size = body.size();
    req.write_body("xml", body_size, [body=std::move(body)] (output_stream<char>&& out) -> future<> {
        auto output = std::move(out);
        std::exception_ptr ex;
        try {
            co_await output.write(body.data(), body.size());
            co_await output.flush();
        } catch (...) {
            ex = std::current_exception();
        }
        co_await output.close();
        if (ex) {
            co_await coroutine::return_exception_ptr(std::move(ex));
        }
    });
    co_await make_request(std::move(req), ignore_reply, http::reply::status_type::ok, as);
}

future<> client::delete_object_tagging(sstring object_name, seastar::abort_source* as) {
    // see https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjectTagging.html
    auto req = http::request::make("DELETE", _host, object_name);
    req.set_query_param("tagging", "");
    s3l.trace("DELETE {} tagging", object_name);
    co_await make_request(std::move(req), ignore_reply, http::reply::status_type::no_content, as);
}

// A ranged GET has to be answered by a 206 whose Content-Range names the range
// asked for; only its end may fall short, where the object ends (SCYLLADB-4786).
static void verify_reply_range(std::string_view object_name, const range& asked, const http::reply& rep) {
    auto header = rep.get_header("Content-Range");
    auto answered = rep._status == http::reply::status_type::partial_content ? utils::http::parse_content_range(header) : std::nullopt;
    // An open-ended range asks for everything to the end of the object.
    const auto asked_last = asked.length() == maximum_object_size ? std::numeric_limits<uint64_t>::max() : asked.offset() + asked.length() - 1;
    if (!answered || answered->first != asked.offset()
            || (answered->last != asked_last
                && (answered->last > asked_last || answered->total != answered->last + 1))) {
        throw storage_io_error(EIO, format("Read of object {} for {} was answered with {} and Content-Range \"{}\"",
                object_name, asked.to_header_string(), int(rep._status), header));
    }
}

// Where the reply of a download ends: before the end of the range which it
// asked for, if the object ends before it - as it always does for an
// open-ended range. Unknown if the reply doesn't say.
static std::optional<uint64_t> reply_end(const range& asked, const http::reply& rep) {
    if (rep._status == http::reply::status_type::partial_content) {
        if (auto answered = utils::http::parse_content_range(rep.get_header("Content-Range"))) {
            return answered->last + 1;
        }
        return std::nullopt;
    }
    // A reply of the whole object, for a request without a range.
    if (rep.get_header("Content-Length").empty()) {
        return std::nullopt;
    }
    return asked.offset() + rep.content_length;
}

future<temporary_buffer<char>> client::get_object_contiguous(sstring object_name, range download_range, seastar::abort_source* as) {
    auto req = http::request::make("GET", _host, object_name);
    expected_status expected = http::reply::status_type::ok;
    if (download_range != s3::full_range) {
        if (download_range.length() == 0) {
            co_return temporary_buffer<char>();
        }
        s3l.trace("GET {} contiguous range='{}'", object_name, download_range);
        req._headers["Range"] = download_range.to_header_string();
        expected = http::reply::status_type::partial_content;
    } else {
        s3l.trace("GET {} contiguous", object_name);
    }

    size_t off = 0;
    std::optional<temporary_buffer<char>> ret;
    co_await make_request(std::move(req), [&off, &ret, &object_name, &download_range] (group_client& gc, const http::reply& rep, input_stream<char>&& in_) mutable -> future<> {
        if (download_range != s3::full_range) {
            verify_reply_range(object_name, download_range, rep);
        }
        auto in = std::move(in_);
        ret = temporary_buffer<char>(rep.content_length);
        off = 0;
        s3l.trace("Consume {} bytes for {}", ret->size(), object_name);
        co_await in.consume([&off, &ret] (temporary_buffer<char> buf) mutable {
            if (buf.empty()) {
                return make_ready_future<consumption_result<char>>(stop_consuming(std::move(buf)));
            }

            size_t to_copy = std::min(ret->size() - off, buf.size());
            if (to_copy > 0) {
                std::copy_n(buf.get(), to_copy, ret->get_write() + off);
                off += to_copy;
            }
            return make_ready_future<consumption_result<char>>(continue_consuming());
        }).then([&gc, &off] {
            gc.read_bytes += off;
        });
    }, expected, as);
    ret->trim(off);
    s3l.trace("Consumed {} bytes of {}", off, object_name);
    co_return std::move(*ret);
}

future<> client::put_object(sstring object_name, temporary_buffer<char> buf, object_metadata metadata, seastar::abort_source* as) {
    return put_object_and_get_etag(std::move(object_name), std::move(buf), std::move(metadata), as).discard_result();
}

future<sstring> client::put_object_and_get_etag(sstring object_name, temporary_buffer<char> buf, object_metadata metadata, seastar::abort_source* as) {
    s3l.trace("PUT {}", object_name);
    auto req = http::request::make("PUT", _host, object_name);
    add_object_metadata_headers(req, metadata);
    auto len = buf.size();
    req.write_body("bin", len, [buf = std::move(buf)] (output_stream<char>&& out_) -> future<> {
        auto out = std::move(out_);
        std::exception_ptr ex;
        try {
            co_await out.write(buf.get(), buf.size());
            co_await out.flush();
        } catch (...) {
            ex = std::current_exception();
        }
        co_await out.close();
        if (ex) {
            co_await coroutine::return_exception_ptr(std::move(ex));
        }
    });
    sstring etag;
    co_await make_request(std::move(req), [len, &etag] (group_client& gc, const auto& rep, auto&& in) {
        gc.write_bytes += len;
        etag = rep.get_header("ETag");
        return ignore_reply(rep, std::move(in));
    }, http::reply::status_type::ok, as);
    co_return etag;
}

future<> client::put_object(sstring object_name, ::memory_data_sink_buffers bufs, object_metadata metadata, seastar::abort_source* as) {
    return put_object_and_get_etag(std::move(object_name), std::move(bufs), std::move(metadata), as).discard_result();
}

future<sstring> client::put_object_and_get_etag(sstring object_name, ::memory_data_sink_buffers bufs, object_metadata metadata, seastar::abort_source* as) {
    s3l.trace("PUT {} (buffers)", object_name);
    auto req = http::request::make("PUT", _host, object_name);
    add_object_metadata_headers(req, metadata);
    auto len = bufs.size();
    req.write_body("bin", len, [bufs = std::move(bufs)] (output_stream<char>&& out_) -> future<> {
        auto out = std::move(out_);
        std::exception_ptr ex;
        try {
            for (const auto& buf : bufs.buffers()) {
                co_await out.write(buf.get(), buf.size());
            }
            co_await out.flush();
        } catch (...) {
            ex = std::current_exception();
        }
        co_await out.close();
        if (ex) {
            co_await coroutine::return_exception_ptr(std::move(ex));
        }
    });
    sstring etag;
    co_await make_request(std::move(req), [len, &etag] (group_client& gc, const auto& rep, auto&& in) {
        gc.write_bytes += len;
        etag = rep.get_header("ETag");
        return ignore_reply(rep, std::move(in));
    }, http::reply::status_type::ok, as);
    co_return etag;
}

future<> client::delete_object(sstring object_name, seastar::abort_source* as) {
    // Deleting is idempotent and every caller wants it that way: AWS answers 204 whether
    // or not the key was there, S3-compatible servers answer 404 for one that wasn't. A
    // missing *bucket* answers 404 as well and is tolerated with it -- callers cannot tell
    // the two apart, and the gcp backend ignores it here too.
    constexpr expected_status deleted_or_absent = {http::reply::status_type::no_content, http::reply::status_type::not_found};
    s3l.trace("DELETE {}", object_name);
    auto req = http::request::make("DELETE", _host, object_name);
    co_await make_request(std::move(req), ignore_reply, deleted_or_absent, as);
}

static std::string_view xml_entity(char c) {
    switch (c) {
    case '&': return "&amp;";
    case '<': return "&lt;";
    case '>': return "&gt;";
    case '"': return "&quot;";
    case '\'': return "&apos;";
    // A parser turns a literal CR into LF, so the key would arrive changed
    case '\r': return "&#xD;";
    case '\n': return "&#xA;";
    }
    on_internal_error(s3l, seastar::format("no XML entity for '{}'", c));
}

// Feeds the DeleteObjects request body for the keys to the consumer piece by piece,
// see https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html#API_DeleteObjects_RequestSyntax
// for the format and https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-keys.html#object-key-xml-related-constraints
// for how keys are escaped in it.
// The body is needed twice, to checksum it before the request is sent and then to send
// it, so it is generated twice rather than kept in memory.
static future<> generate_delete_objects_body(std::span<const sstring> keys, noncopyable_function<future<>(std::string_view)> consume) {
    // Quiet mode makes the response list only the keys that failed
    co_await consume(R"(<Delete xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Quiet>true</Quiet>)");
    for (const auto& key : keys) {
        co_await consume("<Object><Key>");
        std::string_view rest = key;
        while (true) {
            auto pos = rest.find_first_of("&<>\"'\r\n");
            co_await consume(rest.substr(0, pos));
            if (pos == std::string_view::npos) {
                break;
            }
            co_await consume(xml_entity(rest[pos]));
            rest.remove_prefix(pos + 1);
        }
        co_await consume("</Key></Object>");
    }
    co_await consume("</Delete>");
}

namespace {
// A key that DeleteObjects reported as failed to delete
struct delete_objects_failure {
    sstring key;
    sstring code;
    aws::aws_error error;
};
}

// Note it parses the body in place.
static std::vector<delete_objects_failure> parse_delete_objects_errors(sstring& body) {
    auto doc = std::make_unique<rapidxml::xml_document<>>();
    try {
        doc->parse<0>(body.data());
    } catch (const rapidxml::parse_error& e) {
        throw std::runtime_error(seastar::format("cannot parse DeleteObjects response: {}", e.what()));
    }
    auto root = doc->first_node("DeleteResult");
    if (!root) {
        throw std::runtime_error("'DeleteResult' node is missing in DeleteObjects response");
    }
    std::vector<delete_objects_failure> failures;
    auto value = [] (const rapidxml::xml_node<>* node, std::string_view name) -> std::string_view {
        auto child = node->first_node(name.data());
        return child ? child->value() : "";
    };
    const auto& known_errors = aws::aws_error::get_errors();
    for (auto err = root->first_node("Error"); err; err = err->next_sibling("Error")) {
        auto code = value(err, "Code");
        auto message = std::string(value(err, "Message"));
        auto known = known_errors.find(code);
        auto error = known != known_errors.end()
                ? aws::aws_error(known->second.get_error_type(), std::move(message), known->second.is_retryable())
                : aws::aws_error(aws::aws_error_type::UNKNOWN, std::move(message), utils::http::retryable::no);
        failures.push_back({sstring(value(err, "Key")), sstring(code), std::move(error)});
    }
    return failures;
}

static sstring describe_delete_objects_failures(std::span<const delete_objects_failure> failures, size_t total, std::string_view bucket) {
    auto describe = [] (const delete_objects_failure& f) {
        return seastar::format("{} ({}: {})", f.key, f.code, f.error.get_error_message());
    };
    return seastar::format("Failed to delete {} of {} objects from bucket {}: {}",
            failures.size(), total, bucket, fmt::join(failures | std::views::transform(describe), ", "));
}

future<> client::delete_objects(sstring bucket, std::span<const sstring> keys, seastar::abort_source* as) {
    // see https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html
    constexpr size_t max_keys_per_request = 1000;
    // A missing bucket answers 404, tolerated for the same reasons delete_object() does
    constexpr expected_status deleted_or_absent = {http::reply::status_type::ok, http::reply::status_type::not_found};
    std::vector<delete_objects_failure> failed;
    for (auto batch : keys | std::views::chunk(max_keys_per_request)) {
        s3l.trace("POST /{} delete {} objects", bucket, batch.size());
        auto req = http::request::make("POST", _host, format("/{}", bucket));
        req.set_query_param("delete", "");
        md5_hasher md5;
        size_t body_size = 0;
        co_await generate_delete_objects_body(batch, [&md5, &body_size] (std::string_view piece) {
            md5.update(piece.data(), piece.size());
            body_size += piece.size();
            return make_ready_future<>();
        });
        // The request is mandated to carry a checksum of the body, and since our
        // payloads are unsigned, nothing else would carry one. MD5 is the checksum
        // every S3-compatible server supports.
        req._headers["Content-MD5"] = base64_encode(md5.finalize());
        req.write_body("xml", body_size, [batch] (output_stream<char>&& out) -> future<> {
            auto output = std::move(out);
            std::exception_ptr ex;
            try {
                co_await generate_delete_objects_body(batch, [&output] (std::string_view piece) {
                    return output.write(piece.data(), piece.size());
                });
                co_await output.flush();
            } catch (...) {
                ex = std::current_exception();
            }
            co_await output.close();
            if (ex) {
                co_await coroutine::return_exception_ptr(std::move(ex));
            }
        });
        co_await make_request(std::move(req), [&failed, &bucket, batch] (const http::reply& rep, input_stream<char>&& in_) -> future<> {
            auto in = std::move(in_);
            auto body = co_await util::read_entire_stream_contiguous(in);
            if (rep._status == http::reply::status_type::not_found) {
                // The bucket is missing, so are the keys
                co_return;
            }
            // A 200 reply can still carry an error for the whole request. It's thrown from
            // here for the retry strategy to see. The copy is cheap, as in quiet mode the
            // body only lists the keys that failed.
            if (auto err = aws::aws_error::parse(sstring(body))) {
                throw aws::aws_exception(std::move(*err));
            }
            auto failures = parse_delete_objects_errors(body);
            // A reply that succeeds as a whole can still report a transient failure of some
            // keys, e.g. InternalError or SlowDown. It's thrown for the retry strategy to
            // resend the whole batch, which is fine, as deleting a deleted key succeeds.
            // SlowDown goes first to get the throttling backoff.
            auto transient = std::ranges::find_if(failures, [] (const delete_objects_failure& f) {
                return f.error.get_error_type() == aws::aws_error_type::SLOW_DOWN;
            });
            if (transient == failures.end()) {
                transient = std::ranges::find_if(failures, [] (const delete_objects_failure& f) {
                    return f.error.is_retryable() == utils::http::retryable::yes;
                });
            }
            if (transient != failures.end()) {
                throw aws::aws_exception(aws::aws_error(transient->error.get_error_type(),
                        describe_delete_objects_failures(failures, batch.size(), bucket), utils::http::retryable::yes));
            }
            std::ranges::move(failures, std::back_inserter(failed));
        }, deleted_or_absent, as);
    }
    if (!failed.empty()) {
        throw std::runtime_error(describe_delete_objects_failures(failed, keys.size(), bucket));
    }
}

future<> client::create_bucket(sstring bucket_name, seastar::abort_source* as) {
    s3l.trace("PUT bucket /{}", bucket_name);
    auto req = http::request::make("PUT", _host, format("/{}", bucket_name));
    co_await make_request(std::move(req), ignore_reply, *_retry_strategy,
        [&bucket_name](std::exception_ptr ex) {
            try {
                std::rethrow_exception(ex);
            } catch (const aws::aws_exception& e) {
                if (e.error().get_error_type() == aws::aws_error_type::BUCKET_ALREADY_OWNED_BY_YOU) {
                    s3l.debug("create_bucket /{}: bucket already owned by us, treating as success", bucket_name);
                    return;
                }
            }
            map_s3_client_exception(std::move(ex));
        }, http::reply::status_type::ok, as);
}

future<> client::delete_bucket(sstring bucket_name, seastar::abort_source* as) {
    s3l.trace("DELETE bucket /{}", bucket_name);
    auto req = http::request::make("DELETE", _host, format("/{}", bucket_name));
    co_await make_request(std::move(req), ignore_reply, http::reply::status_type::no_content, as);
}

future<> client::delete_bucket_with_objects(sstring bucket_name, seastar::abort_source* as) {
    s3l.trace("DELETE bucket with objects /{}", bucket_name);
    // Both a listing page and a DeleteObjects request take up to 1000 keys
    constexpr size_t keys_per_batch = 1000;
    bucket_lister lister(shared_from_this(), bucket_name, "", keys_per_batch);
    std::vector<sstring> keys;
    keys.reserve(keys_per_batch);
    while (auto entry = co_await lister.get()) {
        keys.push_back(std::move(entry->name));
        if (keys.size() == keys_per_batch) {
            co_await delete_objects(bucket_name, keys, as);
            keys.clear();
        }
    }
    co_await delete_objects(bucket_name, keys, as);
    co_await lister.close();
    co_await delete_bucket(bucket_name, as);
}

// Looks up a required child node, throwing a descriptive error if it is
// missing. Shared by the multipart-upload response parsers below to avoid
// dereferencing the nullptr that rapidxml returns for absent nodes.
static const rapidxml::xml_node<>* get_node_safe(const rapidxml::xml_node<>* node, std::string_view node_name, std::string_view response_name) {
    auto child = node->first_node(node_name.data());
    if (!child) {
        throw std::runtime_error(seastar::format("'{}' node is missing in {} response", node_name, response_name));
    }
    return child;
}

// The entity tag of the part the UploadPartCopy request produced, taken from the
// CopyPartResult response. Note it parses the body in place, like
// parse_multipart_upload_etag() and parse_multipart_upload_id() do.
// Returns "" if the body isn't well-formed XML, and throws if it is XML but not a
// CopyPartResult carrying an ETag.
// Neither outcome propagates past the callers: both fail the request, whose failure
// their handle_exception() logs and keeps, leaving the part's tag empty. The upload
// does fail on it, but only later, when finalize_upload() finds that empty tag. In
// parse_multipart_upload_etag() below there is no such later failure, the upload having
// already completed by the time it runs - see its own comment for what a missing tag
// does there.
sstring parse_multipart_copy_upload_etag(sstring& body) {
    auto doc = std::make_unique<rapidxml::xml_document<>>();
    try {
        doc->parse<0>(body.data());
    } catch (const rapidxml::parse_error& e) {
        s3l.warn("cannot parse multipart copy upload response: {}", e.what());
        // The caller is supposed to check the etag to be empty
        // and handle the error the way it prefers
        return "";
    }
    auto root_node = get_node_safe(doc.get(), "CopyPartResult", "CopyPartResult");
    auto etag_node = get_node_safe(root_node, "ETag", "CopyPartResult");
    return etag_node->value();
}

// The entity tag S3 assigned to the object the multipart upload produced, taken from the
// CompleteMultipartUpload response. Note it parses the body in place, like
// parse_multipart_copy_upload_etag() and parse_multipart_upload_id() do.
// The upload is already complete when this is called, so a response that doesn't carry the
// tag must not fail it - it returns "" instead, and the user of
// make_upload_sink_and_get_etag() is the one expected to check for the empty tag and handle
// it the way it prefers. finalize_upload(), the immediate caller, just passes it on.
static sstring parse_multipart_upload_etag(sstring& body) {
    auto doc = std::make_unique<rapidxml::xml_document<>>();
    try {
        doc->parse<0>(body.data());
    } catch (const rapidxml::parse_error& e) {
        s3l.warn("cannot parse complete multipart upload response: {}", e.what());
        // A body that doesn't parse is the missing-tag case described above
        return "";
    }
    // A missing node means S3 didn't report the tag of the object it had just completed,
    // which doesn't fail the upload, unlike in parse_multipart_copy_upload_etag() above
    auto root_node = doc->first_node("CompleteMultipartUploadResult");
    auto etag_node = root_node ? root_node->first_node("ETag") : nullptr;
    if (!etag_node) {
        s3l.warn("'{}' node is missing in CompleteMultipartUploadResult response", root_node ? "ETag" : "CompleteMultipartUploadResult");
        return "";
    }
    return etag_node->value();
}

class client::multipart_upload {
protected:
    shared_ptr<client> _client;
    sstring _object_name;
    sstring _upload_id;
    utils::chunked_vector<sstring> _part_etags;
    named_gate _bg_flushes;
    std::optional<tag> _tag;
    object_metadata _metadata;
    seastar::abort_source* _as;
    // Set once this sink has produced its object, either with a plain PUT or with
    // a completed multipart upload. finalize_upload() clears _upload_id and
    // output_stream::close() flushes a second time, so upload_started() alone
    // cannot tell "nothing was ever written" from "already uploaded".
    bool _object_produced = false;
    // Engaged if the caller asked for the entity tag of the object produced. The
    // first upload_sink_base::flush() resolves this promise either way: with the tag
    // once the object is produced, or with the flush's exception if the upload failed
    // and no object was produced at all. If the sink is closed with the promise still
    // engaged, i.e. without such a flush ever happening, upload_sink_base::close()
    // breaks it, because nothing produces the object past that point. The tag is the
    // ETag that S3 returned in the reply to the request that created the object (the
    // PUT, or the CompleteMultipartUpload), rather than one read back later with a HEAD
    // on _object_name, so it always describes the object this sink wrote even if someone
    // overwrites that object afterwards. Disengaged for uploads nobody asked the tag
    // of, including the jumbo sink's own pieces.
    std::optional<promise<sstring>> _etag;
    // The tag of the object produced, kept here until the flush producing it resolves.
    sstring _produced_etag;
    // A failed request of a part does not fail upload_part() or copy_part(). It
    // leaves the ETag of the part empty. remember_part_failure() keeps the first
    // failure and the index of its part in _part_etags. finalize_upload() reports
    // that failure.
    std::exception_ptr _part_failure;
    unsigned _failed_part = 0;

    void remember_part_failure(unsigned part_number, std::exception_ptr ex) noexcept {
        if (!_part_failure) {
            _part_failure = std::move(ex);
            _failed_part = part_number;
        }
    }

    future<> start_upload();
    future<> finalize_upload();
    future<> upload_part(memory_data_sink_buffers bufs);
    future<> upload_part(std::unique_ptr<upload_sink> source, uint64_t max_copy_part_size);
    // Copies source_object (only source_range of it, if given) into part
    // part_number (0-based) of this upload with UploadPartCopy, and stores the
    // part's ETag. A failed copy is logged and kept, and leaves the ETag empty,
    // so that finalize_upload() fails the upload with it.
    future<> copy_part(sstring source_object, std::optional<s3::range> source_range, unsigned part_number);
    future<> abort_upload();

    bool upload_started() const noexcept {
        return !_upload_id.empty();
    }

    // Create the object even though nothing was written into the sink. A
    // zero-length component is still a component, and object stores hold
    // zero-length objects. Without this the object is silently missing.
    future<> put_empty_object() {
        s3l.trace("PUT empty object {}", _object_name);
        _object_produced = true;
        return _client->put_object_and_get_etag(_object_name, temporary_buffer<char>(), _metadata, _as).then([this] (sstring tag) {
            _produced_etag = std::move(tag);
        });
    }

    multipart_upload(shared_ptr<client> cln, sstring object_name, object_metadata metadata, std::optional<tag> tag, seastar::abort_source* as)
        : _client(std::move(cln))
        , _object_name(std::move(object_name))
        , _bg_flushes("s3::client::multipart_upload::bg_flushes")
        , _tag(std::move(tag))
        , _metadata(std::move(metadata))
        , _as(as)
    {
    }

public:
    unsigned parts_count() const noexcept { return _part_etags.size(); }
};

class client::copy_s3_object final : multipart_upload {
public:
    copy_s3_object(shared_ptr<client> cln, sstring source_object, sstring target_object, object_metadata metadata, size_t part_size, std::optional<tag> tag, abort_source* as)
        : multipart_upload(std::move(cln), std::move(target_object), std::move(metadata), std::move(tag), as)
        , _max_copy_part_size(part_size)
        , _source_object(std::move(source_object)) {
        SCYLLA_ASSERT(_max_copy_part_size > 0 && _max_copy_part_size <= _default_copy_part_size);
    }

    copy_s3_object(shared_ptr<client> cln, sstring source_object, sstring target_object, object_metadata metadata, std::optional<tag> tag, abort_source* as)
        : copy_s3_object(std::move(cln), std::move(source_object), std::move(target_object), std::move(metadata), _default_copy_part_size, std::move(tag), as) {}

    future<> copy() {
        auto source_size = co_await _client->get_object_size(_source_object);
        if (source_size <= _max_copy_part_size) {
            co_await copy_put();
        } else {
            co_await copy_multipart(source_size);
        }
    }

private:
    future<> copy_put() {
        auto req = http::request::make("PUT", _client->_host, _object_name);
        if (_tag) {
            req._headers["x-amz-tagging"] = seastar::format("{}={}", _tag->key, _tag->value);
        }
        req._headers["x-amz-copy-source"] = uri_encode_path(_source_object);
        if (!_metadata.empty()) {
            req._headers["x-amz-metadata-directive"] = "REPLACE";
            add_object_metadata_headers(req, _metadata);
        }

        co_await _client->make_request(std::move(req), [](const http::reply& rep, input_stream<char>&& in) -> future<> {
            auto payload = std::move(in);
            if (auto possible_error = aws::aws_error::parse(co_await util::read_entire_stream_contiguous(payload))) {
                throw aws::aws_exception(std::move(possible_error.value()));
            }
        }, http::reply::status_type::ok, _as);
    }

    future<> copy_multipart(size_t source_size) {
        co_await start_upload();
        auto part_size = _max_copy_part_size;
        std::exception_ptr ex;

        try {
            auto parts = std::views::iota(size_t{0}, (source_size + part_size - 1) / part_size);
            _part_etags.resize(parts.size());
            co_await max_concurrent_for_each(parts,
                                             max_client_mpu_in_flight,
                                             [part_size, source_size, this](auto part_num) -> future<> {
                                                 auto part_offset = part_num * part_size;
                                                 auto actual_part_size = std::min(source_size - part_offset, part_size);
                                                 co_await copy_part(_source_object, s3::range(part_offset, actual_part_size), part_num);
                                             });
            // Here we are going to finalize the upload and close the _bg_flushes, in case an exception is thrown the
            // gate will be closed and the upload will be aborted. See below.
            co_await finalize_upload();
        } catch (...) {
            ex = std::current_exception();
        }

        if (ex) {
            if (!_bg_flushes.is_closed()) {
                co_await _bg_flushes.close();
            }
            co_await abort_upload();
            std::rethrow_exception(ex);
        }
    }

    static constexpr size_t _default_copy_part_size = 5_GiB;
    const size_t _max_copy_part_size;
    sstring _source_object;
};

future<> client::copy_object(sstring source_object, sstring target_object, object_metadata metadata, std::optional<size_t> part_size, std::optional<tag> tag, seastar::abort_source* as) {
    if (!part_size)
        co_return co_await copy_s3_object(shared_from_this(), std::move(source_object), std::move(target_object), std::move(metadata), tag, as).copy();
    co_return co_await copy_s3_object(shared_from_this(), std::move(source_object), std::move(target_object), std::move(metadata), part_size.value(), tag, as).copy();
}

class client::upload_sink_base : public multipart_upload, public data_sink_impl {
protected:
    // Uploads whatever has been put into the sink and produces the object.
    virtual future<> do_flush() = 0;

public:
    upload_sink_base(shared_ptr<client> cln, sstring object_name, object_metadata metadata, std::optional<tag> tag, seastar::abort_source* as)
        : multipart_upload(std::move(cln), std::move(object_name), std::move(metadata), std::move(tag), as)
    {
    }

    // Returns the future resolving into the entity tag of the object the sink is
    // going to produce. Must be called at most once, before the sink is flushed.
    future<sstring> get_etag() {
        return _etag.emplace().get_future();
    }

    virtual future<> flush() override;
    virtual future<> close() override;

    virtual size_t buffer_size() const noexcept override {
        return 128 * 1024;
    }

};

sstring parse_multipart_upload_id(sstring& body) {
    auto doc = std::make_unique<rapidxml::xml_document<>>();
    try {
        doc->parse<0>(body.data());
    } catch (const rapidxml::parse_error& e) {
        s3l.warn("cannot parse initiate multipart upload response: {}", e.what());
        // The caller is supposed to check the upload-id to be empty
        // and handle the error the way it prefers
        return "";
    }
    auto root_node = get_node_safe(doc.get(), "InitiateMultipartUploadResult", "InitiateMultipartUploadResult");
    auto uploadid_node = get_node_safe(root_node, "UploadId", "InitiateMultipartUploadResult");
    return uploadid_node->value();
}

static constexpr std::string_view multipart_upload_complete_header =
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\r\n"
        "<CompleteMultipartUpload xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">";

static constexpr std::string_view multipart_upload_complete_entry =
        "<Part><ETag>{}</ETag><PartNumber>{}</PartNumber></Part>";

static constexpr std::string_view multipart_upload_complete_trailer =
        "</CompleteMultipartUpload>";

unsigned prepare_multipart_upload_parts(const utils::chunked_vector<sstring>& etags) {
    unsigned ret = multipart_upload_complete_header.size();

    unsigned nr = 1;
    for (auto& etag : etags) {
        if (etag.empty()) {
            // 0 here means some part failed to upload, see comment in upload_part()
            // Caller checks it an aborts the multipart upload altogether
            return 0;
        }
        // length of the format string - four braces + length of the etag + length of the number
        ret += multipart_upload_complete_entry.size() - 4 + etag.size() + format("{}", nr).size();
        nr++;
    }
    ret += multipart_upload_complete_trailer.size();
    return ret;
}

future<> dump_multipart_upload_parts(output_stream<char> out, const utils::chunked_vector<sstring>& etags) {
    std::exception_ptr ex;
    try {
        co_await out.write(multipart_upload_complete_header.data(), multipart_upload_complete_header.size());

        unsigned nr = 1;
        for (auto& etag : etags) {
            SCYLLA_ASSERT(!etag.empty());
            co_await out.write(format(multipart_upload_complete_entry.data(), etag, nr));
            nr++;
        }
        co_await out.write(multipart_upload_complete_trailer.data(), multipart_upload_complete_trailer.size());
        co_await out.flush();
    } catch (...) {
        ex = std::current_exception();
    }
    co_await out.close();
    if (ex) {
        co_await coroutine::return_exception_ptr(std::move(ex));
    }
}

future<> client::multipart_upload::start_upload() {
    s3l.trace("POST uploads {} (tag {})", _object_name, seastar::value_of([this] { return _tag ? _tag->key + "=" + _tag->value : "none"; }));
    auto rep = http::request::make("POST", _client->_host, _object_name);
    rep.set_query_param("uploads", "");
    if (_tag) {
        rep._headers["x-amz-tagging"] = seastar::format("{}={}", _tag->key, _tag->value);
    }
    add_object_metadata_headers(rep, _metadata);
    co_await _client->make_request(std::move(rep), [this] (const http::reply& rep, input_stream<char>&& in_) -> future<> {
        auto in = std::move(in_);
        auto body = co_await util::read_entire_stream_contiguous(in);
        _upload_id = parse_multipart_upload_id(body);
        if (_upload_id.empty()) {
            co_await coroutine::return_exception(std::runtime_error("cannot initiate upload"));
        }
        s3l.trace("created uploads for {} -> id = {}", _object_name, _upload_id);
    }, http::reply::status_type::ok, _as);
}

// Throws if the s3_upload_part_fail injection names this part index. The parts
// upload at the same time, so the injection selects one part by its index. It is
// separate from s3_copy_part_fail, because a jumbo piece and its target share
// part indexes.
static void maybe_inject_upload_part_failure(uint64_t part_number) {
    if (utils::get_local_injector().inject_parameter<uint64_t>("s3_upload_part_fail") == part_number) {
        throw std::runtime_error(seastar::format("injected failure of the upload of part {}", part_number));
    }
}

future<> client::multipart_upload::upload_part(memory_data_sink_buffers bufs) {
    if (!upload_started()) {
        co_await start_upload();
    }

    auto mpu = co_await claim_unit(_client->_mpus_sem, _as);

    unsigned part_number = _part_etags.size();
    _part_etags.emplace_back();
    s3l.trace("PUT part {} {} bytes in {} buffers (upload id {})", part_number, bufs.size(), bufs.buffers().size(), _upload_id);
    auto req = http::request::make("PUT", _client->_host, _object_name);
    auto size = bufs.size();
    req._headers["Content-Length"] = seastar::format("{}", size);
    req.set_query_param("partNumber", seastar::format("{}", part_number + 1));
    req.set_query_param("uploadId", _upload_id);
    req.write_body("bin", size, [this, part_number, bufs = std::move(bufs)] (output_stream<char>&& out_) mutable -> future<> {
        auto out = std::move(out_);
        std::exception_ptr ex;
        s3l.trace("upload {} part data (upload id {})", part_number, _upload_id);
        try {
            for (auto&& buf : bufs.buffers()) {
                co_await out.write(buf.get(), buf.size());
            }
            co_await out.flush();
        } catch (...) {
            ex = std::current_exception();
        }
        co_await out.close();
        if (ex) {
            co_await coroutine::return_exception_ptr(std::move(ex));
        }
    });

    // Do upload in the background so that several parts could go in parallel.
    // The gate lets the finalize_upload() wait in any background activity
    // before checking the progress.
    //
    // Upload parallelizm is managed per-sched-group -- client maintains a set
    // of http clients each with its own max-connections. When upload happens it
    // will naturally be limited with the relevant http client's connections
    // limit not affecting other groups' requests concurrency
    //
    // If the request of the part fails, _part_etags[part] stays empty.
    // finalize_upload() then fails the upload with the failure that
    // remember_part_failure() kept.
    auto gh = _bg_flushes.hold();
    (void)_client->make_request(std::move(req), [this, size, part_number] (group_client& gc, const http::reply& rep, input_stream<char>&& in_) mutable -> future<> {
        auto in = std::move(in_);
        if (auto possible_error = aws::aws_error::parse(co_await util::read_entire_stream_contiguous(in))) {
            throw aws::aws_exception(std::move(possible_error.value()));
        }
        maybe_inject_upload_part_failure(part_number);
        auto etag = rep.get_header("ETag");
        if (etag.empty()) {
            throw std::runtime_error("the reply to UploadPart has no ETag");
        }
        s3l.trace("uploaded {} part data -> etag = {} (upload id {})", part_number, etag, _upload_id);
        _part_etags[part_number] = std::move(etag);
        gc.write_bytes += size;
    }, http::reply::status_type::ok, _as).handle_exception([this, part_number] (auto ex) {
        s3l.warn("couldn't upload part {}: {} (upload id {})", part_number, ex, _upload_id);
        remember_part_failure(part_number, std::move(ex));
    }).finally([gh = std::move(gh), mpu = std::move(mpu)] {});
}

future<> client::multipart_upload::copy_part(sstring source_object, std::optional<s3::range> source_range, unsigned part_number) {
    auto req = http::request::make("PUT", _client->_host, _object_name);
    req.set_query_param("partNumber", seastar::format("{}", part_number + 1));
    req.set_query_param("uploadId", _upload_id);
    req._headers["x-amz-copy-source"] = uri_encode_path(source_object);
    if (source_range) {
        req._headers["x-amz-copy-source-range"] = source_range->to_header_string();
    }
    s3l.trace("PUT part {} from {} {} (upload id {})", part_number, source_object,
            source_range ? source_range->to_header_string() : sstring("whole"), _upload_id);

    co_await _client->make_request(std::move(req), [this, part_number] (const http::reply& rep, input_stream<char>&& in_) -> future<> {
        auto in = std::move(in_);
        auto body = co_await util::read_entire_stream_contiguous(in);
        // S3 can report a failed copy in a 200 OK reply with an <Error> body,
        // which make_request() does not check.
        if (auto possible_error = aws::aws_error::parse(sstring(body))) {
            throw aws::aws_exception(std::move(possible_error.value()));
        }
        // Fails the copy of the part whose number is the injection's value. The ranges are
        // copied concurrently, so a test picks the part by its number.
        if (utils::get_local_injector().inject_parameter<unsigned>("s3_copy_part_fail") == part_number) {
            co_await coroutine::return_exception(std::runtime_error(seastar::format("injected failure of the copy of part {}", part_number)));
        }
        auto etag = parse_multipart_copy_upload_etag(body);
        if (etag.empty()) {
            throw std::runtime_error("cannot parse the ETag of a copied part");
        }
        s3l.trace("copy-uploaded part {} -> etag = {} (upload id {})", part_number, etag, _upload_id);
        _part_etags[part_number] = std::move(etag);
    }, http::reply::status_type::ok, _as).handle_exception([this, part_number] (auto ex) {
        s3l.warn("couldn't copy-upload part {}: {} (upload id {})", part_number, ex, _upload_id);
        remember_part_failure(part_number, std::move(ex));
    });
}

future<> client::multipart_upload::abort_upload() {
    s3l.trace("DELETE upload {}", _upload_id);
    auto req = http::request::make("DELETE", _client->_host, _object_name);
    req.set_query_param("uploadId", std::exchange(_upload_id, "")); // now upload_started() returns false
    co_await _client->make_request(std::move(req), ignore_reply, http::reply::status_type::no_content)
        .handle_exception([this](const std::exception_ptr& ex) -> future<> {
            // Here we discard whatever exception is thrown when aborting multipart upload since we don't care about cleanly aborting it since there are other
            // means to clean up dangling parts, for example `rclone cleanup` or S3 bucket's Lifecycle Management Policy
            s3l.warn("Failed to abort multipart upload. Object: '{}'. Reason: {})", _object_name, ex);
            co_return;
        });
}

future<> client::multipart_upload::finalize_upload() {
    // Set before the request rather than after it: on failure the caller aborts the
    // upload, which clears _upload_id, and a later flush must not then mistake this
    // sink for one that never wrote anything and PUT an empty object over it.
    _object_produced = true;
    s3l.trace("wait for {} parts to complete (upload id {})", _part_etags.size(), _upload_id);
    co_await _bg_flushes.close();

    // A part cancelled via _as fails and leaves its ETag slot empty. Report the
    // cancellation, not the failure of the part.
    if (_as != nullptr && _as->abort_requested()) {
        co_await coroutine::return_exception_ptr(_as->abort_requested_exception_ptr());
    }

    unsigned parts_xml_len = prepare_multipart_upload_parts(_part_etags);
    if (parts_xml_len == 0) {
        if (_part_failure) {
            // Nest the failure of the part. Do not rethrow it. It is usually a
            // storage_io_error, and the compaction manager stops on that type,
            // while it retries other errors.
            co_await coroutine::return_exception_ptr(make_nested_exception_ptr(
                    std::runtime_error(seastar::format("Failed to upload part {} of {}", _failed_part + 1, _object_name)),
                    _part_failure));
        }
        // Reached when a sink's upload_part() failed after it took the slot of its
        // part and before it started the part's request (an allocation failure).
        // That failure went to the caller of put() or flush(), and a later flush()
        // got here.
        co_await coroutine::return_exception(std::runtime_error(seastar::format(
                "A part of {} was not uploaded. An earlier put() or flush() of the sink failed and reported why.", _object_name)));
    }

    s3l.trace("POST upload completion {} parts (upload id {})", _part_etags.size(), _upload_id);
    auto req = http::request::make("POST", _client->_host, _object_name);
    req.set_query_param("uploadId", _upload_id);
    req.write_body("xml", parts_xml_len, [this] (output_stream<char>&& out) -> future<> {
        return dump_multipart_upload_parts(std::move(out), _part_etags);
    });
    // If this request fails, finalize_upload() throws, the upload should then
    // be aborted in .close() method
    co_await _client->make_request(std::move(req), [this](const http::reply& rep, input_stream<char>&& in) -> future<> {
        auto payload = std::move(in);
        auto status_class = http::reply::classify_status(rep._status);
        auto body = co_await util::read_entire_stream_contiguous(payload);
        // Both aws_error::parse() and parse_multipart_upload_etag() run rapidxml on the
        // buffer in place, which terminates names and values with NULs and leaves it
        // unparsable for the next reader. S3 reports CompleteMultipartUpload failures
        // with a 200 status and an Error body, so the status alone cannot tell success
        // from failure and aws_error::parse() has to run unconditionally, before anything
        // else looks at the body. That leaves the buffer unusable afterwards, hence the
        // copy taken here for the etag - and only when an etag is wanted.
        sstring etag_body = _etag ? body : sstring();
        std::optional<aws::aws_error> possible_error = aws::aws_error::parse(std::move(body));
        if (possible_error) {
            co_await coroutine::return_exception(aws::aws_exception(std::move(possible_error.value())));
        }

        if (status_class != http::reply::status_class::informational && status_class != http::reply::status_class::success) {
            co_await coroutine::return_exception(aws::aws_exception(aws::aws_error::from_http_code(rep._status)));
        }

        if (rep._status != http::reply::status_type::ok) {
            co_await coroutine::return_exception(httpd::unexpected_status_error(rep._status));
        }
        // The request succeeded, so the response carries the entity tag of the object
        // just completed. It is the only place it can be taken from without racing with
        // whoever overwrites the key next, so parse it out for the callers that want it.
        if (_etag) {
            _produced_etag = parse_multipart_upload_etag(etag_body);
        }
    }, http::reply::status_type::ok, _as);
    _upload_id = ""; // now upload_started() returns false
}

future<> client::upload_sink_base::flush() {
    if (!_etag) {
        return do_flush();
    }
    // The first flush produces the object, or fails trying, so it is the one that
    // resolves the etag future, either way. Failing it with the flush's exception
    // tells the caller why there is no tag better than the broken_promise it would
    // otherwise get when the sink is destroyed.
    return do_flush().then_wrapped([this] (future<> f) {
        auto etag = std::exchange(_etag, std::nullopt);
        if (f.failed()) {
            auto ex = f.get_exception();
            etag->set_exception(ex);
            return make_exception_future<>(std::move(ex));
        }
        etag->set_value(std::move(_produced_etag));
        return make_ready_future<>();
    });
}

future<> client::upload_sink_base::close() {
    // A sink can be closed with the etag promise still engaged: output_stream::close()
    // calls the sink's flush() only if its own flush got that far, and that one skips
    // the sink's flush() when put() fails - e.g. when maybe_flush() hits an aborted
    // _as or a failing upload_part() - yet it closes the sink either way. No object
    // can be produced past this point, so break the promise here rather than leaving
    // it to the sink's destructor: a caller awaiting the tag before dropping the sink
    // would otherwise wait for a value that is never coming.
    if (_etag) {
        auto etag = std::exchange(_etag, std::nullopt);
        etag->set_exception(broken_promise());
    }
    if (upload_started()) {
        s3l.warn("closing incomplete multipart upload -> aborting");
        // If we got here, we need to pick up any background activity as it may
        // still trying to handle successful request and 'this' should remain alive
        //
        // The gate might have been closed by finalize_upload() so need to avoid
        // double close
        if (!_bg_flushes.is_closed()) {
            co_await _bg_flushes.close();
        }
        co_await abort_upload();
    } else {
        s3l.trace("closing multipart upload");
    }
}

class client::upload_sink final : public client::upload_sink_base {
    memory_data_sink_buffers _bufs;
    uint64_t _size_flushed = 0;
    future<> maybe_flush() {
        if (_bufs.size() >= minimum_part_size) {
            _size_flushed += _bufs.size();
            co_await upload_part(std::move(_bufs));
        }
    }

public:
    upload_sink(shared_ptr<client> cln, sstring object_name, object_metadata metadata = {}, std::optional<tag> tag = {}, seastar::abort_source* as = nullptr)
        : upload_sink_base(std::move(cln), std::move(object_name), std::move(metadata), std::move(tag), as)
    {}

    // True while nothing has been written into the sink, so it has no object to
    // copy-upload from. Used by upload_jumbo_sink to skip such a piece.
    bool empty() const noexcept {
        return _bufs.size() == 0 && !upload_started();
    }

    // The number of bytes put into the sink, i.e. the size of the object it produces.
    uint64_t size() const noexcept {
        return _size_flushed + _bufs.size();
    }

    virtual future<> put(std::span<temporary_buffer<char>> data) override {
        append_buffers(_bufs, std::move(data));
        return maybe_flush();
    }

    virtual future<> do_flush() override {
        if (!_object_produced) {
            // This is handy for small objects that are uploaded via the sink. It makes
            // upload happen in one REST call, instead of three (create + PUT + wrap-up).
            // Empty _bufs get here too and make the zero-length object
            if (!upload_started()) {
                s3l.trace("Sink fallback to plain PUT for {}", _object_name);
                _object_produced = true;
                _size_flushed += _bufs.size();
                _produced_etag = co_await _client->put_object_and_get_etag(_object_name, std::move(_bufs), std::move(_metadata), _as);
                co_return;
            }

            if (_bufs.size() != 0) {
                _size_flushed += _bufs.size();
                co_await upload_part(std::move(_bufs));
            }
        }
        if (upload_started()) {
            std::exception_ptr ex;
            try {
                co_await finalize_upload();
            } catch (...) {
                ex = std::current_exception();
            }
            if (ex) {
                co_await abort_upload();
                std::rethrow_exception(ex);
            }
        }
    }
};

future<> client::multipart_upload::upload_part(std::unique_ptr<upload_sink> piece_ptr, uint64_t max_copy_part_size) {
    if (!upload_started()) {
        std::exception_ptr ex;
        try {
            co_await start_upload();
        } catch (...) {
            ex = std::current_exception();
        }
        if (ex) {
            // The piece may have started its own multipart upload, and only
            // close() aborts it, so close the piece before it is dropped.
            co_await piece_ptr->close();
            co_await coroutine::return_exception_ptr(std::move(ex));
        }
    }

    auto& piece = *piece_ptr;
    // One UploadPartCopy copies at most max_copy_part_size, so a larger piece is
    // copied in ranges, each into a part of its own. The ranges are of equal size,
    // so that none is below minimum_part_size: only the last part of the upload
    // may be smaller. The part numbers are taken now, because the next piece takes
    // the following ones while this piece is copied in the background.
    const uint64_t piece_size = piece.size();
    const unsigned parts = static_cast<unsigned>(std::max<uint64_t>(1, div_ceil(piece_size, max_copy_part_size)));
    const unsigned first_part = _part_etags.size();
    _part_etags.resize(first_part + parts);

    // See comment in upload_part(memory_data_sink_buffers) overload regarding the
    // _bg_flushes usage and _part_etags assignments
    //
    // Before the piece's object can be copied into the target one, it should be
    // flushed and closed. After the object is copied, it can be removed. If copy
    // goes wrong, the object should be removed anyway.
    auto gh = _bg_flushes.hold();
    (void)piece.flush().finally([&piece] () {
        // Aborts the piece's own multipart upload if flush() left it
        // unfinished, and drains its background part uploads before the
        // piece is destroyed below.
        return piece.close();
    }).then([this, first_part, parts, piece_size, &piece] {
        if (parts == 1) {
            // S3 accepts a range only on a source larger than 5 MB, and the last
            // piece can be smaller.
            return copy_part(piece._object_name, std::nullopt, first_part);
        }
        const uint64_t part_size = div_ceil(piece_size, parts);
        return max_concurrent_for_each(std::views::iota(0u, parts), max_client_mpu_in_flight, [this, first_part, part_size, piece_size, &piece] (unsigned i) {
            const uint64_t offset = i * part_size;
            return copy_part(piece._object_name, s3::range(offset, std::min(part_size, piece_size - offset)), first_part + i);
        });
    }).then_wrapped([this, first_part, &piece] (auto f) {
        if (f.failed()) {
            auto ex = f.get_exception();
            s3l.warn("couldn't flush piece {}: {} (upload id {})", piece._object_name, ex, _upload_id);
            remember_part_failure(first_part, std::move(ex));
        }
        return _client->delete_object(piece._object_name).handle_exception([&piece] (auto ex) {
            s3l.warn("failed to remove copy-upload piece {}", piece._object_name);
        });
    }).finally([gh = std::move(gh), piece_ptr = std::move(piece_ptr)] {});
}

class client::upload_jumbo_sink final : public upload_sink_base {
    static constexpr tag piece_tag = { .key = "kind", .value = "piece" };

    const unsigned _maximum_parts_in_piece;
    const uint64_t _max_copy_part_size;
    std::unique_ptr<upload_sink> _current;

    future<> maybe_flush() {
        if (_current->parts_count() >= _maximum_parts_in_piece) {
            auto next_name = format("{}_{}", _object_name, parts_count() + 1);
            auto next = std::make_unique<upload_sink>(_client, next_name, object_metadata{}, piece_tag, _as);
            co_await upload_part(std::exchange(_current, std::move(next)), _max_copy_part_size);
            s3l.trace("Initiated piece {} (upload_id {})", next_name, _upload_id);
        }
    }

public:
    upload_jumbo_sink(shared_ptr<client> cln, sstring object_name, object_metadata metadata, std::optional<unsigned> max_parts_per_piece,
                      std::optional<size_t> max_copy_part_size, seastar::abort_source* as)
        : upload_sink_base(std::move(cln), std::move(object_name), std::move(metadata), std::nullopt, as)
        , _maximum_parts_in_piece(max_parts_per_piece.value_or(maximum_parts_in_piece))
        , _max_copy_part_size(max_copy_part_size.value_or(maximum_part_size))
        , _current(std::make_unique<upload_sink>(_client, format("{}_{}", _object_name, parts_count()), object_metadata{}, piece_tag, _as))
    {
        // Below 2 * minimum_part_size, the equal parts of a piece could not all reach minimum_part_size.
        SCYLLA_ASSERT(_max_copy_part_size >= 2 * minimum_part_size && _max_copy_part_size <= maximum_part_size);
    }

    virtual future<> put(std::span<temporary_buffer<char>> data) override {
        co_await _current->put(std::move(data));
        co_await maybe_flush();
    }

    virtual future<> do_flush() override {
        if (_current) {
            auto piece = std::exchange(_current, nullptr);
            if (piece->empty()) {
                // Nothing was written into the piece, so upload_sink::flush()
                // would not create its object and the copy-upload below would
                // fail with NoSuchKey, leaving the ETag list short. Drop it.
                co_await piece->close();
            } else {
                co_await upload_part(std::move(piece), _max_copy_part_size);
            }
        }
        if (upload_started()) {
            std::exception_ptr ex;
            try {
                co_await finalize_upload();
            } catch (...) {
                ex = std::current_exception();
            }
            if (ex) {
                co_await abort_upload();
                std::rethrow_exception(ex);
            }
        } else if (!_object_produced) {
            co_await put_empty_object();
        }
    }

    virtual future<> close() override {
        std::exception_ptr ex;
        if (_current) {
            try {
                co_await _current->close();
                _current.reset();
            } catch (...) {
                ex = std::current_exception();
            }
        }
        // upload_sink_base::close() breaks a still-engaged etag promise (see
        // make_upload_jumbo_sink_and_get_etag()), drains _bg_flushes and aborts an
        // unfinished multipart upload, so it has to run even when closing the current
        // piece failed - it does, for every sink, whether an etag was asked of it or
        // not. Otherwise the promise would stay unresolved for as long as the sink
        // lives, and background piece uploads would outlive the sink they refer to.
        // When both closes fail, the piece's exception is the one reported and the
        // one from the base close is dropped.
        try {
            co_await upload_sink_base::close();
        } catch (...) {
            if (!ex) {
                ex = std::current_exception();
            }
        }
        if (ex) {
            std::rethrow_exception(ex);
        }
    }
};

data_sink client::make_upload_sink(sstring object_name, object_metadata metadata, seastar::abort_source* as) {
    return data_sink(std::make_unique<upload_sink>(shared_from_this(), std::move(object_name), std::move(metadata), std::nullopt, as));
}

std::pair<data_sink, future<sstring>> client::make_upload_sink_and_get_etag(sstring object_name, object_metadata metadata, seastar::abort_source* as) {
    auto sink = std::make_unique<upload_sink>(shared_from_this(), std::move(object_name), std::move(metadata), std::nullopt, as);
    auto etag = sink->get_etag();
    return {data_sink(std::move(sink)), std::move(etag)};
}

data_sink client::make_upload_jumbo_sink(sstring object_name, object_metadata metadata, std::optional<unsigned> max_parts_per_piece,
                                         std::optional<size_t> max_copy_part_size, seastar::abort_source* as) {
    return data_sink(std::make_unique<upload_jumbo_sink>(shared_from_this(), std::move(object_name), std::move(metadata), max_parts_per_piece, max_copy_part_size, as));
}

std::pair<data_sink, future<sstring>> client::make_upload_jumbo_sink_and_get_etag(sstring object_name, object_metadata metadata, std::optional<unsigned> max_parts_per_piece,
                                                                                   std::optional<size_t> max_copy_part_size, seastar::abort_source* as) {
    auto sink = std::make_unique<upload_jumbo_sink>(shared_from_this(), std::move(object_name), std::move(metadata), max_parts_per_piece, max_copy_part_size, as);
    auto etag = sink->get_etag();
    return {data_sink(std::move(sink)), std::move(etag)};
}

class client::chunked_download_source final : public seastar::data_source_impl {
    shared_ptr<client> _client;
    sstring _object_name;
    seastar::abort_source* _as;
    range _range;
    static constexpr size_t _socket_buff_size = 128_KiB;
    static constexpr size_t _max_buffers_size = max_download_buffers_size;
    static constexpr double _buffers_low_watermark = 0.5;
    static constexpr double _buffers_high_watermark = 0.9;
    std::deque<temporary_buffer<char>> _buffers;
    size_t _buffers_size = 0;
    bool _is_finished = false;
    bool _is_contiguous_mode = false;
    condition_variable _bg_fiber_cv;
    condition_variable _get_cv;
    future<> _filling_fiber = make_ready_future<>();

    future<> make_filling_fiber() {
        // The reply handler consumes the body as it arrives, so the transport cannot
        // replay a request for this fiber. It re-issues from the loop below instead and
        // drives the strategy itself: should_retry() reports the outcome to the send
        // brake, backs off, waits on it, and answers whether to dispatch again.
        seastar::http::no_retry_strategy no_retry;
        aws::default_aws_retry_strategy retry_strategy{aws::default_aws_retry_strategy::default_max_retries, *_client->_request_limiter};
        s3l.trace("Fiber starts cycle for object '{}'", _object_name);
        auto units = try_get_units(_client->_buffered_dl_sem, 1);
        // Retries already made for the request in flight, reset by one that completes.
        // The strategy keeps no count of its own -- seastar passes it the attempt number
        // for a request it replays, and here this loop is what re-issues.
        unsigned retries = 0;
        while (!_is_finished) {
            std::exception_ptr failure;
            try {
                if (!_is_finished && _buffers_size >= _max_buffers_size * _buffers_low_watermark) {
                    co_await _bg_fiber_cv.when([this] { return _is_finished || (_buffers_size < _max_buffers_size * _buffers_low_watermark); });
                }

                if (!_is_finished && !_buffers.empty() && !units) {
                    auto& gc = _client->find_or_create_client();
                    ++gc.downloads_starving_on_max_concurrency;
                    co_await _bg_fiber_cv.when([this, &units] {
                        if (_is_finished || _buffers.empty())
                            return true;
                        units = try_get_units(_client->_buffered_dl_sem, 1);
                        return units.has_value();
                    });
                }

                if (_is_finished) {
                    s3l.trace("Abandoning fiber for object '{}'", _object_name);
                    co_return;
                }

                // The object size is not known yet, so ask for the whole object and
                // learn the size from Content-Length. Requesting a byte range instead
                // would fail on an empty object: no byte range is satisfiable when the
                // object is zero-length (RFC 7233), so the server answers 416. Only the
                // first request per object is range-less, the rest are chunked below.
                const bool discover_size = _range == s3::full_range;
                range current_range{0};
                if (!discover_size) {
                    if (_is_contiguous_mode) {
                        current_range = _range;
                        s3l.trace("Setting contiguous download mode for '{}', range: {}", _object_name, current_range);
                    } else {
                        // In non-contiguous mode we download the object in chunks of _max_buffers_size
                        current_range = {_range.offset(), std::min(_range.length(), _max_buffers_size - _buffers_size)};
                        s3l.trace("Setting ranged download mode for '{}', range: {}", _object_name, current_range);
                    }
                    if (current_range.length() == 0) {
                        s3l.trace("Fiber for object '{}' completed downloading, signals EOS and leaving fiber", _object_name);
                        _buffers.emplace_back(temporary_buffer<char>());
                        _get_cv.signal();
                        _is_finished = true;
                        co_return;
                    }
                }

                auto req = http::request::make("GET", _client->_host, _object_name);
                if (!discover_size) {
                    req._headers["Range"] = current_range.to_header_string();
                }

                if (discover_size) {
                    s3l.trace("Fiber for object '{}' will request the whole object", _object_name);
                } else {
                    s3l.trace("Fiber for object '{}' will make HTTP request within range {}", _object_name, current_range);
                }
                co_await _client->make_request(
                    std::move(req),
                    [this, &units, discover_size, pf_length = discover_size ? 0 : current_range.length(), asked = current_range](
                        group_client& gc, const http::reply& reply, input_stream<char>&& in_) mutable -> future<> {
                        if (!discover_size) {
                            verify_reply_range(_object_name, asked, reply);
                        }
                        gc.prefetch_bytes += pf_length;
                        if (discover_size) {
                            // A zero length here needs no special case: the read loop
                            // below sees an empty buffer with nothing left to fetch and
                            // signals EOS on its own.
                            _range = range{0, reply.content_length};
                            s3l.trace("No range for object '{}' was provided. Setting the range to {} from Content-Length", _object_name, _range);
                        }
                        auto in = std::move(in_);
                        while (_buffers_size < _max_buffers_size && !_is_finished) {
                            utils::get_local_injector().inject("kill_s3_inflight_req", [] {
                                // Inject non-retryable error to emulate source failure
                                throw aws::aws_exception(aws::aws_error(aws::aws_error_type::RESOURCE_NOT_FOUND, "Injected ResourceNotFound", utils::http::retryable::no));
                            });

                            s3l.trace("Fiber for object '{}' will try to read within range {}", _object_name, _range);
                            temporary_buffer<char> buf;
                            if (!units) {
                                units = try_get_units(_client->_buffered_dl_sem, 1);
                            }
                            if (_buffers.empty() || units) {
                                buf = co_await in.read();
                                SCYLLA_ASSERT(buf.size() <= _socket_buff_size);
                            } else {
                                break;
                            }
                            auto buff_size = buf.size();
                            gc.read_bytes += buff_size;
                            _range += buff_size;
                            _buffers_size += buff_size;
                            if (buff_size == 0 && _range.length() == 0) {
                                s3l.trace("Fiber for object '{}' signals EOS", _object_name);
                                _buffers.emplace_back(std::move(buf));
                                _get_cv.signal();
                                _is_finished = true;
                                break;
                            }
                            if (buff_size == 0) {
                                // The requested range is fully downloaded
                                break;
                            }
                            s3l.trace("Fiber for object '{}' pushes {} bytes buffer", _object_name, buff_size);
                            _buffers.emplace_back(std::move(buf));
                            _get_cv.signal();
                            utils::get_local_injector().inject("break_s3_inflight_req", [] {
                                // Inject a non-`aws_error` after partial data download to verify proper
                                // handling and that the fiber retries missing chunks
                                throw std::system_error(ECONNRESET, std::system_category());
                            });
                        }
                        co_await in.close();
                    },
                    no_retry,
                    [](std::exception_ptr ex) { std::rethrow_exception(std::move(ex)); },
                    whole_or_ranged_object,
                    _as);
                _is_contiguous_mode = _buffers_size < _max_buffers_size * _buffers_high_watermark;
            } catch (...) {
                failure = std::current_exception();
            }
            if (!failure) {
                retries = 0;
                continue;
            }
            // Out here because a catch block cannot co_await. should_retry() answers
            // false both for an error worth no second attempt and for a budget that is
            // spent, and reports either to the brake on the way.
            if (!co_await retry_strategy.should_retry(failure, retries++)) {
                s3l.info("Fiber for object '{}' gives up after {} failed requests, last error: {}", _object_name, retries, failure);
                // Leaving through _get_cv.broken() rather than through the loop
                // condition: a fiber that just stops parks its reader in _get_cv.wait()
                // with nothing left to signal it.
                _get_cv.broken(failure);
                co_return;
            }
        }
        s3l.trace("Fiber for object '{}' completed", _object_name);
    }

public:
    chunked_download_source(shared_ptr<client> cln, sstring object_name, range range, seastar::abort_source* as)
        : _client(std::move(cln)), _object_name(std::move(object_name)), _as(as), _range(range) {
        s3l.trace("Constructing chunked_download_source for object '{}'", _object_name);
        _filling_fiber = make_filling_fiber();
    }

    future<temporary_buffer<char>> get() override {
        while (true) {
            if (!_buffers.empty()) {
                auto claimed_buff = std::move(_buffers.front());
                _buffers.pop_front();
                _buffers_size -= claimed_buff.size();
                if (_buffers_size < _max_buffers_size * _buffers_low_watermark) {
                    _bg_fiber_cv.signal();
                }
                s3l.trace("get() for object '{}' popped buffer of {} bytes", _object_name, claimed_buff.size());
                co_return std::move(claimed_buff);
            }
            _bg_fiber_cv.signal();
            s3l.trace("get() for object '{}' waiting for buffer", _object_name);
            co_await _get_cv.wait();
        }
    }

    future<> close() override {
        _is_finished = true;
        _bg_fiber_cv.broadcast();
        _get_cv.broadcast();
        s3l.trace("Closing chunked_download_source for object '{}'", _object_name);
        co_await std::move(_filling_fiber);
    }
};

data_source client::make_chunked_download_source(sstring object_name, range range, seastar::abort_source* as) {
    return data_source(std::make_unique<chunked_download_source>(shared_from_this(), std::move(object_name), range, as));
}

// A download whose response is read only as its caller reads it. While the
// caller doesn't read it, it is idle, and may be ended to free its connection
// for other requests (see utils::http::idle_streams). Its requests use pools
// of their own, with a large cap (see stream_pool_name), rather than starve
// the other requests of their scheduling group.
class client::download_source final : public seastar::data_source_impl, public utils::http::idle_streams::stream {
    shared_ptr<client> _client;
    sstring _object_name;
    seastar::abort_source* _as;
    range _range;
    // The transport doesn't retry the requests of request_body() (see there):
    // get() retries them itself, with the client's retry strategy.
    seastar::http::no_retry_strategy _no_retry;

    struct external_body {
        input_stream<char>& b;
        promise<> done;
        external_body(input_stream<char>& b_) noexcept : b(b_), done() {}
    };

    std::optional<external_body> _body;
    named_gate _bg;
    // The pool of the connection of the response in _body.
    group_client* _gc = nullptr;

    future<external_body> request_body();

    void end_body() noexcept {
        if (_body.has_value()) {
            _body->done.set_value();
            _body.reset();
        }
    }

public:
    download_source(shared_ptr<client> cln, sstring object_name, range download_range, seastar::abort_source* as)
        : _client(std::move(cln))
        , _object_name(std::move(object_name))
        , _as(as)
        , _range(std::move(download_range))
        , _bg("s3::client::download_source")
    {
    }
    virtual future<temporary_buffer<char>> get() override;
    virtual future<> close() override {
        stop_idling();
        end_body();
        return _bg.close();
    }
    // Ends the response, which frees its connection: get() requests the rest
    // of the range again.
    void evict() noexcept override {
        s3l.debug("GET {} ended while idle, to free its connection", _object_name);
        end_body();
    }
};

data_source client::make_download_source(sstring object_name, range download_range, seastar::abort_source* as) {
    return data_source(std::make_unique<download_source>(shared_from_this(), std::move(object_name), download_range, as));
}

auto client::download_source::request_body() -> future<external_body> {
    auto req = http::request::make("GET", _client->_host, _object_name);
    s3l.trace("GET {} download range {}", _object_name, _range);
    if (_range != s3::full_range) {
        // Asking for the whole object needs no Range header, and adding one would
        // make an empty object unreadable: no byte range is satisfiable when the
        // object is zero-length (RFC 7233), so the server answers 416.
        req._headers["Range"] = _range.to_header_string();
    }

    auto bp = std::make_unique<std::optional<promise<external_body>>>(std::in_place);
    auto& p = *bp;
    future<external_body> f = p->get_future();

    // The transport mustn't retry this request: once the handler handed the
    // reply's body to get(), a retry would call the handler again, after p was
    // reset, to wait for a done which nobody resolves - so close(), which waits
    // for the request, would wait forever. get() retries instead, both a request
    // which fails before its body is handed out and a body which fails to read.
    // The failure reaches get() as it is, for its retry strategy to classify.
    (void)_client->make_request(std::move(req), [this, &p, asked = _range] (group_client& gc, const http::reply& rep, input_stream<char>&& in_) mutable -> future<> {
        s3l.trace("GET {} got the body ({} {} bytes)", _object_name, rep._status, rep.content_length);
        _gc = &gc;
        if (asked != s3::full_range) {
            verify_reply_range(_object_name, asked, rep);
        }
        // The range is cut at the end of the reply, so that get() ends the
        // response, freeing its connection, as soon as it read its last
        // byte. Otherwise, the response would hold the connection until its
        // reader reads its end - and if the response were ended meanwhile, to
        // free the connection (see evict()), get() would ask for the bytes
        // after the end of the object, which S3 answers with an error.
        if (auto end = reply_end(asked, rep); end && *end - asked.offset() < asked.length()) {
            _range = range(asked.offset(), *end - asked.offset());
        }
        auto in = std::move(in_);
        external_body xb(in);
        auto f = xb.done.get_future();
        p->set_value(std::move(xb));
        p.reset();
        co_await std::move(f);
    }, _no_retry, [] (std::exception_ptr ex) { std::rethrow_exception(std::move(ex)); }, whole_or_ranged_object, _as, for_streams::yes).handle_exception([&p] (auto ex) {
        if (p.has_value()) {
            p->set_exception(std::move(ex));
        }
    }).finally([bp = std::move(bp), h = _bg.hold()] {});

    return f;
}

future<temporary_buffer<char>> client::download_source::get() {
    // The failed attempts to read the next buffer: requests which failed, and
    // bodies which failed to read - after which the next request asks for the
    // rest of the range.
    unsigned retries = 0;
    stop_idling();
    while (true) {
        std::exception_ptr failure;
        if (_body.has_value()) {
            try {
                utils::get_local_injector().inject("kill_s3_inflight_req", [] {
                    // Inject non-retryable error to emulate source failure
                    throw aws::aws_exception(aws::aws_error(aws::aws_error_type::RESOURCE_NOT_FOUND, "Injected ResourceNotFound", utils::http::retryable::no));
                });
                utils::get_local_injector().inject("break_s3_inflight_req", [] {
                    // Inject a non-`aws_error` while reading the body, to verify that
                    // get() sends a new request for the rest of the range
                    throw std::system_error(ECONNRESET, std::system_category());
                });
                temporary_buffer<char> buf = co_await _body->b.read_up_to(_range.length());
                _range += buf.size();
                s3l.trace("GET {} got the {}-bytes buffer", _object_name, buf.size());
                if (buf.empty() || _range.length() == 0) {
                    // The whole range was read: end the response, to free
                    // its connection.
                    end_body();
                } else {
                    _gc->idle_downloads.start_idling(*this);
                }
                co_return std::move(buf);
            } catch (...) {
                failure = std::current_exception();
                s3l.trace("GET {} error reading body: {}", _object_name, failure);
                _body->done.set_exception(failure);
                _body.reset();
            }
        } else if (_range.length() == 0) {
            // The whole range was read - say, before the response was ended
            // to free its connection (see evict()).
            co_return temporary_buffer<char>();
        } else {
            try {
                auto xb = co_await request_body();
                _body.emplace(std::move(xb));
                continue;
            } catch (...) {
                failure = std::current_exception();
            }
        }
        // An abort, e.g., while the request waits out a freeze of the
        // request limiter, is not a storage error, nor worth a retry.
        if (_as && _as->abort_requested()) {
            std::rethrow_exception(_as->abort_requested_exception_ptr());
        }
        // Out here because a catch block can't co_await.
        if (!co_await _client->_retry_strategy->should_retry(failure, retries++)) {
            map_s3_client_exception(std::move(failure));
        }
    }
}

// unlike upload_sink and upload_jumbo_sink, do_upload_file reads from the
// specified file, and sends the data read from disk right away to the wire,
// without accumulating them first.
class client::do_upload_file : private multipart_upload {
    const std::filesystem::path _path;
    size_t _part_size;
    upload_progress& _progress;

    // each time, we read up to transmit size from disk.
    // this is also an option which limits the number of multipart upload tasks.
    //
    // connected_socket::output() uses 8 KiB for its buffer_size, and
    // file_input_stream_options.buffer_size is also 8 KiB, taking the
    // read-ahead into consideration, for maximizing the throughput,
    // we use 64K buffer size.
    static constexpr size_t _transmit_size = 64_KiB;

    static file_input_stream_options input_stream_options() {
        // optimized for throughput
        return {
            .buffer_size = 128_KiB,
            .read_ahead = 4,
        };
    }

    // transmit data from input to output in chunks sized up to unit_size
    static future<> copy_to(input_stream<char> input,
                            output_stream<char> output,
                            size_t unit_size,
                            upload_progress& progress) {
        std::exception_ptr ex;
        try {
            for (;;) {
                auto buf = co_await input.read_up_to(unit_size);
                if (buf.empty()) {
                    break;
                }
                const size_t buf_size = buf.size();
                co_await output.write(std::move(buf));
                progress.uploaded += buf_size;
            }
            co_await output.flush();
        } catch (...) {
            ex = std::current_exception();
        }
        co_await output.close();
        co_await input.close();
        if (ex) {
            co_await coroutine::return_exception_ptr(std::move(ex));
        }
    }

    future<> upload_part(file f, uint64_t offset, uint64_t part_size, uint64_t part_number) {
        // upload a part in a multipart upload, see
        // https://docs.aws.amazon.com/AmazonS3/latest/API/API_UploadPart.html
        //
        // The claim is held for the whole request, including the response
        auto mpu = co_await claim_unit(_client->_mpus_sem, _as);

        auto req = http::request::make("PUT", _client->_host, _object_name);
        req._headers["Content-Length"] = to_sstring(part_size);
        req.set_query_param("partNumber", to_sstring(part_number + 1));
        req.set_query_param("uploadId", _upload_id);
        s3l.trace("PUT part {}, {} bytes (upload id {})", part_number, part_size, _upload_id);
        req.write_body("bin", part_size, [f=std::move(f), offset, part_size, &progress = _progress] (output_stream<char>&& out_) {
            auto input = make_file_input_stream(f, offset, part_size, input_stream_options());
            auto output = std::move(out_);
            return copy_to(std::move(input), std::move(output), _transmit_size, progress);
        });
        co_await _client->make_request(std::move(req), [this, part_size, part_number] (group_client& gc, const http::reply& reply, input_stream<char>&& in_) mutable -> future<> {
            auto in = std::move(in_);
            if (auto possible_error = aws::aws_error::parse(co_await util::read_entire_stream_contiguous(in))) {
                throw aws::aws_exception(std::move(possible_error.value()));
            }
            maybe_inject_upload_part_failure(part_number);
            auto etag = reply.get_header("ETag");
            if (etag.empty()) {
                throw std::runtime_error("the reply to UploadPart has no ETag");
            }
            s3l.trace("uploaded {} part data -> etag = {} (upload id {})", part_number, etag, _upload_id);
            _part_etags[part_number] = std::move(etag);
            gc.write_bytes += part_size;
        }, http::reply::status_type::ok, _as).handle_exception([this, part_number] (auto ex) {
            s3l.warn("couldn't upload part {}: {} (upload id {})", part_number, ex, _upload_id);
            remember_part_failure(part_number, std::move(ex));
        });
    }

    future<> multi_part_upload(file&& f, uint64_t total_size, size_t part_size) {
        co_await start_upload();

        std::exception_ptr ex;
        try {
            co_await max_concurrent_for_each(std::views::iota(size_t{0}, (total_size + part_size - 1) / part_size),
                                             max_client_mpu_in_flight,
                                             [part_size, total_size, this, f = file{f}](auto part_num) -> future<> {
                                                 auto part_offset = part_num * part_size;
                                                 auto actual_part_size = std::min(total_size - part_offset, part_size);
                                                 s3l.trace("upload_part: {}~{}/{}", part_offset, actual_part_size, total_size);
                                                 co_await upload_part(f, part_offset, actual_part_size, part_num);
                                             });
            co_await finalize_upload();
        } catch (...) {
            ex = std::current_exception();
        }
        if (ex) {
            if (!_bg_flushes.is_closed()) {
                co_await _bg_flushes.close();
            }
            co_await abort_upload();
            std::rethrow_exception(ex);
        }
    }

    future<> put_object(file&& f, uint64_t len) {
        // https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html
        s3l.trace("PUT {} ({})", _object_name, _path.native());

        auto req = http::request::make("PUT", _client->_host, _object_name);
        if (_tag) {
            req._headers["x-amz-tagging"] = seastar::format("{}={}", _tag->key, _tag->value);
        }
        req.write_body("bin", len, [f = std::move(f), &progress = _progress] (output_stream<char>&& out_) {
            auto input = make_file_input_stream(f, input_stream_options());
            auto output = std::move(out_);
            return copy_to(std::move(input), std::move(output), _transmit_size, progress);
        });
        co_await _client->make_request(std::move(req), [len] (group_client& gc, const auto& rep, auto&& in) {
            gc.write_bytes += len;
            return ignore_reply(rep, std::move(in));
        }, http::reply::status_type::ok, _as);
    }

public:
    do_upload_file(shared_ptr<client> cln,
                   std::filesystem::path path,
                   sstring object_name,
                   std::optional<tag> tag,
                   size_t part_size,
                   upload_progress& up,
                   seastar::abort_source* as)
        : multipart_upload(std::move(cln), std::move(object_name), object_metadata{}, std::move(tag), as)
        , _path{std::move(path)}
        , _part_size(part_size)
        , _progress(up)
    {
    }

    future<> upload() {
        auto f = co_await open_file_dma(_path.native(), open_flags::ro);
        const auto stat = co_await f.stat();
        const uint64_t file_size = stat.st_size;
        _progress.total += file_size;
        // use multipart upload when possible in order to transmit parts in
        // parallel to improve throughput
        if (file_size > minimum_part_size) {
            auto [num_parts, part_size] = calc_part_size(file_size, _part_size);
            _part_etags.resize(num_parts);
            co_await multi_part_upload(std::move(f), file_size, part_size);
        } else {
            // single part upload
            co_await put_object(std::move(f), file_size);
        }
    }
};

future<> client::upload_file(std::filesystem::path path,
                              sstring object_name,
                              upload_progress& up,
                              seastar::abort_source* as) {
    do_upload_file do_upload{shared_from_this(),
                             std::move(path),
                             std::move(object_name),
                             {}, 0, up, as};
    co_await do_upload.upload();
}

future<> client::upload_file(std::filesystem::path path,
                              sstring object_name,
                              std::optional<tag> tag,
                              std::optional<size_t> part_size,
                              seastar::abort_source* as
                              ) {
    upload_progress noop;
    do_upload_file do_upload{shared_from_this(),
                             std::move(path),
                             std::move(object_name),
                             std::move(tag),
                             part_size.value_or(0),
                             noop,
                             as};
    co_await do_upload.upload();
}

class client::readable_file : public file_impl {
    shared_ptr<client> _client;
    sstring _object_name;
    std::optional<stats> _stats;
    seastar::abort_source* _as;

    [[noreturn]] void unsupported() {
        throw_with_backtrace<std::logic_error>("unsupported operation on s3 readable file");
    }

    future<> maybe_update_stats() {
        if (_stats) {
            return make_ready_future<>();
        }

        return _client->get_object_stats(_object_name).then([this] (auto st) {
            _stats = std::move(st);
            return make_ready_future<>();
        });
    }

public:
    readable_file(shared_ptr<client> cln, sstring object_name, seastar::abort_source* as = nullptr)
        : _client(std::move(cln))
        , _object_name(std::move(object_name))
        , _as(as)
    {
    }

    virtual future<size_t> write_dma(uint64_t pos, const void* buffer, size_t len, io_intent*) override { unsupported(); }
    virtual future<size_t> write_dma(uint64_t pos, std::vector<iovec> iov, io_intent*) override { unsupported(); }
    virtual future<> truncate(uint64_t length) override { unsupported(); }
    virtual subscription<directory_entry> list_directory(std::function<future<> (directory_entry de)> next) override { unsupported(); }

    virtual future<> flush(void) override { return make_ready_future<>(); }
    virtual future<> allocate(uint64_t position, uint64_t length) override { return make_ready_future<>(); }
    virtual future<> discard(uint64_t offset, uint64_t length) override { return make_ready_future<>(); }

    class readable_file_handle_impl final : public file_handle_impl {
        client::handle _h;
        sstring _object_name;

    public:
        readable_file_handle_impl(client::handle h, sstring object_name)
                : _h(std::move(h))
                , _object_name(std::move(object_name))
        {}

        virtual std::unique_ptr<file_handle_impl> clone() const override {
            return std::make_unique<readable_file_handle_impl>(_h, _object_name);
        }

        virtual shared_ptr<file_impl> to_file() && override {
            // TODO: cannot traverse abort source across shards. 
            return make_shared<readable_file>(std::move(_h).to_client(), std::move(_object_name), nullptr);
        }
    };

    virtual std::unique_ptr<file_handle_impl> dup() override {
        return std::make_unique<readable_file_handle_impl>(client::handle(*_client), _object_name);
    }

    virtual future<uint64_t> size(void) override {
        co_await maybe_update_stats();
        co_return _stats->size;
    }

    virtual future<struct stat> stat(void) override {
        co_await maybe_update_stats();
        struct stat ret {};
        ret.st_nlink = 1;
        ret.st_mode = S_IFREG | S_IRUSR | S_IRGRP | S_IROTH;
        ret.st_size = _stats->size;
        ret.st_blksize = 1 << 10; // huh?
        ret.st_blocks = _stats->size >> 9;
        // objects are immutable on S3, therefore we can use Last-Modified to set both st_mtime and st_ctime
        ret.st_mtime = _stats->last_modified;
        ret.st_ctime = _stats->last_modified;
        co_return ret;
    }

    virtual future<size_t> read_dma(uint64_t pos, void* buffer, size_t len, io_intent*) override {
        co_await maybe_update_stats();
        if (pos >= _stats->size) {
            co_return 0;
        }

        auto buf = co_await _client->get_object_contiguous(_object_name, range{ pos, len }, _as);
        std::copy_n(buf.get(), buf.size(), reinterpret_cast<uint8_t*>(buffer));
        co_return buf.size();
    }

    virtual future<size_t> read_dma(uint64_t pos, std::vector<iovec> iov, io_intent*) override {
        co_await maybe_update_stats();
        if (pos >= _stats->size) {
            co_return 0;
        }

        auto buf = co_await _client->get_object_contiguous(_object_name, range{ pos, utils::iovec_len(iov) }, _as);
        uint64_t off = 0;
        for (auto& v : iov) {
            auto sz = std::min(v.iov_len, buf.size() - off);
            if (sz == 0) {
                break;
            }
            std::copy_n(buf.get() + off, sz, reinterpret_cast<uint8_t*>(v.iov_base));
            off += sz;
        }
        co_return off;
    }

    virtual future<temporary_buffer<uint8_t>> dma_read_bulk(uint64_t offset, size_t range_size, io_intent*) override {
        co_await maybe_update_stats();
        if (offset >= _stats->size) {
            co_return temporary_buffer<uint8_t>();
        }

        auto buf = co_await _client->get_object_contiguous(_object_name, range{ offset, range_size }, _as);
        co_return temporary_buffer<uint8_t>(reinterpret_cast<uint8_t*>(buf.get_write()), buf.size(), buf.release());
    }

    virtual future<> close() override {
        return make_ready_future<>();
    }
};

file client::make_readable_file(sstring object_name, seastar::abort_source* as) {
    return file(make_shared<readable_file>(shared_from_this(), std::move(object_name), as));
}

future<> client::close() noexcept {
    s3l.info("Closing S3 client...");

    co_await _config_update_gate.close();
    co_await _requests_gate.close();
    {
        auto units = co_await get_units(_creds_sem, 1);
        _creds_invalidation_timer.cancel();
        _creds_update_timer.cancel();
    }
    co_await coroutine::parallel_for_each(_pools, [] (auto& it) -> future<> {
        co_await it.second.http.close();
    });

    s3l.info("Closed S3 client");
}

client::bucket_lister::bucket_lister(shared_ptr<client> client, sstring bucket, sstring prefix, size_t objects_per_page, size_t entries_batch)
    : bucket_lister(std::move(client), std::move(bucket), std::move(prefix),
            [] (const fs::path& parent_dir, const directory_entry& entry) { return true; },
            objects_per_page, entries_batch)
{}

client::bucket_lister::bucket_lister(shared_ptr<client> client, sstring bucket, sstring prefix, lister::filter_type filter, size_t objects_per_page, size_t entries_batch)
    : _client(std::move(client))
    , _bucket(std::move(bucket))
    , _prefix(std::move(prefix))
    , _max_keys(format("{}", objects_per_page))
    , _filter(std::move(filter))
    , _queue(entries_batch)
{
}

static std::pair<std::vector<sstring>, sstring> parse_list_of_objects(sstring body) {
    auto doc = std::make_unique<rapidxml::xml_document<>>();
    try {
        doc->parse<0>(body.data());
    } catch (const rapidxml::parse_error& e) {
        s3l.warn("cannot parse list-objects-v2 response: {}", e.what());
        throw std::runtime_error("cannot parse objects list response");
    }

    std::vector<sstring> names;
    auto root_node = doc->first_node("ListBucketResult");
    if (!root_node) {
        throw std::runtime_error("'ListBucketResult' node is missing in list-objects-v2 response");
    }
    // Walk the "Contents" siblings by name: the order of the elements below
    // "ListBucketResult" is not specified, and servers do put other elements
    // (e.g. "IsTruncated", "KeyCount", "Name") after the last "Contents".
    for (auto contents = root_node->first_node("Contents"); contents; contents = contents->next_sibling("Contents")) {
        auto key = contents->first_node("Key");
        if (!key) {
            throw std::runtime_error("'Key' node is missing in 'Contents' of list-objects-v2 response");
        }
        names.push_back(key->value());
    }

    sstring continuation_token;
    auto is_truncated = root_node->first_node("IsTruncated");
    if (is_truncated && std::string_view(is_truncated->value()) == "true") {
        auto continuation = root_node->first_node("NextContinuationToken");
        if (!continuation) {
            throw std::runtime_error("no continuation token in truncated list of objects");
        }
        continuation_token = continuation->value();
    }

    return {std::move(names), std::move(continuation_token)};
}

future<> client::bucket_lister::start_listing() {
    // This is the implementation of paged ListObjectsV2 API call
    // https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html
    sstring continuation_token;
    do {
        s3l.trace("GET /?list-type=2 (prefix={})", _prefix);
        auto req = http::request::make("GET", _client->_host, format("/{}", _bucket));
        req.set_query_param("list-type", "2");
        req.set_query_param("max-keys", _max_keys);
        if (!continuation_token.empty()) {
            req.set_query_param("continuation-token", std::exchange(continuation_token, ""));
        }
        if (!_prefix.empty()) {
            req.set_query_param("prefix", _prefix);
        }

        std::vector<sstring> names;
        try {
            co_await _client->make_request(std::move(req),
                [&names, &continuation_token] (const http::reply& reply, input_stream<char>&& in) mutable -> future<> {
                    auto input = std::move(in);
                    auto body = co_await util::read_entire_stream_contiguous(input);
                    auto list = parse_list_of_objects(std::move(body));
                    names = std::move(list.first);
                    continuation_token = std::move(list.second);
                }, http::reply::status_type::ok);
        } catch (...) {
            _queue.abort(std::current_exception());
            co_return;
        }

        fs::path dir(_prefix);
        for (auto&& o : names) {
            directory_entry ent{o.substr(_prefix.size())};
            if (!_filter(dir, ent)) {
                continue;
            }
            co_await _queue.push_eventually(std::move(ent));
        }
    } while (!continuation_token.empty());
    co_await _queue.push_eventually(std::nullopt);
}

future<std::optional<directory_entry>> client::bucket_lister::get() {
    if (!_opt_done_fut) {
        _opt_done_fut = start_listing();
    }

    std::exception_ptr ex;
    try {
        auto ret = co_await _queue.pop_eventually();
        if (ret) {
            co_return ret;
        }
    } catch (...) {
        ex = std::current_exception();
    }
    co_await close();
    if (ex) {
        co_return coroutine::exception(std::move(ex));
    }
    co_return std::nullopt;
}

future<> client::bucket_lister::close() noexcept {
    if (_opt_done_fut) {
        _queue.abort(std::make_exception_ptr(broken_pipe_exception()));
        try {
            co_await std::exchange(_opt_done_fut, std::make_optional<future<>>(make_ready_future<>())).value();
        } catch (...) {
            // ignore all errors
        }
    }
}

// returns pair<num_of_parts, part_size>
std::pair<unsigned, size_t> calc_part_size(size_t total_size, size_t part_size) {
    if (total_size > maximum_object_size) {
        on_internal_error(s3l, fmt::format("object size too large: {} is larger than maximum S3 object size: {}", total_size, maximum_object_size));
    }
    if (part_size > 0) {
        if (part_size > maximum_part_size) {
            on_internal_error(s3l, fmt::format("part_size too large: {} is larger than maximum part size: {}", part_size, maximum_part_size));
        }
        if (part_size < minimum_part_size) {
            on_internal_error(s3l, fmt::format("part_size too small: {} is smaller than minimum part size: {}", part_size, minimum_part_size));
        }
        const size_t num_parts = div_ceil(total_size, part_size);
        if (num_parts > maximum_parts_in_piece) {
            on_internal_error(s3l, fmt::format("too many parts: {} > {}", num_parts, maximum_parts_in_piece));
        }
        return {num_parts, part_size};
    }
    // if part_size is 0, this means the caller leaves it to us to decide the part_size. The default part size for multipart upload is set to 50MiB. This
    // value was determined empirically by running `perf_s3_client` with various part sizes to find the optimal one.
    static constexpr size_t default_part_size = 50_MiB;
    const size_t num_parts = div_ceil(total_size, default_part_size);
    if (num_parts <= maximum_parts_in_piece) {
        return {num_parts, default_part_size};
    }

    part_size = align_up(div_ceil(total_size, maximum_parts_in_piece), 1_MiB);
    return {div_ceil(total_size, part_size), part_size};
}

} // s3 namespace
