#include "locator/ec2_snitch.hh"
#include <seastar/core/seastar.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/do_with.hh>
#include <seastar/http/reply.hh>

#include <boost/algorithm/string/classification.hpp>
#include <boost/algorithm/string/split.hpp>

#include "utils/assert.hh"

namespace locator {

ec2_snitch::ec2_snitch(const snitch_config& cfg) : production_snitch_base(cfg) {}

/**
 * Read AWS and property file configuration and distribute it among other shards
 *
 * @return
 */
future<> ec2_snitch::load_config(bool prefer_local) {
    using namespace boost::algorithm;

    if (this_shard_id() == 0) {
        auto token = co_await aws_api_call(AWS_QUERY_SERVER_ADDR, AWS_QUERY_SERVER_PORT, TOKEN_REQ_ENDPOINT, std::nullopt);
        auto az = co_await aws_api_call(AWS_QUERY_SERVER_ADDR, AWS_QUERY_SERVER_PORT, ZONE_NAME_QUERY_REQ, token);
        SCYLLA_ASSERT(az.size());

        std::vector<std::string> splits;

        // Split "us-east-1a" or "asia-1a" into "us-east"/"1a" and "asia"/"1a".
        split(splits, az, is_any_of("-"));
        SCYLLA_ASSERT(splits.size() > 1);

        sstring my_rack = splits[splits.size() - 1];

        // hack for CASSANDRA-4026
        sstring my_dc = az.substr(0, az.size() - 1);
        if (my_dc[my_dc.size() - 1] == '1') {
            my_dc = az.substr(0, az.size() - 3);
        }

        auto datacenter_suffix = co_await read_property_file();
        my_dc += datacenter_suffix;
        logger().info("Ec2Snitch using region: {}, zone: {}.", my_dc, my_rack);
        co_await container().invoke_on_all([prefer_local, my_dc, my_rack] (snitch_ptr& local_s) {
            local_s->set_my_dc_and_rack(my_dc, my_rack);
            local_s->set_prefer_local(prefer_local);
        });
    }
}

future<> ec2_snitch::start() {
    return load_config(false);
}

static future<sstring> aws_api_call_once(sstring addr, uint16_t port, sstring cmd, std::optional<sstring> token);

future<sstring> aws_api_call(sstring addr, uint16_t port, sstring cmd, std::optional<sstring> token) {
    return do_with(int(0), exponential_backoff_retry(std::chrono::seconds(5), std::chrono::seconds(2560)),
            [addr, port, cmd, token] (int& i, exponential_backoff_retry& backoff) {
        return repeat_until_value([addr, port, cmd, token, &i, &backoff]() -> future<std::optional<sstring>> {
            ++i;
            return aws_api_call_once(addr, port, cmd, token).then([] (auto res) {
                return make_ready_future<std::optional<sstring>>(std::move(res));
            }).handle_exception([&i, &backoff] (auto ep) {
                try {
                    std::rethrow_exception(ep);
                } catch (const std::system_error &e) {
                    if (i >= ec2_snitch::AWS_API_CALL_RETRIES - 1) {
                        snitch_base::logger().error("EC2 API call failed: {}. Maximum number of retries exceeded", e.what());
                        throw e;
                    } else {
                        snitch_base::logger().error("EC2 API call failed: {}. Will retry in {} seconds", e.what(), std::chrono::duration_cast<std::chrono::seconds>(backoff.sleep_time()).count());
                    }
                }
                return backoff.retry().then([] {
                    return make_ready_future<std::optional<sstring>>(std::nullopt);
                });
            });
        });
    });
}

static future<sstring> aws_api_call_once(sstring addr, uint16_t port, sstring cmd, std::optional<sstring> token) {
    connected_socket fd = co_await connect(socket_address(inet_address{addr}, port));
    auto in = fd.input();
    auto out = fd.output();

    sstring req;
    if (token) {
        req = sstring("GET ") + cmd +
               sstring(" HTTP/1.1\r\nHost: ") +addr +
               sstring("\r\nX-aws-ec2-metadata-token: ") + *token +
               sstring("\r\n\r\n");
    } else {
        req = sstring("PUT ") + cmd +
               sstring(" HTTP/1.1\r\nHost: ") + addr +
               sstring("\r\nX-aws-ec2-metadata-token-ttl-seconds: 60") +
               sstring("\r\n\r\n");
    }

    co_await out.write(req.c_str());
    co_await out.flush();

    http_response_parser parser;
    parser.init();
    co_await in.consume(parser);
    if (parser.eof()) {
        co_await coroutine::return_exception(std::runtime_error("Bad HTTP response"));
    }

    // Read HTTP response header first
    auto _rsp = parser.get_parsed_response();
    auto rc = _rsp->_status;
    // Verify EC2 instance metadata access
    if (rc == http::reply::status_type(403)) {
        co_await coroutine::return_exception(std::runtime_error("Error: Unauthorized response received when trying to communicate with instance metadata service."));
    }
    if (_rsp->_status != http::reply::status_type::ok) {
        co_await coroutine::return_exception(std::runtime_error(format("Error: HTTP response status {}", _rsp->_status)));
    }

    auto it = _rsp->_headers.find("Content-Length");
    if (it == _rsp->_headers.end()) {
        co_await coroutine::return_exception(std::runtime_error("Error: HTTP response does not contain: Content-Length\n"));
    }

    auto content_len = std::stoi(it->second);

    // Read HTTP response body
    temporary_buffer<char> buf = co_await in.read_exactly(content_len);
    sstring res(buf.get(), buf.size());
    co_return res;
}

future<sstring> ec2_snitch::read_property_file() {
    return load_property_file().then([this] {
        sstring dc_suffix;

        if (_prop_values.contains(dc_suffix_property_key)) {
            dc_suffix = _prop_values[dc_suffix_property_key];
        }

        return dc_suffix;
    });
}

} // namespace locator
