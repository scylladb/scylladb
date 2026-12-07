/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "failure_detector.hh"
#include "api/api.hh"
#include "api/api-doc/failure_detector.json.hh"
#include "gms/application_state.hh"
#include "gms/gossiper.hh"

#include <seastar/core/coroutine.hh>
#include <seastar/coroutine/exception.hh>

extern logging::logger apilog;

namespace api {
using namespace seastar::httpd;

namespace fd = httpd::failure_detector_json;

// Write the string as a JSON string, escaping it in pieces of bounded size.
static future<> write_json_string(output_stream<char>& out, const utils::chunked_string& str) {
    constexpr size_t max_piece_size = 4096;
    co_await out.write("\"");
    for (bytes_view fragment : fragment_range(managed_bytes_view(str.data()))) {
        auto rest = utils::to_string_view(fragment);
        while (!rest.empty()) {
            auto piece = rest.substr(0, max_piece_size);
            rest.remove_prefix(piece.size());
            // to_json() escapes each character on its own, so a piece can end anywhere.
            auto quoted = json::formatter::to_json(piece);
            co_await out.write(quoted.data() + 1, quoted.size() - 2);
        }
    }
    co_await out.write("\"");
}

future<> write_endpoint_states(std::vector<endpoint_state_info> endpoints, output_stream<char>&& o) {
    std::exception_ptr ex;
    output_stream<char> out = std::move(o);
    try {
        bool first = true;
        co_await out.write("[");
        for (const auto& [eps, is_alive] : endpoints) {
            if (!first) {
                co_await out.write(", ");
            }
            first = false;
            co_await out.write(fmt::format("{{\"addrs\":{},\"generation\":{},\"version\":{},\"update_time\":{},\"is_alive\":{}",
                    json::formatter::to_json(fmt::to_string(eps.get_ip())),
                    eps.get_heart_beat_state().get_generation().value(),
                    eps.get_heart_beat_state().get_heart_beat_version().value(),
                    eps.get_update_timestamp().time_since_epoch().count(),
                    is_alive));
            const auto& app_states = eps.get_application_state_map();
            // Like an empty json_list, an empty map gives no "application_state" key.
            if (!app_states.empty()) {
                co_await out.write(",\"application_state\":[");
            }
            bool first_state = true;
            for (const auto& [as_type, app_state] : app_states) {
                if (!first_state) {
                    co_await out.write(",");
                }
                first_state = false;
                // We return the enum index and not it's name to stay compatible to origin
                // method that the state index are static but the name can be changed.
                co_await out.write(fmt::format("{{\"application_state\":{},\"value\":",
                        static_cast<std::underlying_type_t<gms::application_state>>(as_type)));
                co_await write_json_string(out, app_state.value());
                co_await out.write(fmt::format(",\"version\":{}}}", app_state.version().value()));
            }
            co_await out.write(app_states.empty() ? "}" : "]}");
        }
        co_await out.write("]");
        co_await out.flush();
    } catch (...) {
        ex = std::current_exception();
    }
    co_await out.close();
    if (ex) {
        co_await coroutine::return_exception_ptr(std::move(ex));
    }
}

void set_failure_detector(http_context& ctx, routes& r, gms::gossiper& g) {
    fd::get_all_endpoint_states.set(r, [&g](std::unique_ptr<request> req) {
        return g.container().invoke_on(0, [] (gms::gossiper& g) {
            std::vector<endpoint_state_info> res;
            res.reserve(g.num_endpoints());
            g.for_each_endpoint_state([&] (const gms::endpoint_state& eps) {
                res.push_back({eps, g.is_alive(eps.get_host_id())});
            });
            return make_ready_future<json::json_return_type>(noncopyable_function<future<> (output_stream<char>&&)>(
                    [res = std::move(res)] (output_stream<char>&& o) mutable {
                return write_endpoint_states(std::move(res), std::move(o));
            }));
        });
    });

    fd::get_up_endpoint_count.set(r, [&g](std::unique_ptr<request> req) {
        return g.container().invoke_on(0, [] (gms::gossiper& g) {
            int res = g.get_up_endpoint_count();
            return make_ready_future<json::json_return_type>(res);
        });
    });

    fd::get_down_endpoint_count.set(r, [&g](std::unique_ptr<request> req) {
        return g.container().invoke_on(0, [] (gms::gossiper& g) {
            int res = g.get_down_endpoint_count();
            return make_ready_future<json::json_return_type>(res);
        });
    });

    fd::get_phi_convict_threshold.set(r, [] (std::unique_ptr<request> req) {
        return make_ready_future<json::json_return_type>(8);
    });

    fd::convict.set(r, [&g] (std::unique_ptr<request> req) -> future<json::json_return_type> {
        return g.container().invoke_on(0, [req = std::move(req)] (gms::gossiper& g) -> future<json::json_return_type> {
            auto host_id = require_path_param<locator::host_id>(*req, "host");
            apilog.info("Convict {}", host_id);
            co_await g.convict(host_id);
            co_return seastar::json::json_void();
        });
    });

    fd::get_simple_states.set(r, [&g] (std::unique_ptr<request> req) {
        return g.container().invoke_on(0, [] (gms::gossiper& g) {
            std::vector<fd::mapper> nodes_status;
            nodes_status.reserve(g.num_endpoints());
            g.for_each_endpoint_state([&] (const gms::endpoint_state& es) {
                fd::mapper val;
                val.key = fmt::to_string(es.get_ip());
                val.value = g.is_alive(es.get_host_id()) ? "UP" : "DOWN";
                nodes_status.emplace_back(std::move(val));
            });
            return make_ready_future<json::json_return_type>(std::move(nodes_status));
        });
    });

    fd::set_phi_convict_threshold.set(r, [](std::unique_ptr<request> req) {
        // TBD
        unimplemented();
        std::ignore = atof(req->get_query_param("phi").c_str());
        return make_ready_future<json::json_return_type>("");
    });

    fd::get_endpoint_state.set(r, [&g] (std::unique_ptr<request> req) {
        return g.container().invoke_on(0, [req = std::move(req)] (gms::gossiper& g) {
            auto state = g.get_endpoint_state_ptr(g.get_host_id(require_path_param<gms::inet_address>(*req, "addr")));
            if (!state) {
                return make_ready_future<json::json_return_type>(format("unknown endpoint {}", req->get_path_param("addr")));
            }
            std::stringstream ss;
            g.append_endpoint_state(ss, *state);
            return make_ready_future<json::json_return_type>(sstring(ss.str()));
        });
    });

    fd::get_endpoint_phi_values.set(r, [](std::unique_ptr<request> req) {
        // We no longer have a phi failure detector,
        // just returning the empty value is good enough.
        std::vector<fd::endpoint_phi_value> res;
        return make_ready_future<json::json_return_type>(res);
    });
}

void unset_failure_detector(http_context& ctx, routes& r) {
    fd::get_all_endpoint_states.unset(r);
    fd::get_up_endpoint_count.unset(r);
    fd::get_down_endpoint_count.unset(r);
    fd::get_phi_convict_threshold.unset(r);
    fd::get_simple_states.unset(r);
    fd::set_phi_convict_threshold.unset(r);
    fd::get_endpoint_state.unset(r);
    fd::get_endpoint_phi_values.unset(r);
    fd::convict.unset(r);
}

}

