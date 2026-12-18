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

// Write the string as the content of a JSON string, escaping it in pieces of bounded size.
static future<> write_json_string_content(output_stream<char>& out, std::string_view str) {
    constexpr size_t max_piece_size = 4096;
    while (!str.empty()) {
        auto piece = str.substr(0, max_piece_size);
        str.remove_prefix(piece.size());
        // to_json() escapes each character on its own, so a piece can end anywhere.
        auto quoted = json::formatter::to_json(piece);
        co_await out.write(quoted.data() + 1, quoted.size() - 2);
    }
}

future<> write_endpoint_state(gms::endpoint_state state, output_stream<char>&& o) {
    std::exception_ptr ex;
    output_stream<char> out = std::move(o);
    try {
        co_await out.write("\"");
        co_await write_json_string_content(out, fmt::format("  generation:{}\n  heartbeat:{}\n",
                state.get_heart_beat_state().get_generation(), state.get_heart_beat_state().get_heart_beat_version()));
        const auto& app_state_map = state.get_application_state_map();
        for (const auto& [app_state, versioned_val] : app_state_map) {
            if (app_state == gms::application_state::TOKENS) {
                continue;
            }
            co_await write_json_string_content(out, fmt::format("  {}:{}:", app_state, versioned_val.version()));
            for (bytes_view fragment : fragment_range(managed_bytes_view(versioned_val.value().data()))) {
                co_await write_json_string_content(out, utils::to_string_view(fragment));
            }
            co_await write_json_string_content(out, "\n");
        }
        if (auto it = app_state_map.find(gms::application_state::TOKENS); it != app_state_map.end()) {
            co_await write_json_string_content(out, fmt::format("  TOKENS:{}:<hidden>\n", it->second.version()));
        } else {
            co_await write_json_string_content(out, "  TOKENS: not present\n");
        }
        co_await out.write("\"");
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
            std::vector<fd::endpoint_state> res;
            res.reserve(g.num_endpoints());
            g.for_each_endpoint_state([&] (const gms::endpoint_state& eps) {
                fd::endpoint_state val;
                val.addrs = fmt::to_string(eps.get_ip());
                val.is_alive = g.is_alive(eps.get_host_id());
                val.generation = eps.get_heart_beat_state().get_generation().value();
                val.version = eps.get_heart_beat_state().get_heart_beat_version().value();
                val.update_time = eps.get_update_timestamp().time_since_epoch().count();
                for (const auto& [as_type, app_state] : eps.get_application_state_map()) {
                    fd::version_value version_val;
                    // We return the enum index and not it's name to stay compatible to origin
                    // method that the state index are static but the name can be changed.
                    version_val.application_state = static_cast<std::underlying_type<gms::application_state>::type>(as_type);
                    version_val.value = app_state.value().linearize();
                    version_val.version = app_state.version().value();
                    val.application_state.push(version_val);
                }
                res.emplace_back(std::move(val));
            });
            return make_ready_future<json::json_return_type>(json::stream_range_as_array(res, [](const fd::endpoint_state& i){
                return i;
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
            // The body writer runs on the shard of the request. It reads a private copy, so it does not
            // touch the state of the gossiper.
            return make_ready_future<json::json_return_type>(json::json_return_type::body_writer_type(
                    [state = gms::endpoint_state(*state)] (output_stream<char>&& o) mutable {
                return write_endpoint_state(std::move(state), std::move(o));
            }));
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

