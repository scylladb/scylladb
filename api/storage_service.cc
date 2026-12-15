/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "storage_service.hh"
#include "api/api.hh"
#include "api/data_dictionary.hh"
#include "api/api-doc/column_family.json.hh"
#include "api/api-doc/storage_service.json.hh"
#include "api/api-doc/storage_proxy.json.hh"
#include "api/api-doc/tasks.json.hh"
#include "api/scrub_status.hh"
#include "db/config.hh"
#include "db/schema_tables.hh"
#include "gms/feature_service.hh"
#include "schema/schema_builder.hh"
#include "sstables/sstables_manager.hh"
#include <optional>
#include <stdexcept>
#include <time.h>
#include <algorithm>
#include <functional>
#include <iterator>
#include <chrono>
#include <boost/regex.hpp>
#include <string>
#include <boost/algorithm/string/trim_all.hpp>
#include <boost/functional/hash.hpp>
#include <fmt/ranges.h>
#include "service/raft/raft_group0_client.hh"
#include "service/storage_service.hh"
#include "service/topology_state_machine.hh"
#include "service/load_meter.hh"
#include "gms/feature_service.hh"
#include "gms/gossiper.hh"
#include "db/system_keyspace.hh"
#include "db/snapshot_types.hh"
#include <seastar/http/exception.hh>
#include <seastar/util/short_streams.hh>
#include <seastar/util/closeable.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/coroutine/parallel_for_each.hh>
#include <seastar/coroutine/exception.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include "repair/row_level.hh"
#include "locator/snitch_base.hh"
#include "locator/tablets.hh"
#include "column_family.hh"
#include "utils/log.hh"
#include "release.hh"
#include "sstables/sstables.hh"
#include "replica/database.hh"
#include "db/extensions.hh"
#include "db/snapshot-ctl.hh"
#include "db/snapshot/cluster_backup.hh"
#include "transport/controller.hh"
#include "locator/token_metadata.hh"
#include "cdc/generation_service.hh"
#include "locator/abstract_replication_strategy.hh"
#include "sstables_loader.hh"
#include "db/view/view_builder.hh"
#include "utils/rjson.hh"
#include "utils/user_provided_param.hh"
#include "utils/error_injection.hh"

using namespace seastar::httpd;
using namespace std::chrono_literals;

extern logging::logger apilog;

namespace api {

namespace ss = httpd::storage_service_json;
namespace sp = httpd::storage_proxy_json;
namespace t = httpd::tasks_json;
namespace cf = httpd::column_family_json;
using namespace json;

std::optional<std::chrono::seconds> validate_ttl(const std::string& value) {
    if (value.empty()) {
        return std::nullopt;
    }

    // Match an integer, optional whitespace, and an optional single-character suffix
    static const boost::regex re(R"((\d+)\s*([smhd])?)", boost::regex_constants::icase);
    boost::smatch match;
    if (!boost::regex_match(value, match, re)) {
        throw bad_param_exception(fmt::format("TTL value '{}' is not valid, expected a non-negative integer with an optional suffix [smhd]", value));
    }

    int res = parse_number_param<int>("ttl", match[1].str());

    auto suffix = match[2].str();
    auto c = suffix.empty() ? 's' : std::tolower(suffix[0]);
    switch (c) {
    case 's': return std::chrono::seconds(res);
    case 'm': return std::chrono::minutes(res);
    case 'h': return std::chrono::hours(res);
    case 'd': return std::chrono::days(res);
    }

    std::unreachable();
}

static ss::token_range token_range_endpoints_to_json(const dht::token_range_endpoints& d) {
    ss::token_range r;
    r.start_token = d._start_token;
    r.end_token = d._end_token;
    r.endpoints = d._endpoints;
    r.rpc_endpoints = d._rpc_endpoints;
    for (auto det : d._endpoint_details) {
        ss::endpoint_detail ed;
        ed.host = fmt::to_string(det._host);
        ed.datacenter = det._datacenter;
        if (det._rack != "") {
            ed.rack = det._rack;
        }
        r.endpoint_details.push(ed);
    }
    return r;
}

using toppartitions_list = db::toppartitions_data_listener::top_k::results;

static future<> write_toppartitions_list(output_stream<char>& out, std::string_view name, const toppartitions_list& list, bool legacy_request) {
    // Left out when empty, as an unset json_list is.
    if (list.empty()) {
        co_return;
    }
    co_await out.write(fmt::format(", \"{}\": [", name));
    bool first = true;
    for (auto& d : list) {
        cf::toppartitions_record r;
        r.partition = (legacy_request ? "" : "(" + d.item.schema->ks_name() + ":" + d.item.schema->cf_name() + ") ") + sstring(d.item);
        r.count = d.count;
        r.error = d.error;
        co_await out.write(std::exchange(first, false) ? r.to_json() : ", " + r.to_json());
        co_await coroutine::maybe_yield();
    }
    co_await out.write("]");
}

static future<> write_toppartitions_body(output_stream<char>& out, const toppartitions_list& read, const toppartitions_list& write,
        size_t read_cardinality, size_t write_cardinality, bool legacy_request) {
    co_await out.write(fmt::format("{{\"read_cardinality\": {}, \"write_cardinality\": {}", read_cardinality, write_cardinality));
    co_await write_toppartitions_list(out, "read", read, legacy_request);
    co_await write_toppartitions_list(out, "write", write, legacy_request);
    co_await out.write("}");
    co_await out.flush();
}

// Written record by record: with a large list_size, formatting the whole response at once
// stalls the reactor and needs large contiguous allocations.
static future<> write_toppartitions(output_stream<char> out, toppartitions_list read, toppartitions_list write,
        size_t read_cardinality, size_t write_cardinality, bool legacy_request) {
    auto f = co_await coroutine::as_future(futurize_invoke(write_toppartitions_body, std::ref(out), std::cref(read), std::cref(write),
            read_cardinality, write_cardinality, legacy_request));
    auto c = co_await coroutine::as_future(out.close());
    // Report the write's error, not one from closing.
    if (f.failed()) {
        c.ignore_ready_future();
        co_await coroutine::return_exception_ptr(f.get_exception());
    }
    if (c.failed()) {
        co_await coroutine::return_exception_ptr(c.get_exception());
    }
}

seastar::future<json::json_return_type> run_toppartitions_query(db::toppartitions_query& q, bool legacy_request) {
    // Shares the node-wide limit with EXECUTE COMMAND toppartitions.
    auto slot = co_await db::toppartitions_query::try_reserve_run(db::toppartitions_query::run_priority::rest_api);
    if (!slot) {
        co_return coroutine::exception(std::make_exception_ptr(httpd::base_exception(
                fmt::format("Too many concurrent toppartitions runs on this node (max {}), try again later",
                        db::toppartitions_query::run_limit(db::toppartitions_query::run_priority::rest_api)),
                http::reply::status_type::service_unavailable)));
    }
    co_await q.scatter();
    // Only gather() removes the listeners, so it runs whatever happens to the window, and the
    // listeners are stopped even if gather() fails: destroying the query with them installed asserts.
    // futurize_invoke(): an allocation failure before either returns its future must not skip gather().
    // FIXME (SCYLLADB-7258): not abortable, unlike EXECUTE COMMAND: a run holds its slot and delays shutdown for up to
    // its duration (at most 1 hour). Needs an abort source for node shutdown passed to the API handlers.
    auto f = co_await coroutine::as_future(futurize_invoke([&] {
        utils::get_local_injector().inject("toppartitions_window_fail", [] { throw std::bad_alloc(); });
        return sleep(q.duration());
    }));
    auto g = co_await coroutine::as_future(futurize_invoke([&] {
        utils::get_local_injector().inject("toppartitions_gather_fail", [] { throw std::bad_alloc(); });
        return q.gather(q.capacity());
    }));
    if (g.failed()) {
        f.ignore_ready_future();
        // Report gather()'s error, not one from stopping.
        auto s = co_await coroutine::as_future(q.stop());
        s.ignore_ready_future();
        co_return coroutine::exception(g.get_exception());
    }
    if (f.failed()) {
        co_return coroutine::exception(f.get_exception());
    }
    auto topk_results = g.get();
    apilog.debug("toppartitions query: processing results");
    auto read = co_await topk_results.read.top_gently(q.list_size());
    auto write = co_await topk_results.write.top_gently(q.list_size());
    // The slot is released only once the response is sent, so the results it holds stay bounded.
    co_return json::json_return_type(json::json_return_type::body_writer_type([slot = std::move(slot), read = std::move(read), write = std::move(write),
            read_cardinality = topk_results.read.size(), write_cardinality = topk_results.write.size(), legacy_request] (output_stream<char>&& out) mutable {
        return write_toppartitions(std::move(out), std::move(read), std::move(write), read_cardinality, write_cardinality, legacy_request);
    }));
}

void set_transport_controller(http_context& ctx, routes& r, cql_transport::controller& ctl) {
    ss::start_native_transport.set(r, [&ctl](std::unique_ptr<http::request> req) {
        return smp::submit_to(0, [&] {
            return ctl.start_server();
        }).then([] {
            return make_ready_future<json::json_return_type>(json_void());
        });
    });

    ss::stop_native_transport.set(r, [&ctl](std::unique_ptr<http::request> req) {
        return smp::submit_to(0, [&] {
            return ctl.request_stop_server();
        }).then([] {
            return make_ready_future<json::json_return_type>(json_void());
        });
    });

    ss::is_native_transport_running.set(r, [&ctl] (std::unique_ptr<http::request> req) {
        return smp::submit_to(0, [&] {
            return !ctl.listen_addresses().empty();
        }).then([] (bool running) {
            return make_ready_future<json::json_return_type>(running);
        });
    });
}

void unset_transport_controller(http_context& ctx, routes& r) {
    ss::start_native_transport.unset(r);
    ss::stop_native_transport.unset(r);
    ss::is_native_transport_running.unset(r);
}

// NOTE: preserved only for backward compatibility
void set_thrift_controller(http_context& ctx, routes& r) {
    ss::is_thrift_server_running.set(r, [] (std::unique_ptr<http::request> req) {
        return smp::submit_to(0, [] {
            return make_ready_future<json::json_return_type>(false);
        });
    });
}

void unset_thrift_controller(http_context& ctx, routes& r) {
    ss::is_thrift_server_running.unset(r);
}

void set_repair(http_context& ctx, routes& r, sharded<repair_service>& repair, sharded<gms::gossip_address_map>& am) {
    ss::repair_async.set(r, [&ctx, &repair, &am](std::unique_ptr<http::request> req) -> future<json::json_return_type> {
        static std::unordered_set<sstring> options = {"primaryRange", "parallelism", "incremental",
                "jobThreads", "ranges", "columnFamilies", "dataCenters", "hosts", "ignore_nodes", "trace",
                "startToken", "endToken", "ranges_parallelism", "small_table_optimization"};

        // Nodetool still sends those unsupported options. Ignore them to avoid failing nodetool repair.
        static std::unordered_set<sstring> legacy_options_to_ignore = {"pullRepair", "ignoreUnreplicatedKeyspaces"};

        for (auto& x : req->get_query_params()) {
            if (legacy_options_to_ignore.contains(x.first)) {
                continue;
            }
            if (!options.contains(x.first)) {
                throw httpd::bad_param_exception(format("option {} is not supported", x.first));
            }
        }
        std::unordered_map<sstring, sstring> options_map;
        for (auto o : options) {
            auto s = req->get_query_param(o);
            if (s != "") {
                options_map[o] = s;
            }
        }

        // The repair process is asynchronous: repair_start only starts it and
        // returns immediately, not waiting for the repair to finish. The user
        // then has other mechanisms to track the ongoing repair's progress,
        // or stop it.
        try {
            int res = co_await repair_start(repair, am, validate_keyspace(ctx, req), options_map);
            co_return json::json_return_type(res);
        } catch (const std::invalid_argument& e) {
            // if the option is not sane, repair_start() throws immediately, so
            // convert the exception to an HTTP error
            throw httpd::bad_param_exception(e.what());
        } catch (const tablets_unsupported& e) {
            throw base_exception("Cannot repair tablet keyspace. Use /storage_service/tablets/repair to repair tablet keyspaces.",
                    http::reply::status_type::forbidden);
        }
    });

    ss::get_active_repair_async.set(r, [&repair] (std::unique_ptr<http::request> req) {
        return repair.local().get_active_repairs().then([] (std::vector<int> res) {
            return make_ready_future<json::json_return_type>(res);
        });
    });

    ss::repair_async_status.set(r, [&repair] (std::unique_ptr<http::request> req) {
        return repair.local().get_status(require_query_param<int>(*req, "id"))
                .then_wrapped([] (future<repair_status>&& fut) {
            ss::ns_repair_async_status::return_type_wrapper res;
            try {
                res = fut.get();
            } catch(std::runtime_error& e) {
                throw httpd::bad_param_exception(e.what());
            }
            return make_ready_future<json::json_return_type>(json::json_return_type(res));
        });
    });

    ss::repair_await_completion.set(r, [&repair] (std::unique_ptr<http::request> req) {
        using clock = std::chrono::steady_clock;
        const auto id = require_query_param<int>(*req, "id");
        // If timeout is not provided, it means no timeout.
        const auto timeout = get_query_param<std::chrono::seconds>(*req, "timeout", -1s);
        if (timeout < -1s) {
            throw httpd::bad_param_exception("timeout can only be -1 (means no timeout) or non negative integer");
        }
        const clock::time_point expire = timeout < 0s ? clock::time_point::max() : clock::now() + timeout;
        return repair.local().await_completion(id, expire)
                .then_wrapped([] (future<repair_status>&& fut) {
            ss::ns_repair_async_status::return_type_wrapper res;
            try {
                res = fut.get();
            } catch (std::exception& e) {
                return make_exception_future<json::json_return_type>(httpd::bad_param_exception(e.what()));
            }
            return make_ready_future<json::json_return_type>(json::json_return_type(res));
        });
    });

    ss::force_terminate_all_repair_sessions.set(r, [&repair] (std::unique_ptr<http::request> req) {
        return repair.local().abort_all().then([] {
            return make_ready_future<json::json_return_type>(json_void());
        });
    });

    ss::force_terminate_all_repair_sessions_new.set(r, [&repair] (std::unique_ptr<http::request> req) {
        return repair.local().abort_all().then([] {
            return make_ready_future<json::json_return_type>(json_void());
        });
    });

}

void unset_repair(http_context& ctx, routes& r) {
    ss::repair_async.unset(r);
    ss::get_active_repair_async.unset(r);
    ss::repair_async_status.unset(r);
    ss::repair_await_completion.unset(r);
    ss::force_terminate_all_repair_sessions.unset(r);
    ss::force_terminate_all_repair_sessions_new.unset(r);
}

static service::restore_repair parse_restore_repair(const sstring& repair_str) {
    // The repair namespace would make an unqualified repair ambiguous.
    using restore_repair_param = ss::ns_tablet_aware_restore::repair;
    auto r = repair_str.empty() ? restore_repair_param::full : ss::ns_tablet_aware_restore::str2repair(repair_str);

    switch (r) {
    case restore_repair_param::full: return service::restore_repair::yes;
    case restore_repair_param::disabled: return service::restore_repair::no;
    case restore_repair_param::NUM_ITEMS:
        break;
    }

    throw httpd::bad_param_exception("invalid repair parameter value");
}

static sstables_loader::stream_scope parse_stream_scope(const sstring& scope_str) {
    using namespace ss::ns_start_restore;
    auto sc = scope_str.empty() ? scope::all : str2scope(scope_str);

    switch (sc) {
    case scope::all: return sstables_loader::stream_scope::all;
    case scope::dc: return sstables_loader::stream_scope::dc;
    case scope::rack: return sstables_loader::stream_scope::rack;
    case scope::node: return sstables_loader::stream_scope::node;
    case scope::NUM_ITEMS:
        break;
    }

    throw httpd::bad_param_exception("invalid scope parameter value");
}

void set_sstables_loader(http_context& ctx, routes& r, sharded<sstables_loader>& sst_loader) {
    ss::load_new_ss_tables.set(r, [&ctx, &sst_loader](std::unique_ptr<http::request> req) {
        auto ks = req->get_path_param("keyspace");
        auto cf = req->get_query_param("cf");
        auto table_id = validate_table(ctx.data_dict(), ks, cf);
        bool load_and_stream = get_query_param<bool>(*req, "load_and_stream");
        bool primary_replica_only = get_query_param<bool>(*req, "primary_replica_only");
        bool skip_cleanup = get_query_param<bool>(*req, "skip_cleanup");
        auto scope = parse_stream_scope(req->get_query_param("scope"));
        bool skip_reshape = get_query_param<bool>(*req, "skip_reshape");

        if (scope != sstables_loader::stream_scope::all && !load_and_stream) {
            throw httpd::bad_param_exception("scope takes no effect without load-and-stream");
        }

        // No need to add the keyspace, since all we want is to avoid always sending this to the same
        // CPU. Even then I am being overzealous here. This is not something that happens all the time.
        auto coordinator = std::hash<sstring>()(cf) % this_smp_shard_count();
        return sst_loader.invoke_on(coordinator,
                [table_id,
                load_and_stream, primary_replica_only, skip_cleanup, skip_reshape, scope] (sstables_loader& loader) {
            return loader.load_new_sstables(table_id, load_and_stream, primary_replica_only, skip_cleanup, skip_reshape, scope);
        }).then_wrapped([] (auto&& f) {
            if (f.failed()) {
                auto msg = fmt::format("Failed to load new sstables: {}", f.get_exception());
                return make_exception_future<json::json_return_type>(httpd::server_error_exception(msg));
            }
            return make_ready_future<json::json_return_type>(json_void());
        });
    });

    ss::start_restore.set(r, [&ctx, &sst_loader] (std::unique_ptr<http::request> req) -> future<json::json_return_type> {
        auto endpoint = req->get_query_param("endpoint");
        auto keyspace = req->get_query_param("keyspace");
        auto table = req->get_query_param("table");
        auto table_id = validate_table(ctx.data_dict(), keyspace, table);
        auto bucket = req->get_query_param("bucket");
        auto prefix = req->get_query_param("prefix");
        auto scope = parse_stream_scope(req->get_query_param("scope"));
        auto primary_replica_only = get_query_param<bool>(*req, "primary_replica_only");

        rjson::chunked_content content = co_await rjson::read_entire_stream(*req->content_stream);
        rjson::value parsed = rjson::parse(std::move(content));
        if (!parsed.IsArray()) {
            throw httpd::bad_param_exception("malformatted sstables in body");
        }
        auto sstables = parsed.GetArray() |
            std::views::transform([] (const auto& s) { return sstring(rjson::to_string_view(s)); }) |
            std::ranges::to<std::vector>();
        auto location = db::snapshot_dc_location{
            .endpoint = std::move(endpoint),
            .bucket = std::move(bucket),
            .prefix = std::move(prefix),
        };
        apilog.info("Restore invoked with following parameters: keyspace={}, table={}, location={}, sstables_count={}, scope={}, primary_replica_only={}",
                    keyspace,
                    table,
                    location,
                    sstables.size(),
                    scope,
                    primary_replica_only);
        auto task_id = co_await sst_loader.local().download_new_sstables(table_id, std::move(location), std::move(sstables), scope, primary_replica_only);
        co_return json::json_return_type(fmt::to_string(task_id));
    });

    ss::tablet_aware_restore.set(r, [&ctx, &sst_loader](std::unique_ptr<http::request> req) -> future<json_return_type> {
        std::string keyspace = req->get_query_param("keyspace");
        std::string table = req->get_query_param("table");
        std::string snapshot = req->get_query_param("snapshot");
        std::string source_keyspace = req->get_query_param("source_keyspace");
        std::string source_table = req->get_query_param("source_table");
        if (source_keyspace.empty()) {
            source_keyspace = keyspace;
        }
        if (source_table.empty()) {
            source_table = table;
        }
        auto repair = parse_restore_repair(req->get_query_param("repair"));

        rjson::chunked_content content = co_await rjson::read_entire_stream(*req->content_stream);
        rjson::value parsed = rjson::parse(std::move(content));
        if (!parsed.IsArray()) {
            throw httpd::bad_param_exception("backup locations (in body) must be a JSON array");
        }

        if (parsed.Empty()) {
            throw httpd::bad_param_exception("backup locations array (in body) must not be empty");
        }

        auto get_member = [] (const auto& location, const char* name) {
            if (!location.HasMember(name) || !location[name].IsString()) {
                throw httpd::bad_param_exception(fmt::format("backup location entry must have '{}' string member", name));
            }
            return sstring(rjson::to_string_view(location[name]));
        };

        std::unordered_map<sstring, tablet_restore_location> restore_locations;
        for (const auto& location : parsed.GetArray()) {
            if (!location.IsObject()) {
                throw httpd::bad_param_exception("backup location (in body) must be a JSON object");
            }

            auto endpoint = get_member(location, "endpoint");
            auto bucket = get_member(location, "bucket");
            auto dc = get_member(location, "datacenter");
            auto prefix = location.HasMember("prefix") ? rjson::to_string_view(location["prefix"]) : std::string_view{};

            utils::chunked_vector<sstring> manifests;
            if (location.HasMember("manifests")) {
                if (!location["manifests"].IsArray()) {
                    throw httpd::bad_param_exception("backup location 'manifests' must be an array");
                }

                manifests = location["manifests"].GetArray() |
                    std::views::transform([] (const auto& m) { return sstring(rjson::to_string_view(m)); }) |
                    std::ranges::to<utils::chunked_vector<sstring>>();

                if (manifests.empty()) {
                    throw httpd::bad_param_exception("backup location 'manifests' array must not be empty");
                }
            } else {
                // Without manifests the location holds a backup made by /storage_service/tablets/backup,
                // which writes one manifest per table at a path derived from the snapshot name.
                manifests.push_back(format("{}/manifest.json", db::snapshot::snapshot_meta_location("", source_keyspace, source_table, snapshot)));
            }

            auto loc = db::snapshot_dc_location{
                .endpoint = std::move(endpoint),
                .bucket = std::move(bucket),
                .prefix = std::string(prefix),
            };

            apilog.info("Tablet restore for {}:{} called. Parameters: snapshot={} datacenter={} location={} manifests_count={}",
                        keyspace, table, snapshot, dc, loc, manifests.size());

            auto [_, inserted] = restore_locations.emplace(std::move(dc), tablet_restore_location{
                .location = std::move(loc),
                .manifests = std::move(manifests),
            });
            if (!inserted) {
                throw httpd::bad_param_exception("Duplicate datacenters in backup locations");
            }
        }

        auto table_id = validate_table(ctx.data_dict(), keyspace, table);
        auto task_id = co_await sst_loader.local().restore_tablets(table_id, keyspace, table, snapshot, std::move(restore_locations), repair);
        co_return json::json_return_type(fmt::to_string(task_id));
    });
}

void unset_sstables_loader(http_context& ctx, routes& r) {
    ss::load_new_ss_tables.unset(r);
    ss::start_restore.unset(r);
    ss::tablet_aware_restore.unset(r);
}

void set_view_builder(http_context& ctx, routes& r, sharded<db::view::view_builder>& vb, sharded<gms::gossiper>& g) {
    ss::view_build_statuses.set(r, [&ctx, &vb, &g] (std::unique_ptr<http::request> req) -> future<json::json_return_type> {
        auto keyspace = validate_keyspace(ctx, req);
        auto view = req->get_path_param("view");
        co_return json::json_return_type(stream_range_as_array(co_await vb.local().view_build_statuses(std::move(keyspace), std::move(view), g.local()), [] (const auto& i) {
            storage_service_json::mapper res;
            res.key = i.first;
            res.value = i.second;
            return res;
        }));
    });

    cf::get_built_indexes.set(r, [&vb](std::unique_ptr<http::request> req) -> future<json::json_return_type> {
        auto [ks, cf_name] = parse_fully_qualified_cf_name(req->get_path_param("name"));
        // Use of load_built_views() as filtering table should be in sync with
        // built_indexes_virtual_reader filtering with BUILT_VIEWS table
        std::vector<db::system_keyspace::view_name> vn = co_await vb.local().get_sys_ks().load_built_views();
        std::set<sstring> vp;
        for (auto b : vn) {
            if (b.first == ks) {
                vp.insert(b.second);
            }
        }
        replica::database& db = vb.local().get_db();
        auto uuid = validate_table(db.as_data_dictionary(), ks, cf_name);
        replica::column_family& cf = db.find_column_family(uuid);
        co_return cf.get_index_manager().list_indexes()
                | std::views::transform([] (const auto& i) { return i.metadata().name(); })
                | std::views::filter([&vp] (const auto& n) { return vp.contains(secondary_index::index_table_name(n)); })
                | std::ranges::to<std::vector>();
    });

}

void unset_view_builder(http_context& ctx, routes& r) {
    ss::view_build_statuses.unset(r);
    cf::get_built_indexes.unset(r);
}

namespace {
template <typename Key, typename Value>
storage_service_json::mapper map_to_json(const std::pair<Key, Value>& i) {
    storage_service_json::mapper val;
    val.key = fmt::to_string(i.first);
    val.value = fmt::to_string(i.second);
    return val;
}
}

static
future<json::json_return_type>
rest_get_token_endpoint(http_context& ctx, sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        const auto keyspace_name = req->get_query_param("keyspace");
        const auto table_name = req->get_query_param("cf");

        std::map<dht::token, gms::inet_address> token_endpoints;
        if (!keyspace_name.empty() && !table_name.empty()) {
            auto db = ctx.data_dict();
            auto tid = validate_table(db, keyspace_name, table_name);
            // Vnode tables have no tablet map, so they get the vnode ring.
            if (db.find_column_family(tid).uses_tablets()) {
                token_endpoints = co_await ss.local().get_tablet_to_endpoint_map(tid);
            } else {
                token_endpoints = ss.local().get_token_to_endpoint_map();
            }
        } else if (!keyspace_name.empty()) {
            validate_keyspace(ctx, keyspace_name);
            ensure_tablets_disabled(ctx, keyspace_name, "storage_service/tokens_endpoint");
            token_endpoints = ss.local().get_token_to_endpoint_map();
        } else if (!table_name.empty()) {
            throw bad_param_exception("The 'cf' parameter requires the 'keyspace' parameter");
        } else {
            token_endpoints = ss.local().get_token_to_endpoint_map();
        }

        co_return json::json_return_type(stream_range_as_array(token_endpoints, &map_to_json<dht::token, gms::inet_address>));
}

static
json::json_return_type
rest_get_release_version(sharded<service::storage_service>& ss, const_req& req) {
        return ss.local().get_release_version();
}

static
json::json_return_type
rest_get_scylla_release_version(sharded<service::storage_service>& ss, const_req& req) {
        return scylla_version();
}

static
json::json_return_type
rest_get_schema_version(sharded<service::storage_service>& ss, const_req& req) {
        return ss.local().get_schema_version();
}

static
future<json::json_return_type>
rest_get_range_to_endpoint_map(http_context& ctx, sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        auto keyspace = validate_keyspace(ctx, req);
        auto table = req->get_query_param("cf");
        std::optional<table_id> table_id;

        if (table.empty()) {
            ensure_tablets_disabled(ctx, keyspace, "storage_service/range_to_endpoint_map");
        } else {
            table_id = validate_table(ctx.data_dict(), keyspace, table);
        }

        co_return stream_range_as_array(co_await ss.local().get_range_to_address_map(keyspace, table_id),
                [](const std::pair<dht::token_range, inet_address_vector_replica_set>& entry){
            ss::maplist_mapper m;
            if (entry.first.start()) {
                m.key.push(entry.first.start().value().value().to_sstring());
            } else {
                m.key.push("");
            }
            if (entry.first.end()) {
                m.key.push(entry.first.end().value().value().to_sstring());
            } else {
                m.key.push("");
            }
            for (const gms::inet_address& address : entry.second) {
                m.value.push(fmt::to_string(address));
            }
            return m;
        });
}

static
future<json::json_return_type>
rest_get_pending_range_to_endpoint_map(http_context& ctx, std::unique_ptr<http::request> req) {
        //TBD
        unimplemented();
        auto keyspace = validate_keyspace(ctx, req);
        std::vector<ss::maplist_mapper> res;
        return make_ready_future<json::json_return_type>(res);
}

static
future<json::json_return_type>
rest_describe_ring(http_context& ctx, sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        if (!req->param.exists("keyspace")) {
            throw bad_param_exception("The keyspace param is not provided");
        }
        auto keyspace = validate_keyspace(ctx, req);
        auto table = req->get_query_param("table");
        utils::chunked_vector<dht::token_range_endpoints> ranges;
        if (!table.empty()) {
            auto table_id = validate_table(ctx.data_dict(), keyspace, table);
            ranges = co_await ss.local().describe_ring_for_table(table_id);
        } else {
            ranges = co_await ss.local().describe_ring(keyspace);
        }
        co_return json::json_return_type(stream_range_as_array(std::move(ranges), token_range_endpoints_to_json));
}

static
future<json::json_return_type>
rest_get_current_generation_number(sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        auto ep = ss.local().get_token_metadata().get_topology().my_host_id();
        return ss.local().gossiper().get_current_generation_number(ep).then([](gms::generation_type res) {
            return make_ready_future<json::json_return_type>(res.value());
        });
}

static
json::json_return_type
rest_get_natural_endpoints(http_context& ctx, sharded<service::storage_service>& ss, const_req req) {
        auto keyspace = validate_keyspace(ctx, req);
        auto res = ss.local().get_natural_endpoints(keyspace, req.get_query_param("cf"), req.get_query_param("key"));
        return res | std::views::transform([] (auto& ep) { return fmt::to_string(ep); }) | std::ranges::to<std::vector>();
}

static
json::json_return_type
rest_get_natural_endpoints_v2(http_context& ctx, sharded<service::storage_service>& ss, const_req req) {
        auto keyspace = validate_keyspace(ctx, req);
        auto res = ss.local().get_natural_endpoints(keyspace, req.get_query_param("cf"), req.get_query_param_array("key_component"));
        return res | std::views::transform([] (auto& ep) { return fmt::to_string(ep); }) | std::ranges::to<std::vector>();
}

static
future<json::json_return_type>
rest_cdc_streams_check_and_repair(sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        return ss.invoke_on(0, [] (service::storage_service& ss) {
            return ss.check_and_repair_cdc_streams();
        }).then([] {
            return make_ready_future<json::json_return_type>(json_void());
        });
}

static
future<json::json_return_type>
rest_cleanup_all(sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        bool global = get_query_param<bool>(*req, "global", true);

        apilog.info("cleanup_all global={}", global);

        co_await ss.invoke_on(0, [global] (service::storage_service& ss) -> future<> {
            co_return co_await (global ? ss.do_clusterwide_vnodes_cleanup() : ss.do_local_vnodes_cleanup());
        });

        co_return json::json_return_type(0);
}

static
future<json::json_return_type>
rest_reset_cleanup_needed(sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        apilog.info("reset_cleanup_needed");
        co_await ss.invoke_on(0, [] (service::storage_service& ss) {
            return ss.reset_cleanup_needed();
        });
        co_return json_void();
}

static
future<json::json_return_type>
rest_decommission(sharded<service::storage_service>& ss, sharded<db::snapshot_ctl>& ssc, std::unique_ptr<http::request> req) {
        apilog.info("decommission");
        return ss.local().decommission(ssc).then([] {
            return make_ready_future<json::json_return_type>(json_void());
        });
}

static
future<json::json_return_type>
rest_move(sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        auto new_token = req->get_query_param("new_token");
        return ss.local().move(new_token).then([] {
            return make_ready_future<json::json_return_type>(json_void());
        });
}

static
future<json::json_return_type>
rest_remove_node(sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        auto host_id = require_query_param<locator::host_id>(*req, "host_id");
        std::vector<sstring> ignore_nodes_strs = utils::split_comma_separated_list(req->get_query_param("ignore_nodes"));
        apilog.info("remove_node: host_id={} ignore_nodes={}", host_id, ignore_nodes_strs);
        locator::host_id_or_endpoint_list ignore_nodes;
        ignore_nodes.reserve(ignore_nodes_strs.size());
        for (const sstring& n : ignore_nodes_strs) {
            try {
                auto hoep = locator::host_id_or_endpoint(n);
                if (!ignore_nodes.empty() && hoep.has_host_id() != ignore_nodes.front().has_host_id()) {
                    throw std::runtime_error("All nodes should be identified using the same method: either Host IDs or ip addresses.");
                }
                ignore_nodes.push_back(std::move(hoep));
            } catch (...) {
                throw std::runtime_error(fmt::format("Failed to parse ignore_nodes parameter: ignore_nodes={}, node={}: {:t}", ignore_nodes_strs, n, std::current_exception()));
            }
        }
        return ss.local().removenode(host_id, std::move(ignore_nodes)).then([] {
            return make_ready_future<json::json_return_type>(json_void());
        });
}

static
future<json::json_return_type>
rest_exclude_node(sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
    auto hosts = utils::split_comma_separated_list(req->get_query_param("hosts"))
        | std::views::transform([] (const sstring& s) { return locator::host_id(parse_uuid_param("hosts", s)); })
        | std::ranges::to<std::vector<locator::host_id>>();

    auto& topo = ss.local().get_token_metadata().get_topology();
    for (auto host : hosts) {
        if (!topo.has_node(host)) {
            throw bad_param_exception(fmt::format("Host ID {} does not belong to this cluster", host));
        }
    }

    apilog.info("exclude_node: hosts={}", hosts);
    co_await ss.local().run_with_no_api_lock([hosts = std::move(hosts)] (service::storage_service& ss) {
        return ss.mark_excluded(hosts);
    });
    co_return json_void();
}

static
future<json::json_return_type>
rest_get_removal_status(sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        return ss.local().get_removal_status().then([] (auto status) {
            return make_ready_future<json::json_return_type>(status);
        });
}

static
future<json::json_return_type>
rest_force_remove_completion(sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        return ss.local().force_remove_completion().then([] {
            return make_ready_future<json::json_return_type>(json_void());
        });
}

static
future<json::json_return_type>
rest_set_logging_level(std::unique_ptr<http::request> req) {
        //TBD
        unimplemented();
        auto class_qualifier = req->get_query_param("class_qualifier");
        auto level = req->get_query_param("level");
        return make_ready_future<json::json_return_type>(json_void());
}

static
future<json::json_return_type>
rest_get_logging_levels(std::unique_ptr<http::request> req) {
        std::vector<ss::mapper> res;
        for (auto i : logging::logger_registry().get_all_logger_names()) {
            ss::mapper log;
            log.key = i;
            log.value = logging::level_name(logging::logger_registry().get_logger_level(i));
            res.push_back(log);
        }
        return make_ready_future<json::json_return_type>(res);
}

static
future<json::json_return_type>
rest_get_operation_mode(sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        return ss.local().get_operation_mode().then([] (auto mode) {
            return make_ready_future<json::json_return_type>(format("{}", mode));
        });
}

static
future<json::json_return_type>
rest_is_starting(sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        return ss.local().get_operation_mode().then([] (auto mode) {
            return make_ready_future<json::json_return_type>(mode <= service::storage_service::mode::STARTING);
        });
}

static
future<json::json_return_type>
rest_get_drain_progress(sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        return ss.map_reduce(adder<replica::database::drain_progress>(), [] (auto& ss) {
            return ss.get_database().get_drain_progress();
        }).then([] (auto&& progress) {
            auto progress_str = format("Drained {}/{} ColumnFamilies", progress.remaining_cfs, progress.total_cfs);
            return make_ready_future<json::json_return_type>(std::move(progress_str));
        });
}

static
future<json::json_return_type>
rest_drain(sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        apilog.info("drain");
        return ss.local().drain().then([] {
            return make_ready_future<json::json_return_type>(json_void());
        });
}

static
future<json::json_return_type>
rest_stop_gossiping(sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        apilog.info("stop_gossiping");
        return ss.local().stop_gossiping().then([] {
            return make_ready_future<json::json_return_type>(json_void());
        });
}

static
future<json::json_return_type>
rest_start_gossiping(sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        apilog.info("start_gossiping");
        return ss.local().start_gossiping().then([] {
            return make_ready_future<json::json_return_type>(json_void());
        });
}

static
future<json::json_return_type>
rest_is_gossip_running(sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        return ss.local().is_gossip_running().then([] (bool running){
            return make_ready_future<json::json_return_type>(running);
        });
}


static
future<json::json_return_type>
rest_stop_daemon(std::unique_ptr<http::request> req) {
        //TBD
        unimplemented();
        return make_ready_future<json::json_return_type>(json_void());
}

static
future<json::json_return_type>
rest_is_initialized(sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        return ss.local().get_operation_mode().then([&ss] (auto mode) {
            bool is_initialized = mode >= service::storage_service::mode::STARTING && mode != service::storage_service::mode::MAINTENANCE;
            if (mode == service::storage_service::mode::NORMAL) {
                is_initialized = ss.local().gossiper().is_enabled();
            }
            return make_ready_future<json::json_return_type>(is_initialized);
        });
}

static
future<json::json_return_type>
rest_join_ring(std::unique_ptr<http::request> req) {
        return make_ready_future<json::json_return_type>(json_void());
}

static
future<json::json_return_type>
rest_is_joined(sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        return ss.local().get_operation_mode().then([] (auto mode) {
            return make_ready_future<json::json_return_type>(mode >= service::storage_service::mode::JOINING && mode != service::storage_service::mode::MAINTENANCE);
        });
}

static
future<json::json_return_type>
rest_rebuild(sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        utils::optional_param source_dc;
        if (auto source_dc_str = req->get_query_param("source_dc"); !source_dc_str.empty()) {
            source_dc.emplace(std::move(source_dc_str)).set_user_provided();
        }
        if (get_query_param<bool>(*req, "force")) {
            if (!source_dc) {
                throw bad_param_exception("The `source_dc` option must be provided for using the `force` option");
            }
            source_dc.set_force();
        }
        apilog.info("rebuild: source_dc={}", source_dc);
        return ss.local().rebuild(std::move(source_dc)).then([] {
            return make_ready_future<json::json_return_type>(json_void());
        });
}

static
future<json::json_return_type>
rest_bulk_load(std::unique_ptr<http::request> req) {
        //TBD
        unimplemented();
        auto path = req->get_path_param("path");
        return make_ready_future<json::json_return_type>(json_void());
}

static
future<json::json_return_type>
rest_bulk_load_async(std::unique_ptr<http::request> req) {
        //TBD
        unimplemented();
        auto path = req->get_path_param("path");
        return make_ready_future<json::json_return_type>(json_void());
}

static
future<json::json_return_type>
rest_reschedule_failed_deletions(std::unique_ptr<http::request> req) {
        //TBD
        unimplemented();
        return make_ready_future<json::json_return_type>(json_void());
}

static
future<json::json_return_type>
rest_sample_key_range(std::unique_ptr<http::request> req) {
        //TBD
        unimplemented();
        std::vector<sstring> res;
        return make_ready_future<json::json_return_type>(res);
}

static
future<json::json_return_type>
rest_reset_local_schema(sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        throw std::runtime_error("Schema version recalculation is no longer supported");
}

static
future<json::json_return_type>
rest_set_trace_probability(std::unique_ptr<http::request> req) {
        const auto real_prob = require_query_param<double>(*req, "probability");
        apilog.info("set_trace_probability: probability={}", real_prob);
        try {
            co_await tracing::tracing::tracing_instance().invoke_on_all([real_prob] (auto& local_tracing) {
                local_tracing.set_trace_probability(real_prob);
            });
        } catch (std::out_of_range& e) {
            throw httpd::bad_param_exception(e.what());
        }
        co_return json_void();
}

static
future<json::json_return_type>
rest_get_trace_probability(std::unique_ptr<http::request> req) {
        return make_ready_future<json::json_return_type>(tracing::tracing::get_local_tracing_instance().get_trace_probability());
}

static
json::json_return_type
rest_get_slow_query_info(const_req req) {
        ss::slow_query_info res;
        res.enable = tracing::tracing::get_local_tracing_instance().slow_query_tracing_enabled();
        res.ttl = tracing::tracing::get_local_tracing_instance().slow_query_record_ttl().count() ;
        res.threshold = tracing::tracing::get_local_tracing_instance().slow_query_threshold().count();
        res.fast = tracing::tracing::get_local_tracing_instance().ignore_trace_events_enabled();
        return res;
}

static
future<json::json_return_type>
rest_set_slow_query(std::unique_ptr<http::request> req) {
        apilog.info("set_slow_query: {}", req->get_query_params());
        const auto enable = try_get_query_param<bool>(*req, "enable");
        const auto ttl = try_get_query_param<std::chrono::seconds>(*req, "ttl");
        const auto threshold = try_get_query_param<std::chrono::microseconds>(*req, "threshold");
        const auto fast = try_get_query_param<bool>(*req, "fast");
        return tracing::tracing::tracing_instance().invoke_on_all([enable, ttl, threshold, fast] (auto& local_tracing) {
            if (threshold) {
                local_tracing.set_slow_query_threshold(*threshold);
            }
            if (ttl) {
                local_tracing.set_slow_query_record_ttl(*ttl);
            }
            if (enable) {
                local_tracing.set_slow_query_enabled(*enable);
            }
            if (fast) {
                local_tracing.set_ignore_trace_events(*fast);
            }
        }).then([] {
            return make_ready_future<json::json_return_type>(json_void());
        });
}

static
future<json::json_return_type>
rest_deliver_hints(std::unique_ptr<http::request> req) {
        //TBD
        unimplemented();
        auto host = req->get_query_param("host");
        return make_ready_future<json::json_return_type>(json_void());
}

static
json::json_return_type
rest_get_cluster_name(sharded<service::storage_service>& ss, const_req req) {
        return ss.local().gossiper().get_cluster_name();
}

static
json::json_return_type
rest_get_partitioner_name(sharded<service::storage_service>& ss, const_req req) {
        return ss.local().gossiper().get_partitioner_name();
}

static
future<json::json_return_type>
rest_get_tombstone_warn_threshold(std::unique_ptr<http::request> req) {
        //TBD
        unimplemented();
        return make_ready_future<json::json_return_type>(0);
}

static
future<json::json_return_type>
rest_set_tombstone_warn_threshold(std::unique_ptr<http::request> req) {
        //TBD
        unimplemented();
        auto debug_threshold = req->get_query_param("debug_threshold");
        return make_ready_future<json::json_return_type>(json_void());
}

static
future<json::json_return_type>
rest_get_tombstone_failure_threshold(std::unique_ptr<http::request> req) {
        //TBD
        unimplemented();
        return make_ready_future<json::json_return_type>(0);
}

static
future<json::json_return_type>
rest_set_tombstone_failure_threshold(std::unique_ptr<http::request> req) {
        //TBD
        unimplemented();
        auto debug_threshold = req->get_query_param("debug_threshold");
        return make_ready_future<json::json_return_type>(json_void());
}

static
future<json::json_return_type>
rest_get_batch_size_failure_threshold(std::unique_ptr<http::request> req) {
        //TBD
        unimplemented();
        return make_ready_future<json::json_return_type>(0);
}

static
future<json::json_return_type>
rest_set_batch_size_failure_threshold(std::unique_ptr<http::request> req) {
        //TBD
        unimplemented();
        auto threshold = req->get_query_param("threshold");
        return make_ready_future<json::json_return_type>(json_void());
}

static
future<json::json_return_type>
rest_set_hinted_handoff_throttle_in_kb(std::unique_ptr<http::request> req) {
        //TBD
        unimplemented();
        auto debug_threshold = req->get_query_param("throttle");
        return make_ready_future<json::json_return_type>(json_void());
}

static
json::json_return_type
rest_get_exceptions(sharded<service::storage_service>& ss, const_req req) {
        return ss.local().get_exception_count();
}

static
future<json::json_return_type>
rest_get_total_hints_in_progress(std::unique_ptr<http::request> req) {
        //TBD
        unimplemented();
        return make_ready_future<json::json_return_type>(0);
}

static
future<json::json_return_type>
rest_get_total_hints(std::unique_ptr<http::request> req) {
        //TBD
        unimplemented();
        return make_ready_future<json::json_return_type>(0);
}

static
future<json::json_return_type>
rest_get_ownership(http_context& ctx, sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        if (any_of_keyspaces_use_tablets(ctx)) {
            throw httpd::bad_param_exception("storage_service/ownership cannot be used when a keyspace uses tablets");
        }

        co_return json::json_return_type(stream_range_as_array(co_await ss.local().get_ownership(), &map_to_json<gms::inet_address, float>));
}

static
future<json::json_return_type>
rest_get_effective_ownership(http_context& ctx, sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        auto keyspace_name = req->get_path_param("keyspace") == "null" ? "" : validate_keyspace(ctx, req);
        auto table_name = req->get_query_param("cf");

        if (!keyspace_name.empty()) {
            if (table_name.empty()) {
                ensure_tablets_disabled(ctx, keyspace_name, "storage_service/ownership");
            } else {
                validate_table(ctx.data_dict(), keyspace_name, table_name);
            }
        }

        co_return json::json_return_type(stream_range_as_array(co_await ss.local().effective_ownership(keyspace_name, table_name), &map_to_json<gms::inet_address, float>));
}

static
future<json::json_return_type>
rest_reload_raft_topology_state(sharded<service::storage_service>& ss, service::raft_group0_client& group0_client, std::unique_ptr<http::request> req) {
        co_await ss.invoke_on(0, [&group0_client] (service::storage_service& ss) -> future<> {
            return ss.reload_raft_topology_state(group0_client);
        });
        co_return json_void();
}

static
future<json::json_return_type>
rest_upgrade_to_raft_topology(sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        apilog.info("Requested to schedule upgrade to raft topology, but this version does not need it since it uses raft topology by default.");
        co_return json_void();
}

static
future<json::json_return_type>
rest_raft_topology_upgrade_status(sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        co_return sstring("done");
}

static
future<json::json_return_type>
rest_raft_topology_get_cmd_status(sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        const auto status = co_await ss.invoke_on(0, [] (auto& ss) {
            return ss.get_topology_cmd_status();
        });
        if (status.active_dst.empty()) {
            co_return sstring("none");
        }
        co_return sstring(fmt::format("{}[{}]: {}", status.current, status.index, fmt::join(status.active_dst, ",")));
}

static
future<json::json_return_type>
rest_move_tablet(http_context& ctx, sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        auto src_host_id = require_query_param<locator::host_id>(*req, "src_host");
        auto src_shard_id = require_query_param<shard_id>(*req, "src_shard");
        auto dst_host_id = require_query_param<locator::host_id>(*req, "dst_host");
        auto dst_shard_id = require_query_param<shard_id>(*req, "dst_shard");
        auto token = dht::token::from_int64(require_query_param<int64_t>(*req, "token"));
        auto ks = req->get_query_param("ks");
        auto table = req->get_query_param("table");
        auto table_id = validate_table(ctx.data_dict(), ks, table);
        auto force = get_query_param<service::loosen_constraints>(*req, "force");

        co_await ss.local().move_tablet(table_id, token,
            locator::tablet_replica{src_host_id, src_shard_id},
            locator::tablet_replica{dst_host_id, dst_shard_id},
            force);

        co_return json_void();
}

static
future<json::json_return_type>
rest_add_tablet_replica(http_context& ctx, sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        auto dst_host_id = require_query_param<locator::host_id>(*req, "dst_host");
        auto dst_shard_id = require_query_param<shard_id>(*req, "dst_shard");
        auto token = dht::token::from_int64(require_query_param<int64_t>(*req, "token"));
        auto ks = req->get_query_param("ks");
        auto table = req->get_query_param("table");
        auto table_id = validate_table(ctx.data_dict(), ks, table);
        auto force = get_query_param<service::loosen_constraints>(*req, "force");

        co_await ss.local().add_tablet_replica(table_id, token,
            locator::tablet_replica{dst_host_id, dst_shard_id},
            force);

        co_return json_void();
}

static
future<json::json_return_type>
rest_del_tablet_replica(http_context& ctx, sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        auto dst_host_id = require_query_param<locator::host_id>(*req, "host");
        auto dst_shard_id = require_query_param<shard_id>(*req, "shard");
        auto token = dht::token::from_int64(require_query_param<int64_t>(*req, "token"));
        auto ks = req->get_query_param("ks");
        auto table = req->get_query_param("table");
        auto table_id = validate_table(ctx.data_dict(), ks, table);
        auto force = get_query_param<service::loosen_constraints>(*req, "force");

        co_await ss.local().del_tablet_replica(table_id, token,
            locator::tablet_replica{dst_host_id, dst_shard_id},
            force);

        co_return json_void();
}

static
future<json::json_return_type>
rest_repair_tablet(http_context& ctx, sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        auto tokens_param = split(req->get_query_param("tokens"), ",");
        utils::chunked_vector<dht::token> tokens;
        bool all_tokens = tokens_param.size() == 1 && tokens_param.front() == "all";
        if (!all_tokens) {
            tokens.reserve(tokens_param.size());
            for (auto& t : tokens_param) {
                auto token = dht::token::from_int64(parse_number_param<int64_t>("tokens", t));
                tokens.push_back(token);
            }
        }
        auto ks = req->get_query_param("ks");
        auto table = req->get_query_param("table");
        bool await_completion = get_query_param<bool>(*req, "await_completion");

        // Use regular mode if the incremental_mode option is not provided by user.
        auto incremental = req->get_query_param("incremental_mode");
        auto incremental_mode = incremental.empty() ? locator::default_tablet_repair_incremental_mode : locator::tablet_repair_incremental_mode_from_string(incremental);
        auto table_id = validate_table(ctx.data_dict(), ks, table);
        std::variant<utils::chunked_vector<dht::token>, service::storage_service::all_tokens_tag> tokens_variant;
        if (all_tokens) {
            tokens_variant = service::storage_service::all_tokens_tag();
        } else {
            tokens_variant = tokens;
        }
        auto hosts = req->get_query_param("hosts_filter");
        auto dcs = req->get_query_param("dcs_filter");

        std::unordered_set<locator::host_id> hosts_filter;
        if (!hosts.empty()) {
            std::string delim = ",";
            hosts_filter = std::ranges::views::split(hosts, delim) | std::views::transform([](auto&& h) {
                return locator::host_id(parse_uuid_param("hosts_filter", std::string_view{h}));
            }) | std::ranges::to<std::unordered_set>();
        }
        auto dcs_filter = locator::tablet_task_info::deserialize_repair_dcs_filter(dcs);
        try {
            auto res = co_await ss.local().add_repair_tablet_request(table_id, tokens_variant, hosts_filter, dcs_filter, await_completion, incremental_mode);
            co_return json::json_return_type(res);
        } catch (std::invalid_argument& e) {
            throw httpd::bad_param_exception(e.what());
        }
}

static
future<json::json_return_type>
rest_tablet_balancing_enable(sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        auto enabled = require_query_param<bool>(*req, "enabled");
        auto grace_period = try_get_query_param<std::chrono::seconds>(*req, "grace_period_in_seconds");
        // Capped so that lowres_clock::now() + grace_period can't overflow.
        constexpr auto max_grace_period = std::chrono::seconds(7 * 24 * 60 * 60);
        if (grace_period && (*grace_period < std::chrono::seconds::zero() || *grace_period > max_grace_period)) {
            throw bad_param_exception(fmt::format("grace_period_in_seconds: must be between 0 and {}, got '{}'",
                    max_grace_period.count(), grace_period->count()));
        }
        co_await ss.local().set_tablet_balancing_enabled(enabled, grace_period);
        co_return json_void();
}

static
future<json::json_return_type>
rest_tablet_resize_enable(sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        auto enabled = require_query_param<bool>(*req, "enabled");
        co_await ss.local().set_tablet_resize_enabled(enabled);
        co_return json_void();
}

static
future<json::json_return_type>
rest_get_tablet_resize_enabled(sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        co_return json::json_return_type(co_await ss.local().get_tablet_resize_enabled());
}

static
future<json::json_return_type>
rest_create_vnode_tablet_migration(http_context& ctx, sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
    if (!ss.local().get_feature_service().vnodes_to_tablets_migrations) {
        apilog.warn("create_vnode_tablet_migration: called before the cluster feature was enabled");
        throw std::runtime_error("vnodes-to-tablets migration requires all nodes to support the VNODES_TO_TABLETS_MIGRATIONS cluster feature");
    }
    auto keyspace = validate_keyspace(ctx, req);
    co_await ss.local().run_with_no_api_lock([keyspace] (service::storage_service& ss) {
        return ss.prepare_for_tablets_migration(keyspace);
    });
    co_return json_void();
}

static
future<json::json_return_type>
rest_get_vnode_tablet_migration(http_context& ctx, sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
    if (!ss.local().get_feature_service().vnodes_to_tablets_migrations) {
        apilog.warn("get_vnode_tablet_migration: called before the cluster feature was enabled");
        throw std::runtime_error("vnodes-to-tablets migration requires all nodes to support the VNODES_TO_TABLETS_MIGRATIONS cluster feature");
    }
    auto keyspace = validate_keyspace(ctx, req);
    auto include = req->get_query_param("include");
    auto with_tablet_status = include == "tablet_status";
    auto status = co_await ss.local().run_with_no_api_lock([keyspace] (service::storage_service& ss) {
        return ss.get_tablets_migration_status_with_node_details(keyspace);
    });

    ss::vnode_tablet_migration_status result;
    result.keyspace = status.keyspace;
    result.status = fmt::format("{}", status.status);
    result.nodes._set = true;
    for (const auto& node : status.nodes) {
        ss::vnode_tablet_migration_node_status n;
        n.host_id = fmt::to_string(node.host_id);
        n.endpoint = node.endpoint;
        n.current_mode = node.current_mode;
        n.intended_mode = node.intended_mode;
        result.nodes.push(n);
    }

    if (with_tablet_status && status.status == service::storage_service::migration_status::tablets) {
        auto pow2_status = ss.local().get_tablets_pow2_convergence_status(keyspace);

        ss::tablets_pow2_convergence_status pow2_result;
        pow2_result.status = pow2_status.tables_converging == 0 ? "complete" : "in_progress";
        pow2_result.tables_converging = pow2_status.tables_converging;
        pow2_result.tables_total = pow2_status.tables_total;
        pow2_result.tables._set = true;
        for (const auto& t : pow2_status.tables) {
            ss::table_pow2_convergence_info info;
            info.table = t.table_name;
            info.converging = t.converging;
            info.current_tablet_count = t.current_tablet_count;
            info.target_pow2_tablet_count = t.target_pow2_tablet_count;
            pow2_result.tables.push(info);
        }

        ss::tablet_status tablets;
        tablets.pow2_convergence = pow2_result;
        result.tablets = tablets;
    }

    co_return result;
}

static
future<json::json_return_type>
rest_set_vnode_tablet_migration_node_storage_mode(http_context& ctx, sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
    if (!ss.local().get_feature_service().vnodes_to_tablets_migrations) {
        apilog.warn("set_vnode_tablet_migration_node_storage_mode: called before the cluster feature was enabled");
        throw std::runtime_error("vnodes-to-tablets migration requires all nodes to support the VNODES_TO_TABLETS_MIGRATIONS cluster feature");
    }
    auto mode_str = req->get_query_param("intended_mode");
    auto mode = service::storage_mode_from_string(mode_str);
    co_await ss.local().run_with_no_api_lock([mode] (service::storage_service& ss) {
        return ss.set_node_intended_storage_mode(mode);
    });
    co_return json_void();
}

static
future<json::json_return_type>
rest_finalize_vnode_tablet_migration(http_context& ctx, sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
    if (!ss.local().get_feature_service().vnodes_to_tablets_migrations) {
        apilog.warn("finalize_vnode_tablet_migration: called before the cluster feature was enabled");
        throw std::runtime_error("vnodes-to-tablets migration requires all nodes to support the VNODES_TO_TABLETS_MIGRATIONS cluster feature");
    }
    auto keyspace = validate_keyspace(ctx, req);
    validate_keyspace(ctx, keyspace);

    co_await ss.local().run_with_no_api_lock([keyspace] (service::storage_service& ss) {
        return ss.finalize_tablets_migration(keyspace);
    });
    co_return json_void();
}

static
future<json::json_return_type>
rest_quiesce_topology(sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        co_await ss.local().await_topology_quiesced();
        co_return json_void();
}

static
future<json::json_return_type>
rest_get_schema_versions(sharded<service::storage_service>& ss, std::unique_ptr<http::request> req) {
        return ss.local().describe_schema_versions().then([] (auto result) {
            std::vector<sp::mapper_list> res;
            res.reserve(result.size());
            for (auto e : result) {
                sp::mapper_list entry;
                entry.key = std::move(e.first);
                entry.value = std::move(e.second);
                res.emplace_back(std::move(entry));
            }
            return make_ready_future<json::json_return_type>(std::move(res));
        });
}

// Disambiguate between a function that returns a future and a function that returns a plain value, also
// add std::ref() as a courtesy. Also handles ks_cf_func signatures.
template <typename FuncType, typename... BindArgs>
requires std::invocable<FuncType, BindArgs&..., const_req>
    && std::same_as<seastar::json::json_return_type, std::invoke_result_t<FuncType, BindArgs&..., const_req&>>
static
seastar::httpd::json_request_function
rest_bind(FuncType func, BindArgs&... args) {
    return std::bind_front(func, std::ref(args)...);
}

template <typename FuncType, typename... BindArgs>
requires std::invocable<FuncType, BindArgs&..., std::unique_ptr<seastar::http::request>>
    && std::same_as<future<seastar::json::json_return_type>, std::invoke_result_t<FuncType, BindArgs&..., std::unique_ptr<seastar::http::request>>>
static
seastar::httpd::future_json_function
rest_bind(FuncType func, BindArgs&... args) {
    return std::bind_front(func, std::ref(args)...);
}

// Hold the storage_service async gate for the duration of async REST
// handlers so stop() drains in-flight requests before teardown.
// Synchronous handlers don't yield and need no gate.
static seastar::httpd::future_json_function
gated(sharded<service::storage_service>& ss, seastar::httpd::future_json_function fn) {
    return [fn = std::move(fn), &ss](std::unique_ptr<http::request> req) -> future<json::json_return_type> {
        auto holder = ss.local().hold_async_gate();
        co_return co_await fn(std::move(req));
    };
}

static seastar::httpd::json_request_function
gated(sharded<service::storage_service>&, seastar::httpd::json_request_function fn) {
    return fn;
}

void set_storage_service(http_context& ctx, routes& r, sharded<service::storage_service>& ss, sharded<db::snapshot_ctl>& ssc, service::raft_group0_client& group0_client) {
    ss::get_token_endpoint.set(r, gated(ss, rest_bind(rest_get_token_endpoint, ctx, ss)));
    ss::get_release_version.set(r, gated(ss, rest_bind(rest_get_release_version, ss)));
    ss::get_scylla_release_version.set(r, gated(ss, rest_bind(rest_get_scylla_release_version, ss)));
    ss::get_schema_version.set(r, gated(ss, rest_bind(rest_get_schema_version, ss)));
    ss::get_range_to_endpoint_map.set(r, gated(ss, rest_bind(rest_get_range_to_endpoint_map, ctx, ss)));
    ss::get_pending_range_to_endpoint_map.set(r, gated(ss, rest_bind(rest_get_pending_range_to_endpoint_map, ctx)));
    ss::describe_ring.set(r, gated(ss, rest_bind(rest_describe_ring, ctx, ss)));
    ss::get_current_generation_number.set(r, gated(ss, rest_bind(rest_get_current_generation_number, ss)));
    ss::get_natural_endpoints.set(r, gated(ss, rest_bind(rest_get_natural_endpoints, ctx, ss)));
    ss::get_natural_endpoints_v2.set(r, gated(ss, rest_bind(rest_get_natural_endpoints_v2, ctx, ss)));
    ss::cdc_streams_check_and_repair.set(r, gated(ss, rest_bind(rest_cdc_streams_check_and_repair, ss)));
    ss::cleanup_all.set(r, gated(ss, rest_bind(rest_cleanup_all, ss)));
    ss::reset_cleanup_needed.set(r, gated(ss, rest_bind(rest_reset_cleanup_needed, ss)));
    ss::decommission.set(r, gated(ss, rest_bind(rest_decommission, ss, ssc)));
    ss::move.set(r, gated(ss, rest_bind(rest_move, ss)));
    ss::remove_node.set(r, gated(ss, rest_bind(rest_remove_node, ss)));
    ss::exclude_node.set(r, gated(ss, rest_bind(rest_exclude_node, ss)));
    ss::get_removal_status.set(r, gated(ss, rest_bind(rest_get_removal_status, ss)));
    ss::force_remove_completion.set(r, gated(ss, rest_bind(rest_force_remove_completion, ss)));
    ss::set_logging_level.set(r, gated(ss, rest_bind(rest_set_logging_level)));
    ss::get_logging_levels.set(r, gated(ss, rest_bind(rest_get_logging_levels)));
    ss::get_operation_mode.set(r, gated(ss, rest_bind(rest_get_operation_mode, ss)));
    ss::is_starting.set(r, gated(ss, rest_bind(rest_is_starting, ss)));
    ss::get_drain_progress.set(r, gated(ss, rest_bind(rest_get_drain_progress, ss)));
    ss::drain.set(r, gated(ss, rest_bind(rest_drain, ss)));
    ss::stop_gossiping.set(r, gated(ss, rest_bind(rest_stop_gossiping, ss)));
    ss::start_gossiping.set(r, gated(ss, rest_bind(rest_start_gossiping, ss)));
    ss::is_gossip_running.set(r, gated(ss, rest_bind(rest_is_gossip_running, ss)));
    ss::stop_daemon.set(r, gated(ss, rest_bind(rest_stop_daemon)));
    ss::is_initialized.set(r, gated(ss, rest_bind(rest_is_initialized, ss)));
    ss::join_ring.set(r, gated(ss, rest_bind(rest_join_ring)));
    ss::is_joined.set(r, gated(ss, rest_bind(rest_is_joined, ss)));
    ss::rebuild.set(r, gated(ss, rest_bind(rest_rebuild, ss)));
    ss::bulk_load.set(r, gated(ss, rest_bind(rest_bulk_load)));
    ss::bulk_load_async.set(r, gated(ss, rest_bind(rest_bulk_load_async)));
    ss::reschedule_failed_deletions.set(r, gated(ss, rest_bind(rest_reschedule_failed_deletions)));
    ss::sample_key_range.set(r, gated(ss, rest_bind(rest_sample_key_range)));
    ss::reset_local_schema.set(r, gated(ss, rest_bind(rest_reset_local_schema, ss)));
    ss::set_trace_probability.set(r, gated(ss, rest_bind(rest_set_trace_probability)));
    ss::get_trace_probability.set(r, gated(ss, rest_bind(rest_get_trace_probability)));
    ss::get_slow_query_info.set(r, gated(ss, rest_bind(rest_get_slow_query_info)));
    ss::set_slow_query.set(r, gated(ss, rest_bind(rest_set_slow_query)));
    ss::deliver_hints.set(r, gated(ss, rest_bind(rest_deliver_hints)));
    ss::get_cluster_name.set(r, gated(ss, rest_bind(rest_get_cluster_name, ss)));
    ss::get_partitioner_name.set(r, gated(ss, rest_bind(rest_get_partitioner_name, ss)));
    ss::get_tombstone_warn_threshold.set(r, gated(ss, rest_bind(rest_get_tombstone_warn_threshold)));
    ss::set_tombstone_warn_threshold.set(r, gated(ss, rest_bind(rest_set_tombstone_warn_threshold)));
    ss::get_tombstone_failure_threshold.set(r, gated(ss, rest_bind(rest_get_tombstone_failure_threshold)));
    ss::set_tombstone_failure_threshold.set(r, gated(ss, rest_bind(rest_set_tombstone_failure_threshold)));
    ss::get_batch_size_failure_threshold.set(r, gated(ss, rest_bind(rest_get_batch_size_failure_threshold)));
    ss::set_batch_size_failure_threshold.set(r, gated(ss, rest_bind(rest_set_batch_size_failure_threshold)));
    ss::set_hinted_handoff_throttle_in_kb.set(r, gated(ss, rest_bind(rest_set_hinted_handoff_throttle_in_kb)));
    ss::get_exceptions.set(r, gated(ss, rest_bind(rest_get_exceptions, ss)));
    ss::get_total_hints_in_progress.set(r, gated(ss, rest_bind(rest_get_total_hints_in_progress)));
    ss::get_total_hints.set(r, gated(ss, rest_bind(rest_get_total_hints)));
    ss::get_ownership.set(r, gated(ss, rest_bind(rest_get_ownership, ctx, ss)));
    ss::get_effective_ownership.set(r, gated(ss, rest_bind(rest_get_effective_ownership, ctx, ss)));
    ss::reload_raft_topology_state.set(r, gated(ss, rest_bind(rest_reload_raft_topology_state, ss, group0_client)));
    ss::upgrade_to_raft_topology.set(r, gated(ss, rest_bind(rest_upgrade_to_raft_topology, ss)));
    ss::raft_topology_upgrade_status.set(r, gated(ss, rest_bind(rest_raft_topology_upgrade_status, ss)));
    ss::raft_topology_get_cmd_status.set(r, gated(ss, rest_bind(rest_raft_topology_get_cmd_status, ss)));
    ss::move_tablet.set(r, gated(ss, rest_bind(rest_move_tablet, ctx, ss)));
    ss::add_tablet_replica.set(r, gated(ss, rest_bind(rest_add_tablet_replica, ctx, ss)));
    ss::del_tablet_replica.set(r, gated(ss, rest_bind(rest_del_tablet_replica, ctx, ss)));
    ss::repair_tablet.set(r, gated(ss, rest_bind(rest_repair_tablet, ctx, ss)));
    ss::tablet_balancing_enable.set(r, gated(ss, rest_bind(rest_tablet_balancing_enable, ss)));
    ss::tablet_resize_enable.set(r, gated(ss, rest_bind(rest_tablet_resize_enable, ss)));
    ss::get_tablet_resize_enabled.set(r, gated(ss, rest_bind(rest_get_tablet_resize_enabled, ss)));
    ss::create_vnode_tablet_migration.set(r, gated(ss, rest_bind(rest_create_vnode_tablet_migration, ctx, ss)));
    ss::get_vnode_tablet_migration.set(r, gated(ss, rest_bind(rest_get_vnode_tablet_migration, ctx, ss)));
    ss::set_vnode_tablet_migration_node_storage_mode.set(r, gated(ss, rest_bind(rest_set_vnode_tablet_migration_node_storage_mode, ctx, ss)));
    ss::finalize_vnode_tablet_migration.set(r, gated(ss, rest_bind(rest_finalize_vnode_tablet_migration, ctx, ss)));
    ss::quiesce_topology.set(r, gated(ss, rest_bind(rest_quiesce_topology, ss)));
    sp::get_schema_versions.set(r, gated(ss, rest_bind(rest_get_schema_versions, ss)));
}

void unset_storage_service(http_context& ctx, routes& r) {
    ss::get_token_endpoint.unset(r);
    ss::get_release_version.unset(r);
    ss::get_scylla_release_version.unset(r);
    ss::get_schema_version.unset(r);
    ss::get_range_to_endpoint_map.unset(r);
    ss::get_pending_range_to_endpoint_map.unset(r);
    ss::describe_ring.unset(r);
    ss::get_current_generation_number.unset(r);
    ss::get_natural_endpoints.unset(r);
    ss::cdc_streams_check_and_repair.unset(r);
    ss::cleanup_all.unset(r);
    ss::reset_cleanup_needed.unset(r);
    ss::decommission.unset(r);
    ss::move.unset(r);
    ss::remove_node.unset(r);
    ss::exclude_node.unset(r);
    ss::get_removal_status.unset(r);
    ss::force_remove_completion.unset(r);
    ss::set_logging_level.unset(r);
    ss::get_logging_levels.unset(r);
    ss::get_operation_mode.unset(r);
    ss::is_starting.unset(r);
    ss::get_drain_progress.unset(r);
    ss::drain.unset(r);
    ss::stop_gossiping.unset(r);
    ss::start_gossiping.unset(r);
    ss::is_gossip_running.unset(r);
    ss::stop_daemon.unset(r);
    ss::is_initialized.unset(r);
    ss::join_ring.unset(r);
    ss::is_joined.unset(r);
    ss::rebuild.unset(r);
    ss::bulk_load.unset(r);
    ss::bulk_load_async.unset(r);
    ss::reschedule_failed_deletions.unset(r);
    ss::sample_key_range.unset(r);
    ss::reset_local_schema.unset(r);
    ss::set_trace_probability.unset(r);
    ss::get_trace_probability.unset(r);
    ss::get_slow_query_info.unset(r);
    ss::set_slow_query.unset(r);
    ss::deliver_hints.unset(r);
    ss::get_cluster_name.unset(r);
    ss::get_partitioner_name.unset(r);
    ss::get_tombstone_warn_threshold.unset(r);
    ss::set_tombstone_warn_threshold.unset(r);
    ss::get_tombstone_failure_threshold.unset(r);
    ss::set_tombstone_failure_threshold.unset(r);
    ss::get_batch_size_failure_threshold.unset(r);
    ss::set_batch_size_failure_threshold.unset(r);
    ss::set_hinted_handoff_throttle_in_kb.unset(r);
    ss::get_exceptions.unset(r);
    ss::get_total_hints_in_progress.unset(r);
    ss::get_total_hints.unset(r);
    ss::get_ownership.unset(r);
    ss::get_effective_ownership.unset(r);
    ss::reload_raft_topology_state.unset(r);
    ss::upgrade_to_raft_topology.unset(r);
    ss::raft_topology_upgrade_status.unset(r);
    ss::raft_topology_get_cmd_status.unset(r);
    ss::move_tablet.unset(r);
    ss::add_tablet_replica.unset(r);
    ss::del_tablet_replica.unset(r);
    ss::repair_tablet.unset(r);
    ss::tablet_balancing_enable.unset(r);
    ss::tablet_resize_enable.unset(r);
    ss::get_tablet_resize_enabled.unset(r);
    ss::create_vnode_tablet_migration.unset(r);
    ss::get_vnode_tablet_migration.unset(r);
    ss::set_vnode_tablet_migration_node_storage_mode.unset(r);
    ss::finalize_vnode_tablet_migration.unset(r);
    ss::quiesce_topology.unset(r);
    sp::get_schema_versions.unset(r);
}

void set_load_meter(http_context& ctx, routes& r, service::load_meter& lm) {
    ss::get_load_map.set(r, [&lm] (std::unique_ptr<http::request> req) -> future<json::json_return_type> {
        auto load_map = co_await lm.get_load_map();
        std::vector<ss::map_string_double> res;
        for (auto i : load_map) {
            ss::map_string_double val;
            val.key = i.first;
            val.value = i.second;
            res.push_back(val);
        }
        co_return res;
    });
}

void unset_load_meter(http_context& ctx, routes& r) {
    ss::get_load_map.unset(r);
}

future<> get_snapshot_details(std::unordered_map<sstring, db::snapshot_ctl::db_snapshot_details> result, output_stream<char>&& o) {
    std::exception_ptr ex;
    output_stream<char> out = std::move(o);
    try {
        bool first = true;

        co_await out.write("[");
        for (auto& [name, details] : result) {
            if (!first) {
                co_await out.write(", ");
            }
            json::json_chunked_list<ss::snapshot> snapshot;
            for (auto& cf : details) {
                ss::snapshot snp;
                snp.ks = cf.ks;
                snp.cf = cf.cf;
                snp.live = cf.details.live;
                snp.total = cf.details.total;
                // The expiration time is reported only along with the creation
                // time, so that a client never sees one without the other.
                if (cf.details.created_at) {
                    snp.created_at = cf.details.created_at->time_since_epoch().count();
                    if (cf.details.expires_at) {
                        snp.expires_at = cf.details.expires_at->time_since_epoch().count();
                    }
                }
                snapshot.push(std::move(snp));
            }
            ss::snapshots all_snapshots;
            all_snapshots.key = name;
            all_snapshots.value = std::move(snapshot);
            co_await all_snapshots.write(out);
            first = false;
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

static std::unordered_multimap<sstring, sstring> parse_cluster_snapshot_tables_array(const http::request& req, const rjson::value& body_tables) {
    std::unordered_multimap<sstring, sstring> ks_tables;

    for (const auto& entry : body_tables.GetArray()) {
        if (!entry.IsObject()) {
            throw httpd::bad_param_exception("a 'tables' entry (in body) must be a JSON object");
        }
        const auto* ks = rjson::find(entry, "keyspace");
        if (!ks || !ks->IsString() || ks->GetStringLength() == 0) {
            throw httpd::bad_param_exception("a 'tables' entry (in body) must have a non-empty 'keyspace' string member");
        }
        const auto* table = rjson::find(entry, "table");
        if (table && (!table->IsString() || table->GetStringLength() == 0)) {
            throw httpd::bad_param_exception("the 'table' member of a 'tables' entry (in body) must be a non-empty string");
        }
        ks_tables.emplace(rjson::to_string_view(*ks), table ? rjson::to_string_view(*table) : std::string_view{});
    }
    return ks_tables;
}

static std::unordered_multimap<sstring, sstring> parse_cluster_snapshot_tables_params(const http::request& req) {
    std::unordered_multimap<sstring, sstring> ks_tables;
    auto keyspaces = split(req.get_query_param("keyspace"), ",");
    auto tables = split(req.get_query_param("table"), ",");

    if (keyspaces.size() != 1 && !tables.empty()) {
        throw httpd::bad_param_exception("Cannot name tables without naming exactly one keyspace");
    }
    // An empty table name would select the whole keyspace.
    if (std::ranges::any_of(tables, &sstring::empty)) {
        throw httpd::bad_param_exception("The 'table' parameter must not contain an empty table name");
    }

    for (const auto& ks : keyspaces) {
        if (tables.empty()) {
            ks_tables.emplace(ks, sstring{});
        }
        for (const auto& table : tables) {
            ks_tables.emplace(ks, table);
        }
    }
    return ks_tables;
}

// The tables a cluster snapshot or backup request names, as (keyspace, table) pairs.
// A keyspace given without tables is paired with an empty table name.
// The 'tables' member of the body, if there is one, lists tables of any keyspaces:
// [{"keyspace": ..., "table": ...}, ...]. Otherwise the query parameters name them.
static std::unordered_multimap<sstring, sstring> parse_cluster_snapshot_tables(const http::request& req, const rjson::value* body) {
    if (const auto* body_tables = body ? rjson::find(*body, "tables") : nullptr) {
        if (!split(req.get_query_param("keyspace"), ",").empty() || !split(req.get_query_param("table"), ",").empty()) {
            throw httpd::bad_param_exception("'tables' (in body) cannot be combined with the 'keyspace' and 'table' parameters");
        }
        // An empty list is refused: it would select all keyspaces.
        if (!body_tables->IsArray() || body_tables->Empty()) {
            throw httpd::bad_param_exception("'tables' (in body) must be a non-empty JSON array");
        }
        return parse_cluster_snapshot_tables_array(req, *body_tables);
    }
    return parse_cluster_snapshot_tables_params(req);
}

void set_snapshot(http_context& ctx, routes& r, sharded<db::snapshot_ctl>& snap_ctl) {
    ss::get_snapshot_details.set(r, [&snap_ctl](std::unique_ptr<http::request> req) -> future<json::json_return_type> {
        auto result = co_await snap_ctl.local().get_snapshot_details();
        co_return noncopyable_function<future<> (output_stream<char>&&)>([res = std::move(result)] (output_stream<char>&& o) mutable {
            return get_snapshot_details(std::move(res), std::move(o));
        });
    });

    ss::take_snapshot.set(r, [&snap_ctl](std::unique_ptr<http::request> req) -> future<json::json_return_type> {
        apilog.info("take_snapshot: {}", req->get_query_params());
        auto tag = req->get_query_param("tag");
        auto column_families = split(req->get_query_param("cf"), ",");
        auto tcopt = req->get_query_param("tc");

        db::snapshot_options opts = {
            .skip_flush = get_query_param<bool>(*req, "sf"),
        };
        auto ttl = validate_ttl(req->get_query_param("ttl"));
        if (ttl && *ttl > 0s) {
            opts.expires_at = opts.created_at + *ttl;
        }

        std::vector<sstring> keynames = split(req->get_query_param("kn"), ",");
        try {
            if (column_families.empty()) {
                co_await snap_ctl.local().take_snapshot(tag, keynames, opts);
            } else {
                if (keynames.empty()) {
                    throw httpd::bad_param_exception("The keyspace of column families must be specified");
                }
                if (keynames.size() > 1) {
                    throw httpd::bad_param_exception("Only one keyspace allowed when specifying a column family");
                }
                co_await snap_ctl.local().take_column_family_snapshot(keynames[0], column_families, tag, opts);
            }
            co_return json_void();
        } catch (const data_dictionary::no_such_column_family& e) {
            throw httpd::bad_param_exception(e.what());
        } catch (...) {
            apilog.error("take_snapshot failed: {:t}", std::current_exception());
            throw;
        }
    });

    ss::take_cluster_snapshot.set(r, [&snap_ctl](std::unique_ptr<http::request> req) -> future<json::json_return_type> {
        apilog.info("take_cluster_snapshot: {}", req->get_query_params());
        auto tag = req->get_query_param("tag");
        db::snapshot_options opts = {
            // Note: not published/active. Retain as internal option, but...
            .skip_flush = get_query_param<bool>(*req, "skip_flush"),
        };

        rjson::chunked_content content = co_await rjson::read_entire_stream(*req->content_stream);
        std::optional<rjson::value> body;
        if (!std::ranges::all_of(content, &temporary_buffer<char>::empty)) {
            body = rjson::parse(std::move(content));
            if (!body->IsObject()) {
                throw httpd::bad_param_exception("the body must be a JSON object");
            }
        }

        auto ks_tables = parse_cluster_snapshot_tables(*req, body ? &*body : nullptr);
        try {
            co_await snap_ctl.local().take_cluster_column_family_snapshot(std::move(ks_tables), tag, opts);
            co_return json_void();
        } catch (...) {
            apilog.error("take_cluster_snapshot failed: {:t}", std::current_exception());
            throw;
        }
    });

    ss::clear_cluster_snapshot.set(r, [&snap_ctl](std::unique_ptr<http::request> req) -> future<json::json_return_type> {
        apilog.info("clear_cluster_snapshot: {}", req->get_query_params());
        auto tag = req->get_query_param("tag");
        try {
            auto task_id = co_await snap_ctl.local().clear_cluster_snapshot(tag);
            co_return json::json_return_type(fmt::to_string(task_id));
        } catch (const std::invalid_argument& e) {
            // Rejected before its task started: the tag is unknown,
            // or in use by a backup or a snapshot.
            throw httpd::bad_param_exception(e.what());
        } catch (...) {
            apilog.error("clear_cluster_snapshot failed: {:t}", std::current_exception());
            throw;
        }
    });

    ss::del_snapshot.set(r, [&snap_ctl](std::unique_ptr<http::request> req) -> future<json::json_return_type> {
        apilog.info("del_snapshot: {}", req->get_query_params());
        auto tag = req->get_query_param("tag");
        auto column_family = req->get_query_param("cf");

        std::vector<sstring> keynames = split(req->get_query_param("kn"), ",");
        try {
            co_await snap_ctl.local().clear_snapshot(tag, keynames, column_family);
            co_return json_void();
        } catch (const data_dictionary::no_such_column_family& e) {
            throw httpd::bad_param_exception(e.what());
        } catch (const std::invalid_argument& e) {
            throw httpd::bad_param_exception(e.what());
        } catch (...) {
            apilog.error("del_snapshot failed: {:t}", std::current_exception());
            throw;
        }
    });

    ss::true_snapshots_size.set(r, [&snap_ctl](std::unique_ptr<http::request> req) {
        return snap_ctl.local().true_snapshots_size().then([] (int64_t size) {
            return make_ready_future<json::json_return_type>(size);
        });
    });

    ss::start_backup.set(r, [&snap_ctl] (std::unique_ptr<http::request> req) -> future<json::json_return_type> {
        auto endpoint = req->get_query_param("endpoint");
        auto keyspace = req->get_query_param("keyspace");
        auto table = req->get_query_param("table");
        auto bucket = req->get_query_param("bucket");
        auto prefix = req->get_query_param("prefix");
        auto snapshot_name = req->get_query_param("snapshot");
        auto move_files = get_query_param<bool>(*req, "move_files");
        if (snapshot_name.empty()) {
            // TODO: If missing, snapshot should be taken by scylla, then removed
            throw httpd::bad_param_exception("The snapshot name must be specified");
        }

        auto& ctl = snap_ctl.local();
        auto location = db::snapshot_dc_location{
            .endpoint = std::move(endpoint),
            .bucket = std::move(bucket),
            .prefix = std::move(prefix),
        };
        auto task_id = co_await ctl.start_backup(std::move(location), std::move(keyspace), std::move(table), std::move(snapshot_name), move_files);
        co_return json::json_return_type(fmt::to_string(task_id));
    });

    using namespace std::string_literals;

    static auto parse_locations_array = [](const http::request& req, const rjson::value& locations, std::vector<std::string>* dcs) {
        if (!locations.IsArray()) {
            throw httpd::bad_param_exception("backup locations (in body) must be a JSON array");
        }
        std::vector<db::snapshot_dc_location> dclocs;
        for (auto& location : locations.GetArray()) {
            if (!location.IsObject()) {
                throw httpd::bad_param_exception("backup location (in body) must be a JSON object");
            }
            if (location.HasMember("manifests")) {
                throw httpd::bad_param_exception("backup location 'manifests' must not be set");
            }

            auto require_string = [&] (std::string_view member) {
                if (const auto* v = rjson::find(location, member); !v || !v->IsString()) {
                    throw httpd::bad_param_exception(fmt::format("backup location '{}' (in body) must be a string", member));
                }
            };
            require_string("endpoint");
            require_string("bucket");
            if (dcs) {
                require_string("datacenter");
            }
            auto endpoint = rjson::to_string(location["endpoint"]);
            auto bucket = rjson::to_string(location["bucket"]);
            auto prefix = location.HasMember("prefix") ? rjson::to_string(location["prefix"]) : ""s;

            dclocs.emplace_back(db::snapshot_dc_location {
                .endpoint = endpoint,
                .bucket = bucket,
                .prefix = prefix,
            });
            if (dcs) {
                auto dc = rjson::to_string(location["datacenter"]);
                dcs->emplace_back(dc);
            }
        }
        return dclocs;
    };

    static auto parse_locations = [](const http::request& req, const rjson::value& parsed, std::vector<std::string>* dcs = nullptr) {
        if (auto locations = rjson::find(parsed, "locations"); locations) {
            return parse_locations_array(req, *locations, dcs);
        }
        throw httpd::bad_param_exception("No backup locations found in body");
    };

    static auto parse_cluster_snapshot_tables_and_locations = [](const http::request& req, std::vector<std::string>* dcs = nullptr) -> future<std::tuple<std::unordered_multimap<sstring, sstring>, std::vector<db::snapshot_dc_location>>> {
        std::unordered_multimap<sstring, sstring> ks_tables;
        std::vector<db::snapshot_dc_location> locations;

        rjson::chunked_content content = co_await rjson::read_entire_stream(*req.content_stream);
        rjson::value parsed = rjson::parse(std::move(content));

        // The body is the array of locations, or an object that holds it as 'locations'.
        if (parsed.IsArray()) {
            ks_tables = parse_cluster_snapshot_tables_params(req);
            locations = parse_locations_array(req, parsed, dcs);
        } else if (!parsed.IsObject()) {
            throw httpd::bad_param_exception("backup locations (in body) must be a JSON array");
        } else {
            ks_tables = parse_cluster_snapshot_tables(req, &parsed);
            locations = parse_locations(req, parsed, dcs);
        }

        co_return std::make_tuple(std::move(ks_tables), std::move(locations));
    };

    ss::start_global_backup.set(r, [&snap_ctl] (std::unique_ptr<http::request> req) -> future<json::json_return_type> {
        auto snapshot_name = req->get_query_param("snapshot");
        auto move_files = get_query_param<bool>(*req, "move_files");

        std::vector<std::string> dcs;
        auto [ks_tables, locations] = co_await parse_cluster_snapshot_tables_and_locations(*req, &dcs);

        SCYLLA_ASSERT(dcs.size() == locations.size());
        std::unordered_map<sstring, db::snapshot_dc_location> dclocs;

        auto i = dcs.begin();
        for (auto& loc : locations) {
            dclocs[*i++] = std::move(loc);
        }
        auto& ctl = snap_ctl.local();
        try {
            auto task_id = co_await ctl.start_global_backup(std::move(dclocs), std::move(ks_tables), std::move(snapshot_name), move_files);
            co_return json::json_return_type(fmt::to_string(task_id));
        } catch (const std::invalid_argument& e) {
            throw httpd::bad_param_exception(e.what());
        }
    });

    ss::list_global_backup.set(r, [&snap_ctl] (std::unique_ptr<http::request> req) -> future<json::json_return_type> {
        auto snapshot_name = req->get_query_param("snapshot");
        auto [ks_tables, dclocs] = co_await parse_cluster_snapshot_tables_and_locations(*req);
        auto& ctl = snap_ctl.local();
        auto infos = co_await ctl.list_global_backups(std::move(dclocs), std::move(ks_tables), std::move(snapshot_name));

        using namespace seastar::httpd::storage_service_json;

        json::json_chunked_list<backup_list_result> result;

        for (auto& info : infos) {
            backup_list_result br;
            object_store_location loc;

            loc.endpoint = info.location.endpoint;
            loc.bucket = info.location.bucket;
            loc.prefix = info.location.prefix;

            br.location = std::move(loc);

            for (auto& manifest : info.manifests) {
                manifest_info minfo;
                cluster_snapshot_table tinfo;

                tinfo.table = manifest.table_info.table_name;
                tinfo.keyspace = manifest.table_info.keyspace_name;

                minfo.table = std::move(tinfo);
                minfo.name = manifest.table_info.snapshot_name;
                minfo.size = manifest.size;
                minfo.num_sstables = manifest.num_sstables;
                minfo.num_nodes = manifest.num_nodes;

                for (auto& dc : manifest.datacenters) {
                    minfo.datacenters.push(dc);
                }

                br.manifests.push(std::move(minfo));
            }
            result.push(std::move(br));
        }

        json::json_return_type::body_writer_type writer = [result = std::move(result)](output_stream<char>&& out_in) -> future<> {
            auto out = std::move(out_in);
            std::exception_ptr e;
            try {
                co_await result.write(out);
            } catch (...) {
                e = std::current_exception();
            }
            co_await out.flush();
            co_await out.close();
            if (e) {
                std::rethrow_exception(e);
            }
        };
        co_return json::json_return_type(std::move(writer));
    });

    cf::get_true_snapshots_size.set(r, [&snap_ctl] (std::unique_ptr<http::request> req) {
        auto [ks, cf] = parse_fully_qualified_cf_name(req->get_path_param("name"));
        return snap_ctl.local().true_snapshots_size(std::move(ks), std::move(cf)).then([] (int64_t res) {
            return make_ready_future<json::json_return_type>(res);
        });
    });

    cf::get_all_true_snapshots_size.set(r, [] (std::unique_ptr<http::request> req) {
        //TBD
        unimplemented();
        return make_ready_future<json::json_return_type>(0);
    });

}

void unset_snapshot(http_context& ctx, routes& r) {
    ss::get_snapshot_details.unset(r);
    ss::take_snapshot.unset(r);
    ss::clear_cluster_snapshot.unset(r);
    ss::del_snapshot.unset(r);
    ss::true_snapshots_size.unset(r);
    ss::start_backup.unset(r);
    cf::get_true_snapshots_size.unset(r);
    cf::get_all_true_snapshots_size.unset(r);
    ss::decommission.unset(r);
    ss::start_global_backup.unset(r);
    ss::list_global_backup.unset(r);
}

}
