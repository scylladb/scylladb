/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "cql3/commands/command.hh"

#include <map>

#include <seastar/core/coroutine.hh>
#include <seastar/core/sleep.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/coroutine/exception.hh>
#include <seastar/coroutine/maybe_yield.hh>

#include "cql3/column_specification.hh"
#include "cql3/query_processor.hh"
#include "cql3/result_set.hh"
#include "db/data_listeners.hh"
#include "db/system_keyspace.hh"
#include "exceptions/exceptions.hh"
#include "replica/database.hh"
#include "locator/token_metadata.hh"
#include "service/client_state.hh"
#include "service/storage_proxy.hh"
#include "utils/exceptions.hh"
#include "utils/log.hh"

namespace cql3::commands {

namespace {

logging::logger tplog("toppartitions");

using namespace std::chrono_literals;

constexpr int32_t default_duration_ms = 5000;
// A run cannot be cancelled except by closing its connection, so keep the slot it holds short-lived.
constexpr auto max_duration = 60s;
constexpr int32_t default_capacity = 256;

// Errors are returned through coroutine::return_exception_ptr() rather than thrown, which saves the unwinding.
std::exception_ptr invalid(sstring msg) {
    return std::make_exception_ptr(exceptions::invalid_request_exception(std::move(msg)));
}

// EXECUTE COMMAND toppartitions: samples this node's reads/writes for `duration` ms, like
// nodetool toppartitions, and returns the hottest partitions.
class toppartitions_impl : public command {
    // Indices into params, in declaration order.
    struct param {
        static constexpr size_t local = 0, keyspace_name = 1, table_name = 2, duration = 3, capacity = 4, list_size = 5, kind = 6;
    };

    static lw_shared_ptr<column_specification> result_column(sstring name, data_type type) {
        return make_column_spec(db::system_keyspace::NAME, "toppartitions", std::move(name), std::move(type));
    }

    // scatter() installs listeners on every shard and gather() removes them, so it runs even when
    // shutdown cuts the sampling window short, and the listeners are stopped even if gather() fails.
    static future<db::toppartitions_query::results> sample(sharded<replica::database>& db,
            std::unordered_set<std::tuple<sstring, sstring>, utils::tuple_hash> table_filters, std::unordered_set<sstring> keyspace_filters,
            std::chrono::milliseconds duration, int32_t list_size, int32_t capacity, abort_source& as) {
        db::toppartitions_query q(db, std::move(table_filters), std::move(keyspace_filters), duration, list_size, capacity);
        co_await q.scatter();
        // futurize_invoke(): an allocation failure before either returns its future must not skip gather().
        auto f = co_await coroutine::as_future(futurize_invoke([&] { return seastar::sleep_abortable(q.duration(), as); }));
        auto g = co_await coroutine::as_future(futurize_invoke([&] { return q.gather(capacity); }));
        if (g.failed()) {
            f.ignore_ready_future();
            // Report gather()'s error, not one from stopping.
            auto s = co_await coroutine::as_future(q.stop());
            s.ignore_ready_future();
            co_return coroutine::exception(g.get_exception());
        }
        if (f.failed()) {
            auto ep = f.get_exception();
            if (try_catch<seastar::abort_requested_exception>(ep)) {
                // Not server_exception: drivers retry it on the next host, which would run a local sample elsewhere.
                co_return coroutine::exception(invalid("toppartitions aborted: the node is shutting down or the connection closed"));
            }
            co_return coroutine::exception(std::move(ep));
        }
        co_return g.get();
    }

public:
    toppartitions_impl() : command("toppartitions",
            {
                    {"local", boolean_type, true},
                    {"keyspace_name", utf8_type},
                    {"table_name", utf8_type},
                    {"duration", int32_type},
                    {"capacity", int32_type},
                    {"list_size", int32_type},
                    {"kind", utf8_type},
            },
            ::make_shared<const metadata>(std::vector<lw_shared_ptr<column_specification>>{
                    // The node sampled: drivers pick the node a statement goes to.
                    result_column("host_id", uuid_type),
                    result_column("keyspace_name", utf8_type),
                    result_column("table_name", utf8_type),
                    result_column("kind", utf8_type),
                    result_column("rank", int32_type),
                    result_column("partition_key", utf8_type),
                    result_column("count", long_type),
                    result_column("error", long_type),
            })) {
    }

    future<std::unique_ptr<result_set>> run(query_processor& qp, const service::client_state& state, const command_args& args,
            abort_source& as) const override {
        // Defaults match nodetool's own.
        auto ks = args.get<sstring>(param::keyspace_name);
        auto cf = args.get<sstring>(param::table_name);
        auto duration = std::chrono::milliseconds(args.get<int32_t>(param::duration).value_or(default_duration_ms));
        auto capacity = args.get<int32_t>(param::capacity).value_or(default_capacity);
        auto list_size = args.get<int32_t>(param::list_size).value_or(std::min(10, capacity));
        auto kind = args.get<sstring>(param::kind);

        if (!args.get<bool>(param::local).value_or(false)) {
            co_await coroutine::return_exception_ptr(invalid("Cluster-wide toppartitions is not supported yet, use local = true"));
        }
        if (cf && !ks) {
            co_await coroutine::return_exception_ptr(invalid("table_name requires keyspace_name"));
        }
        if (duration <= 0ms || duration > max_duration) {
            co_await coroutine::return_exception_ptr(invalid(format("duration must be in [1, {}] ms",
                    std::chrono::duration_cast<std::chrono::milliseconds>(max_duration).count())));
        }
        if (capacity <= 0 || size_t(capacity) > db::toppartitions_query::max_capacity) {
            co_await coroutine::return_exception_ptr(invalid(format("capacity must be in [1, {}]", db::toppartitions_query::max_capacity)));
        }
        if (list_size <= 0) {
            co_await coroutine::return_exception_ptr(invalid("list_size must be positive"));
        }
        if (list_size > capacity) {
            co_await coroutine::return_exception_ptr(invalid(format("list_size ({}) must not exceed capacity ({})", list_size, capacity)));
        }
        if (kind && *kind != "read" && *kind != "write") {
            co_await coroutine::return_exception_ptr(invalid(format("kind must be 'read' or 'write', not '{}'", *kind)));
        }

        auto& db = qp.proxy().get_db();
        std::unordered_set<std::tuple<sstring, sstring>, utils::tuple_hash> table_filters;
        std::unordered_set<sstring> keyspace_filters;
        if (cf) {
            if (!db.local().has_schema(*ks, *cf)) {
                co_await coroutine::return_exception_ptr(invalid(format("Unknown table {}.{}", *ks, *cf)));
            }
            table_filters.emplace(*ks, *cf);
        } else if (ks) {
            if (!db.local().has_keyspace(*ks)) {
                co_await coroutine::return_exception_ptr(invalid(format("Unknown keyspace {}", *ks)));
            }
            keyspace_filters.emplace(*ks);
        }

        constexpr auto priority = db::toppartitions_query::run_priority::superuser;
        auto slot = co_await db::toppartitions_query::try_reserve_run(priority);
        if (!slot) {
            // Not overloaded_exception: drivers retry that on the next host, which would run a local sample elsewhere.
            co_await coroutine::return_exception_ptr(invalid(format("Too many concurrent toppartitions runs on this node (max {}), try again later",
                    db::toppartitions_query::run_limit(priority))));
        }
        // A run holds one of the node's few run slots for its whole window, so say who holds them.
        auto user = state.user().value_or(auth::authenticated_user());
        tplog.info("starting: user={} client={} keyspace={} table={} duration={} capacity={} list_size={}", user, state.get_client_address(),
                ks.value_or("*"), cf.value_or("*"), duration, capacity, list_size);
        auto f = co_await coroutine::as_future(sample(db, std::move(table_filters), std::move(keyspace_filters), duration, list_size, capacity, as));
        tplog.info("finished: user={} client={} keyspace={} table={}{}", user, state.get_client_address(), ks.value_or("*"), cf.value_or("*"),
                f.failed() ? " (failed)" : "");
        if (f.failed()) {
            co_await coroutine::return_exception_ptr(f.get_exception());
        }
        auto results = f.get();

        auto host_id = uuid_type->decompose(qp.proxy().get_token_metadata_ptr()->get_topology().my_host_id().uuid());
        auto rs = std::make_unique<result_set>(::make_shared<metadata>(*result_metadata));
        // list_size applies per kind across all tables; ranks are numbered from 1 per (table, kind).
        std::map<std::tuple<sstring, sstring, std::string_view>, int32_t> ranks;
        for (std::string_view k : {"read", "write"}) {
            if (kind && *kind != k) {
                continue;
            }
            for (auto& r : co_await (k == "read" ? results.read : results.write).top_gently(list_size)) {
                auto& s = *r.item.schema;
                auto rank = ++ranks[{s.ks_name(), s.cf_name(), k}];
                rs->add_row(std::vector<bytes_opt>{
                        host_id,
                        utf8_type->decompose(s.ks_name()),
                        utf8_type->decompose(s.cf_name()),
                        utf8_type->decompose(sstring(k)),
                        int32_type->decompose(rank),
                        utf8_type->decompose(sstring(r.item)),
                        long_type->decompose(int64_t(r.count)),
                        long_type->decompose(int64_t(r.error)),
                });
                co_await coroutine::maybe_yield();
            }
        }
        // Freed only once the rows are built, so the results it holds stay within the limit; on failure, destroying it frees it.
        co_await slot.destroy();
        co_return rs;
    }
};

} // namespace

const command& toppartitions_command() {
    static thread_local const toppartitions_impl cmd;
    return cmd;
}

} // namespace cql3::commands
