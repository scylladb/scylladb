/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "cql3/commands/command.hh"

#include <array>
#include <map>

#include <seastar/core/coroutine.hh>
#include <seastar/core/sleep.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/coroutine/exception.hh>
#include <seastar/coroutine/maybe_yield.hh>

#include "audit/audit.hh"
#include "auth/authenticated_user.hh"
#include "cql3/column_specification.hh"
#include "cql3/query_processor.hh"
#include "cql3/result_set.hh"
#include "db/data_listeners.hh"
#include "db/system_keyspace.hh"
#include "exceptions/exceptions.hh"
#include "marshal_exception.hh"
#include "replica/database.hh"
#include "service/client_state.hh"
#include "service/storage_proxy.hh"
#include "utils/exceptions.hh"
#include "utils/log.hh"
#include "view_info.hh"

namespace cql3::commands {

namespace {

logging::logger tplog("toppartitions");

using namespace std::chrono_literals;

constexpr int32_t default_duration_ms = 5000;
// Bounds how long a role that is not a superuser keeps listeners on every shard.
constexpr auto max_non_superuser_duration = std::chrono::milliseconds(1min);
// Each run logs and scatters listeners to every shard, so short runs in a loop would flood the log.
constexpr auto min_non_superuser_duration = std::chrono::milliseconds(1s);
constexpr int32_t default_capacity = 256;

// Errors are returned through coroutine::return_exception_ptr() rather than thrown, which saves the unwinding.
std::exception_ptr invalid(sstring msg) {
    return std::make_exception_ptr(exceptions::invalid_request_exception(std::move(msg)));
}

std::exception_ptr unauthorized(sstring msg) {
    return std::make_exception_ptr(exceptions::unauthorized_exception(std::move(msg)));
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
                    result_column("keyspace_name", utf8_type),
                    result_column("table_name", utf8_type),
                    result_column("kind", utf8_type),
                    result_column("rank", int32_type),
                    result_column("partition_key", utf8_type),
                    result_column("count", long_type),
                    result_column("error", long_type),
            })) {
    }

    // A named user table needs only SELECT; all-tables, keyspace-wide and internal tables stay superuser-only.
    future<> check_access(query_processor& qp, const service::client_state& state, command_args& args) const override {
        if (co_await state.has_superuser()) {
            co_return;
        }
        std::optional<sstring> ks, cf;
        try {
            ks = args.get<sstring>(param::keyspace_name);
            cf = args.get<sstring>(param::table_name);
        } catch (const marshal_exception&) {
            // Malformed names must not be told apart from a missing permission.
        }
        auto& cfg = qp.proxy().get_db().local().get_config();
        if (!ks || !cf || ks->empty() || cf->empty() || replica::is_always_local_keyspace(*ks, audit::table_sink_configured(cfg))) {
            co_await coroutine::return_exception_ptr(unauthorized("EXECUTE COMMAND toppartitions can only be run by a superuser, "
                    "unless keyspace_name and table_name name a user table you have SELECT on."));
        }
        // Like client_state::ensure_not_anonymous(), without throwing.
        if (!state.user() || auth::is_anonymous(*state.user())) {
            co_await coroutine::return_exception_ptr(unauthorized("You have to be logged in and not anonymous to perform this request"));
        }
        // Resolve before the permission lookup yields, so a drop and recreate meanwhile is not authorized.
        auto& db = qp.proxy().get_db().local();
        auto s = db.has_schema(*ks, *cf) ? db.find_schema(*ks, *cf) : nullptr;
        // A null id matches nothing, so a table created during the lookup is not authorized.
        args.authorized_table = s ? s->id() : table_id();
        // Like SELECT: a view (or index) and a CDC log are authorized by their base table.
        auto cdc_base = s ? qp.db().get_cdc_base_table(*s) : nullptr;
        auto& auth_cf = s && s->is_view() ? s->view_info()->base_name() : (cdc_base ? cdc_base->cf_name() : *cf);
        co_await state.has_column_family_access(*ks, auth_cf, auth::permission::SELECT);
        auto duration = args.get<int32_t>(param::duration).value_or(default_duration_ms);
        if (duration > max_non_superuser_duration.count()) {
            co_await coroutine::return_exception_ptr(unauthorized(
                    format("Only a superuser can sample for more than {} ms", max_non_superuser_duration.count())));
        }
        if (duration < min_non_superuser_duration.count()) {
            co_await coroutine::return_exception_ptr(unauthorized(
                    format("Only a superuser can sample for less than {} ms", min_non_superuser_duration.count())));
        }
        // Capacity sizes two samplers on every shard for the whole window.
        if (args.get<int32_t>(param::capacity).value_or(default_capacity) > default_capacity) {
            co_await coroutine::return_exception_ptr(unauthorized(format("Only a superuser can use a capacity above {}", default_capacity)));
        }
    }

    future<std::unique_ptr<result_set>> run(query_processor& qp, const command_args& args, abort_source& as) const override {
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
        if (duration <= 0ms || duration > db::toppartitions_query::max_duration) {
            co_await coroutine::return_exception_ptr(invalid(format("duration must be in [1, {}] ms", db::toppartitions_query::max_duration.count())));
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
        // Unset for superusers, who may sample anything.
        auto& authorized_id = args.authorized_table;
        if (cf) {
            if (!db.local().has_schema(*ks, *cf)) {
                co_await coroutine::return_exception_ptr(invalid(format("Unknown table {}.{}", *ks, *cf)));
            }
            // The listeners resolve the name again; fail rather than sample a table recreated since check_access().
            if (authorized_id && db.local().find_uuid(*ks, *cf) != *authorized_id) {
                co_await coroutine::return_exception_ptr(invalid(format("Table {}.{} was created or recreated during the access check, try again", *ks, *cf)));
            }
            table_filters.emplace(*ks, *cf);
        } else if (ks) {
            if (!db.local().has_keyspace(*ks)) {
                co_await coroutine::return_exception_ptr(invalid(format("Unknown keyspace {}", *ks)));
            }
            keyspace_filters.emplace(*ks);
        }

        // check_access() sets authorized_table for every non-superuser.
        using enum db::toppartitions_query::run_priority;
        auto priority = authorized_id ? user : superuser;
        auto slot = co_await db::toppartitions_query::try_reserve_run(priority);
        if (!slot) {
            // Not overloaded_exception: drivers retry that on the next host, which would run a local sample elsewhere.
            co_await coroutine::return_exception_ptr(invalid(format("Too many concurrent toppartitions runs on this node (max {}), try again later",
                    db::toppartitions_query::run_limit(priority))));
        }
        // A run holds one of the node's few run slots for its whole window, so say who holds them.
        tplog.info("starting: keyspace={} table={} duration={} capacity={} list_size={} ({})", ks.value_or("*"), cf.value_or("*"),
                duration, capacity, list_size, authorized_id ? "user" : "superuser");
        auto f = co_await coroutine::as_future(sample(db, std::move(table_filters), std::move(keyspace_filters), duration, list_size, capacity, as));
        tplog.info("finished: keyspace={} table={}{}", ks.value_or("*"), cf.value_or("*"), f.failed() ? " (failed)" : "");
        if (f.failed()) {
            co_await coroutine::return_exception_ptr(f.get_exception());
        }
        auto results = f.get();
        // Free the slot before the response is sent; on failure, destroying it frees it.
        co_await slot.destroy();

        auto rs = std::make_unique<result_set>(::make_shared<metadata>(*result_metadata));
        // list_size applies per kind across all tables; ranks are numbered per (table, kind).
        std::map<std::tuple<sstring, sstring, std::string_view>, int32_t> ranks;
        for (std::string_view k : {"read", "write"}) {
            if (kind && *kind != k) {
                continue;
            }
            for (auto& r : co_await (k == "read" ? results.read : results.write).top_gently(list_size)) {
                auto& s = *r.item.schema;
                // Guards the short window between the check above and the listeners resolving the name.
                if (authorized_id && s.id() != *authorized_id) {
                    continue;
                }
                auto rank = ranks[{s.ks_name(), s.cf_name(), k}]++;
                rs->add_row(std::vector<bytes_opt>{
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
        co_return rs;
    }
};

} // namespace

const command& toppartitions_command() {
    static thread_local const toppartitions_impl cmd;
    return cmd;
}

} // namespace cql3::commands
