/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/cluster_config_manager.hh"

#include <algorithm>
#include <utility>

#include <seastar/core/coroutine.hh>
#include <seastar/core/sleep.hh>
#include <seastar/coroutine/exception.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/core/when_all.hh>

#include <fmt/chrono.h>
#include <fmt/ranges.h>

#include "cql3/query_processor.hh"
#include "cql3/untyped_result_set.hh"
#include "db/cluster_config_registry.hh"
#include "db/config.hh"
#include "db/schema_tables.hh"
#include "locator/topology.hh"
#include "replica/database.hh"
#include "utils/chunked_vector.hh"
#include "utils/on_internal_error.hh"
#include "service/paxos/paxos_state.hh"
#include "view_info.hh"

namespace db {

namespace {

logging::logger cluster_config_logger("cluster_config_manager");

// Backoff between retries when a full cache refresh fails transiently. Kept short
// so the cache converges quickly once the underlying read recovers; the wait is
// abortable, so shutdown is not delayed by it.
constexpr std::chrono::seconds refresh_retry_backoff{1};

}

cluster_config_manager::config_callback_registration::config_callback_registration(cluster_config_manager& owner, uint64_t callback_id) noexcept
    : _owner(&owner)
    , _callback_id(callback_id) {
}

cluster_config_manager::config_callback_registration::config_callback_registration(config_callback_registration&& other) noexcept
    : _owner(std::exchange(other._owner, nullptr))
    , _callback_id(std::exchange(other._callback_id, 0)) {
}

cluster_config_manager::config_callback_registration& cluster_config_manager::config_callback_registration::operator=(config_callback_registration&& other) noexcept {
    if (this != &other) {
        unregister();
        _owner = std::exchange(other._owner, nullptr);
        _callback_id = std::exchange(other._callback_id, 0);
    }
    return *this;
}

cluster_config_manager::config_callback_registration::~config_callback_registration() {
    unregister();
}

void cluster_config_manager::config_callback_registration::unregister() noexcept {
    if (!_owner) {
        return;
    }
    _owner->unregister_config_callback(_callback_id);
    _owner = nullptr;
    _callback_id = 0;
}

future<> cluster_config_manager::config_callback_registration::stop() {
    if (!_owner) {
        return make_ready_future<>();
    }
    auto& owner = *_owner;
    const auto callback_id = _callback_id;
    unregister();
    return owner.wait_for_callback_invocation(callback_id);
}

cluster_config_manager::config_change_listener::config_change_listener(cluster_config_manager& owner) noexcept
    : _owner(owner) {
}

void cluster_config_manager::config_change_listener::on_cluster_config_change() {
    // Purely synchronous: record the request and wake the refresh fiber. No future is
    // created here, so there is no detached continuation that could outlive the manager -
    // the fiber that does the actual work is joined by stop().
    _owner.request_refresh();
}

cluster_config_manager::cluster_config_manager(seastar::sharded<cluster_config_manager>& owner, replica::database& db, cql3::query_processor& qp)
    : _owner(owner)
    , _db(db)
    , _qp(qp)
    , _listener(*this) {
    // Only shard 0 needs the notification: schema merges notify every shard, but refresh
    // execution is coordinated on shard 0 regardless.
    if (this_shard_id() == 0) {
        _db.get_notifier().register_listener(&_listener);
        _listener_registered = true;
        _refresh_fiber = refresh_fiber();
    }
}

future<> cluster_config_manager::stop() {
    _stopping = true;
    // Wake any in-flight refresh retry-backoff so joining the fiber below does not wait
    // out the remaining backoff.
    if (!_abort_source.abort_requested()) {
        _abort_source.request_abort();
    }
    if (_listener_registered) {
        _listener_registered = false;
        co_await _db.get_notifier().unregister_listener(&_listener);
    }
    // Join the refresh fiber (started on shard 0 only; a ready future elsewhere). After
    // this, no refresh pass is in flight and none can start, so nothing coroutine-shaped
    // can touch this manager once stop() completes. Wake the fiber's wait first, and
    // release any refresh() caller still parked on the completion condition.
    _refresh_cv.signal();
    _refresh_done_cv.broadcast();
    co_await std::exchange(_refresh_fiber, make_ready_future<>());
    // Wake any wait_until_ready() waiter still parked on this shard; it observes _stopping
    // and fails with gate_closed_exception. stop() never marks the manager ready. Such
    // waiters hold the gate, so closing it below also waits for them to resume and exit.
    _ready_cv.broadcast();
    // Close the gate before touching _config_callbacks. A callback pass running under
    // apply_refresh() holds this shard's gate across its suspension points and
    // indexes into _config_callbacks after resuming, so clearing the vector first would leave
    // it reading freed storage.
    co_await _gate.close();
    // Empty the member before the entries are destroyed: a closure that owns a registration
    // unregisters it from its destructor.
    auto callbacks = std::exchange(_config_callbacks, {});
}

future<> cluster_config_manager::refresh() {
    return _owner.invoke_on(0, [] (cluster_config_manager& manager) -> future<> {
        manager._authoritative_refresh_enabled = true;
        manager.request_refresh();
        // Wait until a pass that started no earlier than this request completes, keeping
        // refresh()'s contract: when it resolves, every shard's cache reflects at least the
        // state as of the call. A transient pass failure keeps the generation unfinished, so
        // the wait spans the fiber's retries. Shutdown releases the waiter instead.
        const auto target_generation = manager._requested_refresh_generation;
        co_await manager._refresh_done_cv.when([&manager, target_generation] {
            return manager._stopping || manager._completed_refresh_generation >= target_generation;
        });
    });
}

future<> cluster_config_manager::wait_until_ready() {
    // Hold the gate across the wait. stop() wakes this waiter via _ready_cv, but the
    // coroutine resumes later, as a separate task; without the gate, stop() could complete
    // and the manager be destroyed before the waiter reads _stopping below.
    // Throws gate_closed_exception if stop() already closed the gate.
    auto gate_held = _gate.hold();
    co_await _ready_cv.when([this] { return _is_ready || _stopping; });
    // A stopping manager fails the wait even if it became ready first.
    if (_stopping) {
        throw seastar::gate_closed_exception();
    }
}

cluster_config_manager::config_callback_registration cluster_config_manager::register_config_callback(sstring config_name, config_callback_function on_change) {
    if (!db::cluster_config_registry::find(config_name)) {
        utils::on_internal_error(format("register_config_callback() called for '{}', which is not a registered cluster config option", config_name));
    }
    // A registration made before this shard's first pass is delivered by that pass, and one
    // made while a pass runs here is picked up by it (the pass re-reads the vector size).
    // One made between passes would otherwise get nothing until the next config write, so
    // it requests a pass of its own; change detection keeps that pass from re-delivering
    // what the other entries already got. Requested before the push_back so a failure here
    // leaves no entry behind; nothing yields between the two, so the pass cannot start in
    // between.
    if (_callback_pass_started && !_callbacks_in_progress) {
        request_refresh_from_this_shard(config_name);
    }
    const auto callback_id = ++_next_callback_id;
    _config_callbacks.push_back(config_callback{
        .id = callback_id,
        .config_name = std::move(config_name),
        .on_change = std::move(on_change),
        .registered = true,
    });
    // The handle's constructor is noexcept, so nothing past the push_back can fail and
    // leave an entry without an owner.
    return config_callback_registration(*this, callback_id);
}

// Requests a full pass: the cache reload on shard 0 and a callback sweep on every shard.
// That is more than the one new entry needs, but a late registration is rare and this
// reuses the only path that runs callbacks, so no second delivery path has to be
// serialized against the refresh fiber.
void cluster_config_manager::request_refresh_from_this_shard(std::string_view config_name) {
    if (this_shard_id() == 0) {
        request_refresh();
        return;
    }
    // Hop to shard 0 in the background, under this shard's gate so stop() joins the hop
    // before sharded<>::stop() can destroy the shard 0 instance. After stop() the request
    // is dropped: nothing would be delivered anyway.
    if (_gate.is_closed()) {
        return;
    }
    (void)with_gate(_gate, [this] {
        return _owner.invoke_on(0, [] (cluster_config_manager& manager) {
            manager.request_refresh();
        });
    }).handle_exception([config_name = sstring(config_name)] (std::exception_ptr ep) {
        cluster_config_logger.warn("Failed to request a cluster config refresh for a new '{}' callback,"
                " it is delivered on the next config change: {}", config_name, ep);
    });
}

void cluster_config_manager::request_refresh() {
    // Must run on shard 0, where the refresh fiber lives.
    if (this_shard_id() != 0) {
        utils::on_internal_error("cluster_config_manager::request_refresh() called off shard 0; "
                "the request would be lost, since only shard 0 runs the refresh fiber");
    }
    ++_requested_refresh_generation;
    _refresh_cv.signal();
}

future<> cluster_config_manager::refresh_fiber() {
    // Runs on shard 0 only, started at construction and joined by stop(). All refresh
    // execution funnels through this single fiber, which is also what serializes passes:
    // at most one is ever in flight, as run_config_callbacks() checks.
    //
    // A transient failure of a pass (load_caches()/apply_refresh()
    // throwing, e.g. an internal SELECT failing under load) must NOT drop the pending
    // request and leave every shard's cache stale until some unrelated later write
    // happens to trigger another refresh. A failed pass leaves the requested generation
    // unfinished, so after a short abortable backoff the wait condition is still true and
    // the pass re-runs. stop() fires _abort_source so the backoff wakes immediately.
    while (true) {
        co_await _refresh_cv.when([this] {
            // Startup latch: see _authoritative_refresh_enabled.
            return _stopping
                    || (_authoritative_refresh_enabled
                        && _completed_refresh_generation < _requested_refresh_generation);
        });
        if (_stopping) {
            co_return;
        }
        // Requests arriving while the pass below runs bump _requested_refresh_generation
        // and are handled by the next iteration; capturing the target up front is what
        // coalesces them into a single follow-up pass.
        const auto target_generation = _requested_refresh_generation;
        // Capture a failure rather than reacting in the catch handler: co_await
        // (the backoff below) is not permitted inside a catch block.
        std::exception_ptr failure;
        try {
            // Read the config tables once, on this shard: every read is a full scan of a
            // schema table (the keyspace and table tables can hold thousands of rows), so
            // scanning from every shard would multiply the work by the shard count only to
            // read back identical values. The loaded caches are then installed on every
            // shard, which also runs that shard's callbacks and opens its readiness
            // barrier - a single invoke_on_all covers all three stages, since none of them
            // needs cross-shard ordering.
            const auto caches = co_await load_caches();
            co_await _owner.invoke_on_all([&caches] (cluster_config_manager& manager) {
                return manager.apply_refresh(caches);
            });
            if (cluster_config_logger.is_enabled(logging::log_level::debug)) {
                auto format_values = [] (const config_map& values) {
                    std::vector<sstring> entries;
                    for (const auto& [name, value] : values) {
                        entries.push_back(fmt::format("{}={}", name, value));
                    }
                    return fmt::format("{{{}}}", fmt::join(entries, ", "));
                };
                auto format_scope = [&] (const auto& scope_values, auto&& format_key) {
                    std::vector<sstring> entries;
                    for (const auto& [key, values] : scope_values) {
                        entries.push_back(fmt::format("{}: {}", format_key(key), format_values(values)));
                    }
                    return fmt::format("{{{}}}", fmt::join(entries, ", "));
                };
                // The keyspace and table scopes can hold thousands of entries, so they are left out.
                cluster_config_logger.debug("Refreshed cluster config cache, cluster scope: {}, datacenter scope: {}, rack scope: {}, node scope: {}",
                        format_values(caches.cluster_configs),
                        format_scope(caches.dc_configs, [] (const sstring& dc) { return dc; }),
                        format_scope(caches.rack_configs, [] (const rack_key& key) { return fmt::format("{}/{}", std::get<0>(key), std::get<1>(key)); }),
                        format_scope(caches.node_configs, [] (const utils::UUID& id) { return fmt::to_string(id); }));
            }
        } catch (...) {
            failure = std::current_exception();
        }
        if (!failure) {
            _completed_refresh_generation = target_generation;
            _refresh_done_cv.broadcast();
            continue;
        }
        if (_stopping) {
            co_return;
        }
        cluster_config_logger.warn(
                "Failed to refresh cluster config cache, will retry in {}: {}",
                refresh_retry_backoff, failure);
        try {
            co_await seastar::sleep_abortable(refresh_retry_backoff, _abort_source);
        } catch (const seastar::sleep_aborted&) {
            co_return;
        }
    }
}

// Runs on every shard, invoked by the refresh fiber through a single invoke_on_all per
// pass: installs the caches loaded on the coordinating shard, runs this shard's callbacks
// against them, and opens this shard's readiness barrier.
future<> cluster_config_manager::apply_refresh(const scope_caches& caches) {
    // Enter THIS shard's gate. The refresh fiber only lives on shard 0, and holding shard
    // 0's gate says nothing about shard N: sharded<>::stop() runs stop() on all shards
    // concurrently, so without this the callback pass below could resume after this
    // shard's stop() had already torn down _config_callbacks.
    if (_gate.is_closed()) {
        co_return;
    }
    auto gate_held = _gate.hold();
    // Install the caches on this shard. The copy executes here, so the new maps are
    // allocated on this shard even though the source lives on the coordinating shard
    // (which keeps it alive for the duration of the invoke_on_all).
    _cluster_configs = caches.cluster_configs;
    _dc_configs = caches.dc_configs;
    _rack_configs = caches.rack_configs;
    _node_configs = caches.node_configs;
    _keyspace_configs = caches.keyspace_configs;
    _table_configs = caches.table_configs;

    co_await run_config_callbacks();
    signal_ready();
}

future<> cluster_config_manager::run_config_callbacks() {
    // Each shard fires only the callbacks registered on it (register_config_callback
    // stores per-shard). A callback registered on a single shard is invoked only there;
    // one registered on all shards is invoked on each.
    //
    // The local node's identity, used to resolve node-oriented options through the
    // node -> rack -> dc -> cluster precedence chain.
    lookup_context node_ctx;
    const auto& topology = _db.get_token_metadata().get_topology();
    node_ctx.dc_name = topology.get_datacenter();
    node_ctx.rack_name = topology.get_rack();
    node_ctx.node_uuid = topology.my_host_id().uuid();

    // At most one callback pass runs per shard at a time: all refresh execution happens
    // in shard 0's refresh_fiber(), which awaits this pass before starting the next one.
    if (_callbacks_in_progress) {
        utils::on_internal_error("cluster config callback pass started while a previous pass is still running");
    }
    _callbacks_in_progress = true;
    _callback_pass_started = true;
    auto cleanup_callbacks = seastar::defer([this] noexcept {
        _callbacks_in_progress = false;
        sweep_unregistered_callbacks();
    });

    // The size is re-read on every iteration: callbacks registered while this pass runs are
    // appended at the end and delivered by this same pass. The vector never shrinks during
    // a pass: unregistration only clears the registered flag and the sweep waits for the
    // pass to end.
    for (size_t callback_idx = 0; callback_idx < _config_callbacks.size(); ++callback_idx) {
        if (!_config_callbacks[callback_idx].registered) {
            continue;
        }
        auto config_name = _config_callbacks[callback_idx].config_name;
        // Copy the callback closure into this frame before awaiting it: a callback that
        // suspends must not hold a reference into _config_callbacks, since a concurrent
        // register_config_callback() can push_back and reallocate the vector, moving the
        // stored closure away.
        auto on_change = _config_callbacks[callback_idx].on_change;
        // Registration checks the option exists; only clear_test_only_options_on_all_shards()
        // can remove it afterwards.
        const auto* opt = db::cluster_config_registry::find(config_name);
        if (!opt) {
            continue;
        }
        const bool table_oriented = db::cluster_config_registry::is_table_oriented(*opt);

        // A table-oriented option resolves per table (table -> keyspace -> cluster), so
        // there is one target per table; a node-oriented one has the local node as its
        // single target.
        utils::chunked_vector<lookup_context> contexts;
        if (table_oriented) {
            _db.get_tables_metadata().for_each_table([&] (table_id, lw_shared_ptr<replica::table> t) {
                const auto& s = t->schema();
                lookup_context ctx;
                ctx.keyspace_name = s->ks_name();
                ctx.table_name = s->cf_name();
                contexts.push_back(std::move(ctx));
            });
        } else {
            contexts.push_back(node_ctx);
        }

        // The values delivered (or confirmed unchanged) by this pass. Replaces the
        // callback's last_pushed at the end, so entries for targets that no longer exist
        // (dropped tables) are pruned instead of accumulating.
        callback_values pushed_this_pass;
        pushed_this_pass.reserve(contexts.size());
        for (const auto& ctx : contexts) {
            // There is one context per table on this shard and the body below only
            // suspends when a target's value changed, so on a steady-state pass this
            // loop would otherwise run synchronously over thousands of tables, once
            // per registered callback.
            co_await coroutine::maybe_yield();
            // Re-checked after every suspension, including the previous target's on_change():
            // a callback unregistered meanwhile is not invoked again in this pass.
            if (!_config_callbacks[callback_idx].registered) {
                break;
            }
            auto resolved = resolve_config(config_name, ctx);
            auto target = callback_target_key(ctx.keyspace_name.value_or(""), ctx.table_name.value_or(""));
            // This is where a change is detected: the callback is invoked only when the
            // resolved value for this target differs from the value last delivered to it.
            // A target with no recorded value (a fresh registration, or a table created
            // since the last pass) always fires, so the consumer learns its initial state:
            // an effective value when one resolves, std::nullopt when it should restore its
            // own default. A pass that fails midway is retried without having committed
            // pushed_this_pass, so it may re-deliver a value - the callback is required to
            // be idempotent.
            const auto& last_pushed = _config_callbacks[callback_idx].last_pushed;
            if (auto it = last_pushed.find(target); it == last_pushed.end() || it->second != resolved) {
                // Looked up again after every suspension: clear_test_only_options_on_all_shards()
                // frees the entry the previous lookup pointed to.
                opt = db::cluster_config_registry::find(config_name);
                if (!opt) {
                    break;
                }
                _invoking_callback_id = _config_callbacks[callback_idx].id;
                auto invocation_done = seastar::defer([this] noexcept {
                    _invoking_callback_id = 0;
                    if (auto done = std::exchange(_invocation_done, std::nullopt)) {
                        done->set_value();
                    }
                });
                co_await on_change(*opt, ctx, resolved);
            }
            pushed_this_pass.emplace(std::move(target), std::move(resolved));
        }
        // Re-index rather than holding a reference across the awaits above: a concurrent
        // registration may have reallocated the vector.
        if (_config_callbacks[callback_idx].registered) {
            _config_callbacks[callback_idx].last_pushed = std::move(pushed_this_pass);
        }
    }
}

void cluster_config_manager::unregister_config_callback(uint64_t callback_id) noexcept {
    for (auto& callback : _config_callbacks) {
        if (callback.id == callback_id) {
            callback.registered = false;
            break;
        }
    }

    if (!_callbacks_in_progress) {
        sweep_unregistered_callbacks();
    }
}

// The returned future does not refer to the manager, so a waiter may resume after the
// manager is stopped.
future<> cluster_config_manager::wait_for_callback_invocation(uint64_t callback_id) {
    if (_invoking_callback_id != callback_id) {
        return make_ready_future<>();
    }
    if (!_invocation_done) {
        _invocation_done.emplace();
    }
    return _invocation_done->get_shared_future();
}

void cluster_config_manager::sweep_unregistered_callbacks() noexcept {
    // Removes the unregistered entries, destroying each one only after it has left the
    // vector: a closure may own another registration, whose destructor re-enters
    // unregister_config_callback() and sweeps again.
    std::stable_partition(_config_callbacks.begin(), _config_callbacks.end(), [] (const config_callback& callback) {
        return callback.registered;
    });
    while (!_config_callbacks.empty() && !_config_callbacks.back().registered) {
        config_callback removed;
        std::swap(removed, _config_callbacks.back());
        _config_callbacks.pop_back();
    }
}

future<cluster_config_manager::scope_caches> cluster_config_manager::load_caches() {
    scope_caches caches;

    // Scan one config table and hand each non-empty row's configs map to `store`,
    // which keys it into the right scope map. `query` and `store` are taken by
    // value so they outlive the internal query across the co_await.
    auto load_scope = [this] (sstring query, auto store) -> future<> {
        auto rows = co_await _qp.execute_internal(query, cql3::query_processor::cache_internal::no);
        for (const auto& row : *rows) {
            // The keyspace and table scans can return thousands of rows.
            co_await coroutine::maybe_yield();
            if (!row.has("configs")) {
                continue;
            }
            auto configs = row.template get_map<sstring, sstring>("configs");
            if (configs.empty()) {
                continue;
            }
            store(row, config_map(configs.begin(), configs.end()));
        }
    };

    // The six scans are independent and each is a full scan of its table, so run them
    // concurrently rather than back to back. Each store callback fills a distinct member
    // of `caches`, so they never step on one another.
    co_await when_all_succeed(
            load_scope(
                    format("SELECT cluster_name, configs FROM {}.{} WHERE cluster_name = '{}'",
                            schema_tables::v3::NAME, schema_tables::v3::SCYLLA_CLUSTERS, schema_tables::CLUSTER_CONFIG_SINGLETON_KEY),
                    [&caches] (const auto&, config_map m) { caches.cluster_configs.insert(m.begin(), m.end()); }),
            load_scope(
                    format("SELECT dc_name, configs FROM {}.{}", schema_tables::v3::NAME, schema_tables::v3::SCYLLA_DATACENTERS),
                    [&caches] (const auto& row, config_map m) { caches.dc_configs.emplace(row.template get_as<sstring>("dc_name"), std::move(m)); }),
            load_scope(
                    format("SELECT dc_name, rack_name, configs FROM {}.{}", schema_tables::v3::NAME, schema_tables::v3::SCYLLA_RACKS),
                    [&caches] (const auto& row, config_map m) {
                        caches.rack_configs.emplace(
                                std::make_tuple(row.template get_as<sstring>("dc_name"), row.template get_as<sstring>("rack_name")),
                                std::move(m));
                    }),
            load_scope(
                    format("SELECT host_id, configs FROM {}.{}", schema_tables::v3::NAME, schema_tables::v3::SCYLLA_NODES),
                    [&caches] (const auto& row, config_map m) { caches.node_configs.emplace(row.template get_as<utils::UUID>("host_id"), std::move(m)); }),
            load_scope(
                    format("SELECT keyspace_name, configs FROM {}.{}", schema_tables::v3::NAME, schema_tables::v3::SCYLLA_KEYSPACES),
                    [&caches] (const auto& row, config_map m) { caches.keyspace_configs.emplace(row.template get_as<sstring>("keyspace_name"), std::move(m)); }),
            load_scope(
                    format("SELECT keyspace_name, table_name, configs FROM {}.{}", schema_tables::v3::NAME, schema_tables::v3::SCYLLA_TABLES),
                    [&caches] (const auto& row, config_map m) {
                        caches.table_configs.emplace(
                                std::make_tuple(row.template get_as<sstring>("keyspace_name"), row.template get_as<sstring>("table_name")),
                                std::move(m));
                    }));

    co_return caches;
}

void cluster_config_manager::signal_ready() {
    _is_ready = true;
    _ready_cv.broadcast();
}

std::optional<sstring> cluster_config_manager::get_config_for(const config_map& configs, std::string_view config_name) const {
    auto it = configs.find(sstring(config_name));
    if (it == configs.end()) {
        return std::nullopt;
    }
    return it->second;
}

std::optional<sstring> cluster_config_manager::get_cluster_config(std::string_view config_name) const {
    return get_config_for(_cluster_configs, config_name);
}

std::optional<sstring> cluster_config_manager::get_dc_config(std::string_view dc_name, std::string_view config_name) const {
    return lookup_in_scope(_dc_configs, sstring(dc_name), config_name);
}

std::optional<sstring> cluster_config_manager::get_rack_config(std::string_view dc_name, std::string_view rack_name, std::string_view config_name) const {
    return lookup_in_scope(_rack_configs, std::make_tuple(sstring(dc_name), sstring(rack_name)), config_name);
}

std::optional<sstring> cluster_config_manager::get_node_config(const utils::UUID& node_uuid, std::string_view config_name) const {
    return lookup_in_scope(_node_configs, node_uuid, config_name);
}

std::optional<sstring> cluster_config_manager::get_keyspace_config(std::string_view keyspace_name, std::string_view config_name) const {
    return lookup_in_scope(_keyspace_configs, sstring(keyspace_name), config_name);
}

std::optional<sstring> cluster_config_manager::get_table_config(std::string_view keyspace_name, std::string_view table_name, std::string_view config_name) const {
    return lookup_in_scope(_table_configs, std::make_tuple(sstring(keyspace_name), sstring(table_name)), config_name);
}

std::optional<sstring> cluster_config_manager::resolve_config(std::string_view config_name, const lookup_context& ctx) const {
    // A lookup context must address a single resolution domain: either the table-oriented
    // chain (keyspace/table) or the node-oriented chain (dc/rack/node), both sharing the
    // cluster fallback. Mixing them would interleave two independent precedence chains.
    const bool has_table_oriented = ctx.keyspace_name.has_value() || ctx.table_name.has_value();
    const bool has_node_oriented = ctx.dc_name.has_value() || ctx.rack_name.has_value() || ctx.node_uuid.has_value();
    if (has_table_oriented && has_node_oriented) {
        utils::on_internal_error(format(
                "cluster config lookup context for '{}' mixes table-oriented and node-oriented targets", config_name));
    }

    // Table-oriented chain: table -> keyspace -> cluster.
    if (ctx.keyspace_name) {
        if (ctx.table_name) {
            if (auto value = get_table_config(*ctx.keyspace_name, *ctx.table_name, config_name)) {
                return value;
            }
        }
        if (auto value = get_keyspace_config(*ctx.keyspace_name, config_name)) {
            return value;
        }
    } else if (has_node_oriented) {
        // Node-oriented chain: node -> rack -> datacenter -> cluster.
        if (ctx.node_uuid) {
            if (auto value = get_node_config(*ctx.node_uuid, config_name)) {
                return value;
            }
        }
        if (ctx.dc_name) {
            if (ctx.rack_name) {
                if (auto value = get_rack_config(*ctx.dc_name, *ctx.rack_name, config_name)) {
                    return value;
                }
            }
            if (auto value = get_dc_config(*ctx.dc_name, config_name)) {
                return value;
            }
        }
    }
    return get_cluster_config(config_name);
}

namespace {

// A db_config option's effective value lives in db::config, and its fallback when no scope
// stores an override is the node's own db::config value rather than the registry default,
// so the typed accessors would hand a consumer the wrong value for it.
void check_not_db_config(const cluster_config_registry::option& opt) {
    if (opt.kind == cluster_config_registry::option_kind::db_config) {
        utils::on_internal_error(format(
                "cluster config '{}' is backed by db::config; read it through db::config, not the manager",
                opt.name));
    }
}

}

std::optional<cluster_config_manager::lookup_context> cluster_config_manager::table_lookup_context(table_id table) const {
    auto t = _db.get_tables_metadata().get_table_if_exists(table);
    if (!t) {
        return std::nullopt;
    }
    auto s = t->schema();
    return lookup_context{
        .keyspace_name = s->ks_name(),
        .table_name = s->cf_name(),
    };
}

// The option named by a resolve_*_table_config() call. The name comes from the consumer's
// code (cluster_config_registry::option_name), never from user input, so an unknown name is
// a programming error. Looked up per call rather than cached by the consumer: tests that
// inject registry options invalidate pointers handed out earlier.
static const cluster_config_registry::option& find_registered_option(std::string_view config_name) {
    const auto* opt = cluster_config_registry::find(config_name);
    if (!opt) {
        utils::on_internal_error(format("'{}' is not a registered cluster config option", config_name));
    }
    return *opt;
}

// The stored value for a table, or nullopt when the table is no longer in the local schema or
// no scope in the chain stores one. The *_no_default() accessors return that absence as it
// is; the per-table resolve_*_config() accessors hand it to the registry's converter, which
// substitutes the option's registered default.
std::optional<sstring> cluster_config_manager::stored_table_config(std::string_view config_name, table_id table) const {
    auto ctx = table_lookup_context(table);
    if (!ctx) {
        return std::nullopt;
    }
    return resolve_config(config_name, *ctx);
}

std::optional<bool> cluster_config_manager::resolve_boolean_config_no_default(std::string_view config_name, table_id table) const {
    const auto& opt = find_registered_option(config_name);
    check_not_db_config(opt);
    auto value = stored_table_config(config_name, table);
    if (!value) {
        return std::nullopt;
    }
    return cluster_config_registry::to_boolean(opt, value);
}

std::optional<int64_t> cluster_config_manager::resolve_integer_config_no_default(std::string_view config_name, table_id table) const {
    const auto& opt = find_registered_option(config_name);
    check_not_db_config(opt);
    auto value = stored_table_config(config_name, table);
    if (!value) {
        return std::nullopt;
    }
    return cluster_config_registry::to_integer(opt, value);
}

// An option's default is compiled in, so these are usable before the cluster enables the
// registry feature. Until then no scope can store an override for it (the ALTER path
// rejects the option), so resolution yields absence and these return the default, which is
// the value the node should be using anyway.
bool cluster_config_manager::resolve_boolean_config(const cluster_config_registry::option& opt, const lookup_context& ctx) const {
    check_not_db_config(opt);
    return cluster_config_registry::to_boolean(opt, resolve_config(opt.name, ctx));
}

int64_t cluster_config_manager::resolve_integer_config(const cluster_config_registry::option& opt, const lookup_context& ctx) const {
    check_not_db_config(opt);
    return cluster_config_registry::to_integer(opt, resolve_config(opt.name, ctx));
}

double cluster_config_manager::resolve_floating_point_config(const cluster_config_registry::option& opt, const lookup_context& ctx) const {
    check_not_db_config(opt);
    return cluster_config_registry::to_floating_point(opt, resolve_config(opt.name, ctx));
}

sstring cluster_config_manager::resolve_text_config(const cluster_config_registry::option& opt, const lookup_context& ctx) const {
    check_not_db_config(opt);
    return cluster_config_registry::to_text(opt, resolve_config(opt.name, ctx));
}

int64_t cluster_config_manager::resolve_integer_config(std::string_view config_name, table_id table) const {
    const auto& opt = find_registered_option(config_name);
    check_not_db_config(opt);
    return cluster_config_registry::to_integer(opt, stored_table_config(config_name, table));
}

double cluster_config_manager::resolve_floating_point_config(std::string_view config_name, table_id table) const {
    const auto& opt = find_registered_option(config_name);
    check_not_db_config(opt);
    return cluster_config_registry::to_floating_point(opt, stored_table_config(config_name, table));
}

static future<> do_plug_aggregated_metrics(sharded<replica::database>& db, sharded<cluster_config_manager>& ccm,
        sharded<cluster_config_manager::config_callback_registration>& callbacks) {
    co_await db.invoke_on_all([&ccm] (replica::database& db) {
        db.plug_aggregated_metrics([&ccm = ccm.local()] (const schema& s) -> std::optional<bool> {
            const auto* opt = cluster_config_registry::find(cluster_config_registry::option_name::aggregated_metrics);
            if (!opt) {
                return std::nullopt;
            }
            // Views and Paxos state tables can't hold an override, so they follow their base table.
            // Resolved by name: a table being created isn't in the database's table list yet.
            sstring table_name = s.cf_name();
            if (s.is_view()) {
                table_name = s.view_info()->base_name();
            } else if (auto base = service::paxos::paxos_store::try_get_base_table(s.cf_name())) {
                table_name = sstring(*base);
            }
            auto value = ccm.resolve_config(opt->name, {.keyspace_name = s.ks_name(), .table_name = std::move(table_name)});
            return value ? std::optional(cluster_config_registry::to_boolean(*opt, value)) : std::nullopt;
        });
    });
    co_await callbacks.start();
    co_await callbacks.invoke_on_all([&db, &ccm] (cluster_config_manager::config_callback_registration& registration) {
        auto& local_db = db.local();
        registration = ccm.local().register_config_callback(sstring(cluster_config_registry::option_name::aggregated_metrics),
                [&local_db] (const cluster_config_registry::option&, const cluster_config_manager::lookup_context& ctx, std::optional<sstring>) {
            if (!ctx.keyspace_name || !ctx.table_name || !local_db.has_schema(*ctx.keyspace_name, *ctx.table_name)) {
                return make_ready_future<>();
            }
            // A failed switch leaves the table without per-table metrics until the option changes
            // again. Not rethrown: it would fail the whole pass, holding back every other option on
            // this shard.
            auto apply = [&local_db] (replica::table& t) {
                try {
                    t.set_aggregated_metrics(local_db.aggregated_metrics(*t.schema()));
                } catch (...) {
                    cluster_config_logger.warn("Failed to apply aggregated_metrics to {}.{}: {}",
                            t.schema()->ks_name(), t.schema()->cf_name(), std::current_exception());
                }
            };
            // The delivered value is this target's own chain; views and the Paxos state table follow
            // their base instead, and a base table's override reaches them only through this.
            try {
                auto& t = local_db.find_column_family(*ctx.keyspace_name, *ctx.table_name);
                apply(t);
                for (const auto& v : t.views()) {
                    if (local_db.column_family_exists(v->id())) {
                        apply(local_db.find_column_family(v->id()));
                    }
                }
                const auto paxos_table = service::paxos::paxos_store::state_table_name(*ctx.table_name);
                if (local_db.has_schema(*ctx.keyspace_name, paxos_table)) {
                    apply(local_db.find_column_family(*ctx.keyspace_name, paxos_table));
                }
            } catch (...) {
                cluster_config_logger.warn("Failed to apply aggregated_metrics to {}.{}: {}",
                        *ctx.keyspace_name, *ctx.table_name, std::current_exception());
            }
            return make_ready_future<>();
        });
    });
}

future<> plug_aggregated_metrics(sharded<replica::database>& db, sharded<cluster_config_manager>& ccm,
        sharded<cluster_config_manager::config_callback_registration>& callbacks) {
    std::exception_ptr ex;
    try {
        co_await do_plug_aggregated_metrics(db, ccm, callbacks);
    } catch (...) {
        ex = std::current_exception();
    }
    if (ex) {
        // Callers install the unplug defer only on success, so undo a partial plug here.
        co_await unplug_aggregated_metrics(db, callbacks);
        co_await coroutine::return_exception_ptr(std::move(ex));
    }
}

future<> unplug_aggregated_metrics(sharded<replica::database>& db,
        sharded<cluster_config_manager::config_callback_registration>& callbacks) {
    co_await callbacks.stop();
    co_await db.invoke_on_all([] (replica::database& db) {
        db.unplug_aggregated_metrics();
    });
}

}
