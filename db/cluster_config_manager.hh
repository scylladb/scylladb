/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <functional>
#include <optional>
#include <string_view>
#include <tuple>
#include <cstdint>
#include <vector>

#include <absl/container/flat_hash_map.h>

#include <seastar/core/abort_source.hh>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/shared_future.hh>

#include "db/timeout_clock.hh"
#include "schema/schema_fwd.hh"
#include "service/migration_listener.hh"
#include "seastarx.hh"
#include "utils/UUID.hh"
#include "utils/config_file.hh"
#include "utils/hash.hh"

namespace cql3 {
class query_processor;
}

namespace replica {
class database;
}

namespace db {

class config;

namespace cluster_config_registry {
struct option;
enum class scope : uint8_t;
}

class cluster_config_manager : public peering_sharded_service<cluster_config_manager> {
public:
    struct lookup_context {
        std::optional<sstring> dc_name;
        std::optional<sstring> rack_name;
        std::optional<utils::UUID> node_uuid;
        std::optional<sstring> keyspace_name;
        std::optional<sstring> table_name;
    };

    cluster_config_manager(seastar::sharded<cluster_config_manager>& owner, replica::database& db, cql3::query_processor& qp);

    future<> stop();
    future<> refresh();
    future<> wait_until_ready();
    bool is_ready() const noexcept { return _is_ready; }

    std::optional<sstring> resolve_config(std::string_view config_name, const lookup_context& ctx) const;

    // The override resolve_config() returns together with the scope that stores it. Both
    // are disengaged when no scope in the chain stores an override.
    struct resolved_config {
        std::optional<sstring> value;
        std::optional<cluster_config_registry::scope> source;
    };
    resolved_config resolve_config_with_source(std::string_view config_name, const lookup_context& ctx) const;

    // Waits until the manager is ready and every refresh requested before the call has been
    // applied on all shards, so that a reader of the cache does not see state older than the
    // schema this node has merged. Returns at once while refreshes are not enabled (before
    // the startup refresh(), and always in maintenance mode): the node applies no override
    // then and the cache is empty. Can be called on any shard. Throws
    // seastar::condition_variable_timed_out at `timeout`, gate_closed_exception on shutdown.
    future<> wait_for_requested_refresh(db::timeout_clock::time_point timeout);

    // Resolve a table-oriented option for a table, by name, in the option's native type,
    // without substituting the registered default: these report absence where the
    // resolve_*_config() accessors below would return the default. That is what a consumer
    // keeping a fallback of its own (a scylla.yaml setting) needs to tell "nobody set this"
    // from "set to the default". Absence means no scope stores an override, or the table is
    // no longer in the local schema (dropped since the caller sampled its id); the consumer
    // applies the same fallback either way. A `config_name` that is not a registered option
    // is an internal error, not absence.
    std::optional<bool> resolve_boolean_config_no_default(std::string_view config_name, table_id table) const;
    std::optional<int64_t> resolve_integer_config_no_default(std::string_view config_name, table_id table) const;

    // Resolve an option and return its effective value in the option's native type, falling
    // back to the default registered for it when no scope in the chain stores an override.
    // These are what a consuming subsystem normally calls: unlike resolve_config(), which
    // reports absence so callers that need to distinguish "no override" (DESCRIBE, validation)
    // can, these always yield a usable value, and the default comes from the registry rather
    // than from the call site.
    //
    // `opt` is a registry entry (cluster_config_registry::find()), looked up once by the
    // consumer rather than by name on every read. Its type must match the accessor.
    bool resolve_boolean_config(const cluster_config_registry::option& opt, const lookup_context& ctx) const;
    int64_t resolve_integer_config(const cluster_config_registry::option& opt, const lookup_context& ctx) const;
    double resolve_floating_point_config(const cluster_config_registry::option& opt, const lookup_context& ctx) const;
    sstring resolve_text_config(const cluster_config_registry::option& opt, const lookup_context& ctx) const;

    // The same for a table, by name: the counterpart of the *_no_default() accessors above
    // for a consumer that has no fallback of its own. A table no longer in the local schema
    // gets the default too. A `config_name` that is not a registered option is an internal
    // error, since there would be no default to give.
    int64_t resolve_integer_config(std::string_view config_name, table_id table) const;
    double resolve_floating_point_config(std::string_view config_name, table_id table) const;

    // A consumer registers a callback to be told the effective value of an option for each
    // target the option resolves for: once initially, and again whenever a refresh pass finds
    // the value changed since the one last delivered. A table-oriented option has one target
    // per table, so a keyspace-scope value reaches the callback only once a table exists in
    // that keyspace; a node-oriented option has the local node as its single target. The
    // callback receives the option's registry entry and the resolved text, or std::nullopt
    // when no scope stores an override and the consumer should use the registered default
    // (the registry's to_* converters, given the entry, do that). Registering for an option
    // the registry does not know is an internal error.
    //
    // The initial delivery does not depend on when the consumer registers: a registration
    // made before the startup refresh is delivered by it, a later one requests a refresh
    // pass of its own. Either way the delivery is asynchronous, so a consumer keeps its own
    // default until it arrives.
    //
    // The callback is registered on, and invoked only on, the calling shard. The caller owns
    // its safety there: captures must be valid on that shard until the registration is stopped
    // (see config_callback_registration). Register
    // on every shard (invoke_on_all) for per-shard behavior, or on one shard to fire once. A
    // pass that fails midway is retried and re-delivers what the failed pass delivered, so the
    // callback must be idempotent.
    using config_callback_function = std::function<future<>(const cluster_config_registry::option&, const lookup_context&, std::optional<sstring>)>;

    // Owns one registered callback. unregister() and the destructor only prevent further
    // invocations: one that is suspended at that point keeps running. A consumer whose
    // callback can suspend and uses state that is destroyed before the manager stops must
    // await stop() before destroying that state.
    class config_callback_registration {
    public:
        config_callback_registration() noexcept = default;
        config_callback_registration(const config_callback_registration&) = delete;
        config_callback_registration& operator=(const config_callback_registration&) = delete;
        config_callback_registration(config_callback_registration&& other) noexcept;
        config_callback_registration& operator=(config_callback_registration&& other) noexcept;
        ~config_callback_registration();

        void unregister() noexcept;
        // Unregisters and waits for an invocation of the callback that is in flight. When
        // it resolves the callback is not running and is not invoked again; the manager
        // may destroy the closure later. Must not be awaited from inside the callback
        // itself: use unregister() there.
        future<> stop();

    private:
        friend class cluster_config_manager;
        config_callback_registration(cluster_config_manager& owner, uint64_t callback_id) noexcept;

        cluster_config_manager* _owner = nullptr;
        uint64_t _callback_id = 0;
    };

    config_callback_registration register_config_callback(sstring config_name, config_callback_function on_change);

private:
    using config_map = absl::flat_hash_map<sstring, sstring>;
    using rack_key = std::tuple<sstring, sstring>;
    using table_key = std::tuple<sstring, sstring>;
    // A callback invocation target: (keyspace, table) for a table-oriented option, a single
    // empty key for a node-oriented one (whose only target is the local node).
    using callback_target_key = std::tuple<sstring, sstring>;
    using callback_values = absl::flat_hash_map<callback_target_key, std::optional<sstring>, utils::tuple_hash>;

    // One refresh pass's fully loaded view of every config table. Loaded once per pass on
    // the coordinating shard (load_caches) and then copied onto each shard (apply_refresh),
    // so the full-scan reads run once per pass instead of once per shard.
    struct scope_caches {
        config_map cluster_configs;
        absl::flat_hash_map<sstring, config_map> dc_configs;
        absl::flat_hash_map<rack_key, config_map, utils::tuple_hash> rack_configs;
        absl::flat_hash_map<utils::UUID, config_map> node_configs;
        absl::flat_hash_map<sstring, config_map> keyspace_configs;
        absl::flat_hash_map<table_key, config_map, utils::tuple_hash> table_configs;
    };

    // Listens for schema merges that touched a cluster-config table. Registered on shard 0
    // only: the notification fires on every shard, but a refresh is coordinated from shard 0
    // anyway, so registering everywhere would just trigger smp_count identical refreshes.
    //
    // The notification handler is purely synchronous: it records the request and wakes the
    // manager's refresh fiber. It never creates a future, so there is no dropped continuation
    // whose lifetime the manager would have to reason about.
    class config_change_listener final : public service::migration_listener::empty_listener {
    public:
        explicit config_change_listener(cluster_config_manager& owner) noexcept;
        void on_cluster_config_change() override;

    private:
        cluster_config_manager& _owner;
    };

    struct config_callback {
        uint64_t id = 0;
        sstring config_name;
        config_callback_function on_change;
        bool registered = true;
        // The value last delivered to on_change for each target the option resolves for.
        // A refresh pass invokes the callback only for targets whose resolved value differs
        // from the entry here (or that have no entry yet); entries for targets that
        // disappear (dropped tables) are pruned at the end of each pass.
        callback_values last_pushed;
    };

    void request_refresh();
    void request_refresh_from_this_shard(std::string_view config_name);
    future<> refresh_fiber();
    future<scope_caches> load_caches();
    future<> apply_refresh(const scope_caches& caches);
    future<> run_config_callbacks();
    void unregister_config_callback(uint64_t callback_id) noexcept;
    future<> wait_for_callback_invocation(uint64_t callback_id);
    void sweep_unregistered_callbacks() noexcept;

    void signal_ready();
    std::optional<sstring> get_config_for(const config_map& configs, std::string_view config_name) const;

    // Per-scope lookups used by resolve_config(). Deliberately private: a consumer reads an
    // option through resolve_config() or the typed resolve_*_config() accessors, so no call
    // site can consult a single scope and bypass the precedence chain.
    std::optional<sstring> get_cluster_config(std::string_view config_name) const;
    std::optional<sstring> get_dc_config(std::string_view dc_name, std::string_view config_name) const;
    std::optional<sstring> get_rack_config(std::string_view dc_name, std::string_view rack_name, std::string_view config_name) const;
    std::optional<sstring> get_node_config(const utils::UUID& node_uuid, std::string_view config_name) const;
    std::optional<sstring> get_keyspace_config(std::string_view keyspace_name, std::string_view config_name) const;
    std::optional<sstring> get_table_config(std::string_view keyspace_name, std::string_view table_name, std::string_view config_name) const;

    // The lookup context addressing a table's table-oriented chain (table -> keyspace ->
    // cluster), or nullopt when the table is not in the local schema. Private so a consumer
    // holding a table_id reads through the typed resolve_*_table_config() accessors rather
    // than assembling a context itself.
    std::optional<lookup_context> table_lookup_context(table_id table) const;
    std::optional<sstring> stored_table_config(std::string_view config_name, table_id table) const;

    // Look up `config_name` in a keyed scope map (dc/rack/node/keyspace/table):
    // nullopt if the key is absent or holds no such override. Shared by the
    // get_*_config accessors so every scope handles a miss identically.
    template <typename Map, typename Key>
    std::optional<sstring> lookup_in_scope(const Map& scope_map, const Key& key, std::string_view config_name) const {
        auto it = scope_map.find(key);
        if (it == scope_map.end()) {
            return std::nullopt;
        }
        return get_config_for(it->second, config_name);
    }

private:
    seastar::sharded<cluster_config_manager>& _owner;
    replica::database& _db;
    cql3::query_processor& _qp;

    config_change_listener _listener;
    bool _listener_registered = false;
    gate _gate;
    // Fired by stop() so a refresh retry-backoff (refresh_fiber) wakes promptly instead of
    // delaying shutdown by the remaining backoff.
    abort_source _abort_source;
    // All refresh execution happens in one long-lived fiber on shard 0, started at
    // construction and joined by stop(). request_refresh() bumps
    // _requested_refresh_generation and signals _refresh_cv; the fiber runs passes until
    // _completed_refresh_generation catches up, so requests arriving during a pass coalesce
    // into a single follow-up pass. Owning the background work as a joined member future -
    // rather than detaching a continuation per notification - makes the lifetime structural:
    // the fiber is provably finished before the manager is destroyed.
    future<> _refresh_fiber = make_ready_future<>();
    condition_variable _refresh_cv;
    // Broadcast whenever _completed_refresh_generation advances (and on stop());
    // refresh() waits on it to keep its wait-for-completion contract.
    condition_variable _refresh_done_cv;
    uint64_t _requested_refresh_generation = 0;
    uint64_t _completed_refresh_generation = 0;
    bool _stopping = false;
    // Latches refreshes off during startup. The migration listener is registered at
    // construction, long before boot has applied the persisted group0 state, so schema
    // merges replayed while starting up would otherwise trigger refreshes that read the
    // config tables mid-replay - and, worse, signal_ready() would open the
    // wait_until_ready() barrier before the cache reflects an authoritative read. Until
    // refresh() flips this flag (main calls it once the group0 state machine is enabled),
    // triggers only bump _requested_refresh_generation while the fiber stays parked; the
    // first authoritative pass then covers everything requested so far.
    bool _authoritative_refresh_enabled = false;
    bool _is_ready = false;
    // Broadcast when _is_ready flips and on stop(); wait_until_ready() waits on it.
    condition_variable _ready_cv;

    config_map _cluster_configs;
    absl::flat_hash_map<sstring, config_map> _dc_configs;
    absl::flat_hash_map<rack_key, config_map, utils::tuple_hash> _rack_configs;
    absl::flat_hash_map<utils::UUID, config_map> _node_configs;
    absl::flat_hash_map<sstring, config_map> _keyspace_configs;
    absl::flat_hash_map<table_key, config_map, utils::tuple_hash> _table_configs;
    uint64_t _next_callback_id = 0;
    // True while run_config_callbacks() is invoking this shard's callbacks; a
    // callback that unregisters itself mid-pass defers the sweep until the pass ends.
    bool _callbacks_in_progress = false;
    // Set when the first callback pass starts on this shard, never cleared. A registration
    // made before that is delivered by the startup pass; a later one has to request a pass.
    bool _callback_pass_started = false;
    // The id of the callback this shard's pass is awaiting, 0 when none. A shard runs one
    // pass at a time and a pass awaits one callback at a time.
    uint64_t _invoking_callback_id = 0;
    // Engaged while a config_callback_registration::stop() waits for that invocation,
    // resolved when it returns.
    std::optional<shared_promise<>> _invocation_done;
    std::vector<config_callback> _config_callbacks;
};

}
