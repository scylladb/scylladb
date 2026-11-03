/*
 * Copyright (C) 2020-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#include "service/raft/group0_state_machine.hh"
#include "audit/audit.hh"
#include "auth/cache.hh"
#include "db/schema_tables.hh"
#include "mutation/atomic_cell.hh"
#include "cql3/selection/selection.hh"
#include "dht/i_partitioner.hh"
#include "dht/token.hh"
#include "message/messaging_service.hh"
#include "mutation/canonical_mutation.hh"
#include "mutation/mutation.hh"
#include "mutation/async_utils.hh"
#include <seastar/core/abort_source.hh>
#include <seastar/core/on_internal_error.hh>
#include <seastar/coroutine/parallel_for_each.hh>
#include "schema/schema_mutations.hh"
#include "schema/frozen_schema.hh"
#include "serialization_visitors.hh"
#include "serializer.hh"
#include "serializer_impl.hh"
#include "idl/uuid.dist.hh"
#include "idl/uuid.dist.impl.hh"
#include "idl/frozen_schema.dist.hh"
#include "idl/frozen_schema.dist.impl.hh"
#include "service/storage_service.hh"
#include "db/schema_and_topology_applier.hh"
#include "idl/storage_service.dist.hh"
#include "idl/group0_state_machine.dist.hh"
#include "idl/group0_state_machine.dist.impl.hh"
#include "service/migration_manager.hh"
#include "db/system_keyspace.hh"
#include "gms/gossiper.hh"
#include "service/storage_proxy.hh"
#include "service/raft/raft_group0_client.hh"
#include "mutation/timestamp.hh"
#include "utils/assert.hh"
#include "utils/overloaded_functor.hh"
#include "utils/to_string.hh"
#include "utils/error_injection.hh"
#include <optional>
#include "db/config.hh"
#include "replica/database.hh"
#include "replica/tablets.hh"
#include "service/raft/group0_state_machine_merger.hh"
#include "gms/feature_service.hh"
#include "idl/migration_manager.dist.hh"
#include "build_mode.hh"
#include "db/commitlog/commitlog.hh"

namespace service {

static logging::logger slogger("group0_raft_sm");

group0_state_machine::group0_state_machine(raft_group0_client& client, migration_manager& mm, storage_proxy& sp, storage_service& ss,
        gms::gossiper& gossiper, gms::feature_service& feat, bool enable_immediately,
        noncopyable_function<void(std::exception_ptr)> on_fatal_error, abort_source& stop_signal_as)
    : _client(client), _mm(mm), _sp(sp), _ss(ss)
    , _gate("group0_state_machine")
    , _state_id_handler(ss._topology_state_machine, sp.local_db(), gossiper)
    , _feature_service(feat)
    , _in_memory_state_machine_enabled(enable_immediately || utils::get_local_injector().is_enabled("group0_enable_sm_immediately"))
    , _schema_dependent_state_enabled(enable_immediately)
    , _on_fatal_error(std::move(on_fatal_error))
    , _stop_signal_as(stop_signal_as) {
    _state_id_handler.run();
}

void group0_state_machine::fail() {
    // Called while the caller holds the read_apply mutex. Once the semaphore is broken
    // nobody can take the mutex, so no operation can observe the partially applied
    // state until the node is restarted. If the node is shutting down, the waiters get
    // abort_requested_exception and handle the failure as part of the shutdown.
    _client.read_apply_mutex().broken(_stop_signal_as.abort_requested()
            ? std::make_exception_ptr(abort_requested_exception())
            : std::make_exception_ptr(std::runtime_error("group 0 state machine failed to apply a change, the node must be restarted")));
}

static mutation extract_history_mutation(utils::chunked_vector<canonical_mutation>& muts, const data_dictionary::database db) {
    auto s = db.find_schema(db::system_keyspace::NAME, db::system_keyspace::GROUP0_HISTORY);
    auto it = std::find_if(muts.begin(), muts.end(), [history_table_id = s->id()]
            (canonical_mutation& m) { return m.column_family_id() == history_table_id; });
    if (it == muts.end()) {
        on_internal_error(slogger, "group0 history table mutation not found");
    }
    auto res = it->to_mutation(s);
    muts.erase(it);
    return res;
}

static future<> mutate_locally(utils::chunked_vector<canonical_mutation> muts, storage_proxy& sp) {
    auto db = sp.data_dictionary();
    co_await max_concurrent_for_each(muts, 128, [&sp, &db] (const canonical_mutation& cmut) -> future<> {
        auto schema = db.find_schema(cmut.column_family_id());
        return sp.mutate_locally(cmut.to_mutation(schema), nullptr, db::commitlog::force_sync::yes);
    });
}

bool should_flush_system_topology_after_applying(const mutation& mut, const data_dictionary::database db) {
    if (!db.has_schema(db::system_keyspace::NAME, db::system_keyspace::TOPOLOGY)) {
        return false;
    }

    auto s_topology = db.find_schema(db::system_keyspace::NAME, db::system_keyspace::TOPOLOGY);
    if (mut.column_family_id() == s_topology->id()) {
        auto enabled_features_id = s_topology->columns_by_name().at("enabled_features")->id;
        if (mut.partition().static_row().find_cell(enabled_features_id)) {
            return true;
        }
        auto supported_features_id = s_topology->columns_by_name().at("supported_features")->id;
        for (const auto& r : mut.partition().clustered_rows()) {
            if (r.row().cells().find_cell(supported_features_id) != nullptr) {
                return true;
            }
        }
    }
    return false;
}

static void collect_client_routes_update(const mutation& mut, client_routes_service::client_route_keys& client_routes_update) {

    auto s_client_routes = db::system_keyspace::client_routes();
    if (mut.column_family_id() != s_client_routes->id()) {
        return;
    }

    const auto pk_components = mut.decorated_key()._key.explode(*s_client_routes);
    if (pk_components.empty()) {
        return;
    }

    auto conn_uuid = value_cast<sstring>(utf8_type->deserialize_value(pk_components[0]));
    for (const rows_entry& re : mut.partition().clustered_rows()) {
        const auto ck_components = re.key().explode(*s_client_routes);
        if (ck_components.empty()) {
            continue;
        }
        auto host_uuid = value_cast<utils::UUID>(uuid_type->deserialize_value(ck_components[0]));
        client_routes_update.emplace(conn_uuid, host_uuid);
    }
}

static future<> notify_client_route_change_if_needed(storage_service& storage_service, const client_routes_service::client_route_keys& client_routes_update) {
    if (client_routes_update.size() > 0) {
        slogger.trace("write_mutations_to_database: notify_client_routes_change routes_update.size()={}", client_routes_update.size());
        co_await storage_service.notify_client_routes_change(client_routes_update);
    }
}

// Meant to be used only in error injections.
static future<> maybe_partially_apply_cdc_generation_deletion_then_get_stuck(
        std::function<future<>(utils::chunked_vector<frozen_mutation_and_schema>)> mutate,
        const utils::chunked_vector<frozen_mutation_and_schema>& mutations) {

    auto is_cdc_generation_data_clearing_mutation = [] (const frozen_mutation_and_schema& fm_s) {
        return fm_s.s->id() == db::system_keyspace::cdc_generations_v3()->id()
                && !fm_s.fm.unfreeze(fm_s.s).partition().row_tombstones().empty();
    };

    if (std::any_of(mutations.begin(), mutations.end(), is_cdc_generation_data_clearing_mutation)) {
        utils::chunked_vector<frozen_mutation_and_schema> filtered_mutations;
        std::copy_if(mutations.begin(), mutations.end(), std::back_inserter(filtered_mutations), is_cdc_generation_data_clearing_mutation);
        co_await mutate(std::move(filtered_mutations));
        while (true) {
            slogger.info("group0 has hung on error injection, waiting for the process to be killed");
            co_await seastar::sleep(std::chrono::seconds(1));
        }
    }
}

future<utils::chunked_vector<mutation>> to_mutations(storage_proxy& proxy, gms::inet_address from, utils::chunked_vector<canonical_mutation> cms) {
    utils::chunked_vector<mutation> mutations;
    mutations.reserve(cms.size());
    try {
        for (auto& cm : cms) {
            auto& tbl = proxy.local_db().find_column_family(cm.column_family_id());
            mutations.push_back(co_await to_mutation_gently(cm, tbl.schema()));
        }
    } catch (replica::no_such_column_family& e) {
        slogger.error("Error while applying mutations from {}: {}", from, e);
        throw std::runtime_error(::format("Error while applying mutations: {}", e));
    }
    co_return mutations;
}

future<> write_mutations_to_database(storage_service& storage_service, storage_proxy& proxy, gms::inet_address from, utils::chunked_vector<canonical_mutation> cms) {
    co_await write_mutations_to_database(storage_service, proxy, co_await to_mutations(proxy, from, std::move(cms)));
}

future<> write_mutations_to_database(storage_service& storage_service, storage_proxy& proxy, utils::chunked_vector<mutation> muts) {
    utils::chunked_vector<frozen_mutation_and_schema> mutations;
    client_routes_service::client_route_keys client_routes_update;

    mutations.reserve(muts.size());
    bool need_system_topology_flush = false;
    for (auto& mut : muts) {
        need_system_topology_flush = need_system_topology_flush || should_flush_system_topology_after_applying(mut, proxy.data_dictionary());
        if (proxy.data_dictionary().has_schema(db::system_keyspace::NAME, db::system_keyspace::CLIENT_ROUTES)) {
            collect_client_routes_update(mut, client_routes_update);
        }

        mutations.emplace_back(co_await freeze_gently(mut), mut.schema());
    }

    auto mutate = [&proxy] (utils::chunked_vector<frozen_mutation_and_schema> mutations) {
        return proxy.mutate_locally(std::move(mutations), tracing::trace_state_ptr(), db::commitlog::force_sync::no);
    };
    if (utils::get_local_injector().is_enabled("group0_simulate_partial_application_of_cdc_generation_deletion")) {
        co_await maybe_partially_apply_cdc_generation_deletion_then_get_stuck(mutate, mutations);
    }
    co_await mutate(std::move(mutations));

    if (need_system_topology_flush) {
        slogger.trace("write_mutations_to_database: flushing {}.{}", db::system_keyspace::NAME, db::system_keyspace::TOPOLOGY);
        co_await proxy.get_db().local().flush(db::system_keyspace::NAME, db::system_keyspace::TOPOLOGY);
    }

    co_await notify_client_route_change_if_needed(storage_service, client_routes_update);
}

group0_state_machine::modules_to_reload group0_state_machine::get_modules_to_reload(const utils::chunked_vector<canonical_mutation>& mutations) {
    modules_to_reload modules;

    for (auto& mut: mutations) {
        modules.entries.push_back({.pk = mut.key(), .table = mut.column_family_id()});
    }

    return modules;
}

// Defines set of table_ids, which should reload view building state if any of the table is changed.
static const std::unordered_set<table_id>& get_view_building_state_tables() {
    static const std::unordered_set<table_id> ids {
        db::system_keyspace::view_building_tasks()->id(),
        db::schema_tables::v3::views()->id(),
        db::system_keyspace::view_build_status_v2()->id(),
        db::system_keyspace::tablets()->id(),
    };
    return ids;
}

future<> group0_state_machine::reload_modules(modules_to_reload modules) {
    bool update_service_levels_cache = false;
    bool update_service_levels_effective_cache = false;
    bool make_view_building_state_transition = false;
    bool update_built_views = false;
    std::unordered_set<table_id> update_cdc_streams;
    std::unordered_set<auth::cache::role_name_t> update_auth_cache_roles;

    for (const auto& m : modules.entries) {
        if (m.table == db::system_keyspace::service_levels_v2()->id()) {
            update_service_levels_cache = true;
        } else if (m.table == db::system_keyspace::dicts()->id()) {
            auto pk_type = db::system_keyspace::dicts()->partition_key_type();
            auto name_value = pk_type->deserialize_value(m.pk.representation());
            auto name_string = value_cast<sstring>(pk_type->types().front()->deserialize(name_value.front()));
            co_await _ss.compression_dictionary_updated_callback(name_string);
        } else if (get_view_building_state_tables().contains(m.table)) {
            make_view_building_state_transition = true;
        } else if (m.table == db::system_keyspace::scylla_local()->id()) {
            make_view_building_state_transition = true;
        } else if (m.table == db::system_keyspace::topology()->id()) {
            // The built views depend on the topology nodes.
            update_built_views = true;
        } else if (m.table == db::system_keyspace::cdc_streams_state()->id()) {
            const auto elements = m.pk.explode(*db::system_keyspace::cdc_streams_state());
            auto cdc_log_table_id = table_id(value_cast<utils::UUID>(uuid_type->deserialize_value(elements.front())));
            update_cdc_streams.insert(cdc_log_table_id);
        } else if (m.table == db::system_keyspace::cdc_streams_history()->id()) {
            const auto elements = m.pk.explode(*db::system_keyspace::cdc_streams_history());
            auto cdc_log_table_id = table_id(value_cast<utils::UUID>(uuid_type->deserialize_value(elements.front())));
            update_cdc_streams.insert(cdc_log_table_id);
        } else if (auth::cache::includes_table(m.table)) {
            if (m.table == db::system_keyspace::role_members()->id() ||
                    m.table == db::system_keyspace::role_attributes()->id()) {
                update_service_levels_effective_cache = true;
            }

            auto schema = _ss.get_database().find_schema(m.table);
            const auto elements = m.pk.explode(*schema);
            auto role = value_cast<sstring>(schema->partition_key_type()->
                    types().front()->deserialize(elements.front()));
            update_auth_cache_roles.insert(std::move(role));
        }
    }
    
    if (update_auth_cache_roles.size()) {
        std::vector<sstring> audit_role_names;
        if (audit::audit::audit_instance().local_is_initialized()) {
            audit_role_names.assign(update_auth_cache_roles.begin(), update_auth_cache_roles.end());
        }

        co_await _ss.auth_cache().load_roles(std::move(update_auth_cache_roles));

        if (audit::audit::audit_instance().local_is_initialized()) {
            // Determine which roles were created vs. dropped by checking
            // the auth cache *after* load_roles() has completed.  If a role
            // is present in the cache it was created (or altered); if absent,
            // it was dropped.  This is safe because load_roles()
            // distributes updates to all shards via distribute_role(),
            // so each shard's local cache is fully up-to-date here.
            auto& auth_cache_container = _ss.auth_cache().container();
            co_await audit::audit::audit_instance().invoke_on_all(
                [&audit_role_names, &auth_cache_container] (auto& a) {
                    for (const auto& role : audit_role_names) {
                        if (auth_cache_container.local().get(role)) {
                            a.on_role_created(role);
                        } else {
                            a.on_role_dropped(role);
                        }
                    }
                });
        }
    }
    if (update_service_levels_cache || update_service_levels_effective_cache) { // this also updates SL effective cache
        co_await _ss.update_service_levels_cache(qos::update_both_cache_levels(update_service_levels_cache), qos::query_context::group0);
    }
    if (make_view_building_state_transition) {
        // Also recomputes the built views.
        co_await _ss.view_building_transition();
    } else if (update_built_views) {
        co_await _ss.update_built_views();
    }
    if (update_cdc_streams.size()) {
        co_await _ss.load_cdc_streams(std::move(update_cdc_streams));
    }
}

future<> group0_state_machine::merge_and_apply(group0_state_machine_merger& merger) {
    auto [_cmd, history] = merger.merge();
    auto cmd = std::move(_cmd);

    // We assume that `cmd.change` was constructed using group0 state which was observed *after* `cmd.prev_state_id` was obtained.
    // It is now important that we apply the change *before* we append the group0 state ID to the history table.
    //
    // If we crash before appending the state ID, when we reapply the command after restart, the change will be applied because
    // the state ID was not yet appended so the above check will pass.

    bool state_change = false;
    bool topology_changed = false;
    modules_to_reload modules_to_reload;
    utils::chunked_vector<canonical_mutation>* mutations = nullptr;

    std::visit(make_visitor(
    [&] (schema_change& chng) {
        modules_to_reload = get_modules_to_reload(chng.mutations);
        state_change = true;
        mutations = &chng.mutations;
    },
    [] (unused&) {
        slogger.warn("Ignoring unused group0 command");
    },
    [&] (topology_change& chng) {
        modules_to_reload = get_modules_to_reload(chng.mutations);
        state_change = true;
        topology_changed = true;
        mutations = &chng.mutations;
    },
    [&] (mixed_change& chng) {
        modules_to_reload = get_modules_to_reload(chng.mutations);
        state_change = true;
        topology_changed = true;
        mutations = &chng.mutations;
    },
    [&] (write_mutations& muts) {
        modules_to_reload = get_modules_to_reload(muts.mutations);
        mutations = &muts.mutations;
    }
    ), cmd.change);


    // The schema applier builds the in-memory schema, topology, token metadata and
    // effective replication maps from the persisted state and commits them together.
    // Before non-system keyspaces are loaded (early raft log replay) the mutations
    // are only persisted.
    std::unique_ptr<db::schema_tables::schema_and_topology_applier> applier;
    if (state_change && _in_memory_state_machine_enabled) {
        applier = std::make_unique<db::schema_tables::schema_and_topology_applier>(_sp.container(), _ss.container(), _ss._sys_ks,
                topology_changed ? db::schema_tables::schema_and_topology_applier::topology_reload::incremental : db::schema_tables::schema_and_topology_applier::topology_reload::none);
    }
    std::exception_ptr ex;
    try {
        if (mutations) {
            auto muts = co_await to_mutations(_sp, cmd.creator_addr, std::move(*mutations));
            if (applier) {
                // Captures the persisted schema state before the mutations are applied.
                co_await applier->prepare(muts);
            }
            co_await write_mutations_to_database(_ss, _sp, std::move(muts));
        }

        // The mutations are now readable from the tables, but the in-memory state they
        // describe is only rebuilt below. Lets a test hold the command in that window.
        co_await utils::get_local_injector().inject("group0_pause_before_topology_transition",
                utils::wait_for_message(std::chrono::minutes(5)), false);

        if (applier) {
            co_await applier->apply_persisted();
        }
        if (_in_memory_state_machine_enabled) {
            if (topology_changed) {
                _ss._topology_state_machine.event.broadcast();
            }
            co_await utils::get_local_injector().inject("group0_state_machine_pause_before_reload_modules", utils::wait_for_message(60s));
            co_await reload_modules(std::move(modules_to_reload));
        }
    } catch (...) {
        ex = std::current_exception();
    }
    if (applier) {
        co_await applier->destroy();
    }
    if (ex) {
        std::rethrow_exception(std::move(ex));
    }

    co_await _sp.mutate_locally({std::move(history)}, nullptr);
}

#ifndef SCYLLA_BUILD_MODE_RELEASE
static void ensure_group0_schema(const group0_command& cmd, data_dictionary::database db) {
    auto validate_schema = [&db](const utils::chunked_vector<canonical_mutation>& mutations) {
        for (const auto& mut : mutations) {
            // Get the schema for the column family
            auto schema = db.find_schema(mut.column_family_id());
            if (!schema) {
                on_internal_error(slogger, "ensure_group0_schema: schema not found");
            }

            if (!schema->static_props().is_group0_table) {
                on_internal_error(slogger, fmt::format("ensure_group0_schema: schema is not group0: {}", schema->cf_name()));
            }

            if (!schema->static_props().use_schema_commitlog) {
                on_internal_error(slogger, fmt::format("ensure_group0_schema: group0 table {} does not use schema commitlog", schema->cf_name()));
            }
        }
    };

    std::visit(overloaded_functor{
            [validate_schema](const schema_change& change) {
                validate_schema(change.mutations);
            },
            [](const unused&) {
                slogger.warn("Ignoring unused group0 command");
            },
            [validate_schema](const topology_change& change) {
                validate_schema(change.mutations);
            },
            [validate_schema](const write_mutations& change) {
                validate_schema(change.mutations);
            },
            [validate_schema](const mixed_change& change) {
                validate_schema(change.mutations);
            },
        }, cmd.change);
}
#endif

future<> group0_state_machine::apply(raft::log_entry_ptr_list commands) {
    slogger.trace("apply() is called with {} commands", commands.size());

    co_await utils::get_local_injector().inject("group0_state_machine::delay_apply", 1s);
    co_await utils::get_local_injector().inject("group0_state_machine::block_apply", utils::wait_for_message(300s));

    auto read_apply_mutex_holder = co_await _client.hold_read_apply_mutex(_abort_source);

    // max_mutation_size = 1/2 of commitlog segment size, thus max_command_size is set 1/3 of commitlog segment size to leave space for metadata.
    size_t max_command_size = _sp.data_dictionary().get_config().commitlog_segment_size_in_mb() * 1024 * 1024 / 3;
    group0_state_machine_merger m(co_await _client.get_last_group0_state_id(), std::move(read_apply_mutex_holder),
                                  max_command_size, _sp.data_dictionary());

    // `m` holds the read_apply mutex until apply() returns, so it is still held in the catch below.
    try {
        for (const auto& entry : commands) {
            const auto& c = std::get<raft::command>(entry->data);
            auto is = ser::as_input_stream(c);
            auto cmd = ser::deserialize(is, std::type_identity<group0_command>{});

    #ifndef SCYLLA_BUILD_MODE_RELEASE
            // Ensure that the schema of the mutations is a group0 schema.
            // This validation is supposed to be only performed in tests, so it is skipped in the release mode.
            ensure_group0_schema(cmd, _sp.data_dictionary());
    #endif

            slogger.trace("cmd: prev_state_id: {}, new_state_id: {}, creator_addr: {}, creator_id: {}",
                    cmd.prev_state_id, cmd.new_state_id, cmd.creator_addr, cmd.creator_id);
            slogger.trace("cmd.history_append: {}", cmd.history_append);

            if (cmd.prev_state_id) {
                if (*cmd.prev_state_id != m.last_id()) {
                    // This command used obsolete state. Make it a no-op.
                    // BTW. on restart, all commands after last snapshot descriptor become no-ops even when they originally weren't no-ops.
                    // This is because we don't restart from snapshot descriptor, but using current state of the tables so the last state ID
                    // is the one given by the last command.
                    // Similar thing may happen when we pull group0 state in transfer_snapshot - we pull the latest state of remote tables,
                    // not state at the snapshot descriptor.
                    slogger.trace("cmd.prev_state_id ({}) different than last group 0 state ID in history table ({})",
                            cmd.prev_state_id, m.last_id());
                    continue;
                }
            } else {
                slogger.trace("unconditional modification, cmd.new_state_id: {}", cmd.new_state_id);
            }

            auto size = m.cmd_size(cmd);
            if (!m.can_merge(cmd, size)) {
                co_await merge_and_apply(m);
            }

            m.add(std::move(cmd), size);
        }

        if (!m.empty()) {
            // apply remainder
            co_await merge_and_apply(m);
        }

        co_await _state_id_handler.advertise_state_id(m.last_id());
    } catch (...) {
        // The change may be partially applied, also when the failure is caused by shutdown.
        fail();
        throw;
    }
}

future<raft::snapshot_id> group0_state_machine::take_snapshot() {
    return make_ready_future<raft::snapshot_id>(raft::snapshot_id::create_random_id());
}

void group0_state_machine::drop_snapshot(raft::snapshot_id id) {
    (void) id;
}

future<> group0_state_machine::load_snapshot(raft::snapshot_id id) {
    auto read_apply_mutex_holder = co_await _client.hold_read_apply_mutex(_abort_source);
    // transfer_snapshot() already brought the in-memory state in line with the
    // snapshot it persisted, and the commands applied since keep it in line.
    if (_in_memory_state_machine_enabled && id != _transferred_snapshot_id) {
        co_await reload_state();
    }
}

future<> group0_state_machine::enable_in_memory_state_machine() {
    co_await utils::get_local_injector().inject("group0_state_machine_enable_in_memory_fail",
            [] { return std::make_exception_ptr(std::runtime_error("injected failure in enable_in_memory_state_machine")); });
    auto read_apply_mutex_holder = co_await _client.hold_read_apply_mutex(_abort_source);
    if (!_in_memory_state_machine_enabled) {
        _in_memory_state_machine_enabled = true;
        co_await reload_state();
    }
}

future<> group0_state_machine::reload_schema_dependent_state() {
    SCYLLA_ASSERT(_in_memory_state_machine_enabled);
    auto read_apply_mutex_holder = co_await _client.hold_read_apply_mutex(_abort_source);
    _schema_dependent_state_enabled = true;
    co_await do_reload_schema_dependent_state();
}

future<> group0_state_machine::do_reload_schema_dependent_state() {
    // we assume that the apply mutex is held and that non-system keyspaces are loaded
    co_await _ss.view_building_transition();
    co_await sync_audit_known_entities();
}

future<> group0_state_machine::sync_audit_known_entities() {
    if (audit::audit::audit_instance().local_is_initialized()) {
        std::unordered_set<sstring> known_roles;
        _ss.auth_cache().for_each_role([&known_roles] (const auth::cache::role_name_t& name, const auth::cache::role_record&) {
            known_roles.insert(name);
        });

        audit::preprocessed_audit_rules::known_table_set known_tables;
        _ss.get_database().get_tables_metadata().for_each_table_id([&known_tables](const std::pair<sstring, sstring>& ks_cf, table_id) {
            known_tables.emplace(ks_cf.first, ks_cf.second);
        });

        co_await audit::audit::audit_instance().invoke_on_all(
            [&known_roles, &known_tables] (auto& a) -> future<> {
                co_await a.set_known_entities(known_roles, known_tables);
            });
    }
}

future<> group0_state_machine::reload_state() {
    // we assume that the apply mutex is held, topology_state_load applies
    // persisted state machine into memory so it needs to be protected with it
    co_await _ss.topology_state_load();
    co_await reload_non_topology_state();
}

future<> group0_state_machine::reload_non_topology_state() {
    if (_feature_service.compression_dicts) {
        co_await _ss.compression_dictionary_updated_callback_all();
    }
    co_await _ss.update_service_levels_cache(qos::update_both_cache_levels::yes, qos::query_context::group0);
    if (_feature_service.cdc_with_tablets) {
        co_await _ss.load_cdc_streams();
    }
    co_await _ss.auth_cache().load_all();
    // State built from non-system table schemas belongs in
    // do_reload_schema_dependent_state(): on restart the state machine is
    // enabled before non-system keyspaces are loaded, and that state is
    // loaded only once they are. The audit known roles come from the auth
    // cache loaded above.
    if (_schema_dependent_state_enabled) {
        co_await do_reload_schema_dependent_state();
    }

    _ss._topology_state_machine.event.broadcast();
}

future<> group0_state_machine::transfer_snapshot(raft::server_id from_id, raft::snapshot_descriptor snp) {
  try {
    co_await utils::get_local_injector().inject("block_group0_transfer_snapshot", utils::wait_for_message(300s));
    // Note that this may bring newer state than the group0 state machine raft's
    // log, so some raft entries may be double applied, but since the state
    // machine is idempotent it is not a problem.
    locator::host_id hid{from_id.uuid()};

    auto holder = _gate.hold();

    slogger.trace("transfer snapshot from {} index {} snp id {}", hid, snp.idx, snp.id);
    auto& as = _abort_source;

    // (Ab)use MIGRATION_REQUEST to also transfer group0 history table mutation besides schema tables mutations.
    auto [_, cm] = co_await ser::migration_manager_rpc_verbs::send_migration_request(&_mm._messaging, hid, as, netw::schema_pull_options { .group0_snapshot_transfer = true });
    if (!cm) {
        // If we're running this code then remote supports Raft group 0, so it should also support canonical mutations
        // (which were introduced a long time ago).
        on_internal_error(slogger, "Expected MIGRATION_REQUEST to return canonical mutations");
    }

    std::optional<service::raft_snapshot> topology_snp;
    std::optional<service::raft_snapshot> raft_snp;

    auto auth_tables = db::system_keyspace::auth_tables();
    std::vector<table_id> tables;
    tables.reserve(3);
    tables.push_back(db::system_keyspace::topology()->id());
    tables.push_back(db::system_keyspace::topology_requests()->id());
    tables.push_back(db::system_keyspace::cdc_generations_v3()->id());

    topology_snp = co_await ser::storage_service_rpc_verbs::send_raft_pull_snapshot(
        &_mm._messaging, hid, as, from_id, service::raft_snapshot_pull_params{std::move(tables)});

    tables = std::vector<table_id>();
    tables.reserve(auth_tables.size() + 1);

    for (const auto& schema : auth_tables) {
        tables.push_back(schema->id());
    }
    tables.push_back(db::system_keyspace::service_levels_v2()->id());

    raft_snp = co_await ser::storage_service_rpc_verbs::send_raft_pull_snapshot(
        &_mm._messaging, hid, as, from_id, service::raft_snapshot_pull_params{std::move(tables)});

    auto history_mut = extract_history_mutation(*cm, _sp.data_dictionary());

    // TODO ensure atomicity of snapshot application in presence of crashes (see TODO in `apply`)

    auto read_apply_mutex_holder = co_await _client.hold_read_apply_mutex(as);

    // The schema in the snapshot is applied to memory together with the topology
    // in it, once both are persisted.
    std::unique_ptr<db::schema_tables::schema_and_topology_applier> applier;
    if (_in_memory_state_machine_enabled) {
        applier = std::make_unique<db::schema_tables::schema_and_topology_applier>(_sp.container(), _ss.container(), _ss._sys_ks,
                db::schema_tables::schema_and_topology_applier::topology_reload::full);
    }
    std::exception_ptr ex;
    bool persisted = false;
    try {
        auto mutations = co_await to_mutations(_sp, gms::inet_address{}, std::move(*cm));
        if (applier) {
            co_await applier->prepare(mutations);
            // The schema is written as one commitlog batch, so a crash persists either
            // all of it or none of it. Unlike a command, the snapshot is not replayed
            // from the raft log on restart.
            utils::chunked_vector<frozen_mutation> frozen;
            frozen.reserve(mutations.size());
            for (const auto& m : mutations) {
                frozen.push_back(co_await freeze_gently(m));
            }
            co_await _sp.get_db().local().apply(frozen, db::no_timeout);
        } else {
            co_await write_mutations_to_database(_ss, _sp, std::move(mutations));
        }
        persisted = true;
        co_await persist_snapshot_state(std::move(topology_snp), std::move(raft_snp));
        if (applier) {
            // Lets a test fail the snapshot transfer after the snapshot is persisted,
            // but before the in-memory state is updated from it.
            co_await utils::get_local_injector().inject("group0_snapshot_transfer_apply_fail", [] {
                return std::make_exception_ptr(std::runtime_error("injected failure in applying the transferred group 0 snapshot"));
            });
            co_await applier->apply_persisted();
        }
    } catch (...) {
        ex = std::current_exception();
    }
    if (applier) {
        co_await applier->destroy();
    }
    if (ex) {
        if (applier && persisted) {
            // Raft retries a failed snapshot transfer, but the retry finds the snapshot
            // already persisted and does not update the in-memory state. Stop the
            // group 0 server, as raft does when apply() fails. The in-memory state may be
            // partially applied, also when the failure is caused by shutdown, but such a
            // failure is not fatal: the state is reloaded from disk after the restart.
            fail();
            if (!_stop_signal_as.abort_requested()) {
                slogger.error("The group 0 snapshot from {} was persisted, but applying it to the in-memory state failed: {:t}. Stopping group 0.", hid, ex);
                _on_fatal_error(ex);
            }
        }
        std::rethrow_exception(std::move(ex));
    }

    // Reloads the rest of the in-memory state while the read_apply mutex is still
    // held, so no reader sees the new persisted state with the old in-memory one.
    // raft may reject the snapshot, and then load_snapshot() is not called for it.
    if (_in_memory_state_machine_enabled) {
        try {
            co_await reload_non_topology_state();
        } catch (...) {
            // The schema and topology of the snapshot are already applied, and the rest
            // of the in-memory state stays behind them. Stop the group 0 server, as raft
            // does when load_snapshot() fails. A failure caused by shutdown is not fatal:
            // the state is reloaded after the restart.
            fail();
            if (!_stop_signal_as.abort_requested()) {
                _on_fatal_error(std::current_exception());
            }
            throw;
        }
    }

    // The history is written after the in-memory state is reloaded, so if writing it
    // fails, the in-memory state is not behind the persisted one. raft retries the
    // transfer.
    co_await _sp.mutate_locally({std::move(history_mut)}, nullptr);
    if (_in_memory_state_machine_enabled) {
        _transferred_snapshot_id = snp.id;
    }

    slogger.info("transfer snapshot from {} index {} snp id {} completed", hid, snp.idx, snp.id);
  } catch (const abort_requested_exception&) {
    throw raft::request_aborted(fmt::format(
        "Abort requested while transferring snapshot from ID: {}, snapshot descriptor id: {}, snapshot index: {}", from_id, snp.id, snp.idx));
  }
}

future<> group0_state_machine::persist_snapshot_state(std::optional<service::raft_snapshot> topology_snp, std::optional<service::raft_snapshot> raft_snp) {
    if (topology_snp && !topology_snp->mutations.empty()) {
        co_await _ss.merge_topology_snapshot(std::move(*topology_snp));
        // Flush so that current supported and enabled features are readable before commitlog replay
        co_await _sp.get_db().local().flush(db::system_keyspace::NAME, db::system_keyspace::TOPOLOGY);
    }

    client_routes_service::client_route_keys client_routes_update;
    if (raft_snp) {
        if (_sp.data_dictionary().has_schema(db::system_keyspace::NAME, db::system_keyspace::CLIENT_ROUTES)) {
            auto s_client_routes = db::system_keyspace::client_routes();
            for (auto& canonical_mut : raft_snp->mutations) {
                if (canonical_mut.column_family_id() == s_client_routes->id()) {
                    auto mut = co_await to_mutation_gently(canonical_mut, s_client_routes);
                    slogger.trace("transfer snapshot: raft snapshot includes client_routes mutation");
                    collect_client_routes_update(mut, client_routes_update);
                }
            }
        }
        co_await mutate_locally(std::move(raft_snp->mutations), _sp);
    }

    co_await notify_client_route_change_if_needed(_ss, client_routes_update);
}

future<> group0_state_machine::abort() {
    _abort_source.request_abort();
    return _gate.close();
}

mutation* group0_update_collector::locate_for_merge(mutation& m) {
    auto m_size = m.memory_usage(*m.schema());
    if (m_size >= _max_mutation_size) {
        _closed_mutations.emplace_back(std::move(m), m_size);
        return nullptr;
    }

    auto it = _mutations.find(m);
    if (it == _mutations.end()) {
        _mutations.emplace(std::move(m), m_size);
        return nullptr;
    }
    if (it->second + m_size > _max_mutation_size) {
        // Merging would grow the accumulated mutation past the limit. Seal the larger mutation of the two.
        if (it->second >= m_size) {
            auto nh = _mutations.extract(it);
            _closed_mutations.emplace_back(std::move(nh.key()), nh.mapped());
            _mutations.emplace(std::move(m), m_size);
        } else {
            _closed_mutations.emplace_back(std::move(m), m_size);
        }
        return nullptr;
    }
    it->second += m_size;
    return &const_cast<mutation&>(it->first);
}

future<> group0_update_collector::add(mutation m) {
    if (m.empty()) {
        co_return;
    }
    ++_change_counter;
    if (auto* existing = locate_for_merge(m)) {
        co_await existing->apply_gently(std::move(m));
    }
}

void group0_update_collector::add_small(mutation m) {
    if (m.empty()) {
        return;
    }
    ++_change_counter;
    if (auto* existing = locate_for_merge(m)) {
        existing->apply(std::move(m));
    }
}

void group0_update_collector::add_large(mutation m) {
    if (m.empty()) {
        return;
    }
    ++_change_counter;
    _closed_mutations.emplace_back(std::move(m), m.memory_usage(*m.schema()));
}

void group0_update_collector::add(utils::chunked_vector<canonical_mutation> muts) {
    ++_change_counter;
    for (auto& m : muts) {
        _frozen_mutations.emplace_back(std::move(m));
    }
}

void group0_update_collector::add(canonical_mutation m) {
    ++_change_counter;
    _frozen_mutations.emplace_back(std::move(m));
}

void group0_update_collector::clear() {
    ++_change_counter;
    _mutations.clear();
    _closed_mutations.clear();
    _frozen_mutations.clear();
}

future<utils::chunked_vector<canonical_mutation>> group0_update_collector::collect() {
    utils::chunked_vector<canonical_mutation> result;
    result.reserve(_closed_mutations.size() + _mutations.size() + _frozen_mutations.size());

    for (auto& [m, m_size] : _closed_mutations) {
        if (m_size <= _max_mutation_size) {
            result.emplace_back(co_await make_canonical_mutation_gently(m));
        } else {
            // A single mutation can still exceed the limit (e.g. one large add()).
            // Split it into row-subsets; the pieces are merged back into the same
            // partition when the command is applied.
            utils::chunked_vector<mutation> split_mutations;
            co_await split_mutation(std::move(m), split_mutations, _max_mutation_size);
            for (auto& sm : split_mutations) {
                result.emplace_back(co_await make_canonical_mutation_gently(sm));
            }
        }
    }
    _closed_mutations.clear();

    while (!_mutations.empty()) {
        auto m = std::move(_mutations.extract(_mutations.begin()).key());
        result.emplace_back(co_await make_canonical_mutation_gently(m));
    }

    for (auto& m : _frozen_mutations) {
        result.emplace_back(std::move(m));
    }
    _frozen_mutations.clear();

    ++_change_counter;

    co_return std::move(result);
}

} // end of namespace service
