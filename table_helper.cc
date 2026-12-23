/*
 * Copyright (C) 2017-present ScyllaDB
 *
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "cql3/statements/property_definitions.hh"
#include "utils/assert.hh"
#include "utils/error_injection.hh"
#include <seastar/core/coroutine.hh>
#include <seastar/coroutine/parallel_for_each.hh>
#include <ranges>
#include "table_helper.hh"
#include "cql3/query_processor.hh"
#include "cql3/statements/create_table_statement.hh"
#include "cql3/statements/modification_statement.hh"
#include "replica/database.hh"
#include "service/migration_manager.hh"
#include "service/storage_proxy.hh"
#include "transport/messages/result_message.hh"
#include "locator/tablets.hh"
#include "db/config.hh"
#include "gms/feature_service.hh"

static logging::logger tlogger("table_helper");

schema_ptr table_helper::parse_new_cf_statement(cql3::query_processor& qp, const sstring& create_cql) {
    auto db = qp.db();

    // The input may contain trailing statements after the leading CREATE TABLE one,
    // e.g. a schema described with internals appends an ALTER TABLE statement for
    // each dropped column.
    // The CQL comes from Scylla, not from a client: a table defined in the code,
    // or the DESCRIBE output restore stores for its target table. So client
    // limits must not reject it.
    auto parsed_statements = cql3::query_processor::parse_statements(create_cql, cql3::internal_dialect());
    if (parsed_statements.empty()) {
        throw std::runtime_error(format("Expected a CREATE TABLE statement, got no statements: {}", create_cql));
    }
    auto& parsed = parsed_statements.front();

    auto* parsed_cf_stmt = dynamic_cast<cql3::statements::raw::cf_statement*>(parsed.get());
    if (!parsed_cf_stmt) {
        throw std::runtime_error(format("Expected a CREATE TABLE statement: {}", create_cql));
    }
    (void)parsed_cf_stmt->keyspace(); // This will SCYLLA_ASSERT if cql statement did not contain keyspace
    auto statement = dynamic_pointer_cast<cql3::statements::create_table_statement>(
                                    parsed_cf_stmt->prepare(db, qp.get_cql_stats(), qp.get_cql_config())->statement);
    if (!statement) {
        throw std::runtime_error(format("Expected a CREATE TABLE statement: {}", create_cql));
    }
    auto schema = statement->get_cf_meta_data(db);

    // Generate the CF UUID based on its KF names. This is needed to ensure that
    // all Nodes that create it would create it with the same UUID and we don't
    // hit the #420 issue.
    auto uuid = generate_legacy_id(schema->ks_name(), schema->cf_name());

    schema_builder b(schema);
    b.set_uuid(uuid);

    return b.build();
}

future<> table_helper::setup_table(cql3::query_processor& qp, service::migration_manager& mm, const sstring& create_cql) {
    auto db = qp.db();

    auto schema = parse_new_cf_statement(qp, create_cql);

    if (db.has_schema(schema->ks_name(), schema->cf_name())) {
        co_return;
    }

    auto group0_guard = co_await mm.start_group0_operation();
    auto ts = group0_guard.write_timestamp();

    if (db.has_schema(schema->ks_name(), schema->cf_name())) { // re-check after read barrier
        co_return;
    }

    // We don't care it it fails really - this may happen due to concurrent
    // "CREATE TABLE" invocation on different Nodes.
    // The important thing is that it will converge eventually (some traces may
    // be lost in a process but that's ok).
    try {
        co_return co_await mm.announce(co_await service::prepare_new_column_family_announcement(qp.proxy(), schema, ts),
                std::move(group0_guard), format("table_helper: create {} table", schema->cf_name()));
    } catch (...) {}
}

future<bool> table_helper::try_prepare(bool fallback, cql3::query_processor& qp, service::query_state& qs, cql3::dialect dialect) {
    // Note: `_insert_cql_fallback` is known to be engaged if `fallback` is true, see cache_table_info below.
    auto& stmt = fallback ? _insert_cql_fallback.value() : _insert_cql;
    try {
        shared_ptr<cql_transport::messages::result_message::prepared> msg_ptr = co_await qp.prepare(stmt, qs.get_client_state(), dialect);
        _prepared_stmt = msg_ptr->get_prepared();
        shared_ptr<cql3::cql_statement> cql_stmt = _prepared_stmt->statement;
        _insert_stmt = dynamic_pointer_cast<cql3::statements::modification_statement>(cql_stmt);
        _is_fallback_stmt = fallback;
        co_return true;
    } catch (exceptions::invalid_request_exception& eptr) {
        // the non-fallback statement can't be prepared, and there is no possible fallback
        if (!fallback && !_insert_cql_fallback) {
            throw;
        }
        // We're trying to prepare the fallback statement, but it can't be prepared; signal an
        // unrecoverable error
        if (fallback) {
            throw;
        }

        // There's still a chance to prepare the fallback statement
        co_return false;
    }
}

future<> table_helper::cache_table_info(cql3::query_processor& qp, service::migration_manager& mm, service::query_state& qs) {
    if (!_prepared_stmt) {
        // if prepared statement has been invalidated - drop cached pointers
        _insert_stmt = nullptr;
    } else if (!_is_fallback_stmt) {
        // we've already prepared the non-fallback statement
        co_return;
    }

    std::exception_ptr eptr;
    try {
        bool success = co_await try_prepare(false, qp, qs, cql3::internal_dialect());
        if (_is_fallback_stmt && _prepared_stmt) {
            co_return;
        }
        if (!success) {
            co_await try_prepare(true, qp, qs, cql3::internal_dialect()); // Can only return true or exception when preparing the fallback statement
        }
    } catch (...) {
        eptr = std::current_exception();
    }

    if (!eptr) {
        co_return;
    }

    // One of the possible causes for an error here could be the table that doesn't exist.
    // Await setup_table() (the group0-dependent metadata recovery) so the future is
    // covered by the caller's gate and properly waited during shutdown, before group0
    // is torn down.
    try {
        co_await qp.container().invoke_on(0, [&mm = mm.container(), create_cql = _create_cql] (cql3::query_processor& qp) -> future<> {
            co_return co_await table_helper::setup_table(qp, mm.local(), create_cql);
        });
    } catch (...) {
        tlogger.debug("Failed to create {}.{} table in best-effort recovery path: {:t}", _keyspace, _name, std::current_exception());
    }

    // We throw the bad_column_family exception because the caller
    // expects and accounts this type of errors.
    try {
        std::rethrow_exception(eptr);
    } catch (std::exception& e) {
        throw bad_column_family(_keyspace, _name, e);
    } catch (...) {
        throw bad_column_family(_keyspace, _name);
    }
}

future<> table_helper::insert(cql3::query_processor& qp, service::migration_manager& mm, service::query_state& qs, noncopyable_function<cql3::query_options ()> opt_maker) {
    // _prepared_stmt is a checked_weak_ptr into the prepared statements
    // cache and can be invalidated by a concurrent purge (e.g. on a schema
    // change). cache_table_info() (re-)prepares and assigns _prepared_stmt,
    // but the pin protecting the entry is dropped when try_prepare()
    // returns. In release the chain of ready-future co_awaits back to here
    // resumes synchronously, but debug builds preempt on every co_await
    // even for ready futures, opening a window for a purge to drop the
    // entry and leave _prepared_stmt null. Loop until a synchronous
    // post-resume check finds _prepared_stmt valid; nothing can run between
    // that check and the dereference below. _insert_stmt is a strong
    // shared_ptr and is not affected by cache invalidation.
    while (true) {
        co_await cache_table_info(qp, mm, qs);
        if (_prepared_stmt) {
            break;
        }
    }
    // Pin a strong ref locally: while we suspend in execute(), a concurrent
    // insert() on this shard may reset _insert_stmt to nullptr if the
    // prepared_statements_cache entry gets invalidated, freeing the object.
    auto stmt = _insert_stmt;
    auto opts = opt_maker();
    opts.prepare(_prepared_stmt->bound_names);
    co_await utils::get_local_injector().inject("table_helper_insert_before_execute",
            utils::wait_for_message(std::chrono::seconds{30}));
    co_await stmt->execute(qp, qs, opts, std::nullopt);
}

future<> table_helper::setup_keyspace(cql3::query_processor& qp, service::migration_manager& mm, std::string_view keyspace_name, sstring replication_strategy_name,
                                      sstring replication_factor, service::query_state& qs, std::vector<table_helper*> tables, std::optional<unsigned int> initial_tablets,
                                      std::optional<db::tablet_options> per_table_tablet_options) {
    if (this_shard_id() != 0) {
        co_return;
    }

    // FIXME: call `announce` once (`announce` keyspace and tables together)
    //
    // Note that the CQL code in `parse_new_cf_statement` assumes that the keyspace exists.
    // To solve this problem, we could, for example, use `schema_builder` instead of the
    // CQL statements to create tables in `table_helper`.

    if (std::any_of(tables.begin(), tables.end(), [&] (table_helper* t) { return t->_keyspace != keyspace_name; })) {
        throw std::invalid_argument("setup_keyspace called with table_helper for different keyspace");
    }

    data_dictionary::database db = qp.db();

    locator::replication_strategy_config_options opts;
    opts["replication_factor"] = replication_factor;
    auto ksm = keyspace_metadata::new_keyspace(keyspace_name, "org.apache.cassandra.locator.SimpleStrategy", std::move(opts), std::nullopt, std::nullopt);

    while (!db.has_keyspace(keyspace_name)) {
        auto group0_guard = co_await mm.start_group0_operation();
        auto ts = group0_guard.write_timestamp();

        if (!db.has_keyspace(keyspace_name)) {
            locator::replication_strategy_config_options opts;
            if (initial_tablets) {
                // A tablets keyspace starts with a single replica, in the rack of the node
                // which creates it, or in the first rack which can host a replica if this
                // node cannot (a zero-token node). The operator adds the other racks with
                // ALTER KEYSPACE. `replication_factor` applies to vnodes.
                auto tmptr = qp.proxy().get_token_metadata_ptr();
                const auto& local = tmptr->get_topology().get_location();
                if (std::ranges::contains(locator::get_allowed_racks(*tmptr, local.dc), local.rack)) {
                    opts[local.dc] = locator::rack_list{local.rack};
                } else {
                    for (const auto& dc : tmptr->get_datacenter_racks_token_owners() | std::views::keys) {
                        if (auto racks = locator::get_allowed_racks(*tmptr, dc); !racks.empty()) {
                            opts[dc] = locator::rack_list{racks.front()};
                            break;
                        }
                    }
                }
                if (opts.empty()) {
                    throw std::runtime_error(seastar::format("Cannot create keyspace {}: no rack can host a tablet replica", keyspace_name));
                }
            } else if (replication_strategy_name == "org.apache.cassandra.locator.NetworkTopologyStrategy") {
                for (const auto &dc: qp.proxy().get_token_metadata_ptr()->get_topology().get_datacenters())
                    opts[dc] = replication_factor;
            }
            else {
                opts["replication_factor"] = replication_factor;
            }
            auto ksm = keyspace_metadata::new_keyspace(keyspace_name, replication_strategy_name, std::move(opts), initial_tablets, std::nullopt, true);
            try {
                co_await mm.announce(service::prepare_new_keyspace_announcement(db.real_database(), ksm, ts),
                        std::move(group0_guard), seastar::format("table_helper: create {} keyspace", keyspace_name));
            } catch (service::group0_concurrent_modification&) {
                tlogger.info("Concurrent operation is detected while creating {} keyspace, retrying.", keyspace_name);
            }
        }
    }

    qs.get_client_state().set_keyspace(db.real_database(), keyspace_name);

    while (std::any_of(tables.begin(), tables.end(), [db] (table_helper* t) { return !db.has_schema(t->_keyspace, t->_name); })) {
        auto group0_guard = co_await mm.start_group0_operation();
        auto ts = group0_guard.write_timestamp();
        utils::chunked_vector<mutation> table_mutations;

        co_await coroutine::parallel_for_each(tables, [&] (auto&& table) -> future<> {
            auto schema = parse_new_cf_statement(qp, table->_create_cql);
            // The keyspace may have been created on vnodes, by a node configured otherwise.
            if (per_table_tablet_options && db.find_keyspace(keyspace_name).metadata()->uses_tablets()) {
                schema_builder builder{schema};
                builder.set_tablet_options(per_table_tablet_options->to_map());
                schema = builder.build();
            }
            if (!db.has_schema(schema->ks_name(), schema->cf_name())) {
                co_return co_await service::prepare_new_column_family_announcement(table_mutations, qp.proxy(), *ksm, schema, ts);
            }
        });

        if (table_mutations.empty()) {
            co_return;
        }

        try {
            co_return co_await mm.announce(std::move(table_mutations), std::move(group0_guard),
                    seastar::format("table_helper: create tables for {} keyspace", keyspace_name));
        } catch (service::group0_concurrent_modification&) {
            tlogger.info("Concurrent operation is detected while creating tables for {} keyspace, retrying.", keyspace_name);
        }
    }
}

future<> table_helper::setup_rack_list_system_keyspace(cql3::query_processor& qp, service::migration_manager& mm, std::string_view keyspace_name,
                                                       sstring vnode_strategy, unsigned vnode_rf, service::query_state& qs, std::vector<table_helper*> tables) {
    const auto& feat = qp.db().features();
    const bool wants_tablets = qp.db().get_config().enable_tablets_by_default();
    if (!wants_tablets || !feat.tablets || !feat.rack_list_rf) {
        // Once per node: system_traces is set up on every shard.
        if (wants_tablets && this_shard_id() == 0 && !qp.db().has_keyspace(keyspace_name)) {
            tlogger.warn("Creating keyspace {} on vnodes: the cluster features it needs on tablets are not all enabled yet "
                         "(upgrade in progress?). The keyspace stays on vnodes once created.", keyspace_name);
        }
        return setup_keyspace(qp, mm, keyspace_name, std::move(vnode_strategy), std::to_string(vnode_rf), qs, std::move(tables));
    }
    // A small table which is not on the hot path needs few tablets; a high count would take
    // up the per-shard tablet budget of the tables which need it.
    db::tablet_options options;
    options.min_per_shard_tablet_count = 1;
    return setup_keyspace(qp, mm, keyspace_name, "org.apache.cassandra.locator.NetworkTopologyStrategy", std::to_string(vnode_rf), qs,
            std::move(tables), 0, std::move(options));
}
