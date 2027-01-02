/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <filesystem>
#include <fstream>
#include <iterator>
#include <random>
#include <seastar/core/thread.hh>
#include <seastar/util/defer.hh>
#include <boost/test/unit_test.hpp>
#include "gms/generation-number.hh"
#include "db/view/view_building_worker.hh"
#include "replica/database_fwd.hh"
#include "test/lib/cql_test_env.hh"
#include "test/lib/test_utils.hh"
#include "cdc/generation_service.hh"
#include "cdc/cdc_partitioner.hh"
#include "cql3/cql3_type.hh"
#include "cql3/functions/functions.hh"
#include "cql3/query_processor.hh"
#include "cql3/query_options.hh"
#include "transport/messages/result_message.hh"
#include "db/marshal/type_parser.hh"
#include "cql3/statements/batch_statement.hh"
#include "cql3/statements/modification_statement.hh"
#include "cql3/statements/eventual_consistency/modification_executor.hh"
#include "cql3/cql_config.hh"
#include "timeout_config.hh"
#include <fmt/ranges.h>
#include <seastar/core/sharded.hh>
#include <seastar/core/abort_source.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/coroutine.hh>
#include "service/client_routes.hh"
#include "service/migration_manager.hh"
#include "service/qos/raft_service_level_distributed_data_accessor.hh"
#include "service/tablet_allocator.hh"
#include "compaction/compaction_manager.hh"
#include "message/messaging_service.hh"
#include "gms/gossip_address_map.hh"
#include "service/raft/raft_group_registry.hh"
#include "service/strong_consistency/raft_resize_tracker.hh"
#include "service/storage_service.hh"
#include "service/storage_proxy.hh"
#include "vector_search/vector_store_client.hh"
#include "service/mapreduce_service.hh"
#include "service/endpoint_lifecycle_subscriber.hh"
#include "auth/service.hh"
#include "auth/cache.hh"
#include "auth/common.hh"
#include "db/config.hh"
#include "db/batchlog_manager.hh"
#include "db/cluster_config_db_config_bridge.hh"
#include "compaction/cluster_config_listener.hh"
#include "replica/logstor/cluster_config_listener.hh"
#include "db/cluster_config_manager.hh"
#include "cql3/statements/alter_cluster_config_statement.hh"
#include "cql3/util.hh"
#include "db/cluster_config_registry.hh"
#include "schema/schema_builder.hh"
#include "schema/compression_initializer.hh"
#include "schema/speculative_retry_initializer.hh"
#include "db/view/view_building_state.hh"
#include "test/lib/tmpdir.hh"
#include "test/lib/log.hh"
#include "db/view/view_builder.hh"
#include "db/view/node_view_update_backlog.hh"
#include "db/view/view_update_generator.hh"
#include "replica/distributed_loader.hh"
#include "replica/tablets.hh"
// TODO: remove (#293)
#include "message/messaging_service.hh"
#include "gms/gossiper.hh"
#include "gms/feature_service.hh"
#include "service/qos/service_level_controller.hh"
#include "db/system_keyspace.hh"
#include "db/system_distributed_keyspace.hh"
#include "repair/row_level.hh"
#include "transport/cql_protocol_extension.hh"
#include "utils/assert.hh"
#include "utils/only_on_shard0.hh"
#include "utils/cross-shard-barrier.hh"
#include "streaming/stream_manager.hh"
#include "debug.hh"
#include "db/schema_tables.hh"
#include "db/virtual_tables.hh"
#include "service/strong_consistency/groups_manager.hh"
#include "service/strong_consistency/coordinator.hh"
#include "service/strong_consistency/raft_groups_storage.hh"
#include "service/raft/raft_group0_client.hh"
#include "service/raft/raft_group0.hh"
#include "service/paxos/paxos_state.hh"
#include "sstables/sstables_manager.hh"
#include "init.hh"
#include "lang/manager.hh"
#include "utils/disk_space_monitor.hh"
#include "transport/messages/result_message.hh"

#include <sys/time.h>

using namespace std::chrono_literals;

future<scheduling_groups> get_scheduling_groups() {
    static std::optional<scheduling_groups> _scheduling_groups;
    if (!_scheduling_groups) {
        _scheduling_groups.emplace();
        _scheduling_groups->compaction_scheduling_group = co_await create_scheduling_group("compaction", 1000);
        _scheduling_groups->maintenance_compaction_scheduling_group = co_await create_scheduling_group("maintenance_compaction", 200);
        _scheduling_groups->memory_compaction_scheduling_group = co_await create_scheduling_group("mem_compaction", 1000);
        _scheduling_groups->logstor_compaction_scheduling_group = co_await create_scheduling_group("logstor_compaction", 1000);
        _scheduling_groups->streaming_scheduling_group = co_await create_scheduling_group("streaming", 200);
        _scheduling_groups->statement_scheduling_group = co_await create_scheduling_group("statement", 1000);
        _scheduling_groups->memtable_scheduling_group = co_await create_scheduling_group("memtable", 1000);
        _scheduling_groups->memtable_to_cache_scheduling_group = co_await create_scheduling_group("memtable_to_cache", 200);
        _scheduling_groups->gossip_scheduling_group = co_await create_scheduling_group("gossip", 1000);
        _scheduling_groups->export_import_scheduling_group = co_await create_scheduling_group("export_import", 200);
    }
    co_return *_scheduling_groups;
}

cql_test_config::cql_test_config()
    : cql_test_config(make_shared<db::config>())
{}

cql_test_config::cql_test_config(shared_ptr<db::config> cfg)
    : db_config(cfg)
{
    // This causes huge amounts of commitlog writes to allocate space on disk,
    // which all get thrown away when the test is done. This can cause timeouts
    // if /tmp is not tmpfs.
    db_config->commitlog_use_o_dsync.set(false);

    db_config->add_all_default_extensions();

    db_config->flush_schema_tables_after_modification.set(false);
    db_config->commitlog_use_o_dsync(false);

    db_config->rf_rack_valid_keyspaces(true);

    // Preallocating and zero-filling logstor files wastes disk space and I/O
    // for data that is thrown away when the test ends.
    db_config->logstor_sparse_files(true);
}

cql_test_config::cql_test_config(const cql_test_config&) = default;
cql_test_config::~cql_test_config() = default;

static const sstring testing_superuser = "tester";

// The options of conf/initial-cluster-config.cql, read relative to the current directory, in
// file order. Empty, with a warning, when the file is not there.
static std::vector<std::pair<sstring, std::optional<sstring>>> read_conf_initial_cluster_config() {
    using statement = cql3::statements::alter_cluster_config_statement;
    const std::string conf_path = "conf/initial-cluster-config.cql";
    std::vector<std::pair<sstring, std::optional<sstring>>> options;
    if (std::ifstream conf{conf_path}) {
        const std::string text{std::istreambuf_iterator<char>(conf), {}};
        for (auto& raw : cql3::query_processor::parse_statements(text, cql3::dialect{}, cql3::query_processor::allow_empty::yes)) {
            auto* st = dynamic_cast<statement*>(raw.get());
            if (!st || st->get_scope() != statement::scope::cluster) {
                throw std::invalid_argument(fmt::format("{}: only ALTER CLUSTER statements are supported", conf_path));
            }
            options.emplace_back(st->config_name(), st->value());
        }
    } else {
        testlog.warn("{} not found in {}, creating the cluster without it", conf_path, std::filesystem::current_path().string());
    }
    return options;
}

cql_test_config without_conf_initial_cluster_config(cql_test_config cfg) {
    for (auto& [name, value] : read_conf_initial_cluster_config()) {
        cfg.initial_cluster_config[name] = std::nullopt;
    }
    return cfg;
}

// Returns conf/initial-cluster-config.cql with `overrides` applied, one ALTER CLUSTER
// statement per option.
static sstring make_initial_cluster_config(const std::map<sstring, std::optional<sstring>>& overrides) {
    auto options = read_conf_initial_cluster_config();
    for (const auto& [name, value] : overrides) {
        auto it = std::ranges::find(options, name, &decltype(options)::value_type::first);
        if (it != options.end()) {
            it->second = value;
        } else {
            options.emplace_back(name, value);
        }
    }
    sstring result;
    for (const auto& [name, value] : options) {
        if (value) {
            result += seastar::format("ALTER CLUSTER WITH {} = {};\n", cql3::util::maybe_quote(name), cql3::util::single_quote(*value));
        }
    }
    return result;
}

// END TODO

data_dictionary::database
cql_test_env::data_dictionary() {
    return db().local().as_data_dictionary();
}

class single_node_cql_env : public cql_test_env {
public:
    static constexpr std::string_view ks_name = "ks";
    static std::atomic<bool> active;
private:
    sharded<default_sstable_compressor_factory> _scf;
    sharded<replica::database> _db;
    sharded<gms::feature_service> _feature_service;
    sharded<sstables::storage_manager> _sstm;
    sharded<service::storage_proxy> _proxy;
    sharded<service::paxos::paxos_store> _paxos_store;
    sharded<cql3::query_processor> _qp;
    sharded<auth::service> _auth_service;
    sharded<auth::cache> _auth_cache;
    sharded<db::view::view_builder> _view_builder;
    sharded<db::view::view_building_worker> _view_building_worker;
    sharded<db::view::view_update_generator> _view_update_generator;
    sharded<service::migration_notifier> _mnotifier;
    sharded<qos::service_level_controller> _sl_controller;
    sharded<service::client_routes_service> _client_routes;
    sharded<qos::service_level_controller::auth_integration> _sl_controller_auth_integration;
    sharded<service::topology_state_machine> _topology_state_machine;
    sharded<db::view::view_building_state_machine> _view_building_state_machine;
    sharded<netw::walltime_compressor_tracker> _compressor_tracker;
    sharded<service::migration_manager> _mm;
    sharded<db::batchlog_manager> _batchlog_manager;
    sharded<db::cluster_config_manager> _cluster_config_manager;
    sharded<db::cluster_config_db_config_bridge> _cluster_config_db_config_bridge;
    sharded<compaction::cluster_config_listener> _compaction_cluster_config_listener;
    sharded<replica::logstor::cluster_config_listener> _logstor_cluster_config_listener;
    sharded<gms::gossiper> _gossiper;
    sharded<service::raft_group_registry> _group0_registry;
    sharded<db::system_keyspace> _sys_ks;
    sharded<service::tablet_allocator> _tablet_allocator;
    sharded<db::system_distributed_keyspace> _sys_dist_ks;
    sharded<locator::snitch_ptr> _snitch;
    sharded<compaction::compaction_manager> _cm;
    sharded<tasks::task_manager> _task_manager;
    sharded<netw::messaging_service> _ms;
    sharded<service::strong_consistency::raft_resize_tracker> _raft_resize_tracker;
    sharded<service::strong_consistency::groups_manager> _groups_manager;
    sharded<service::strong_consistency::coordinator> _sc_coordinator;
    sharded<service::storage_service> _ss;
    sharded<locator::shared_token_metadata> _token_metadata;
    sharded<locator::effective_replication_map_factory> _erm_factory;
    sharded<sstables::directory_semaphore> _sst_dir_semaphore;
    std::optional<utils::disk_space_monitor> _disk_space_monitor_shard0;
    sharded<lang::manager> _lang_manager;
    sharded<cql3::cql_config> _cql_config;
    sharded<updateable_timeout_config> _timeout_config;
    sharded<service::endpoint_lifecycle_notifier> _elc_notif;
    sharded<cdc::generation_service> _cdc_generation_service;
    sharded<repair_service> _repair;
    sharded<streaming::stream_manager> _stream_manager;
    sharded<service::mapreduce_service> _mapreduce_service;
    sharded<direct_failure_detector::failure_detector> _fd;
    sharded<gms::gossip_address_map> _gossip_address_map;
    sharded<service::direct_fd_pinger> _fd_pinger;
    sharded<cdc::cdc_service> _cdc;
    sharded<vector_search::vector_store_client> _vector_store_client;
    db::config* _db_config;
    bool _follow_shard_bounces = true;
    static constexpr unsigned max_bounce_depth = 10;

    service::raft_group0_client* _group0_client;

private:
    struct core_local_state {
        service::client_state client_state;

        core_local_state(auth::service& auth_service, qos::service_level_controller& sl_controller, timeout_config timeout, abort_source& as)
            : client_state(service::client_state::external_tag{}, auth_service, &sl_controller, timeout,
                    socket_address(), false, &as)
        {
            auto exts = client_state.get_protocol_extensions();
            exts.set(cql_transport::cql_protocol_extension::TABLETS_ROUTING_V1);
            client_state.set_protocol_extensions(std::move(exts));
            client_state.set_login(auth::authenticated_user(testing_superuser));
        }

        future<> stop() {
            return make_ready_future<>();
        }
    };
    sharded<core_local_state> _core_local;
public:
    virtual cql3::dialect test_dialect() override {
        return cql3::dialect{
            .duplicate_bind_variable_names_refer_to_same_variable = _db.local().get_config().cql_duplicate_bind_variable_names_refer_to_same_variable(),
            .max_relations_in_where_clause = _db.local().get_config().max_relations_in_where_clause(),
            .in_bind_variable_name_uses_uppercase_operator = _db.local().get_config().cql_in_bind_variable_name_uses_uppercase_operator(),
            .max_type_nesting = cql3::cql3_type::max_nesting(_cluster_config_manager.local()),
        };
    }
private:
    auto make_query_state() {
        // Only fall back to the default keyspace if the client state doesn't
        // have one yet, otherwise a keyspace selected with USE would be reset
        // before each statement.
        if (_core_local.local().client_state.get_raw_keyspace().empty() && _db.local().has_keyspace(ks_name)) {
            _core_local.local().client_state.set_keyspace(_db.local(), ks_name);
        }
        return ::make_shared<service::query_state>(_core_local.local().client_state, empty_service_permit());
    }

    // result_message is shard-local (thread_local type singletons); ship rows
    // as plain bytes + type names instead, like the real server's serialized reply.
    struct foreign_result {
        std::vector<std::pair<sstring, sstring>> columns;    // name, type name
        std::vector<std::vector<bytes_opt>> rows;
        bytes_opt paging_state;
        bool is_rows = false;
    };

    static foreign_result extract_result(const cql_transport::messages::result_message& msg) {
        struct extractor : cql_transport::messages::result_message::visitor_base {
            foreign_result out;
            void visit(const cql_transport::messages::result_message::rows& r) override {
                out.is_rows = true;
                for (auto&& col : r.rs().get_metadata().get_names()) {
                    out.columns.emplace_back(col->name->to_string(), col->type->name());
                }
                for (const auto& row : r.rs().result_set().rows()) {
                    out.rows.push_back(row | std::views::transform([] (const managed_bytes_opt& c) {
                        return c ? bytes_opt(to_bytes(*c)) : bytes_opt();
                    }) | std::ranges::to<std::vector>());
                }
                if (auto ps = r.rs().get_metadata().paging_state()) {
                    out.paging_state = ps->serialize();
                }
            }
        } e;
        msg.accept(e);
        return std::move(e.out);
    }

    static ::shared_ptr<cql_transport::messages::result_message> rebuild_result(foreign_result fr) {
        if (!fr.is_rows) {
            return ::make_shared<cql_transport::messages::result_message::void_message>();
        }
        auto specs = fr.columns | std::views::transform([] (const auto& c) {
            return make_lw_shared<cql3::column_specification>("", "",
                    ::make_shared<cql3::column_identifier>(c.first, true),
                    db::marshal::type_parser::parse(c.second));
        }) | std::ranges::to<std::vector>();
        auto rs = std::make_unique<cql3::result_set>(std::move(specs));
        for (auto& row : fr.rows) {
            rs->add_row(std::move(row));
        }
        if (fr.paging_state) {
            rs->get_metadata().set_paging_state(service::pager::paging_state::deserialize(std::move(fr.paging_state)));
        }
        return ::make_shared<cql_transport::messages::result_message::rows>(cql3::result(std::move(rs)));
    }

    // Re-runs a bounced statement on its target shard (mirrors transport/server.cc).
    future<::shared_ptr<cql_transport::messages::result_message>> handle_shard_bounce(
            ::shared_ptr<cql_transport::messages::result_message> msg,
            std::function<future<::shared_ptr<cql_transport::messages::result_message>>(cql3::computed_function_values)> retry,
            unsigned depth = 0) {
        auto bounce_msg = dynamic_pointer_cast<cql_transport::messages::result_message::bounce>(msg);
        if (!bounce_msg || !_follow_shard_bounces) {
            co_return msg;
        }
        // Bound the recursion: don't blow the stack on a bounce loop.
        if (depth >= max_bounce_depth) {
            throw std::runtime_error(format("cql_test_env: exceeded {} shard bounces; likely a bounce loop", max_bounce_depth));
        }
        auto shard = bounce_msg->target_shard();
        auto cached_fn_calls = bounce_msg->take_cached_pk_function_calls();
        auto foreign_retry = make_foreign(std::make_unique<decltype(retry)>(std::move(retry)));
        // USE only changes the origin shard's client state; carry over the keyspace (not the login).
        sstring ks = _core_local.local().client_state.get_raw_keyspace();
        auto fr = co_await smp::submit_to(shard, [this, ks = std::move(ks), foreign_retry = std::move(foreign_retry), cached_fn_calls = std::move(cached_fn_calls)] () mutable {
            if (!ks.empty()) {
                _core_local.local().client_state.set_keyspace(_db.local(), ks);
            }
            return (*foreign_retry)(std::move(cached_fn_calls)).then([] (auto reply) {
                // Raise here; exceptions cross shards fine, result_message doesn't.
                return cql_transport::messages::propagate_exception_as_future(std::move(reply)).then([] (auto reply) {
                    return extract_result(*reply);
                });
            });
        });
        co_return rebuild_result(std::move(fr));
    }

    static cql3::query_options with_paging_state(cql3::query_options qo, lw_shared_ptr<const service::pager::paging_state> ps) {
        auto tvb = qo.get_tablet_version_block();
        cql3::query_options ret(std::make_unique<cql3::query_options>(std::move(qo)), std::move(ps));
        if (tvb) {
            ret.set_tablet_version_block(*tvb);
        }
        return ret;
    }

    // The paging state is a shard-local lw_shared_ptr: strip it before the options
    // cross shards, and re-create it from bytes on arrival.
    static std::pair<cql3::query_options, bytes_opt> strip_paging_state(const cql3::query_options& qo) {
        auto ps = qo.get_paging_state();
        // The copy's value views still point into `qo`, which the caller keeps alive during the retry.
        return {with_paging_state(cql3::query_options(qo), nullptr), ps ? ps->serialize() : bytes_opt()};
    }

    static cql3::query_options restore_paging_state(cql3::query_options qo, bytes_opt ps) {
        return with_paging_state(std::move(qo), service::pager::paging_state::deserialize(std::move(ps)));
    }

    future<::shared_ptr<cql_transport::messages::result_message>> do_execute_direct(sstring text, cql3::dialect d, cql3::query_options qo,
            cql3::computed_function_values cached_fn_calls, unsigned depth = 0) {
        // Copy before stamping the fn calls in: the retry gets its own set from
        // the next bounce, and must not inherit this one's.
        auto [qo_for_retry, ps] = strip_paging_state(qo);
        auto qs = make_query_state();
        if (!cached_fn_calls.empty()) {
            qo.set_cached_pk_function_calls(std::move(cached_fn_calls));
        }
        auto msg = co_await local_qp().execute_direct_without_checking_exception_message(text, *qs, d, qo);
        co_return co_await handle_shard_bounce(std::move(msg), [this, text, d, qo = std::move(qo_for_retry), ps = std::move(ps), depth] (cql3::computed_function_values fn_calls) mutable {
            return do_execute_direct(text, d, restore_paging_state(std::move(qo), std::move(ps)), std::move(fn_calls), depth + 1);
        }, depth);
    }
public:
    single_node_cql_env()
    {
        tests::adjust_rlimit();
    }

    virtual future<::shared_ptr<cql_transport::messages::result_message>> execute_cql(std::string_view text) override {
        return execute_cql(text, test_dialect());
    }

    virtual future<::shared_ptr<cql_transport::messages::result_message>> execute_cql(std::string_view text, cql3::dialect d) override {
        testlog.trace("{}(\"{}\")", __FUNCTION__, text);
        return do_execute_direct(sstring(text), d, cql3::query_options(cql3::query_options::DEFAULT), {}).then([] (auto msg) {
            return cql_transport::messages::propagate_exception_as_future(std::move(msg));
        });
    }

    virtual future<::shared_ptr<cql_transport::messages::result_message>> execute_cql(
        std::string_view text,
        std::unique_ptr<cql3::query_options> qo) override
    {
        testlog.trace("{}(\"{}\")", __FUNCTION__, text);
        return do_execute_direct(sstring(text), test_dialect(), std::move(*qo), {}).then([] (auto msg) {
            return cql_transport::messages::propagate_exception_as_future(std::move(msg));
        });
    }

    virtual future<cql3::prepared_cache_key_type> prepare(sstring query) override {
        // The client state is per shard and USE only changes the one on the
        // shard it ran on, so prepare with the keyspace of the local shard on
        // every shard, and compute the returned id with it too, that is what
        // execute_prepared() will look it up with.
        sstring ks = make_query_state()->get_client_state().get_raw_keyspace();
        return qp().invoke_on_all([query, ks, this] (auto& local_qp) {
            auto qs = this->make_query_state();
            if (!ks.empty()) {
                qs->get_client_state().set_keyspace(_db.local(), ks);
            }
            return local_qp.prepare(query, *qs, test_dialect()).finally([qs] {}).discard_result();
        }).then([query, ks, this] {
            return local_qp().compute_id(query, ks, test_dialect());
        });
    }

    virtual future<::shared_ptr<cql_transport::messages::result_message>> execute_prepared(
        cql3::prepared_cache_key_type id,
        cql3::raw_value_vector_with_unset values,
        db::consistency_level cl = db::consistency_level::ONE) override {

        const auto& so = cql3::query_options::specific_options::DEFAULT;
        auto options = std::make_unique<cql3::query_options>(cl,
                std::move(values), cql3::query_options::specific_options{
                            so.page_size,
                            so.state,
                            db::consistency_level::SERIAL,
                            so.timestamp,
                        });
        return execute_prepared_with_qo(id, std::move(options));
    }

    future<::shared_ptr<cql_transport::messages::result_message>> do_execute_prepared(cql3::prepared_cache_key_type id,
            cql3::query_options qo, cql3::computed_function_values cached_fn_calls, unsigned depth = 0) {
        // Keep a pristine (unprepared) copy for a possible retry: qo.prepare()
        // below is not idempotent for named bind variables.
        auto [qo_for_retry, ps] = strip_paging_state(qo);
        auto qs = make_query_state();
        bool needs_authorization = false;
        // First, try to lookup in the cache of already authorized statements. If the corresponding entry is not found there
        // look for the prepared statement and then authorize it.
        auto prepared = local_qp().get_prepared(qs->get_client_state().user(), id);
        if (!prepared) {
            needs_authorization = true;
            prepared = local_qp().get_prepared(id);
        }
        if (!prepared) {
            throw not_prepared_exception(id);
        }
        auto stmt = prepared->statement;

        SCYLLA_ASSERT(stmt->get_bound_terms() == qo.get_values_count());
        qo.prepare(prepared->bound_names);
        if (!cached_fn_calls.empty()) {
            qo.set_cached_pk_function_calls(std::move(cached_fn_calls));
        }

        auto msg = co_await local_qp().execute_prepared_without_checking_exception_message(*qs, std::move(stmt), qo, std::move(prepared), id, needs_authorization);
        co_return co_await handle_shard_bounce(std::move(msg), [this, id, qo = std::move(qo_for_retry), ps = std::move(ps), depth] (cql3::computed_function_values fn_calls) mutable {
            return do_execute_prepared(id, restore_paging_state(std::move(qo), std::move(ps)), std::move(fn_calls), depth + 1);
        }, depth);
    }

    virtual future<::shared_ptr<cql_transport::messages::result_message>> execute_prepared_with_qo(
        cql3::prepared_cache_key_type id,
        std::unique_ptr<cql3::query_options> qo) override
    {
        return do_execute_prepared(id, std::move(*qo), {}).then([] (auto msg) {
            return cql_transport::messages::propagate_exception_as_future(std::move(msg));
        });
    }

    virtual future<utils::chunked_vector<mutation>> get_modification_mutations(const sstring& text) override {
        auto qs = make_query_state();
        auto cql_stmt = local_qp().get_statement(text, qs->get_client_state(), test_dialect(),
                cql3::query_processor::prepared_for_driver::no)->statement;
        auto modif_stmt = dynamic_pointer_cast<cql3::statements::modification_statement>(std::move(cql_stmt));
        if (!modif_stmt) {
            throw std::runtime_error(format("get_stmt_mutations: not a modification statement: {}", text));
        }
        auto& qo = cql3::query_options::DEFAULT;
        auto timeout = db::timeout_clock::now() + qs->get_client_state().get_timeout_config().write_timeout;
        cql3::statements::modification_spec spec(*modif_stmt, qo);

        return cql3::statements::eventual_consistency::get_mutations(*modif_stmt, local_qp(), qo, timeout, false, qo.get_timestamp(*qs), *qs, std::move(spec))
            .finally([qs, modif_stmt = std::move(modif_stmt)] {});
    }

    virtual future<> create_table(std::function<schema(std::string_view)> schema_maker) override {
        schema_builder builder(make_lw_shared<schema>(schema_maker(ks_name)));
        auto s = builder.build(schema_builder::compact_storage::no);
        auto group0_guard = co_await _mm.local().start_group0_operation();
        auto ts = group0_guard.write_timestamp();
        co_return co_await _mm.local().announce(co_await service::prepare_new_column_family_announcement(_proxy.local(), s, ts), std::move(group0_guard), "");
    }

    virtual service::client_state& local_client_state() override {
        return _core_local.local().client_state;
    }

    virtual replica::database& local_db() override {
        return _db.local();
    }

    virtual sharded<locator::shared_token_metadata>& shared_token_metadata() override {
        return _token_metadata;
    }

    cql3::query_processor& local_qp() override {
        return _qp.local();
    }

    sharded<replica::database>& db() override {
        return _db;
    }

    sharded<cql3::query_processor>& qp() override {
        return _qp;
    }

    auth::service& local_auth_service() override {
        return _auth_service.local();
    }

    virtual sharded<db::view::view_builder>& view_builder() override {
        return _view_builder;
    }

    virtual db::view::view_builder& local_view_builder() override {
        return _view_builder.local();
    }

    virtual db::view::view_update_generator& local_view_update_generator() override {
        return _view_update_generator.local();
    }

    virtual sharded<db::view::view_building_worker>& view_building_worker() override {
        return _view_building_worker;
    }

    virtual service::migration_notifier& local_mnotifier() override {
        return _mnotifier.local();
    }

    virtual sharded<service::migration_manager>& migration_manager() override {
        return _mm;
    }

    virtual sharded<db::batchlog_manager>& batchlog_manager() override {
        return _batchlog_manager;
    }

    virtual sharded<db::cluster_config_manager>& cluster_config_manager() override {
        return _cluster_config_manager;
    }

    virtual sharded<netw::messaging_service>& get_messaging_service() override {
        return _ms;
    }

    virtual sharded<gms::gossiper>& gossiper() override {
        return _gossiper;
    }

    virtual service::raft_group0_client& get_raft_group0_client() override {
        return *_group0_client;
    }

    virtual sharded<service::raft_group_registry>& get_raft_group_registry() override {
        return _group0_registry;
    }

    virtual sharded<db::system_keyspace>& get_system_keyspace() override {
        return _sys_ks;
    }

    virtual sharded<db::system_distributed_keyspace>& get_system_distributed_keyspace() override {
        return _sys_dist_ks;
    }

    virtual sharded<service::tablet_allocator>& get_tablet_allocator() override {
        return _tablet_allocator;
    }

    virtual sharded<service::storage_proxy>& get_storage_proxy() override {
        return _proxy;
    }

    virtual sharded<service::paxos::paxos_store>& get_paxos_store() override {
        return _paxos_store;
    }

    virtual sharded<gms::feature_service>& get_feature_service() override {
        return _feature_service;
    }

    virtual sharded<sstables::storage_manager>& get_sstorage_manager() override {
        return _sstm;
    }

    virtual sharded<service::storage_service>& get_storage_service() override {
        return _ss;
    }

    virtual sharded<tasks::task_manager>& get_task_manager() override {
        return _task_manager;
    }

    virtual sharded<service::topology_state_machine>& get_topology_state_machine() override {
        return _topology_state_machine;
    }

    virtual future<> refresh_client_state() override {
        return _core_local.invoke_on_all([] (core_local_state& state) {
            state.client_state.maybe_update_per_service_level_params();
        });
    }

    future<> create_keyspace(const cql_test_config& cfg, std::string_view name) {
        sstring options = "";
        if (cfg.initial_tablets) {
            options = format(" and tablets = {{'initial' : {}}}", *cfg.initial_tablets);
        } else if (cfg.db_config->enable_tablets()) {
            options = " and tablets = {'enabled' : true}";
        }
        if (cfg.strongly_consistent_tables) {
            options += " and consistency = 'global'";
        }
        if (cfg.keyspace_storage_options) {
            // storage_options::from_map() takes the type plus the entries to_map() emits.
            sstring storage = format("'type': '{}'", cfg.keyspace_storage_options->type_string());
            for (const auto& [key, value] : cfg.keyspace_storage_options->to_map()) {
                storage += format(", '{}': '{}'", key, value);
            }
            options += format(" and storage = {{{}}}", storage);
        }
        auto query = seastar::format("create keyspace {} with replication = {{ 'class' : 'org.apache.cassandra.locator.NetworkTopologyStrategy', 'replication_factor' : 1}}{};", name,
                            options);
        return execute_cql(query).discard_result();
    }

    virtual sharded<vector_search::vector_store_client>& vector_store_client() override {
        return _vector_store_client;
    }


    static future<> do_with(std::function<future<>(cql_test_env&)> func, cql_test_config cfg_in, std::optional<cql_test_init_configurables> init_configurables) {
        return seastar::async([cfg_in = std::move(cfg_in), init_configurables = std::move(init_configurables), func] {
            logalloc::prime_segment_pool(memory::stats().total_memory(), memory::min_free_memory()).get();
            bool old_active = false;
            if (!active.compare_exchange_strong(old_active, true)) {
                throw std::runtime_error("Starting more than one cql_test_env at a time not supported due to singletons.");
            }
            auto deactivate = defer([] noexcept {
                bool old_active = true;
                auto success = active.compare_exchange_strong(old_active, false);
                SCYLLA_ASSERT(success);
            });

            smp::invoke_on_all([] { cdc::register_cdc_partitioner(); }).get();

            // FIXME: make the function storage non static
            auto clear_funcs = defer([] noexcept {
                smp::invoke_on_all([] () {
                    cql3::functions::change_batch batch;
                    batch.clear_functions();
                    batch.commit();
                }).get();
            });

            single_node_cql_env env;
            env.run_in_thread(std::move(func), std::move(cfg_in), std::move(init_configurables));
        });
    }

    static void do_with_noreentrant_thread(std::function<future<>(cql_test_env&)> func, cql_test_config cfg_in, std::optional<cql_test_init_configurables> init_configurables) {
        single_node_cql_env env;
        env.run_in_thread(std::move(func), std::move(cfg_in), std::move(init_configurables));
    }

private:
    static auto defer_verbose_shutdown(const char* what, std::function<void()> func) {
        return defer([what, func = std::move(func)] noexcept {
            testlog.info("Shutting down {}", what);
            try {
                func();
                testlog.info("Shutting down {} was successful", what);
            } catch (...) {
                testlog.error("Unexpected error shutting down {}: {}", what, std::current_exception());
                throw;
            }
        });
    }

    void run_in_thread(std::function<future<>(cql_test_env&)> func, cql_test_config cfg_in, std::optional<cql_test_init_configurables> init_configurables) {
            using namespace std::filesystem;

            _follow_shard_bounces = cfg_in.follow_shard_bounces;

            // disable reactor stall detection during startup
            auto blocked_reactor_notify_ms = engine().get_blocked_reactor_notify_ms();
            smp::invoke_on_all([] {
                engine().update_blocked_reactor_notify_ms(std::chrono::milliseconds(1000000));
            }).get();

            sharded<abort_source> abort_sources;
            abort_sources.start().get();
            // FIXME: handle signals (SIGINT, SIGTERM) - request aborts
            auto stop_abort_sources = defer([&] noexcept { abort_sources.stop().get(); });

            debug::the_database = &_db;
            auto reset_db_ptr = defer([] noexcept {
                debug::the_database = nullptr;
            });
            auto cfg = cfg_in.db_config;
            if (!cfg->reader_concurrency_semaphore_serialize_limit_multiplier.is_set()) {
                cfg->reader_concurrency_semaphore_serialize_limit_multiplier.set(std::numeric_limits<uint32_t>::max());
            }
            if (!cfg->reader_concurrency_semaphore_kill_limit_multiplier.is_set()) {
                cfg->reader_concurrency_semaphore_kill_limit_multiplier.set(std::numeric_limits<uint32_t>::max());
            }
            if (!cfg->view_update_reader_concurrency_semaphore_serialize_limit_multiplier.is_set()) {
                cfg->view_update_reader_concurrency_semaphore_serialize_limit_multiplier.set(std::numeric_limits<uint32_t>::max());
            }
            if (!cfg->view_update_reader_concurrency_semaphore_kill_limit_multiplier.is_set()) {
                cfg->view_update_reader_concurrency_semaphore_kill_limit_multiplier.set(std::numeric_limits<uint32_t>::max());
            }
            cfg->critical_disk_utilization_level.set(1.0f);

            tmpdir data_dir;
            auto data_dir_path = data_dir.path().string();
            if (!cfg->data_file_directories.is_set()) {
                cfg->data_file_directories.set({data_dir_path});
            } else {
                data_dir_path = cfg->data_file_directories()[0];
            }
            cfg->commitlog_directory.set(data_dir_path + "/commitlog.dir");
            cfg->schema_commitlog_directory.set(cfg->commitlog_directory() + "/schema");
            cfg->hints_directory.set(data_dir_path + "/hints.dir");
            cfg->view_hints_directory.set(data_dir_path + "/view_hints.dir");
            cfg->logstor_directory.set(data_dir_path + "/logstor.dir");
            if (!cfg->initial_cluster_config_file.is_set()) {
                // Without statements, this clears the path set by an earlier env with the same db::config.
                std::string path;
                if (auto statements = make_initial_cluster_config(cfg_in.initial_cluster_config); !statements.empty()) {
                    create_directories(data_dir_path.c_str());
                    path = data_dir_path + "/initial-cluster-config.cql";
                    std::ofstream(path) << statements;
                }
                cfg->initial_cluster_config_file.set(std::move(path));
            }
            cfg->num_tokens.set(256);
            cfg->ring_delay_ms.set(500);
            cfg->shutdown_announce_in_ms.set(0);
            cfg->broadcast_to_all_shards().get();
            smp::invoke_on_all([&] {
                sstables::global_cache_index_pages = cfg->cache_index_pages.operator utils::updateable_value<bool>();
            }).get();
            create_directories((data_dir_path + "/system").c_str());
            create_directories(cfg->commitlog_directory().c_str());
            create_directories(cfg->schema_commitlog_directory().c_str());
            create_directories(cfg->logstor_directory().c_str());
            create_directories(cfg->hints_directory().c_str());
            create_directories(cfg->view_hints_directory().c_str());
            for (unsigned i = 0; i < this_smp_shard_count(); ++i) {
                create_directories(seastar::format("{}/{}", cfg->hints_directory(), i).c_str());
                create_directories(seastar::format("{}/{}", cfg->view_hints_directory(), i).c_str());
            }

            if (!cfg->max_memory_for_unlimited_query_soft_limit.is_set()) {
                cfg->max_memory_for_unlimited_query_soft_limit.set(uint64_t(query::result_memory_limiter::unlimited_result_size));
            }
            if (!cfg->max_memory_for_unlimited_query_hard_limit.is_set()) {
                cfg->max_memory_for_unlimited_query_hard_limit.set(uint64_t(query::result_memory_limiter::unlimited_result_size));
            }

            auto scheduling_groups = get_scheduling_groups().get();
            debug::streaming_scheduling_group = scheduling_groups.streaming_scheduling_group;
            debug::gossip_scheduling_group = scheduling_groups.streaming_scheduling_group;

            auto notify_set = init_configurables
                ? configurable::init_all(*cfg, init_configurables->extensions, service_set(
                    _db, _ss, _mm, _proxy, _feature_service, _ms, _qp, _batchlog_manager
                )).get()
                : configurable::notify_set{}
                ;

            auto stop_configurables = defer_verbose_shutdown("configurables", [&] { notify_set.notify_all(configurable::system_state::stopped).get(); });

            auto schema_initializer_checkpoint = schema_builder::capture_schema_initializers_checkpoint();
            register_compression_initializer(*cfg, [this] {
                return bool(_feature_service.local().sstable_compression_dicts);
            });
            register_speculative_retry_initializer(*cfg);

            // Important to restore schema initializers during shutdown to
            // support tests that repeatedly create `cql_test_env` instances.
            auto unregister_schema_initializers = defer_verbose_shutdown("schema initializers", [schema_initializer_checkpoint] {
                schema_builder::restore_schema_initializers_checkpoint(schema_initializer_checkpoint);
            });

            replica::set_strongly_consistent_tables_enabled(cfg->check_experimental(
                db::experimental_features_t::feature::STRONGLY_CONSISTENT_TABLES
            ));
            smp::invoke_on_all([] { db::system_keyspace::reset_tablets_schema_for_testing(); }).get();

            gms::feature_config fcfg;
            fcfg.disabled_features = get_disabled_features_from_db_config(*cfg, cfg_in.disabled_features);
            _feature_service.start(fcfg).get();
            auto stop_feature_service = defer_verbose_shutdown("feature service", [this] { _feature_service.stop().get(); });

            auto my_address = cfg_in.broadcast_address;

            locator::snitch_config snitch_config;
            snitch_config.listen_address = my_address;
            snitch_config.broadcast_address = my_address;
            _snitch.start(snitch_config).get();
            auto stop_snitch = defer_verbose_shutdown("snitch", [this] { _snitch.stop().get(); });
            _snitch.invoke_on_all(&locator::snitch_ptr::start).get();

            locator::token_metadata::config tm_cfg;
            tm_cfg.topo_cfg.this_endpoint = my_address;
            tm_cfg.topo_cfg.this_cql_address = my_address;
            tm_cfg.topo_cfg.local_dc_rack = { _snitch.local()->get_datacenter(), _snitch.local()->get_rack() };
            _token_metadata.start([] () noexcept { return db::schema_tables::hold_merge_lock(); }, tm_cfg).get();
            auto stop_token_metadata = defer_verbose_shutdown("token metadata", [this] { _token_metadata.stop().get(); });

            _erm_factory.start().get();
            auto stop_erm_factory = deferred_stop(_erm_factory);

            _mnotifier.start().get();
            auto stop_mm_notify = defer_verbose_shutdown("migration manager notifier", [this] { _mnotifier.stop().get(); });

            _sst_dir_semaphore.start(cfg->initial_sstable_loading_concurrency()).get();
            auto stop_sst_dir_sem = defer_verbose_shutdown("sst dir semaphore", [this] {
                _sst_dir_semaphore.stop().get();
            });

            replica::database_config dbcfg;
            if (cfg_in.dbcfg) {
                dbcfg = std::move(*cfg_in.dbcfg);
            } else {
                dbcfg.available_memory = memory::stats().total_memory();
            }
            dbcfg.test_sstable_data_format_default = cfg_in.test_sstable_data_format_default
                    ? *cfg_in.test_sstable_data_format_default
                    : sstables::test_sstable_data_format_default_from_env();

            dbcfg.compaction_scheduling_group = scheduling_groups.compaction_scheduling_group;
            dbcfg.maintenance_compaction_scheduling_group = scheduling_groups.maintenance_compaction_scheduling_group;
            dbcfg.memory_compaction_scheduling_group = scheduling_groups.memory_compaction_scheduling_group;
            dbcfg.logstor_compaction_scheduling_group = scheduling_groups.logstor_compaction_scheduling_group;
            dbcfg.streaming_scheduling_group = scheduling_groups.streaming_scheduling_group;
            dbcfg.statement_scheduling_group = scheduling_groups.statement_scheduling_group;
            dbcfg.memtable_scheduling_group = scheduling_groups.memtable_scheduling_group;
            dbcfg.memtable_to_cache_scheduling_group = scheduling_groups.memtable_to_cache_scheduling_group;
            dbcfg.gossip_scheduling_group = scheduling_groups.gossip_scheduling_group;
            dbcfg.export_import_scheduling_group = scheduling_groups.export_import_scheduling_group;

            auto get_tm_cfg = sharded_parameter([&] {
                return tasks::task_manager::config {
                    .task_ttl = cfg->task_ttl_seconds,
                };
            });
            _task_manager.start(std::move(get_tm_cfg), std::ref(abort_sources)).get();
            auto stop_task_manager = defer_verbose_shutdown("task manager", [this] {
                _task_manager.stop().get();
            });

            utils::disk_space_monitor::config dsm_cfg = {
                .sched_group = scheduling_groups.streaming_scheduling_group,
                .normal_polling_interval = cfg->disk_space_monitor_normal_polling_interval_in_seconds,
                .high_polling_interval = cfg->disk_space_monitor_high_polling_interval_in_seconds,
                .polling_interval_threshold = cfg->disk_space_monitor_polling_interval_threshold,
                .capacity_override = cfg->data_file_capacity,
            };
            _disk_space_monitor_shard0.emplace(abort_sources.local(), data_dir_path, dsm_cfg);
            _disk_space_monitor_shard0->start().get();
            auto stop_dsm = defer_verbose_shutdown("disk space monitor", [this] { _disk_space_monitor_shard0->stop().get(); });

            // get_cm_cfg is called on each shard when starting a sharded<compaction_manager>
            // we need the getter since updateable_value is not shard-safe (#7316)
            auto get_cm_cfg = sharded_parameter([&] {
                return compaction::compaction_manager::config {
                    .compaction_sched_group = compaction::compaction_manager::scheduling_group{dbcfg.compaction_scheduling_group},
                    .maintenance_sched_group = compaction::compaction_manager::scheduling_group{dbcfg.maintenance_compaction_scheduling_group},
                    .available_memory = dbcfg.available_memory,
                    .static_shares = cfg->compaction_static_shares,
                    .max_shares = cfg->compaction_max_shares,
                    .throughput_mb_per_sec = cfg->compaction_throughput_mb_per_sec,
                    .flush_all_tables_before_major = cfg->compaction_flush_all_tables_before_major_seconds() * 1s,
                };
            });
            _cm.start(std::move(get_cm_cfg), std::ref(abort_sources), std::ref(_task_manager)).get();
            auto stop_cm = deferred_stop(_cm);
            _cm.invoke_on_all(&compaction::compaction_manager::start, std::ref(*cfg), only_on_shard0(&*_disk_space_monitor_shard0)).get();

            _sl_controller.start(std::ref(_auth_service), std::ref(_token_metadata), std::ref(abort_sources), qos::service_level_options{.shares = 1000}, scheduling_supergroup(), scheduling_groups.statement_scheduling_group).get();
            auto stop_sl_controller = defer_verbose_shutdown("service level controller", [this] { _sl_controller.stop().get(); });
            _sl_controller.invoke_on_all(&qos::service_level_controller::start).get();

            _sstm.start(std::ref(*cfg), sstables::storage_manager::config{}).get();
            auto stop_sstm = deferred_stop(_sstm);

            lang::manager::config lang_config;
            lang_config.lua.max_bytes = cfg->user_defined_function_allocation_limit_bytes();
            lang_config.lua.max_contiguous = cfg->user_defined_function_contiguous_allocation_limit_bytes();
            lang_config.lua.timeout = std::chrono::milliseconds(cfg->user_defined_function_time_limit_ms());
            if (cfg->enable_user_defined_functions() && cfg->check_experimental(db::experimental_features_t::feature::UDF)) {
                lang_config.wasm = lang::manager::wasm_config {
                    .udf_memory_limit = cfg->wasm_udf_memory_limit(),
                    .cache_size = dbcfg.available_memory * cfg->wasm_cache_memory_fraction(),
                    .cache_instance_size = cfg->wasm_cache_instance_size_limit(),
                    .cache_timer_period = std::chrono::milliseconds(cfg->wasm_cache_timeout_in_ms()),
                    .yield_fuel = cfg->wasm_udf_yield_fuel(),
                    .total_fuel = cfg->wasm_udf_total_fuel(),
                };
            }

            _lang_manager.start(lang_config).get();
            auto stop_lang_manager = defer_verbose_shutdown("lang manager", [this] { _lang_manager.stop().get(); });
            _lang_manager.invoke_on_all(&lang::manager::start).get();

            auto numa_groups = local_engine->smp().shard_to_numa_node_mapping();
            _scf.start(sharded_parameter(default_sstable_compressor_factory::config::from_db_config, std::cref(*cfg), std::cref(numa_groups))).get();
            auto stop_scf = defer_verbose_shutdown("sstable_compressor_factory", [this] {
                _scf.stop().get();
            });

            _db_config = &*cfg;
            _db.start(std::ref(*cfg), dbcfg, std::ref(_mnotifier), std::ref(_feature_service), std::ref(_token_metadata), std::ref(_cm), std::ref(_sstm), std::ref(_lang_manager), std::ref(_sst_dir_semaphore), std::ref(_scf), std::ref(abort_sources), utils::cross_shard_barrier()).get();
            auto stop_db = defer_verbose_shutdown("database", [this] {
                _db.stop().get();
            });

            _db.invoke_on_all(&replica::database::start, std::ref(_sl_controller), only_on_shard0(&*_disk_space_monitor_shard0)).get();

            smp::invoke_on_all([blocked_reactor_notify_ms] {
                engine().update_blocked_reactor_notify_ms(blocked_reactor_notify_ms);
            }).get();

            service::storage_proxy::config spcfg {
                .hints_directory_initializer = db::hints::directory_initializer::make_dummy(),
            };
            spcfg.available_memory = memory::stats().total_memory();
            db::view::node_update_backlog b(this_smp_shard_count(), 10ms);

            _timeout_config.start(std::ref(*cfg)).get();
            auto stop_timeout_config = defer_verbose_shutdown("updateable timeout config", [this] { _timeout_config.stop().get(); });

            auto sc_coordinator_stats_key = scheduling_group_key_create(
                    make_scheduling_group_key_config<service::strong_consistency::stats>()).get();
            scheduling_group_key_config sg_conf =
                    make_scheduling_group_key_config<service::storage_proxy_stats::stats>();
            _proxy.start(std::ref(_db), spcfg, std::ref(b), scheduling_group_key_create(sg_conf).get(), std::ref(_feature_service), std::ref(_token_metadata), std::ref(_erm_factory), std::ref(_timeout_config)).get();
            auto stop_proxy = defer_verbose_shutdown("storage proxy", [this] { _proxy.stop().get(); });

            _cql_config.start(seastar::sharded_parameter([&] { return cql3::cql_config(*cfg); })).get();
            auto stop_cql_config = defer_verbose_shutdown("cql config", [this] { _cql_config.stop().get(); });

            cql3::query_processor::memory_config qp_mcfg;
            if (cfg_in.qp_mcfg) {
                qp_mcfg = *cfg_in.qp_mcfg;
            } else {
                qp_mcfg = {memory::stats().total_memory() / 256, memory::stats().total_memory() / 2560};
            }
            auto local_data_dict = seastar::sharded_parameter([] (const replica::database& db) { return db.as_data_dictionary(); }, std::ref(_db));

            utils::loading_cache_config auth_prep_cache_config;
            auth_prep_cache_config.max_size = qp_mcfg.authorized_prepared_cache_size;
            auth_prep_cache_config.expiry = std::min(std::chrono::milliseconds(cfg->permissions_validity_in_ms()),
                                                     std::chrono::duration_cast<std::chrono::milliseconds>(cql3::prepared_statements_cache::entry_expiry));
            auth_prep_cache_config.refresh = std::chrono::milliseconds(cfg->permissions_update_interval_in_ms());

            _vector_store_client.start(std::ref(*cfg)).get();
            auto stop_vector_store_client = defer_verbose_shutdown("vector store client", [this] {
                _vector_store_client.stop().get();
            });

            _qp.start(std::ref(_proxy), std::move(local_data_dict), std::ref(_mnotifier), std::ref(_vector_store_client), qp_mcfg, std::ref(_cql_config), auth_prep_cache_config, std::ref(_lang_manager)).get();
            auto stop_qp = defer_verbose_shutdown("query processor", [this] { _qp.stop().get(); });

            _cluster_config_manager.start(std::ref(_cluster_config_manager), std::ref(_db), std::ref(_qp)).get();
            auto stop_cluster_config_manager = defer_verbose_shutdown("cluster config manager", [this] {
                _cluster_config_manager.stop().get();
            });
            _db.invoke_on_all([this] (replica::database& db) {
                db.plug_cluster_config_manager(_cluster_config_manager.local());
            }).get();
            auto unplug_cluster_config_manager = defer_verbose_shutdown("cluster config manager in the database", [this] {
                _db.invoke_on_all([] (replica::database& db) { db.unplug_cluster_config_manager(); }).get();
            });
            _cluster_config_db_config_bridge.start(std::ref(_cluster_config_manager), std::ref(*cfg)).get();
            auto stop_cluster_config_db_config_bridge = defer_verbose_shutdown("cluster config db::config bridge", [this] {
                _cluster_config_db_config_bridge.stop().get();
            });
            _compaction_cluster_config_listener.start(std::ref(_cluster_config_manager), std::ref(_cm)).get();
            auto stop_compaction_cluster_config_listener = defer_verbose_shutdown("compaction cluster config listener", [this] {
                _compaction_cluster_config_listener.stop().get();
            });
            _logstor_cluster_config_listener.start(std::ref(_cluster_config_manager),
                    sharded_parameter([] (replica::database& db) { return std::ref(db.logstor_cluster_options()); }, std::ref(_db))).get();
            auto stop_logstor_cluster_config_listener = defer_verbose_shutdown("logstor cluster config listener", [this] {
                _logstor_cluster_config_listener.stop().get();
            });
            // Must stop before the manager, which the registrations point to.
            sharded<db::cluster_config_manager::config_callback_registration> parquet_writer_memory_fraction_registrations;
            parquet_writer_memory_fraction_registrations.start().get();
            auto stop_parquet_writer_memory_fraction_registrations = defer([&] () noexcept {
                parquet_writer_memory_fraction_registrations.stop().get();
            });
            parquet_writer_memory_fraction_registrations.invoke_on_all([this] (db::cluster_config_manager::config_callback_registration& registration) {
                registration = _cluster_config_manager.local().register_config_callback(
                        sstring(db::cluster_config_registry::option_name::parquet_writer_memory_fraction),
                        [this] (const db::cluster_config_registry::option& opt, const db::cluster_config_manager::lookup_context&, std::optional<sstring> value) {
                    const double fraction = db::cluster_config_registry::to_floating_point(opt, value);
                    _db.local().get_user_sstables_manager().set_parquet_writer_memory_fraction(fraction);
                    _db.local().get_system_sstables_manager().set_parquet_writer_memory_fraction(fraction);
                    return make_ready_future<>();
                });
            }).get();

            _elc_notif.start().get();
            auto stop_elc_notif = defer_verbose_shutdown("lifecycle notifier", [this] { _elc_notif.stop().get(); });

            set_abort_on_internal_error(true);
            const gms::inet_address listen("127.0.0.1");

            _sys_ks.start(std::ref(_qp), std::ref(_db)).get();
            auto stop_sys_kd = defer_verbose_shutdown("system keyspace", [this] {
                _sys_ks.stop().get();
            });

            replica::distributed_loader::init_system_keyspace(_sys_ks, _erm_factory, _db).get();
            _db.local().init_schema_commitlog();
            _sys_ks.invoke_on_all(&db::system_keyspace::mark_writable).get();

            _sys_ks.local().build_bootstrap_info().get();

            auto host_id = cfg_in.host_id;
            if (!host_id) {
                auto linfo = _sys_ks.local().load_local_info().get();
                if (!linfo.host_id) {
                    linfo.host_id = locator::host_id::create_random_id();
                }
                const auto location = _snitch.local()->get_location();
                linfo.dc = location.dc;
                linfo.rack = location.rack;
                host_id = linfo.host_id;
                _sys_ks.local().save_local_info(std::move(linfo), my_address, my_address).get();
            }
            locator::shared_token_metadata::mutate_on_all_shards(_token_metadata, [hostid = host_id] (locator::token_metadata& tm) {
                tm.set_host_id_cfg(hostid);
                tm.update_topology(hostid,
                                   std::nullopt,
                                   locator::node::state::normal,
                                   this_smp_shard_count());
                return make_ready_future<>();
            }).get();

            _gossip_address_map.start().get();
            auto stop_gossip_address_map = defer_verbose_shutdown("gossip address map", [this] {
                _gossip_address_map.stop().get();
            });

            _task_manager.invoke_on_all([&] (auto& tm) {
                tm.set_host_id(host_id);
            }).get();

            auto arct_cfg = [&] {
                return netw::advanced_rpc_compressor::tracker::config{
                    .zstd_quota_fraction{1.0},
                    .register_metrics = true,
                };
            };
            _compressor_tracker.start(arct_cfg).get();
            auto stop_compressor_tracker = defer_verbose_shutdown("compressor tracker", [this] { _compressor_tracker.stop().get(); });

            uint16_t port = 7000;
            seastar::server_socket tmp;

            // #20543 - if we should actually use message_server::listen, we need to find an unused port.
            // Create a dummy socket to pick the port for us. Unfortunately, due to reactor::posix_reuseport_detect()
            // currently giving back false always, we can't simply do this though. Thus this ugly loop.
            // Adding the stop defer before actually creating the service should be fine.

            auto stop_ms_func = [this] { _ms.stop().get(); };
            using stop_type = decltype(stop_ms_func);
            std::optional<decltype(defer_verbose_shutdown("", stop_type(stop_ms_func)))> stop_ms;

            do {
                stop_ms = std::nullopt;
                try {
                    if (cfg_in.ms_listen) {
                       tmp = seastar::listen(seastar::socket_address(listen, 0), listen_options{true});
                       port = tmp.local_address().port();
                    }
                    // Don't start listening so tests can be run in parallel if cfg_in.ms_listen is not set to true explicitly.
                    _ms.start(host_id, listen, std::move(port), std::ref(_feature_service),
                              std::ref(_gossip_address_map), gms::generation_type{}, std::ref(_compressor_tracker),
                              std::ref(_sl_controller)).get();
                    stop_ms = defer_verbose_shutdown("messaging service", stop_type(stop_ms_func));

                    if (cfg_in.ms_listen) {
                        // FIXME: should not need to do this - it makes this whole thing unsafe. But
                        // reactor::posix_reuseport_detect() currently always returns false, thus
                        // trying to grab a port and reusing it properly here does _not_ work at all.
                        // Once the seastar issue is fixed, we can just keep the tmp socket aliva across
                        // the listen invoke below.
                        tmp = {};
                        _ms.invoke_on_all(&netw::messaging_service::start_listen, std::ref(_token_metadata), [host_id] (gms::inet_address ip) {return host_id; }).get();
                    }
                } catch (std::system_error& e) {
                    // if we still hit a used port (quick other process), just shut down ms and try again.
                    if (port != 7000 && e.code().category() == std::system_category() && e.code().value() == EADDRINUSE) {
                        continue;
                    }
                    throw;
                }
            } while (false);

            // Normally the auth server is already stopped in here,
            // but if there is an initialization failure we have to
            // make sure to stop it now or ~sharded will SCYLLA_ASSERT.
            auto stop_auth_server = defer_verbose_shutdown("auth service", [this] {
                _auth_service.stop().get();
            });

            auto stop_sys_dist_ks = defer_verbose_shutdown("system distributed keyspace", [this] { _sys_dist_ks.stop().get(); });

            // Init gossiper
            std::set<gms::inet_address> seeds;
            auto seed_provider = db::config::seed_provider_type();
            if (seed_provider.parameters.contains("seeds")) {
                for (const auto& seed : utils::split_comma_separated_list(seed_provider.parameters.at("seeds"))) {
                    seeds.emplace(seed);
                }
            }
            if (seeds.empty()) {
                seeds.emplace("127.0.0.1");
            }

            _topology_state_machine.start().get();
            auto stop_topology_state_machine = defer_verbose_shutdown("topology state machine", [this] {
                _topology_state_machine.stop().get();
            });

            gms::gossip_config gcfg;
            gcfg.cluster_name = "Test Cluster";
            gcfg.seeds = std::move(seeds);
            gcfg.shutdown_announce_ms = 0;
            _gossiper.start(std::ref(abort_sources), std::ref(_token_metadata), std::ref(_ms), std::move(gcfg), std::ref(_gossip_address_map), std::ref(_topology_state_machine)).get();
            auto stop_ms_fd_gossiper = defer_verbose_shutdown("gossiper", [this] {
                _gossiper.stop().get();
            });
            _gossiper.invoke_on_all(&gms::gossiper::start).get();

            _fd_pinger.start(std::ref(_ms)).get();
            auto stop_fd_pinger = defer_verbose_shutdown("fd pinger", [this] { _fd_pinger.stop().get(); });

            service::direct_fd_clock fd_clock;
            _fd.start(
                std::ref(_fd_pinger), std::ref(fd_clock),
                service::direct_fd_clock::base::duration{std::chrono::milliseconds{100}}.count(),
                service::direct_fd_clock::base::duration{std::chrono::milliseconds{600}}.count(), gcfg.gossip_scheduling_group).get();

            auto stop_fd = defer_verbose_shutdown("direct failure detector", [this] {
                _fd.stop().get();
            });

            _group0_registry.start(
                raft::server_id{host_id.id},
                std::ref(_ms), std::ref(_fd)).get();
            auto stop_raft_gr = deferred_stop(_group0_registry);

            _feature_service.invoke_on_all([] (auto& fs) {
                return fs.enable(fs.supported_feature_set());
            }).get();

            _mapreduce_service.start(std::ref(_ms), std::ref(_proxy), std::ref(_db), std::ref(abort_sources)).get();
            auto stop_mapreduce_service =  defer_verbose_shutdown("mapreduce service", [this] { _mapreduce_service.stop().get(); });

            // gropu0 client exists only on shard 0
            service::raft_group0_client group0_client(_group0_registry.local(), _gossiper.local(), _sys_ks.local(), _token_metadata.local(), maintenance_mode_enabled::no);

            _mm.start(std::ref(_mnotifier), std::ref(_feature_service), std::ref(_ms), std::ref(_proxy), std::ref(_gossiper), std::ref(group0_client), std::ref(_sys_ks)).get();
            auto stop_mm = defer_verbose_shutdown("migration manager", [this] { _mm.stop().get(); });

            _tablet_allocator.start(service::tablet_allocator::config{}, std::ref(_mnotifier), std::ref(_db), std::ref(_cluster_config_manager)).get();
            auto stop_tablet_allocator = defer_verbose_shutdown("tablet allocator", [this] {
                _tablet_allocator.stop().get();
            });

            _view_building_state_machine.start().get();
            auto stop_view_building_state_machine = defer_verbose_shutdown("view building state machine", [this] {
                _view_building_state_machine.stop().get();
            });

            service::raft_group0 group0_service{
                    abort_sources.local(), _group0_registry.local(), _ms,
                    _gossiper.local(), _feature_service.local(), group0_client, scheduling_groups.gossip_scheduling_group};

            auto compression_dict_updated_callback = [] (std::string_view) { return make_ready_future<>(); };

            _sys_dist_ks.start(std::ref(_qp), std::ref(_mm), std::ref(_proxy)).get();

            _view_update_generator.start(std::ref(_db), std::ref(_proxy), std::ref(b), std::ref(abort_sources)).get();
            auto stop_view_update_generator = defer_verbose_shutdown("view update generator", [this] {
                _view_update_generator.stop().get();
            });

            _view_builder.start(std::ref(_db), std::ref(_sys_ks), std::ref(_mnotifier), std::ref(_view_update_generator), std::ref(group0_client), std::ref(_qp)).get();
            auto stop_view_builder = defer_verbose_shutdown("view builder", [this] {
                _view_builder.stop().get();
            });

            _stream_manager.start(std::ref(*cfg), std::ref(_db), std::ref(_view_builder), std::ref(_view_building_worker), std::ref(_ms), std::ref(_mm), std::ref(_gossiper), scheduling_groups.streaming_scheduling_group).get();
            auto stop_streaming = defer_verbose_shutdown("stream manager", [this] { _stream_manager.stop().get(); });

            _auth_cache.start(std::ref(_qp), std::ref(abort_sources)).get();
            auto stop_auth_cache = defer_verbose_shutdown("auth cache", [this] { _auth_cache.stop().get(); });

            _raft_resize_tracker.start().get();
            auto stop_raft_resize_tracker = defer_verbose_shutdown("Raft resize tracker", [this] { _raft_resize_tracker.stop().get(); });


            _groups_manager.start(std::ref(_ms), std::ref(_group0_registry), std::ref(_qp), 
                std::ref(_db), std::ref(_mm), std::ref(_sys_ks), std::ref(_feature_service), std::ref(_gossiper),
                std::ref(_raft_resize_tracker),
                _sl_controller.local().get_default_scheduling_group()).get();
            auto stop_groups_manager = defer_verbose_shutdown("strongly consistent groups manager", [this] {
                _groups_manager.stop().get();
            });
            auto early_stop_sc_groups = defer_verbose_shutdown("strongly consistent groups", [this] {
                _groups_manager.local().stop_all_shards().get();
            });

            _sc_coordinator.start(std::ref(_groups_manager), std::ref(_db), std::ref(_gossiper), sc_coordinator_stats_key).get();
            auto stop_sc_coordinator = defer_verbose_shutdown("strongly consistent coordinator", [this] {
                _sc_coordinator.stop().get();
            });

            _ss.start(std::ref(abort_sources), std::ref(_db),
                std::ref(_gossiper),
                std::ref(_sys_ks),
                std::ref(_sys_dist_ks),
                std::ref(_feature_service), std::ref(_mm),
                std::ref(_token_metadata), std::ref(_erm_factory), std::ref(_ms),
                std::ref(_repair),
                std::ref(_stream_manager),
                std::ref(_elc_notif),
                std::ref(_batchlog_manager),
                std::ref(_snitch),
                std::ref(_tablet_allocator),
                std::ref(_cdc_generation_service),
                std::ref(_view_builder), std::ref(_view_building_worker),
                std::ref(_qp),
                std::ref(_sl_controller),
                std::ref(_cluster_config_manager),
                std::ref(_auth_cache),
                std::ref(_client_routes),
                std::ref(_topology_state_machine),
                std::ref(_view_building_state_machine),
                std::ref(_task_manager),
                std::ref(_gossip_address_map),
                compression_dict_updated_callback,
                only_on_shard0(&*_disk_space_monitor_shard0),
                std::ref(_groups_manager)
            ).get();
            auto stop_storage_service = defer_verbose_shutdown("storage service", [this] { _ss.stop().get(); });

            _mnotifier.local().register_listener(&_ss.local());
            auto stop_mm_listener = defer_verbose_shutdown("storage service notifications", [this] {
                _mnotifier.local().unregister_listener(&_ss.local()).get();
            });

            db::initialize_virtual_tables(_db, _ss, _gossiper, _group0_registry, _sys_ks, _tablet_allocator, _ms, _vector_store_client, *cfg, _feature_service.local()).get();

            _qp.invoke_on_all([this, &group0_client] (cql3::query_processor& qp) {
                qp.start_remote(_mm.local(), _mapreduce_service.local(), _ss.local(), group0_client, 
                    _sc_coordinator.local());
            }).get();
            auto stop_qp_remote = defer_verbose_shutdown("query processor remote part", [this] {
                _qp.invoke_on_all(&cql3::query_processor::stop_remote).get();
            });

            _cm.invoke_on_all([&](compaction::compaction_manager& cm) {
                cm.get_shared_tombstone_gc_state().set_gc_time_min_source([this](const table_id& id, const db::replay_position& rp) {
                    auto t = _db.local().get_tables_metadata().get_table_if_exists(id);
                    if (t && t->ready_for_writes()) {
                        auto* cl = t->commitlog();
                        if (cl) {
                            return cl->min_gc_time(id, rp);
                        }
                    }
                    return gc_clock::time_point::max();
                });
            }).get();

            replica::distributed_loader::init_non_system_keyspaces(_db, _proxy, _sys_ks, group0_client, abort_sources.local()).get();

            _db.invoke_on_all([] (replica::database& db) {
                return db.recover_logstor();
            }).get();

            _db.invoke_on_all([] (replica::database& db) {
                db.get_tables_metadata().for_each_table([] (table_id, lw_shared_ptr<replica::table> table) {
                    replica::table& t = *table;
                    t.enable_auto_compaction();
                });
            }).get();

            _group0_registry.invoke_on_all([] (service::raft_group_registry& raft_gr) {
                return raft_gr.start();
            }).get();

            _view_update_generator.invoke_on_all(&db::view::view_update_generator::start).get();

            _paxos_store.start(std::ref(_sys_ks), std::ref(_feature_service), std::ref(_db), std::ref(_mm)).get();
            auto stop_paxos_store = defer_verbose_shutdown("paxos store", [this] {
                _paxos_store.stop().get();
            });

            if (cfg_in.need_remote_proxy) {
                _proxy.invoke_on_all(&service::storage_proxy::start_remote, std::ref(_ms), std::ref(_gossiper), std::ref(_mm), std::ref(_sys_ks), std::ref(_paxos_store), std::ref(group0_client), std::ref(_topology_state_machine), std::ref(_view_building_state_machine)).get();
            }
            auto stop_proxy_remote = defer_verbose_shutdown("storage proxy RPC verbs", [this, need = cfg_in.need_remote_proxy] {
                if (need) {
                    _proxy.invoke_on_all(&service::storage_proxy::stop_remote).get();
                }
            });

            auto drain_db = defer_verbose_shutdown("database drain", [this] {
                _db.invoke_on_all(&replica::database::drain).get();
            });

            _sl_controller.invoke_on_all([this, &group0_client] (qos::service_level_controller& service) {
                qos::service_level_controller::service_level_distributed_data_accessor_ptr service_level_data_accessor =
                        ::static_pointer_cast<qos::service_level_controller::service_level_distributed_data_accessor>(
                                make_shared<qos::raft_service_level_distributed_data_accessor>(_qp.local(), group0_client));
                return service.set_distributed_data_accessor(std::move(service_level_data_accessor));
            }).get();

            cdc::generation_service::config cdc_config;
            /*
             * Currently used when choosing the timestamp of the first CDC stream generation:
             * normally we choose a timestamp in the future so other nodes have a chance to learn about it
             * before it starts operating, but in the single-node-cluster case this is not necessary
             * and would only slow down tests (by having them wait).
             */
            cdc_config.ring_delay = std::chrono::milliseconds(0);
            _cdc_generation_service.start(std::ref(cdc_config), std::ref(_sys_ks), std::ref(_db)).get();
            auto stop_cdc_generation_service = defer_verbose_shutdown("CDC generation service", [this] {
                _cdc_generation_service.stop().get();
            });

            auto get_cdc_metadata = [] (cdc::generation_service& svc) { return std::ref(svc.get_cdc_metadata()); };
            _cdc.start(std::ref(_proxy), sharded_parameter(get_cdc_metadata, std::ref(_cdc_generation_service)), std::ref(_mnotifier)).get();
            auto stop_cdc_service = defer_verbose_shutdown("CDC log service", [this] {
                _cdc.stop().get();
            });

            group0_service.start().get();
            auto stop_group0_service = defer_verbose_shutdown("group 0 service", [&group0_service] {
                group0_service.abort_and_drain().get();
                group0_service.destroy();
            });

            _ss.local().set_group0(group0_service);

            // Load address_map from system.peers and subscribe to gossiper events to keep it updated.
            _ss.local().init_address_map(_gossip_address_map.local()).get();
            auto cancel_address_map_subscription = defer_verbose_shutdown("storage service address map subscription", [this] {
                _ss.local().uninit_address_map().get();
            });

            auto stop_group0_usage_in_storage_service = defer_verbose_shutdown("group 0 usage in storage service", [this] {
                _ss.local().wait_for_group0_stop().get();
            });

            // The strongly consistent groups stop before group0, as in storage_service::do_drain().
            auto stop_sc_groups = defer_verbose_shutdown("strongly consistent groups", [this] {
                _groups_manager.local().stop_all_shards().get();
            });
            early_stop_sc_groups.cancel();

            if (!group0_service.maintenance_mode() && _sys_ks.local().bootstrap_complete()) {
                group0_service.setup_group0_if_exist(_sys_ks.local(), _ss.local(), _qp.local(), _mm.local()).get();
                if (group0_service.joined_group0()) {
                    group0_service.reload_schema_dependent_state().get();
                }
            }
            // As in main(): the first authoritative refresh runs once the group0 state is applied.
            _cluster_config_manager.local().refresh().get();
            _groups_manager.invoke_on_all([](service::strong_consistency::groups_manager& m) {
                return m.start({});
            }).get();

            _view_building_worker.start(std::ref(_db), std::ref(_sys_ks), std::ref(_mnotifier), std::ref(group0_service), std::ref(_view_update_generator), std::ref(_ms), std::ref(_view_building_state_machine)).get();
            auto stop_view_building_worker = defer_verbose_shutdown("view building worker", [this] {
                _view_building_worker.stop().get();
            });

            const auto generation_number = gms::generation_type(_sys_ks.local().increment_and_get_generation().get());

            try {
                _ss.local().join_cluster(_proxy, service::start_hint_manager::no, generation_number).get();
            } catch (std::exception& e) {
                // if any of the defers crashes too, we'll never see
                // the error
                testlog.error("Failed to join cluster: {}", e);
                throw;
            }

            startlog.info("Verifying that all of the keyspaces are RF-rack-valid");
            _db.local().check_rf_rack_validity(_token_metadata.local().get());

            auto make_auth_cfg = [&] {
                return auth::config {
                    .auth_superuser_name = cfg->auth_superuser_name(),
                    .auth_superuser_salted_password = cfg->auth_superuser_salted_password(),
                    .saslauthd_socket_path = cfg->saslauthd_socket_path(),
                    .auth_certificate_role_queries = cfg->auth_certificate_role_queries(),
                    .ldap_url_template = cfg->ldap_url_template(),
                    .ldap_attr_role = cfg->ldap_attr_role(),
                    .ldap_bind_dn = cfg->ldap_bind_dn(),
                    .ldap_bind_passwd = cfg->ldap_bind_passwd(),
                    .permissions_update_interval_in_ms = cfg->permissions_update_interval_in_ms,
                };
            };
            _auth_service.start(std::ref(_qp), std::ref(group0_client),
                    auth::make_authorizer_factory(cfg->authorizer(), _qp),
                    auth::make_authenticator_factory(cfg->authenticator(), _qp, group0_client, _mm, _auth_cache),
                    auth::make_role_manager_factory(cfg->role_manager(), _qp, group0_client, _mm, _auth_cache),
                    sharded_parameter(make_auth_cfg),
                    maintenance_socket_enabled::no, std::ref(_auth_cache)).get();

            _auth_service.invoke_on_all([this] (auth::service& auth) {
                return auth.start(_mm.local(), _sys_ks.local());
            }).get();

            auto deinit_storage_service_server = defer_verbose_shutdown("auth service", [this] {
                // #21159 don't shutdown gossip here - we don't in main.cc, and we should
                // strive to keep the two paths aligned. Doing a gossip::shutdown here
                // can, if we've provoked a storage_manager::isolate, cause parallel 
                // double execution of the shutdown method, which causes waiting for 
                // an invalid future if we're unlucky.
                _auth_service.stop().get();
            });

            // Precondition: we can only call this after `auth::service` has been initialized and started on all shards.
            _sl_controller.invoke_on_all([&auth_service = _auth_service] (qos::service_level_controller& controller) {
                controller.register_auth_integration(auth_service.local());
            }).get();

            auto unregister_sl_controller_integration = defer([this] noexcept {
                _sl_controller.invoke_on_all([] (qos::service_level_controller& controller) {
                    return controller.unregister_auth_integration();
                }).get();
            });

            db::batchlog_manager_config bmcfg;
            bmcfg.replay_rate = 100000000;
            bmcfg.replay_timeout = cfg_in.batchlog_replay_timeout.value_or(2s);
            bmcfg.delay = cfg_in.batchlog_delay;
            bmcfg.replay_cleanup_after_replays = cfg->batchlog_replay_cleanup_after_replays();
            _batchlog_manager.start(std::ref(_qp), std::ref(_sys_ks), std::ref(_feature_service), bmcfg).get();
            auto stop_bm = defer_verbose_shutdown("batchlog manager", [this] {
                _batchlog_manager.stop().get();
            });

            _view_builder.invoke_on_all([this] (db::view::view_builder& vb) {
                return vb.start(_mm.local());
            }).get();
            auto drain_view_builder = defer_verbose_shutdown("view builder operations", [this] {
                _view_builder.invoke_on_all(&db::view::view_builder::drain).get();
            });

            // Create the testing user.
            try {
                auth::role_config config;
                config.is_superuser = true;
                config.can_login = true;

                auto& as   = abort_sources.local();
                auto guard = group0_client.start_operation(as).get();
                service::group0_batch mc{std::move(guard)};
                auth::create_role(
                        _auth_service.local(),
                        testing_superuser,
                        config,
                        auth::authentication_options(),
                        mc).get();

                if (cfg->authenticator() == "PasswordAuthenticator") {
                    auth::authentication_options auth_opts;
                    auth_opts.credentials = auth::password_option{"cassandra"};
                    auth::create_role(
                        _auth_service.local(),
                        "cassandra",
                        config,
                        auth_opts,
                        mc).get();
                }

                std::move(mc).commit(group0_client, as, ::service::raft_timeout{}).get();
            } catch (const auth::role_already_exists&) {
                // The default user may already exist if this `cql_test_env` is starting with previously populated data.
            }

            notify_set.notify_all(configurable::system_state::started).get();

            _group0_client = &group0_client;

            _core_local.start(std::ref(_auth_service), std::ref(_sl_controller), cfg_in.query_timeout.value_or(infinite_timeout_config), std::ref(abort_sources)).get();
            auto stop_core_local = defer_verbose_shutdown("local client state", [this] { _core_local.stop().get(); });

            if (!local_db().has_keyspace(ks_name)) {
                create_keyspace(cfg_in, ks_name).get();
            }

            try {
                with_scheduling_group(dbcfg.statement_scheduling_group, [&func, this] {
                    return func(*this);
                }).get();
            } catch (...) {
                namespace utf = boost::unit_test::framework;
                testlog.error("{}cql env callback failed, error: {}",
                    utf::test_in_progress() ? utf::current_test_unit().p_name.get() + ": " : "",
                    std::current_exception());
                throw;
            }
    }

public:
    future<::shared_ptr<cql_transport::messages::result_message>> execute_batch(
            const std::vector<std::string_view>& queries,
            cql3::statements::batch_statement::type batch_type,
            std::unique_ptr<cql3::query_options> qo) override {
        using cql3::statements::batch_statement;

        testlog.trace("{}(type={}):\n  {}",
                __FUNCTION__, batch_type == batch_statement::type::LOGGED ? "LOGGED" : "UNLOGGED", fmt::join(queries, "\n  "));

        auto texts = queries | std::views::transform([] (std::string_view q) { return sstring(q); }) | std::ranges::to<std::vector>();
        return do_execute_batch(std::move(texts), batch_type, std::move(*qo), {}).then([] (auto msg) {
            return cql_transport::messages::propagate_exception_as_future(std::move(msg));
        });
    }

    // Batches bounce too (batch_statement::execute -> qp.bounce_to_shard), so they
    // need the same retry-on-the-target-shard treatment as single statements.
    // The statement is built on the executing shard: it holds shard-local pointers.
    future<::shared_ptr<cql_transport::messages::result_message>> do_execute_batch(
            std::vector<sstring> queries, cql3::statements::batch_statement::type batch_type, cql3::query_options qo,
            cql3::computed_function_values cached_fn_calls, unsigned depth = 0) {
        using cql3::statements::batch_statement;
        using cql3::statements::modification_statement;

        std::vector<batch_statement::single_statement> modifications;
        std::ranges::transform(queries, back_inserter(modifications), [this](const auto& query) {
            auto stmt = local_qp().get_statement(query, _core_local.local().client_state, test_dialect(),
                    cql3::query_processor::prepared_for_driver::no);
            if (!dynamic_cast<modification_statement*>(stmt->statement.get())) {
                throw exceptions::invalid_request_exception(
                    "Invalid statement in batch: only UPDATE, INSERT and DELETE statements are allowed.");
            }
            return batch_statement::single_statement(static_pointer_cast<modification_statement>(stmt->statement));
        });
        auto batch = ::make_shared<batch_statement>(
            batch_type,
            std::move(modifications),
            cql3::attributes::none(),
            local_qp().get_cql_stats());
        auto qo_for_retry(qo);
        auto qs = make_query_state();
        if (!cached_fn_calls.empty()) {
            qo.set_cached_pk_function_calls(std::move(cached_fn_calls));
        }
        auto msg = co_await local_qp().execute_batch_without_checking_exception_message(batch, *qs, qo, batch->get_statements().size(), {});
        co_return co_await handle_shard_bounce(std::move(msg), [this, queries = std::move(queries), batch_type, qo = std::move(qo_for_retry), depth] (cql3::computed_function_values fn_calls) mutable {
            return do_execute_batch(std::move(queries), batch_type, std::move(qo), std::move(fn_calls), depth + 1);
        }, depth);
    }

    virtual sharded<qos::service_level_controller>& service_level_controller_service() override {
        return _sl_controller;
    }

    utils::disk_space_monitor& disk_space_monitor() override {
        return *_disk_space_monitor_shard0;
    }

    db::config& db_config() override {
        return *_db_config;
    }

    sharded<auth::cache>& auth_cache() override {
        return _auth_cache;
    }
};

std::atomic<bool> single_node_cql_env::active = { false };

future<> do_with_cql_env(std::function<future<>(cql_test_env&)> func, cql_test_config cfg_in, std::optional<cql_test_init_configurables> init_configurables) {
    return single_node_cql_env::do_with(func, std::move(cfg_in), std::move(init_configurables));
}

future<> do_with_cql_env_thread(std::function<void(cql_test_env&)> func, cql_test_config cfg_in, thread_attributes thread_attr, std::optional<cql_test_init_configurables> init_configurables) {
    return single_node_cql_env::do_with([func = std::move(func), thread_attr] (auto& e) {
        return seastar::async(thread_attr, [func = std::move(func), &e] {
            return func(e);
        });
    }, std::move(cfg_in), std::move(init_configurables));
}

void do_with_cql_env_noreentrant_in_thread(std::function<future<>(cql_test_env&)> func, cql_test_config cfg_in, std::optional<cql_test_init_configurables> init_configurables) {
    single_node_cql_env::do_with_noreentrant_thread(std::move(func), std::move(cfg_in), std::move(init_configurables));
}

// this function should be called in seastar thread
void do_with_mc(cql_test_env& env, std::function<void(service::group0_batch&)> func) {
    seastar::abort_source as;
    auto& g0 = env.get_raft_group0_client();
    auto guard = g0.start_operation(as).get();
    auto mc = service::group0_batch(std::move(guard));
    func(mc);
    std::move(mc).commit(g0, as, std::nullopt).get();
}

reader_permit make_reader_permit(cql_test_env& env) {
    return env.local_db().get_reader_concurrency_semaphore().make_tracking_only_permit(nullptr, "test", db::no_timeout, {});
}
