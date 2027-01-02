/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <functional>
#include <map>
#include <optional>
#include <vector>

#include <seastar/core/sharded.hh>
#include <seastar/core/sstring.hh>
#include <seastar/core/future.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/thread.hh>

#include "replica/database_config.hh"
#include "locator/token_metadata.hh"
#include "data_dictionary/data_dictionary.hh"
#include "data_dictionary/storage_options.hh"
#include "transport/messages/result_message_base.hh"
#include "cql3/query_options.hh"
#include "cql3/values.hh"
#include "cql3/prepared_statements_cache.hh"
#include "cql3/query_processor_memory_config.hh"
#include "cql3/statements/batch_statement.hh"
#include "bytes.hh"
#include "schema/schema.hh"

namespace replica {
class database;
}

namespace db {
class batchlog_manager;
class system_keyspace;
class cluster_config_manager;
class system_distributed_keyspace;
}

namespace db::view {
class view_builder;
class view_building_worker;
class view_update_generator;
}

namespace auth {
class cache;
class service;
}

namespace cql3 {
    class query_processor;
}

namespace netw {
class messaging_service;
}

namespace gms {
class gossiper;
}

namespace sstables {
class storage_manager;
}

namespace tasks {
class task_manager;
}

namespace qos {
class service_level_controller;
}

namespace vector_search {
class vector_store_client;
}

namespace utils {
class disk_space_monitor;
}

namespace service {

class client_state;
class storage_service;
class migration_manager;
class migration_notifier;
class raft_group0_client;
class raft_group_registry;
class group0_batch;
class tablet_allocator;
struct topology_state_machine;

namespace paxos {
class paxos_store;
}

}

class not_prepared_exception : public std::runtime_error {
public:
    not_prepared_exception(const cql3::prepared_cache_key_type& id) : std::runtime_error(format("Not prepared: {}", id)) {}
};

namespace db {
    class config;
}

class reader_permit;

struct scheduling_groups {
    scheduling_group compaction_scheduling_group;
    scheduling_group maintenance_compaction_scheduling_group;
    scheduling_group memory_compaction_scheduling_group;
    scheduling_group logstor_compaction_scheduling_group;
    scheduling_group streaming_scheduling_group;
    scheduling_group statement_scheduling_group;
    scheduling_group memtable_scheduling_group;
    scheduling_group memtable_to_cache_scheduling_group;
    scheduling_group gossip_scheduling_group;
    scheduling_group export_import_scheduling_group;
};

// Creating and destroying scheduling groups on each env setup and teardown
// doesn't work because it messes up execution stages due to scheduling groups
// having the same name but not having the same id on each run. So they are
// created once and used across all envs. This method allows retrieving them to
// be used in tests.
// Not thread safe!
future<scheduling_groups> get_scheduling_groups();

class cql_test_config {
public:
    seastar::shared_ptr<db::config> db_config;
    // Scheduling groups are overwritten unconditionally, see get_scheduling_groups().
    std::optional<replica::database_config> dbcfg;
    std::set<sstring> disabled_features;
    std::optional<cql3::query_processor_memory_config> qp_mcfg;
    bool need_remote_proxy = false;
    std::optional<uint64_t> initial_tablets; // When engaged, the default keyspace will use tablets.
    std::optional<data_dictionary::storage_options> keyspace_storage_options;
    locator::host_id host_id;
    gms::inet_address broadcast_address = gms::inet_address("localhost");
    bool ms_listen = false;
    bool clean_data_dir_before_test = true;
    bool strongly_consistent_tables = false;
    // The data format of new sstables of a table for which no scope stores the
    // `sstable_data_format` cluster config option, "native" or "parquet". When
    // disengaged, the environment variable SCYLLA_TEST_SSTABLE_DATA_FORMAT_DEFAULT
    // decides. See sstables::test_sstable_data_format_default_from_env().
    std::optional<sstring> test_sstable_data_format_default;
    // Clear to get the raw `bounce` result back instead, for tests that want to
    // observe or follow the bounce themselves.
    bool follow_shard_bounces = true;

    std::optional<db_clock::duration> batchlog_replay_timeout;
    std::chrono::milliseconds batchlog_delay = std::chrono::milliseconds(0);

    std::optional<timeout_config> query_timeout;

    // Overrides of conf/initial-cluster-config.cql, which the node creates its cluster with:
    // option name to value, std::nullopt drops the option. Not used when db_config names its
    // own initial_cluster_config_file.
    std::map<sstring, std::optional<sstring>> initial_cluster_config;

    cql_test_config();
    cql_test_config(const cql_test_config&);
    cql_test_config(shared_ptr<db::config>);
    ~cql_test_config();
};

// `cfg` with every option of conf/initial-cluster-config.cql dropped, for a test that needs a
// cluster created with an empty cluster config. With no option left, no file is passed.
cql_test_config without_conf_initial_cluster_config(cql_test_config cfg = {});

struct cql_test_init_configurables {
    db::extensions& extensions;
};

class cql_test_env {
public:
    virtual ~cql_test_env() {};

    virtual future<::shared_ptr<cql_transport::messages::result_message>> execute_cql(std::string_view text) = 0;

    virtual future<::shared_ptr<cql_transport::messages::result_message>> execute_cql(std::string_view text, cql3::dialect d) = 0;

    virtual future<::shared_ptr<cql_transport::messages::result_message>> execute_cql(
            std::string_view text, std::unique_ptr<cql3::query_options> qo) = 0;

    /// Processes queries (which must be modifying queries) as a batch.
    virtual future<::shared_ptr<cql_transport::messages::result_message>> execute_batch(
        const std::vector<std::string_view>& queries, cql3::statements::batch_statement::type batch_type, std::unique_ptr<cql3::query_options> qo) = 0;

    virtual future<cql3::prepared_cache_key_type> prepare(sstring query) = 0;

    /// The dialect execute_cql() and prepare() parse statements with.
    virtual cql3::dialect test_dialect() = 0;

    virtual future<::shared_ptr<cql_transport::messages::result_message>> execute_prepared(
        cql3::prepared_cache_key_type id,
        cql3::raw_value_vector_with_unset values,
        db::consistency_level cl = db::consistency_level::ONE) = 0;

    virtual future<::shared_ptr<cql_transport::messages::result_message>> execute_prepared_with_qo(
        cql3::prepared_cache_key_type id,
        std::unique_ptr<cql3::query_options> qo) = 0;

    virtual future<utils::chunked_vector<mutation>> get_modification_mutations(const sstring& text) = 0;

    virtual future<> create_table(std::function<schema(std::string_view)> schema_maker) = 0;

    virtual service::client_state& local_client_state() = 0;

    virtual replica::database& local_db() = 0;

    virtual sharded<locator::shared_token_metadata>& shared_token_metadata() = 0;

    // Convenience wrapper for the most common shared_token_metadata() access
    // pattern: grab a token_metadata_ptr for the current shard.
    locator::token_metadata_ptr local_token_metadata_ptr() {
        return shared_token_metadata().local().get();
    }

    virtual cql3::query_processor& local_qp() = 0;

    virtual sharded<replica::database>& db() = 0;

    virtual sharded<cql3::query_processor> & qp() = 0;

    virtual auth::service& local_auth_service() = 0;

    virtual sharded<db::view::view_builder>& view_builder() = 0;
    virtual db::view::view_builder& local_view_builder() = 0;

    virtual sharded<db::view::view_building_worker>& view_building_worker() = 0;

    virtual db::view::view_update_generator& local_view_update_generator() = 0;

    virtual service::migration_notifier& local_mnotifier() = 0;

    virtual sharded<service::migration_manager>& migration_manager() = 0;

    virtual sharded<db::batchlog_manager>& batchlog_manager() = 0;

    virtual sharded<db::cluster_config_manager>& cluster_config_manager() = 0;

    virtual sharded<netw::messaging_service>& get_messaging_service() = 0;

    virtual sharded<gms::gossiper>& gossiper() = 0;

    virtual future<> refresh_client_state() = 0;

    virtual service::raft_group0_client& get_raft_group0_client() = 0;

    virtual sharded<service::raft_group_registry>& get_raft_group_registry() = 0;

    virtual sharded<db::system_keyspace>& get_system_keyspace() = 0;

    virtual sharded<db::system_distributed_keyspace>& get_system_distributed_keyspace() = 0;

    virtual sharded<service::tablet_allocator>& get_tablet_allocator() = 0;

    virtual sharded<service::storage_proxy>& get_storage_proxy() = 0;

    virtual sharded<service::paxos::paxos_store>& get_paxos_store() = 0;

    virtual sharded<gms::feature_service>& get_feature_service() = 0;

    virtual sharded<sstables::storage_manager>& get_sstorage_manager() = 0;

    virtual sharded<service::storage_service>& get_storage_service() = 0;

    virtual sharded<tasks::task_manager>& get_task_manager() = 0;

    virtual sharded<service::topology_state_machine>& get_topology_state_machine() = 0;

    data_dictionary::database data_dictionary();

    virtual sharded<qos::service_level_controller>& service_level_controller_service() = 0;

    // Call only on shard0.
    virtual utils::disk_space_monitor& disk_space_monitor() = 0;

    virtual db::config& db_config() = 0;

    virtual sharded<vector_search::vector_store_client>& vector_store_client() = 0;

    virtual sharded<auth::cache>& auth_cache() = 0;
};

future<> do_with_cql_env(std::function<future<>(cql_test_env&)> func, cql_test_config = {}, std::optional<cql_test_init_configurables> = {});
future<> do_with_cql_env_thread(std::function<void(cql_test_env&)> func, cql_test_config = {}, thread_attributes thread_attr = {}, std::optional<cql_test_init_configurables> = {});

void do_with_cql_env_noreentrant_in_thread(std::function<future<>(cql_test_env&)> func, cql_test_config = {}, std::optional<cql_test_init_configurables> = {});

// this function should be called in seastar thread
void do_with_mc(cql_test_env& env, std::function<void(service::group0_batch&)> func);

reader_permit make_reader_permit(cql_test_env&);
