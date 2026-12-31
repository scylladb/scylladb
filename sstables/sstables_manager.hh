/*
 * Copyright (C) 2019-present ScyllaDB
 *
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <unordered_map>

#include <seastar/core/shared_ptr.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/metrics.hh>

#include "utils/assert.hh"
#include "utils/disk-error-handler.hh"
#include "db_clock.hh"
#include "sstables/sstables.hh"
#include "sstables/shareable_components.hh"
#include "sstables/shared_sstable.hh"
#include "sstables/table_storage_handle.hh"
#include "sstables/version.hh"
#include "db/cache_tracker.hh"
#include "db/object_storage_endpoint_param.hh"
#include "locator/host_id.hh"
#include "reader_concurrency_semaphore.hh"
#include "utils/s3/creds.hh"
#include <boost/intrusive/list.hpp>
#include <boost/intrusive/set.hpp>
#include "sstable_compressor_factory.hh"
#include "sstables/sstables_manager_subscription.hh"

namespace db {

class large_data_handler;
class corrupt_data_handler;
class config;
class cluster_config_manager;

}   // namespace db

namespace s3 { class client; }

namespace gms { class feature_service; }

namespace sstables::parquet { class writer_memory_handle; }

namespace sstables {

class object_storage_client;
class directory_semaphore;
class storage;
using schema_ptr = lw_shared_ptr<const schema>;
using shareable_components_ptr = lw_shared_ptr<shareable_components>;

static constexpr size_t default_sstable_buffer_size = 128 * 1024;

struct sstable_snapshot_metadata {
    utils::UUID id;
    sstring toc_name;
    uint64_t data_size;
    uint64_t index_size;
    int64_t first_token;
    int64_t last_token;
    int64_t repaired_at;
    int64_t max_timestamp;
    std::optional<size_t> tablet_id;
};

class atomic_deletion {
    std::vector<shared_sstable> _ssts;
    const storage* _storage = nullptr;
    std::unique_ptr<atomic_deletion_impl> _impl;

    static const storage& get_storage(const std::vector<shared_sstable>& ssts);

public:
    explicit atomic_deletion(std::vector<shared_sstable> ssts);

    std::vector<shared_sstable>& sstables() noexcept { return _ssts; }
    const std::vector<shared_sstable>& sstables() const noexcept { return _ssts; }
    bool empty() const noexcept { return _ssts.empty(); }

    // On success, all sstables are ensured to be eventually deleted.
    // On failure, either all or none of the sstables will be deleted,
    // but never only some of them.
    future<> commit();
    future<> execute() noexcept;
};

class storage_manager : public peering_sharded_service<storage_manager> {
    struct config_updater_sync {
        utils::observer<std::vector<db::object_storage_endpoint_param>> observer;
        config_updater_sync(const db::config& cfg, storage_manager&);
    };

    struct connections_updater_sync {
        utils::observer<std::unordered_map<sstring, unsigned>> connections_observer;
        utils::observer<unsigned> per_shard_observer;
        connections_updater_sync(const db::config& cfg, storage_manager&);
    };

    struct object_storage_endpoint {
        db::object_storage_endpoint_param cfg;
        shared_ptr<object_storage_client> client;
        object_storage_endpoint(db::object_storage_endpoint_param);
    };

    semaphore _object_storage_clients_memory;
    s3::group_connections _group_connections;
    std::unordered_map<sstring, db::object_storage_endpoint_param> _object_storage_endpoints;
    // The clients that talk to the object storage, one per address. Endpoints that
    // have the same address share one.
    std::unordered_map<sstring, object_storage_endpoint> _address_clients;
    // The clients of addresses dropped from the config. Open sstables or a backup in
    // progress may still use them, so they are closed only in stop().
    std::vector<shared_ptr<object_storage_client>> _retired_clients;
    std::unique_ptr<config_updater_sync> _config_updater;
    std::unique_ptr<connections_updater_sync> _connections_updater;
    seastar::metrics::metric_groups metrics;

    const db::object_storage_endpoint_param& get_endpoint(const sstring& ep) const;
    void add_address(const db::object_storage_endpoint_param& ep);
    shared_ptr<object_storage_client> get_address_client(const sstring& address);
    void reload_group_connections(const db::config& cfg, std::optional<unsigned> budget_override = std::nullopt);

    // The directories of a table on local storage that are referenced on some
    // shard, or are being created or removed. Kept on shard 0.
    struct table_directories_state {
        // The key of the state in _table_directories.
        sstring key;
        // The ID of the table, for logs and for await_table_directories_unused().
        table_id id;
        // The paths of the directory of the table, one per data directory.
        // There is usually one data directory. But the data_file_directories
        // option can list several, and the table then has a directory in each
        // of them. New sstables are written only to the first.
        std::vector<std::filesystem::path> dirs;
        // The number of table_directories_ref objects. Every counted
        // table_storage_handle on any shard holds one. The directories are
        // in use while refs is not zero.
        size_t refs = 0;
        // The operations on the state in progress. They keep the state, but
        // they don't keep the directories in use.
        size_t pins = 0;
        // Whether the directories exist.
        bool created = false;
        // Whether the directories are to be removed once they have no
        // reference. Set when the table is dropped. Cleared when the removal
        // is done, or when a new table takes the directories over.
        bool remove_dirs_when_unreferenced = false;
        // Serializes the creation and the removal of the directories.
        semaphore lock{1};
        // Resolved when the directories have no reference and no operation in
        // progress, and their removal, if any, is done.
        shared_promise<> unused;
    };
    using table_directories_state_ptr = lw_shared_ptr<table_directories_state>;
    // Keyed by the path of the directory of the table relative to its data
    // directory, `<keyspace>/<table>-<id>`, see table_directories_key(). The path
    // contains the name of the table, not only its ID. A table that is
    // created with the ID and the name of a dropped table has the same
    // directory, and shares its state. With the ID and another name, it has
    // another directory, with a state of its own.
    std::unordered_map<sstring, table_directories_state_ptr> _table_directories;

    // Starts an operation on the state of the directories of the table whose
    // directory is `table_dir`. The state is created if it doesn't exist.
    table_directories_state_ptr use_table_directories(table_id id, const std::filesystem::path& table_dir);
    // Ends an operation that use_table_directories() started. If the
    // directories have no reference and remove_dirs_when_unreferenced is set,
    // removes them first. Forgets the state if it has no reference and no
    // operation in progress.
    future<> unuse_table_directories(table_directories_state_ptr ts) noexcept;

    // Used on shard 0. Every table_directories_ref holds it, and so does the
    // removal of the directories that the last reference starts in the
    // background. stop() waits for them.
    seastar::named_gate _table_directories_gate{"storage_manager::table_directories"};

public:
    struct config {
        size_t object_storage_clients_memory = 16 << 20; // 16M by default
        bool skip_metrics_registration = false;
    };

    storage_manager(const db::config&, config cfg);
    shared_ptr<object_storage_client> get_endpoint_client(sstring endpoint);
    // With no type (default), just checks that the endpoint is configured at all.
    // With a type ("s3"/"gs"), also checks that the endpoint is configured as that type.
    bool is_known_endpoint(sstring endpoint, sstring type = "") const;
    sstring get_endpoint_type(sstring endpoint);
    future<> stop();
    std::vector<sstring> endpoints(sstring type = "") const noexcept;

private:
    // The functions below count the references to the directories of each
    // table on local storage across shards, and create and remove the
    // directories. They run on shard 0. Only sstables_manager calls them. A
    // table on object storage has no directories, so it is not tracked.
    //
    // The directories of a table are identified by their path relative to
    // their data directory, which contains the name of the table and its ID.
    // `dirs` and `table_dir` name them.
    //
    // Creating and removing the directories of one table is serialized.
    // Different tables don't wait for each other.
    friend class sstables_manager;
    friend class table_directories_ref;

    // Returns a new reference to the directories of the table. Creates the
    // directories if they don't exist. Clears remove_dirs_when_unreferenced: a
    // table that is created with the ID and the name of a dropped table
    // takes the directories over.
    //
    // There is no function that releases the reference. Destroying the
    // returned object does. The last reference removes the directories, if
    // the table was dropped.
    future<table_directories_ref_ptr> acquire_table_directories(table_id id, std::vector<std::filesystem::path> dirs);
    // Sets remove_dirs_when_unreferenced, for a dropped table. Removes the
    // directories if they have no reference. Otherwise, the last reference
    // removes them.
    future<> drop_table_directories(table_id id, std::vector<std::filesystem::path> dirs);
    // Removes a directory of the table if the directories have no reference.
    // Returns whether they have none.
    future<bool> remove_table_directory_if_unused(table_id id, std::filesystem::path table_dir);
    // Waits until the directories of every table with the ID have no
    // reference, and their removal, if any, is done.
    future<> await_table_directories_unused(table_id id);
};

class sstables_manager {
    using list_type = boost::intrusive::list<sstable,
            boost::intrusive::member_hook<sstable, sstable::manager_list_link_type, &sstable::_manager_list_link>,
            boost::intrusive::constant_time_size<false>>;
    using set_type = boost::intrusive::multiset<sstable,
            boost::intrusive::member_hook<sstable, sstable::manager_set_link_type, &sstable::_manager_set_link>,
            boost::intrusive::constant_time_size<false>,
            boost::intrusive::compare<sstable::lesser_reclaimed_memory>>;

public:
    struct config {
        size_t available_memory;
        bool enable_sstable_key_validation = false;
        bool enable_data_integrity_check = false;
        double sstable_summary_ratio = 0.0005;
        utils::updateable_value<uint64_t> sstable_summary_max_partitions_per_page = utils::updateable_value<uint64_t>(10000);
        size_t column_index_size = 64 << 10;
        utils::updateable_value<uint32_t> column_index_auto_scale_threshold_in_kb = utils::updateable_value<uint32_t>(10240);
        utils::updateable_value<double> memory_reclaim_threshold = utils::updateable_value<double>(0.2);
        const std::vector<sstring>& data_file_directories;
        utils::updateable_value<sstring> format = utils::updateable_value<sstring>(fmt::to_string(sstable_version_types::me));
        utils::updateable_value<uint32_t> large_data_records_per_sstable = utils::updateable_value<uint32_t>(10);
        bool ignore_component_digest_mismatch = false;
        bool enable_dangerous_direct_import_of_cassandra_counters = false;
        // For tests only: the data format of new sstables of a table for which
        // no scope stores the `sstable_data_format` cluster config option,
        // "native" or "parquet". See choose_sstable_version() and
        // test_sstable_data_format_default_from_env().
        sstring test_sstable_data_format_default = "native";
        // Registers the metrics of the manager, labeled with its name.
        bool register_metrics = false;
    };

private:
    using signal_type = boost::signals2::signal_type<void (sstables::generation_type, notification_event_type), boost::signals2::keywords::mutex_type<boost::signals2::dummy_mutex>>::type;

    storage_manager* _storage;
    db::large_data_handler& _large_data_handler;
    db::corrupt_data_handler& _corrupt_data_handler;
    config _config;
    std::vector<sstables::file_io_extension*> _file_io_extensions;
    gms::feature_service& _features;

    // _active and _undergoing_close are used in scylla-gdb.py to fetch all sstables
    // on current shard using "scylla sstables" command. If those fields are renamed,
    // update scylla-gdb.py as well.
    list_type _active;
    list_type _undergoing_close;

    // Signalled when an sstable is destroyed.
    seastar::condition_variable _sstable_destroyed;

    // Total reclaimable memory used by components of sstables in _active list
    size_t _total_reclaimable_memory{0};
    // Total memory reclaimed so far across all sstables
    size_t _total_memory_reclaimed{0};
    // Set of sstables from which memory has been reclaimed
    set_type _reclaimed;
    // Condition variable that needs to be notified when an sstable is created or deleted,
    // with notify_components_memory_change()
    seastar::condition_variable _components_memory_change_event;
    // Set by notify_components_memory_change(), so that the reload fiber doesn't miss a
    // change that comes while it isn't waiting
    bool _components_memory_changed = false;
    future<> _components_reloader_status = make_ready_future<>();

    bool _closing = false;
    promise<> _done;
    cache_tracker& _cache_tracker;

    reader_concurrency_semaphore _sstable_metadata_concurrency_sem;
    directory_semaphore& _dir_semaphore;
    std::unique_ptr<sstables::sstables_registry> _sstables_registry;
    // The source of the `sstable_data_format` option and of the tunables of
    // the Parquet writer. Null until the cluster config manager starts, and in
    // the tools.
    const db::cluster_config_manager* _cluster_config_manager = nullptr;
    // This function is bound to token_metadata.get_my_id() in the database constructor,
    // it can return unset value (bool(host_id) == false) until host_id is loaded
    // after system_keyspace initialization.
    noncopyable_function<locator::host_id()> _resolve_host_id;

    scheduling_group _maintenance_sg;

    sstable_compressor_factory& _compressor_factory;

    const abort_source& _abort;

    named_gate _signal_gate;
    signal_type _signal_source;

    // The fraction of available_memory that the Parquet writers share for
    // their row group buffers. See set_parquet_writer_memory_fraction().
    double _parquet_writer_memory_fraction;
    // The Parquet writers that hold a handle from register_parquet_writer().
    uint64_t _active_parquet_writers = 0;
    // The sum of their last memory reports.
    uint64_t _parquet_writer_memory_used = 0;
    seastar::metrics::metric_groups _metrics;

    class parquet_writer_memory_handle;

public:
    explicit sstables_manager(
            sstring name,
            db::large_data_handler& large_data_handler,
            db::corrupt_data_handler& corrupt_data_handler,
            config cfg,
            gms::feature_service& feat,
            cache_tracker&,
            directory_semaphore& dir_sem,
            noncopyable_function<locator::host_id()>&& resolve_host_id,
            sstable_compressor_factory&,
            const abort_source& abort,
            std::vector<file_io_extension*> file_io_extension = {},
            scheduling_group maintenance_sg = current_scheduling_group(),
            storage_manager* shared = nullptr);
    virtual ~sstables_manager();

    // Makes an sstable object of the table, in the given storage. The
    // sstable holds the handle, so its storage stays in place while it
    // lives. A table gives out its handle with get_table_storage(). An
    // sstable that lives elsewhere gets a handle from attach_table_storage().
    shared_sstable make_sstable(schema_ptr schema,
            table_storage_handle_ptr storage_handle,
            generation_type generation,
            optimized_optional<sstable_id> sstable_identifier,
            sstable_state state = sstable_state::normal,
            sstable_version_or_disk_version v = get_highest_sstable_version(),
            db_clock::time_point now = db_clock::now(),
            io_error_handler_gen error_handler_gen = default_io_error_handler_gen(),
            size_t buffer_size = default_sstable_buffer_size);
    shared_sstable make_sstable(schema_ptr schema,
            table_storage_handle_ptr storage_handle,
            generation_type generation,
            sstable_state state = sstable_state::normal,
            sstable_version_or_disk_version v = get_highest_sstable_version(),
            db_clock::time_point now = db_clock::now(),
            io_error_handler_gen error_handler_gen = default_io_error_handler_gen(),
            size_t buffer_size = default_sstable_buffer_size) {
        return make_sstable(std::move(schema), std::move(storage_handle), generation, std::nullopt, state, v, now, std::move(error_handler_gen), buffer_size);
    }

    shared_ptr<object_storage_client> get_endpoint_client(sstring endpoint) const {
        SCYLLA_ASSERT(_storage != nullptr);
        return _storage->get_endpoint_client(std::move(endpoint));
    }

    bool is_known_endpoint(sstring endpoint, sstring type = "") const {
        SCYLLA_ASSERT(_storage != nullptr);
        return _storage->is_known_endpoint(std::move(endpoint), std::move(type));
    }

    virtual sstable_writer_config configure_writer(sstring origin) const;
    // Sets each tunable of the Parquet writer that `cfg` leaves unset to the
    // value of its cluster config option for the table with schema `s`:
    // parquet_row_group_size_in_kb, parquet_page_set_size_in_kb,
    // parquet_min_page_size_in_kb, and parquet_dictionary_page_size_limit_in_kb.
    // Like the `sstable_data_format` option, they resolve through the table,
    // its keyspace, and the cluster, and a materialized view or a secondary
    // index follows its base table. The writer of a Parquet Data file calls it
    // when it starts, so a change takes effect on the next sstable. Without
    // the cluster config manager, every option has its default.
    void resolve_parquet_writer_tunables(const schema& s, sstable_writer_config& cfg) const;
    // The largest row group, in bytes of the Data file, that a sequential read
    // of a Parquet sstable of the table with schema `s` streams: the
    // parquet_max_streamed_row_group_size_in_kb option, which resolves like
    // the tunables above. The sstable reader calls it when a sequential read
    // starts, so a change takes effect on the next read.
    uint64_t parquet_max_streamed_row_group_size(const schema& s) const;
    const config& get_config() const noexcept { return _config; }

    // The writer memory budget of the Parquet writers.
    //
    // A writer of a Parquet Data file buffers a whole row group. The writers
    // that use this manager share a budget of parquet_writer_memory_fraction
    // of available_memory for these buffers. In production, every Parquet
    // writer of the shard uses the manager of user tables, because system
    // tables never use Parquet, so the budget is per shard.
    //
    // Nothing waits for the budget. A writer asks for its row group target
    // at each page set boundary, and ends its row group early when it is
    // above the target. The target is the budget divided by the number of
    // active writers, capped above by the writer's row group size and below
    // by its page set size. A new writer therefore shrinks the target of the
    // others, but no writer stops.
    //
    // Each writer also reports the memory that it holds, which includes
    // what the target does not limit, such as its footer records. The
    // manager sums the reports, for the metrics. See
    // parquet::writer::memory_usage().

    // The budget, in bytes.
    uint64_t parquet_writer_memory_budget() const noexcept;
    // The fraction of available_memory that makes the budget. It starts as
    // the default of the node-oriented cluster config option
    // parquet_writer_memory_fraction. A callback of the cluster config
    // manager sets the option's value on every shard, once at startup and
    // again whenever it changes. A writer applies a change at its next page
    // set boundary.
    double parquet_writer_memory_fraction() const noexcept { return _parquet_writer_memory_fraction; }
    void set_parquet_writer_memory_fraction(double fraction) noexcept;
    // The number of writers that hold a handle.
    uint64_t active_parquet_writers() const noexcept { return _active_parquet_writers; }
    // The sum of the last memory reports of the writers that hold a handle.
    uint64_t parquet_writer_memory_used() const noexcept { return _parquet_writer_memory_used; }
    // The row group target of a writer with the given page set size and row
    // group size, for the current number of active writers.
    uint64_t parquet_row_group_target(uint64_t page_set_size, uint64_t row_group_size) const noexcept;
    // Registers a Parquet writer. The writer holds the handle for its
    // lifetime, and the handle unregisters it when it is destroyed. The
    // handle must not outlive the manager.
    std::unique_ptr<parquet::writer_memory_handle> register_parquet_writer(uint64_t page_set_size, uint64_t row_group_size);

    cache_tracker& get_cache_tracker() { return _cache_tracker; }
    const gms::feature_service& get_features() const noexcept { return _features; }
    const std::vector<sstables::file_io_extension*>& file_io_extensions() const { return _file_io_extensions; }

    // Get the highest supported sstable version, according to cluster features.
    sstables::sstable::version_types get_highest_supported_format() const noexcept;
    // Decides the version of a new sstable of the table with schema `s`. Every
    // path that creates an sstable for a table calls it: flush, compaction,
    // streaming, repair, upload, reshape, `upgradesstables`, and the tools. It
    // is the only code that reads the `sstable_format` node option and the
    // `sstable_data_format` cluster config option. The sstable and its writer
    // receive the version and never read configuration.
    //
    // The version is `mu_parquet`, whose Data file is a Parquet file, when the
    // `sstable_data_format` option of the table resolves to `parquet`. Then
    // the `sstable_format` node option does not apply. The option resolves
    // through the table, its keyspace, and the cluster, in this order. A
    // materialized view or a secondary index follows the table scope of its
    // base table. When no scope stores the option, the test-only
    // `config::test_sstable_data_format_default` applies. Some tables never get
    // Parquet: see may_use_parquet(). The option is read for every new
    // sstable, so a change takes effect on the next one. At startup, until the
    // cluster config manager has loaded the option, every table gets the
    // native format. The node loads it from its local copy of the cluster
    // config before it loads the user tables, so the resharding of sstables
    // and the flush after the commitlog replay get the format that each table
    // had when the node stopped.
    //
    // Otherwise, the version follows these rules.
    //
    // 1. The choice must be new enough to support existing data.
    //    (For example, range tombstones with infinite endpoints were added in version "mc",
    //     so if the enabled cluster features permit such tombstones to exist, we must
    //     pick at least "mc").
    // 2. The choice must be old enough to be supported by cluster features.
    // 3. The choice should respect the config, as long as it doesn't contradict (1) and (2).
    //    The user might wish to use an older format, and we should respect that if possible.
    //
    // `existing_versions` are the disk versions of sstables found on disk. The
    // choice assumes that the features they imply are enabled. This is used
    // when rewriting (reshaping or resharding) system sstables during startup.
    // At this point cluster features aren't known to `feature_service` yet.
    // But we must still pick some format compatible with the existing data.
    // So use existing sstables to infer the set of enabled features.
    sstables::sstable::version_types choose_sstable_version(const schema& s, sstable_disk_version_set existing_versions = {}) const;
    // The version that choose_sstable_version() picks for a table that makes
    // no choice of its own. The REST API reports it.
    sstables::sstable::version_types choose_default_sstable_version() const;
    // Whether a new sstable of the table may be a Parquet sstable at all.
    // System tables ignore the `sstable_data_format` option, and the Parquet
    // writer does not support compact storage tables, nor column or field
    // names whose Parquet names are longer than a reader accepts.
    static bool may_use_parquet(const schema& s) noexcept;

    // Connects choose_sstable_version() to the `sstable_data_format` option,
    // and resolve_parquet_writer_tunables() to the options of the tunables.
    // Until then, and after unplug_cluster_config_manager(), no table gets
    // Parquet, and the tunables have their defaults. The manager must stay
    // alive until it is unplugged.
    void plug_cluster_config_manager(const db::cluster_config_manager& ccm) noexcept;
    void unplug_cluster_config_manager() noexcept;

    locator::host_id get_local_host_id() const;

    reader_concurrency_semaphore& sstable_metadata_concurrency_sem() noexcept { return _sstable_metadata_concurrency_sem; }

    // Wait until all sstables managed by this sstables_manager instance
    // (previously created by make_sstable()) have been disposed of:
    //   - if they were marked for deletion, the files are deleted
    //   - in any case, the open file handles are closed
    //   - all memory resources are freed
    //
    // Note that close() will not complete until all references to all
    // sstables have been destroyed.
    future<> close() noexcept;
    directory_semaphore& dir_semaphore() noexcept { return _dir_semaphore; }

    void plug_sstables_registry(std::unique_ptr<sstables_registry>) noexcept;
    void unplug_sstables_registry() noexcept;

    // Whether a sstables_registry is currently plugged. Background work that may
    // race with shutdown (e.g. fire-and-forget object-storage sstable deletion)
    // can use this to avoid touching the registry after it has been unplugged.
    bool has_sstables_registry() const noexcept {
        return bool(_sstables_registry);
    }

    // Only for sstable::storage usage
    sstables::sstables_registry& sstables_registry() const noexcept {
        SCYLLA_ASSERT(_sstables_registry && "sstables_registry is not plugged");
        return *_sstables_registry;
    }

    atomic_deletion make_atomic_deletion(std::vector<shared_sstable> ssts);
    future<utils::chunked_vector<sstable_snapshot_metadata>> take_snapshot(const std::vector<shared_sstable>& ssts, sstring name);
    future<> finalize_snapshot(const std::vector<shared_sstable>& ssts, sstring name);
    // See sstables::make_table_storage_options().
    lw_shared_ptr<const data_dictionary::storage_options> make_table_storage_options(const schema& s, const data_dictionary::storage_options& keyspace_so) const;
    future<> init_keyspace_storage(const data_dictionary::storage_options& so, sstring dir);

    void validate_new_keyspace_storage_options(const data_dictionary::storage_options&);

    const abort_source& get_abort_source() const noexcept { return _abort; }

    scheduling_group maintenance_sg() const noexcept { return _maintenance_sg; }

    // To be called by the sstable to signal its unlinking
    void on_unlink(sstable* sst);

    // Opens the storage of a table, given the storage options of its
    // keyspace, and returns a handle to it. On local storage, creates the
    // directories of the table first if they don't exist. See
    // table_storage_handle.
    //
    // If the directories of a dropped table with the same ID and the same
    // name are being removed, waits until the removal is done. If they are
    // still referenced, the new table takes them over, and they are not
    // removed. A dropped table with the same ID and another name has other
    // directories, and the new table doesn't affect them.
    future<table_storage_handle_ptr> open_table_storage(const schema& s, const data_dictionary::storage_options& keyspace_so);
    // Returns a handle to storage that the caller creates and removes on
    // its own. It doesn't keep the storage in place. For tables that never
    // write sstables, for sstables that live outside the storage of their
    // table, like the ones that a restore reads from a backup, and for
    // tests and tools, which work without a database.
    table_storage_handle_ptr attach_table_storage(const schema& s, lw_shared_ptr<const data_dictionary::storage_options> so);
    table_storage_handle_ptr attach_table_storage(const schema& s, data_dictionary::storage_options so);
    // Tells that the table was dropped, so its directories must be removed.
    // They are removed once they have no reference on any shard: before this
    // returns if they have none, otherwise in the background, by whoever
    // releases the last reference. Does nothing for a table on object
    // storage.
    future<> drop_table_directories(table_id id, const data_dictionary::storage_options& table_so);
    // Removes one directory of a dropped table, unless the directories of the
    // table are referenced on some shard. Returns whether they have no
    // reference.
    // If it has, and the table was dropped with drop_table_directories(), the
    // last reference removes the directory.
    future<bool> remove_table_directory_if_unused(table_id id, std::filesystem::path table_dir);
    // Waits until the directories of the table have no reference on any
    // shard, and the removal that the last reference started, if any, is
    // done. Returns at once for a table on object storage. For tests.
    future<> await_table_directories_unused(table_id id);
    // Waits until every sstable that lost its last reference is destroyed.
    // The files of a deleted sstable are removed by then. For tests.
    future<> await_destroyed_sstables();

    std::vector<std::filesystem::path> get_local_directories(const data_dictionary::storage_options::local& so) const;

    sstable_compressor_factory& get_compressor_factory() const { return _compressor_factory; }

    // unsubscribe happens automatically when the handler is destroyed
    void subscribe(sstables_manager_event_handler& handler);

private:
    // The part of choose_sstable_version() that picks a version with a
    // native Data file.
    sstables::sstable::version_types choose_native_sstable_version(sstable_disk_version_set existing_versions) const;
    // The part of choose_sstable_version() that decides whether the table
    // gets Parquet.
    bool table_uses_parquet(const schema& s) const;

    void add(sstable* sst);
    // Transition the sstable to the "inactive" state. It has no
    // visible references at this point, and only waits for its
    // files to be deleted (if necessary) and closed.
    void deactivate(sstable* sst);
    void remove(sstable* sst);
    void maybe_done();

    static constexpr size_t max_count_sstable_metadata_concurrent_reads{10};
    // Allow at most 10% of memory to be filled with such reads.
    size_t max_memory_sstable_metadata_concurrent_reads(size_t available_memory) { return available_memory * 0.1; }

    // Increment the _total_reclaimable_memory with the new SSTable's reclaimable memory
    void increment_total_reclaimable_memory(sstable* sst);
    void notify_components_memory_change() noexcept;
    // Fiber to reload reclaimed components back into memory when memory becomes available.
    future<> components_reclaim_reload_fiber();
    // Reclaims components from SSTables if total memory usage exceeds the threshold.
    future<> maybe_reclaim_components();
    // Reloads components from reclaimed SSTables if memory is available.
    future<> maybe_reload_components();
    size_t get_components_memory_reclaim_threshold() const;
    size_t get_memory_available_for_reclaimable_components() const;
    // Reclaim memory from the SSTable and remove it from the memory tracking metrics.
    // The method is idempotent and for an sstable that is deleted, it is called both
    // during unlink and during deactivation.
    void reclaim_memory_and_stop_tracking_sstable(sstable* sst);
    // Unlink the sstable from _reclaimed, if it is linked. Erasing by key would
    // remove an arbitrary sstable with the same total_memory_reclaimed().
    void erase_from_reclaimed(sstable* sst) noexcept;
private:
    db::large_data_handler& get_large_data_handler() const {
        return _large_data_handler;
    }
    db::corrupt_data_handler& get_corrupt_data_handler() const {
        return _corrupt_data_handler;
    }
    friend class sstable;

    // Allow testing private methods/variables via test_env_sstables_manager
    friend class test_env_sstables_manager;
};

// For tests only: reads the environment variable
// SCYLLA_TEST_SSTABLE_DATA_FORMAT_DEFAULT, which sets
// sstables_manager::config::test_sstable_data_format_default. A test runner
// sets it once, and every node and every cql_test_env that the runner starts
// inherits it. Returns "native" when the variable is unset or empty, and
// throws std::invalid_argument when it is neither "native" nor "parquet".
// Call it once, before the database starts, so that an invalid value fails
// the startup and the choice of the version of each new sstable does not
// call getenv().
sstring test_sstable_data_format_default_from_env();

}   // namespace sstables
