/*
 * Copyright (C) 2014-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <algorithm>

#include <exception>
#include <fmt/ranges.h>
#include <fmt/std.h>
#include <seastar/core/rwlock.hh>
#include "db/view/view.hh"
#include "locator/network_topology_strategy.hh"
#include "locator/tablets.hh"
#include "locator/token_metadata_fwd.hh"
#include "replica/logstor/cluster_options.hh"
#include "replica/logstor/compaction.hh"
#include "replica/logstor/logstor.hh"
#include "replica/logstor/segment_manager.hh"
#include "replica/logstor/table_catalog.hh"
#include "replica/logstor/types.hh"
#include "utils/log.hh"
#include "utils/signed_size.hh"
#include "replica/database_fwd.hh"
#include <seastar/core/shard_id.hh>
#include "utils/assert.hh"
#include "utils/lister.hh"
#include "replica/database.hh"
#include "replica/streaming_reader_lifecycle_policy.hh"
#include <memory>
#include <seastar/core/future-util.hh>
#include <seastar/coroutine/try_future.hh>
#include "db/system_keyspace.hh"
#include "gms/gossiper.hh"
#include "db/system_keyspace_sstables_registry.hh"
#include "db/system_distributed_keyspace.hh"
#include "db/commitlog/commitlog.hh"
#include "db/config.hh"
#include "audit/audit.hh"
#include "db/extensions.hh"
#include "cql3/functions/functions.hh"
#include "cql3/functions/user_function.hh"
#include "cql3/functions/user_aggregate.hh"
#include <seastar/core/seastar.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/coroutine/parallel_for_each.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/metrics.hh>
#include "sstables/compress.hh"
#include "sstables/sstables.hh"
#include "sstables/sstables_manager.hh"
#include <inplace_vector>
#include "mutation/frozen_mutation.hh"
#include "mutation/async_utils.hh"
#include <seastar/core/do_with.hh>
#include "service/migration_listener.hh"
#include "cell_locking.hh"
#include "view_info.hh"
#include "db/schema_tables.hh"
#include "compaction/compaction_manager.hh"
#include "gms/feature_service.hh"
#include "timeout_config.hh"
#include "service/storage_proxy.hh"
#include "cdc/log.hh"
#include "db/operation_type.hh"
#include "db/view/view_update_generator.hh"
#include "replica/multishard_query.hh"

#include "utils/human_readable.hh"
#include "utils/error_injection.hh"

#include "db/timeout_clock.hh"
#include "db/large_data_handler.hh"
#include "db/corrupt_data_handler.hh"
#include "db/data_listeners.hh"

#include "data_dictionary/user_types_metadata.hh"
#include <seastar/coroutine/as_future.hh>
#include <seastar/util/memory_diagnostics.hh>
#include <seastar/util/closeable.hh>
#include <seastar/util/file.hh>

#include "locator/abstract_replication_strategy.hh"
#include "timeout_config.hh"
#include "tombstone_gc.hh"
#include "service/qos/service_level_controller.hh"

#include "replica/data_dictionary_impl.hh"
#include "replica/global_table_ptr.hh"
#include "replica/exceptions.hh"
#include "readers/multi_range.hh"
#include "readers/multishard.hh"
#include "readers/foreign.hh"
#include "readers/evictable.hh"
#include "readers/delegating_impl.hh"
#include "utils/labels.hh"
#include "service/paxos/paxos_state.hh"
#include "tracing/trace_keyspace_helper.hh"

#include <algorithm>
#include <flat_set>
#include "service/topology_state_machine.hh"
#include "replica/compaction_group.hh"

using namespace std::chrono_literals;
using namespace db;

logging::logger dblog("database");

namespace replica {

// Used for tests where the CF exists without a database object. We need to pass a valid
// dirty_memory manager in that case.
thread_local dirty_memory_manager default_dirty_memory_manager;

inline
flush_controller
make_flush_controller(const db::config& cfg, const database_config& dbcfg, std::function<double()> fn) {
    return flush_controller(dbcfg.memtable_scheduling_group, cfg.memtable_flush_static_shares(), 50ms, cfg.unspooled_dirty_soft_limit(), std::move(fn));
}

keyspace::keyspace(config cfg, locator::effective_replication_map_factory& erm_factory)
    : _config(std::move(cfg))
    , _erm_factory(erm_factory)
{}

future<> keyspace::shutdown() noexcept {
    update_static_effective_replication_map({});
    return make_ready_future<>();
}

lw_shared_ptr<keyspace_metadata> keyspace::metadata() const {
    return _metadata;
}

data_dictionary::keyspace
keyspace::as_data_dictionary() const {
    static constinit data_dictionary_impl _impl;
    return _impl.wrap(*this);
}

void keyspace::add_or_update_column_family(const schema_ptr& s) {
    _metadata->add_or_update_column_family(s);
}

void keyspace::add_user_type(const user_type ut) {
    _metadata->add_user_type(ut);
}

void keyspace::remove_user_type(const user_type ut) {
    _metadata->remove_user_type(ut);
}

bool string_pair_eq::operator()(spair lhs, spair rhs) const {
    return lhs == rhs;
}

table_schema_version database::empty_version = table_schema_version(utils::UUID_gen::get_name_UUID(bytes{}));

namespace {

class memory_diagnostics_line_writer {
    std::array<char, 4096> _line_buf;
    memory::memory_diagnostics_writer _wr;

public:
    memory_diagnostics_line_writer(memory::memory_diagnostics_writer wr) : _wr(std::move(wr)) { }
    void operator() (const char* fmt) {
        _wr(fmt);
    }
    void operator() (const char* fmt, const auto& param1, const auto&... params) {
        const auto begin = _line_buf.begin();
        auto it = fmt::format_to(begin, fmt::runtime(fmt), param1, params...);
        _wr(std::string_view(begin, it - begin));
    }
};

const std::inplace_vector<std::pair<size_t, std::inplace_vector<table*, 16>>, 10>
phased_barrier_top_10_counts(const database::tables_metadata& tables_metadata, std::function<size_t(table&)> op_count_getter) {
    using table_list = std::inplace_vector<table*, 16>;
    using count_and_tables = std::pair<size_t, table_list>;
    const auto less = [] (const count_and_tables& a, const count_and_tables& b) {
        return a.first < b.first;
    };

    std::inplace_vector<count_and_tables, 10> res;
    count_and_tables* min_element = nullptr;

    tables_metadata.for_each_table([&] (table_id tid, lw_shared_ptr<table> table) {
        const auto count = op_count_getter(*table);
        if (!count) {
            return;
        }
        if (res.size() < res.capacity()) {
            auto& elem = res.emplace_back(count, table_list({table.get()}));
            if (!min_element || min_element->first > count) {
                min_element = &elem;
            }
            return;
        }
        if (min_element->first > count) {
            return;
        }

        auto it = std::ranges::find_if(res, [count] (const count_and_tables& x) {
            return x.first == count;
        });
        if (it != res.end()) {
            it->second.push_back(table.get());
            return;
        }

        // If we are here, min_element->first < count
        *min_element = {count, table_list({table.get()})};
        min_element = &*std::ranges::min_element(res, less);
    });

    std::ranges::sort(res, less);

    return res;
}

} // anonymous namespace

void database::setup_scylla_memory_diagnostics_producer() {
    memory::set_additional_diagnostics_producer([this] (memory::memory_diagnostics_writer wr) {
        auto writeln = memory_diagnostics_line_writer(std::move(wr));

        const auto lsa_occupancy_stats = logalloc::shard_tracker().global_occupancy();
        writeln("LSA\n");
        writeln("  allocated: {}\n", utils::to_hr_size(lsa_occupancy_stats.total_space()));
        writeln("  used:      {}\n", utils::to_hr_size(lsa_occupancy_stats.used_space()));
        writeln("  free:      {}\n\n", utils::to_hr_size(lsa_occupancy_stats.free_space()));

        const auto row_cache_occupancy_stats = _row_cache_tracker.region().occupancy();
        writeln("Cache:\n");
        writeln("  total: {}\n", utils::to_hr_size(row_cache_occupancy_stats.total_space()));
        writeln("  used:  {}\n", utils::to_hr_size(row_cache_occupancy_stats.used_space()));
        writeln("  free:  {}\n\n", utils::to_hr_size(row_cache_occupancy_stats.free_space()));

        writeln("Memtables:\n");
        writeln(" total: {}\n", utils::to_hr_size(lsa_occupancy_stats.used_space() - row_cache_occupancy_stats.total_space()));

        writeln(" Regular:\n");
        writeln("  real dirty: {}\n", utils::to_hr_size(_dirty_memory_manager.real_dirty_memory()));
        writeln("  virt dirty: {}\n", utils::to_hr_size(_dirty_memory_manager.unspooled_dirty_memory()));
        writeln(" System:\n");
        writeln("  real dirty: {}\n", utils::to_hr_size(_system_dirty_memory_manager.real_dirty_memory()));
        writeln("  virt dirty: {}\n\n", utils::to_hr_size(_system_dirty_memory_manager.unspooled_dirty_memory()));

        writeln("Replica:\n");

        writeln("  Read Concurrency Semaphores:\n");

        auto semaphore_dump = [&writeln] (const sstring& name, const reader_concurrency_semaphore& sem) {
            const auto initial_res = sem.initial_resources();
            const auto available_res = sem.available_resources();
            if (sem.is_unlimited()) {
                writeln("    {}: {}/unlimited, {}/unlimited\n",
                        name,
                        initial_res.count - available_res.count,
                        utils::to_hr_size(initial_res.memory - available_res.memory),
                        sem.get_stats().waiters);
            } else {
                writeln("    {}: {}/{}, {}/{}, queued: {}\n",
                        name,
                        initial_res.count - available_res.count,
                        initial_res.count,
                        utils::to_hr_size(initial_res.memory - available_res.memory),
                        utils::to_hr_size(initial_res.memory),
                        sem.get_stats().waiters);
            }
        };

        semaphore_dump("streaming", _streaming_concurrency_sem);
        semaphore_dump("system", _system_read_concurrency_sem);
        semaphore_dump("compaction", _compaction_concurrency_sem);
        _reader_concurrency_semaphores_group.foreach_semaphore([&semaphore_dump] (scheduling_group sg, reader_concurrency_semaphore& sem) {
             semaphore_dump(sg.name(), sem);
        });
        _view_update_read_concurrency_semaphores_group.foreach_semaphore([&semaphore_dump] (scheduling_group sg, reader_concurrency_semaphore& sem) {
             semaphore_dump(sg.name(), sem);
        });

        writeln("  Execution Stages:\n");
        const std::pair<const char*, inheriting_execution_stage::stats> execution_stage_summaries[] = {
                {"apply stage", _apply_stage.get_stats()},
        };
        for (const auto& [name, exec_stage_summary] : execution_stage_summaries) {
            writeln("    {}:\n", name);
            size_t total = 0;
            for (const auto& [sg, stats ] : exec_stage_summary) {
                const auto count = stats.function_calls_enqueued - stats.function_calls_executed;
                if (!count) {
                    continue;
                }
                writeln("      {}\t{}\n", sg.name(), count);
                total += count;
            }
            writeln("         Total: {}\n", total);
        }

        writeln("  Tables - Ongoing Operations:\n");
        const std::pair<const char*, std::function<size_t(table&)>> phased_barriers[] = {
                {"Pending writes", std::mem_fn(&table::writes_in_progress)},
                {"Pending reads", std::mem_fn(&table::reads_in_progress)},
                {"Pending streams", std::mem_fn(&table::streams_in_progress)},
        };
        for (const auto& [name, op_count_getter] : phased_barriers) {
            writeln("    {} (top 10):\n", name);
            auto total = 0;
            for (const auto& [count, table_list] : phased_barrier_top_10_counts(_tables_metadata, op_count_getter)) {
                total += count;
                writeln("      {}", count);
                if (table_list.empty()) {
                    writeln("\n");
                    continue;
                }
                auto it = table_list.begin();
                for (; it != table_list.end() - 1; ++it) {
                    writeln(" {}.{},", (*it)->schema()->ks_name(), (*it)->schema()->cf_name());
                }
                writeln(" {}.{}\n", (*it)->schema()->ks_name(), (*it)->schema()->cf_name());
            }
            writeln("      {} Total (all)\n", total);
        }
        writeln("\n");
    });
}

class db_user_types_storage : public data_dictionary::dummy_user_types_storage {
    const replica::database* _db = nullptr;
public:
    db_user_types_storage(const database& db) noexcept : _db(&db) {}

    virtual const user_types_metadata& get(const sstring& ks) const override {
        if (_db == nullptr) {
            return dummy_user_types_storage::get(ks);
        }

        return _db->find_keyspace(ks).metadata()->user_types();
    }

    void deactivate() noexcept {
        _db = nullptr;
    }
};

reader_concurrency_semaphore&
database::read_concurrency_sem() {
    reader_concurrency_semaphore* sem = _reader_concurrency_semaphores_group.get_or_null(current_scheduling_group());
    if (!sem) {
        // this line is commented out, however we shouldn't get here because it means that a user query or even worse,
        // some random query was triggered from an unanticipated scheduling groups and this violates the isolation we are trying to achieve.
        // It is commented out for two reasons:
        // 1. So we will be able to ease into this new system, first testing functionality and effect and only then mix in exceptions and asserts.
        // 2. So the series containing those changes will be backportable without causing too harsh regressions (aborts) on one hand and without forcing
        //    extensive changes on the other hand.
        // Follow Up: uncomment this line and run extensive testing. Handle every case of abort.
        // seastar::on_internal_error(dblog, format("Tried to run a user query in a wrong scheduling group (scheduling group: '{}')", current_scheduling_group().name()));
        sem = _reader_concurrency_semaphores_group.get_or_null(_default_read_concurrency_group);
        if (!sem) {
            // If we got here - the initialization went very wrong and we can't do anything about it.
            // This can only happen if someone touched the initialization code which is assumed to initialize at least
            // this default semaphore.
            seastar::on_internal_error(dblog, "Default read concurrency semaphore wasn't found, something probably went wrong during database::start");
        }
    }
    return *sem;
}

// With same concerns as read_concurrency_sem().
reader_concurrency_semaphore&
database::view_update_read_concurrency_sem() {
    reader_concurrency_semaphore* sem = _view_update_read_concurrency_semaphores_group.get_or_null(current_scheduling_group());
    if (!sem) {
        sem = _view_update_read_concurrency_semaphores_group.get_or_null(_default_read_concurrency_group);
        if (!sem) {
            seastar::on_internal_error(dblog, "Default view update read concurrency semaphore wasn't found, something probably went wrong during database::start");
        }
    }
    return *sem;
}

// Only the user manager registers its metrics: they describe the writers of
// Parquet Data files, and system tables never use Parquet.
static auto configure_sstables_manager(const db::config& cfg, const database_config& db_cfg, bool register_metrics) {
    return sstables::sstables_manager::config {
        .available_memory = db_cfg.available_memory,
        .enable_sstable_key_validation = cfg.enable_sstable_key_validation(),
        .enable_data_integrity_check = cfg.enable_sstable_data_integrity_check(),
        .sstable_summary_ratio = cfg.sstable_summary_ratio(),
        .sstable_summary_max_partitions_per_page = cfg.sstable_summary_max_partitions_per_page,
        .column_index_size = cfg.column_index_size_in_kb() * 1024,
        .column_index_auto_scale_threshold_in_kb = cfg.column_index_auto_scale_threshold_in_kb,
        .memory_reclaim_threshold = cfg.components_memory_reclaim_threshold,
        .data_file_directories = cfg.data_file_directories(),
        .format = cfg.sstable_format,
        .large_data_records_per_sstable = cfg.compaction_large_data_records_per_sstable,
        .ignore_component_digest_mismatch = cfg.ignore_component_digest_mismatch(),
        .enable_dangerous_direct_import_of_cassandra_counters = cfg.enable_dangerous_direct_import_of_cassandra_counters(),
        .test_sstable_data_format_default = db_cfg.test_sstable_data_format_default,
        .register_metrics = register_metrics,
    };
}

// How much of the shard's memory the memtables get. This is the whole budget, not the point where
// writes start to throttle - see the "Hard Limit" note on dirty_memory_manager. It cannot be
// configured: the old memtable_total_space_in_mb is still parsed, but ignored.
static constexpr double dirty_memory_threshold_fraction = 0.50;

// The least the memtables get, however much memory is reserved elsewhere on the shard.
// See update_dirty_memory_threshold().
static constexpr double min_dirty_memory_threshold_fraction = 0.10;

database::database(const db::config& cfg, database_config dbcfg, service::migration_notifier& mn, gms::feature_service& feat, locator::shared_token_metadata& stm,
        compaction::compaction_manager& cm, sstables::storage_manager& sstm, lang::manager& langm, sstables::directory_semaphore& sst_dir_sem, sstable_compressor_factory& scf, const abort_source& abort, utils::cross_shard_barrier barrier)
    : _stats(make_lw_shared<db_stats>())
    , _user_types(std::make_shared<db_user_types_storage>(*this))
    , _cl_stats(std::make_unique<cell_locker_stats>())
    , _cfg(cfg)
    // Allow system tables a pool of 10 MB memory to write, but never block on other regions.
    , _system_dirty_memory_manager(*this, 10 << 20, cfg.unspooled_dirty_soft_limit(), default_scheduling_group())
    , _dirty_memory_manager(*this, dbcfg.available_memory * dirty_memory_threshold_fraction, cfg.unspooled_dirty_soft_limit(), dbcfg.statement_scheduling_group)
    , _dirty_memory_threshold_controller([this] {
        update_logstor_memory_usage();
    })
    , _dbcfg(dbcfg)
    , _memtable_controller(make_flush_controller(_cfg, _dbcfg, [this] {
        // The threshold moves with the memory reserved elsewhere, so read it every time.
        auto limit = float(_dirty_memory_manager.throttle_threshold());
        auto dirty = _dirty_memory_manager.unspooled_dirty_memory();
        // No threshold means no room, so anything still held is already over the limit.
        auto backlog = limit > 0 ? dirty / limit : (dirty > 0 ? 1.0f : 0.0f);
        if (_dirty_memory_manager.has_extraneous_flushes_requested()) {
            backlog = std::max(backlog, _memtable_controller.backlog_of_shares(200));
        }
        return backlog;
    }))
    // No timeouts or queue length limits - a failure here can kill an entire repair.
    // Trust the caller to limit concurrency.
    , _streaming_concurrency_sem(
            _cfg.maintenance_reader_concurrency_semaphore_count_limit,
            max_memory_streaming_concurrent_reads(),
            "streaming",
            std::numeric_limits<size_t>::max(),
            utils::updateable_value(std::numeric_limits<uint32_t>::max()),
            utils::updateable_value(std::numeric_limits<uint32_t>::max()),
            utils::updateable_value(uint32_t(1)),
            utils::updateable_value(0.0f),
            reader_concurrency_semaphore::register_metrics::yes,
            reader_concurrency_semaphore_shared_pool::empty_pool())
    // No limits, just for accounting.
    , _compaction_concurrency_sem(reader_concurrency_semaphore::no_limits{}, "compaction", reader_concurrency_semaphore::register_metrics::no)
    , _system_read_concurrency_sem(
            // Using higher initial concurrency, see revert_initial_system_read_concurrency_boost().
            max_count_concurrent_reads,
            max_memory_system_concurrent_reads(),
            "system",
            std::numeric_limits<size_t>::max(),
            utils::updateable_value(std::numeric_limits<uint32_t>::max()),
            utils::updateable_value(std::numeric_limits<uint32_t>::max()),
            utils::updateable_value(uint32_t(1)),
            utils::updateable_value(0.0f),
            reader_concurrency_semaphore::register_metrics::yes,
            reader_concurrency_semaphore_shared_pool::empty_pool())
    , _view_update_read_concurrency_semaphores_group(
            max_memory_concurrent_view_update_reads(),
            utils::updateable_value<int>(max_count_concurrent_view_update_reads),
            std::numeric_limits<size_t>::max(),
            _cfg.view_update_reader_concurrency_semaphore_serialize_limit_multiplier,
            _cfg.view_update_reader_concurrency_semaphore_kill_limit_multiplier,
            _cfg.view_update_reader_concurrency_semaphore_cpu_concurrency,
            utils::updateable_value(0.0f),
            _cfg.reader_concurrency_semaphore_shared_pool_fraction,
            "view_update")
    , _row_cache_tracker(_cfg.index_cache_fraction.operator utils::updateable_value<double>(), cache_tracker::register_metrics::yes)
    , _apply_stage("db_apply", &database::do_apply)
    , _logstor_cluster_options(std::make_unique<logstor::cluster_options>())
    , _version(empty_version)
    , _compaction_manager(cm)
    , _enable_incremental_backups(cfg.incremental_backups())
    , _querier_cache([this] (const reader_concurrency_semaphore& s) {
        return this->is_user_semaphore(s);
    })
    , _large_data_handler(std::make_unique<db::cql_table_large_data_handler>(feat,
              _cfg.compaction_large_partition_warning_threshold_mb,
              _cfg.compaction_large_row_warning_threshold_mb,
              _cfg.compaction_large_cell_warning_threshold_mb,
              _cfg.compaction_rows_count_warning_threshold,
              _cfg.compaction_collection_elements_count_warning_threshold))
    , _nop_large_data_handler(std::make_unique<db::nop_large_data_handler>())
    , _corrupt_data_handler(std::make_unique<db::system_table_corrupt_data_handler>(db::system_table_corrupt_data_handler::config{.entry_ttl = std::chrono::days(10)}, db::corrupt_data_handler::register_metrics::yes))
    , _nop_corrupt_data_handler(std::make_unique<db::nop_corrupt_data_handler>(db::corrupt_data_handler::register_metrics::no))
    , _user_sstables_manager(std::make_unique<sstables::sstables_manager>("user", *_large_data_handler, *_corrupt_data_handler, configure_sstables_manager(_cfg, dbcfg, true), feat, _row_cache_tracker, sst_dir_sem, [&stm]{ return stm.get()->get_my_id(); }, scf, abort, _cfg.extensions().sstable_file_io_extensions(), dbcfg.maintenance_scheduling_group, &sstm))
    , _system_sstables_manager(std::make_unique<sstables::sstables_manager>("system", *_nop_large_data_handler, *_nop_corrupt_data_handler, configure_sstables_manager(_cfg, dbcfg, false), feat, _row_cache_tracker, sst_dir_sem, [&stm]{ return stm.get()->get_my_id(); }, scf, abort, _cfg.extensions().sstable_file_io_extensions(), dbcfg.maintenance_scheduling_group, &sstm))
    , _result_memory_limiter(dbcfg.available_memory / 10)
    , _data_listeners(std::make_unique<db::data_listeners>())
    , _mnotifier(mn)
    , _feat(feat)
    , _shared_token_metadata(stm)
    , _lang_manager(langm)
    , _reader_concurrency_semaphores_group(max_memory_concurrent_reads(), max_count_concurrent_reads, max_inactive_queue_length(),
        _cfg.reader_concurrency_semaphore_serialize_limit_multiplier,
        _cfg.reader_concurrency_semaphore_kill_limit_multiplier,
        _cfg.reader_concurrency_semaphore_cpu_concurrency,
        _cfg.reader_concurrency_semaphore_preemptive_abort_factor,
        _cfg.reader_concurrency_semaphore_shared_pool_fraction)
    , _stop_barrier(std::move(barrier))
    , _update_memtable_flush_static_shares_action([this, &cfg] { return _memtable_controller.update_static_shares(cfg.memtable_flush_static_shares()); })
    , _memtable_flush_static_shares_observer(cfg.memtable_flush_static_shares.observe(_update_memtable_flush_static_shares_action.make_observer()))
{
    SCYLLA_ASSERT(dbcfg.available_memory != 0); // Detect misconfigured unit tests, see #7544

    local_schema_registry().init(get_schema_ctxt(), std::chrono::seconds(get_config().schema_registry_grace_period())); // TODO: we're never unbound.
    setup_metrics();

    _row_cache_tracker.set_compaction_scheduling_group(dbcfg.memory_compaction_scheduling_group);

    setup_scylla_memory_diagnostics_producer();
}

const db::extensions& database::extensions() const {
    return get_config().extensions();
}

std::shared_ptr<data_dictionary::user_types_storage> database::as_user_types_storage() const noexcept {
    return _user_types;
}

const data_dictionary::user_types_storage& database::user_types() const noexcept {
    return *_user_types;
}

db::schema_ctxt database::get_schema_ctxt() {
    return db::schema_ctxt(extensions(), get_config().murmur3_partitioner_ignore_msb_bits(),
                           as_user_types_storage(), features(), this);
}

locator::static_effective_replication_map_ptr keyspace::get_static_effective_replication_map() const {
    // FIXME: Examine all users.
    if (get_replication_strategy().is_per_table()) {
        on_internal_error(dblog, format("Tried to obtain per-keyspace effective replication map of {} but it's per-table", _metadata->name()));
    }
    return _effective_replication_map;
}

bool keyspace::uses_tablets() const {
    return _replication_strategy->uses_tablets();
}

} // namespace replica

void backlog_controller::adjust() {
    // Compute and update the backlog even when static shares are set to
    // ensure that the backlog metrics reflect the current state.
    auto backlog = _current_backlog();
    if (controller_disabled()) {
        update_controller(_static_shares);
        return;
    }

    if (backlog >= _control_points.back().input) {
        update_controller(_control_points.back().output);
        return;
    }

    // interpolate to find out which region we are. This run infrequently and there are a fixed
    // number of points so a simple loop will do.
    size_t idx = 1;
    while ((idx < _control_points.size() - 1) && (_control_points[idx].input < backlog)) {
        idx++;
    }

    control_point& cp = _control_points[idx];
    control_point& last = _control_points[idx - 1];
    float result = last.output + (backlog - last.input) * (cp.output - last.output)/(cp.input - last.input);
    update_controller(result);
}

float backlog_controller::backlog_of_shares(float shares) const {
    size_t idx = 1;
    if (_control_points.size() == 0) {
            return 1.0f;
    }
    while ((idx < _control_points.size() - 1) && (_control_points[idx].output < shares)) {
        idx++;
    }
    const control_point& cp = _control_points[idx];
    const control_point& last = _control_points[idx - 1];
    // Compute the inverse function of the backlog in the interpolation interval that we fall
    // into.
    //
    // The formula for the backlog inside an interpolation point is y = a + bx, so the inverse
    // function is x = (y - a) / b

    return last.input + (shares - last.output) * (cp.input - last.input) / (cp.output - last.output);
}

void backlog_controller::update_controller(float shares) {
    _scheduling_group.set_shares(shares);
}

void backlog_proportional_compaction_controller::set_max_shares(float max_shares) {
    // second-last control point dictates the minimum max shares, since the config
    // should only cap the output of the last control point (i.e. the max shares).
    float minimum_max_shares = (_control_points.rbegin() + 1)->output;
    if (max_shares < minimum_max_shares) {
        dblog.warn("The maximum compaction shares of {} is too low and can degrade performance. Increasing it to the minimum {}",
                   max_shares, minimum_max_shares);
        max_shares = minimum_max_shares;
    }
    _control_points.back().output = max_shares;
}

void rate_matching_compaction_controller::config::validate() const {
    if (rate_window < std::chrono::seconds(60)) {
        throw std::invalid_argument(fmt::format("The window of the compaction rates must be at least 60 seconds, got {} seconds", rate_window.count()));
    }
    if (achieved_window < std::chrono::seconds(60)) {
        throw std::invalid_argument(fmt::format("The window of the achieved compaction rate must be at least 60 seconds, got {} seconds", achieved_window.count()));
    }
    if (!(gain() > 0 && gain() <= 1)) {
        throw std::invalid_argument(fmt::format("The responsiveness (gain) of the rate-matching compaction controller must be in (0, 1], got {}", gain()));
    }
    if (!(std::isfinite(max_step()) && max_step() > 1)) {
        throw std::invalid_argument(fmt::format("The step limit of the rate-matching compaction controller must be greater than 1, got {}", max_step()));
    }
}

rate_matching_compaction_controller::rate_matching_compaction_controller(config cfg, scheduling_group sg, float static_shares, std::optional<float> max_shares,
        std::chrono::milliseconds interval, std::function<compaction::compaction_rates()> current_rates, dry_run dry_run)
    : _config(std::move(cfg))
    , _scheduling_group(std::move(sg))
    , _current_rates(std::move(current_rates))
    , _static_shares(static_shares)
    , _dry_run(dry_run)
    , _update_timer([this] { adjust(); })
{
    if (max_shares) {
        set_max_shares(*max_shares);
    }
    _update_timer.arm_periodic(interval);
}

future<> rate_matching_compaction_controller::shutdown() {
    _update_timer.cancel();
    return make_ready_future<>();
}

future<> rate_matching_compaction_controller::update_static_shares(float static_shares) {
    _static_shares = static_shares;
    return make_ready_future<>();
}

void rate_matching_compaction_controller::set_max_shares(float max_shares) {
    if (max_shares < min_shares) {
        dblog.warn("The maximum compaction shares of {} is too low and can degrade performance. Increasing it to the minimum {}",
                   max_shares, min_shares);
        max_shares = min_shares;
    }
    _max_shares = max_shares;
    _shares = std::min(_shares, _max_shares);
}

float rate_matching_compaction_controller::next_shares(const config& cfg, float shares, const compaction::compaction_rates& rates, float max_shares) {
    auto target = rates.target.per_second();
    auto achieved = rates.achieved.per_second();
    auto achieved_long = rates.achieved_long.per_second();
    double step = 1;
    if (std::isinf(target)) {
        // The pending work is unknown because a tracker failed: use the maximum, as the
        // backlog controller does for an unknown backlog.
        return max_shares;
    } else if (target <= 0) {
        // Nothing pending.
        step = 1 / cfg.max_step();
    } else if (achieved <= 0) {
        // Nothing running, for the shares to speed up.
        step = 1;
    } else if (target > std::max(achieved, achieved_long)) {
        // Behind now and over the rate window.
        step = std::min(std::pow(target / std::max(achieved, achieved_long), cfg.gain()), cfg.max_step());
    } else if (target < std::min(achieved, achieved_long)) {
        // Ahead now and over the rate window.
        step = std::max(std::pow(target / std::min(achieved, achieved_long), cfg.gain()), 1 / cfg.max_step());
    }
    // Otherwise the windows disagree, and the shares stay.
    return std::clamp(float(shares * step), min_shares, max_shares);
}

void rate_matching_compaction_controller::adjust() {
    if (_static_shares > 0) {
        if (!_dry_run) {
            _scheduling_group.set_shares(_static_shares);
        }
        return;
    }
    compaction::compaction_rates rates;
    auto previous_shares = _shares;
    try {
        // The rates are computed even when the shares aren't updated, so the logs and the
        // metrics show what the controller sees.
        rates = _current_rates();
        _last_rates = rates;
        // gain and max_step can change at runtime, e.g. from scylla.yaml, which doesn't check
        // them: out of range, the shares stay.
        _config.validate();
        _shares = next_shares(_config, _shares, rates, _max_shares);
    } catch (...) {
        // The shares are left as they are, even on the first update, before the controller set any.
        dblog.warn("Failed to compute the compaction rates, leaving compaction shares at {}: {}", _scheduling_group.get_shares(), std::current_exception());
        return;
    }
    // Log the ratio the step comes from, so a step held back by the limits can be told
    // apart from no error.
    auto ratio = rates.achieved.per_second() > 0 ? rates.target.per_second() / rates.achieved.per_second() : std::numeric_limits<double>::infinity();
    if (_dry_run) {
        dblog.log(log_level::info, _dry_run_log_limit,
                "rate-matching compaction controller dry run: would set shares from {:.1f} to {:.1f}, while they are {:.1f}; "
                "target {:.0f} bytes/s over {:.0f}s, achieved {:.0f} bytes/s over {:.0f}s and {:.0f} bytes/s over {:.0f}s, target/achieved {:.2f}",
                previous_shares, _shares, _scheduling_group.get_shares(),
                rates.target.per_second(), rates.target.interval().count(),
                rates.achieved.per_second(), rates.achieved.interval().count(),
                rates.achieved_long.per_second(), rates.achieved_long.interval().count(), ratio);
        return;
    }
    // On the compaction_rates logger, so enabling it shows each decision with its inputs.
    compaction::compaction_rates_logger.debug("rate-matching compaction controller: setting shares from {:.1f} to {:.1f}; "
            "target {:.0f} bytes/s over {:.0f}s, achieved {:.0f} bytes/s over {:.0f}s and {:.0f} bytes/s over {:.0f}s, target/achieved {:.2f}",
            previous_shares, _shares,
            rates.target.per_second(), rates.target.interval().count(),
            rates.achieved.per_second(), rates.achieved.interval().count(),
            rates.achieved_long.per_second(), rates.achieved_long.interval().count(), ratio);
    _scheduling_group.set_shares(_shares);
}

namespace replica {

static const metrics::label class_label("class");


auto
database::sum_read_concurrency_sem_stat(std::invocable<reader_concurrency_semaphore::stats&> auto stats_member) {
    return _reader_concurrency_semaphores_group.sum_read_concurrency_sem_var([&] (reader_concurrency_semaphore& rcs) { return std::invoke(stats_member, rcs.get_stats()); });
}

void
database::setup_metrics() {
    _dirty_memory_manager.setup_metrics("regular");
    _system_dirty_memory_manager.setup_metrics("system");

    namespace sm = seastar::metrics;

    _metrics.add_group("memory", {
        sm::make_gauge("dirty_bytes", [this] { return _dirty_memory_manager.real_dirty_memory() + _system_dirty_memory_manager.real_dirty_memory(); },
                       sm::description("Holds the current size of all (\"regular\" and \"system\") non-free memory in bytes: used memory + released memory that hasn't been returned to a free memory pool yet. "
                                       "Total memory size minus this value represents the amount of available memory. "
                                       "If this value minus unspooled_dirty_bytes is too high then this means that the dirty memory eviction lags behind.")),

        sm::make_gauge("unspooled_dirty_bytes", [this] { return _dirty_memory_manager.unspooled_dirty_memory() + _system_dirty_memory_manager.unspooled_dirty_memory(); },
                       sm::description("Holds the size of all (\"regular\" and \"system\") used memory in bytes. Compare it to \"dirty_bytes\" to see how many memory is wasted (neither used nor available).")),

        sm::make_gauge("logstor_bytes", [this] { return get_logstor_memory_usage(); },
                       sm::description("Bytes of memory that logstor holds and cannot evict: the primary indexes with their B+trees, "
                                       "the segment descriptors and the write buffers. The logstor cache and the queued writes are not included.")),

        sm::make_gauge("logstor_index_entries_bytes", [this] { return get_logstor_index_entries_memory_usage(); },
                       sm::description("Bytes of memory that the logstor primary index entries take, without the index keys and the rest of the nodes of the B+trees.")),
    });

    _metrics.add_group("memtables", {
        sm::make_gauge("pending_flushes", _cf_stats.pending_memtables_flushes_count,
                       sm::description("Holds the current number of memtables that are currently being flushed to sstables. "
                                       "High value in this metric may be an indication of storage being a bottleneck.")),

        sm::make_gauge("pending_flushes_bytes", _cf_stats.pending_memtables_flushes_bytes,
                       sm::description("Holds the current number of bytes in memtables that are currently being flushed to sstables. "
                                       "High value in this metric may be an indication of storage being a bottleneck.")),
        sm::make_gauge("failed_flushes", _cf_stats.failed_memtables_flushes_count,
                       sm::description("Holds the number of failed memtable flushes. "
                                       "High value in this metric may indicate a permanent failure to flush a memtable.")),
    });

    _metrics.add_group("database", {
        sm::make_gauge("requests_blocked_memory_current", [this] { return _dirty_memory_manager.region_group().blocked_requests(); },
                       sm::description(
                           seastar::format("Holds the current number of requests blocked due to reaching the memory quota ({}B). "
                                           "Non-zero value indicates that our bottleneck is memory and more specifically - the memory quota allocated for the \"database\" component.", _dirty_memory_manager.throttle_threshold())))(basic_level),

        sm::make_counter("requests_blocked_memory", [this] { return _dirty_memory_manager.region_group().blocked_requests_counter(); },
                       sm::description(seastar::format("Holds the current number of requests blocked due to reaching the memory quota ({}B). "
                                       "Non-zero value indicates that our bottleneck is memory and more specifically - the memory quota allocated for the \"database\" component.", _dirty_memory_manager.throttle_threshold())))(basic_level),

        sm::make_counter("clustering_filter_count", _cf_stats.clustering_filter_count,
                       sm::description("Counts bloom filter invocations.")),

        sm::make_counter("clustering_filter_sstables_checked", _cf_stats.sstables_checked_by_clustering_filter,
                       sm::description("Counts sstables checked after applying the bloom filter. "
                                       "High value indicates that bloom filter is not very efficient.")),

        sm::make_counter("clustering_filter_fast_path_count", _cf_stats.clustering_filter_fast_path_count,
                       sm::description("Counts number of times bloom filtering short cut to include all sstables when only one full range was specified.")),

        sm::make_counter("clustering_filter_surviving_sstables", _cf_stats.surviving_sstables_after_clustering_filter,
                       sm::description("Counts sstables that survived the clustering key filtering. "
                                       "High value indicates that bloom filter is not very efficient and still have to access a lot of sstables to get data.")),

        // NOTE: dropped_view_updates is registered as a metric but never incremented in the current
        // codebase. Consider removing it entirely if it is confirmed dead.
        sm::make_counter("dropped_view_updates", _cf_stats.dropped_view_updates,
                       sm::description("Counts the number of view updates that have been dropped due to cluster overload. "))(basic_level).set_skip_when_empty(),

       sm::make_counter("view_building_paused", _cf_stats.view_building_paused,
                      sm::description("Counts the number of times view building process was paused (e.g. due to node unavailability). ")),

        sm::make_counter("total_writes", _stats->total_writes,
                       sm::description("Counts the total number of successful write operations performed by this shard."))(basic_level),

        sm::make_counter("total_writes_failed", _stats->total_writes_failed,
                       sm::description("Counts the total number of failed write operations. "
                                       "A sum of this value plus total_writes represents a total amount of writes attempted on this shard."))(basic_level),

        sm::make_counter("total_writes_timedout", _stats->total_writes_timedout,
                       sm::description("Counts write operations failed due to a timeout. A positive value is a sign of storage being overloaded."))(basic_level),

        sm::make_counter("total_writes_rate_limited", _stats->total_writes_rate_limited,
                       sm::description("Counts write operations which were rejected on the replica side because the per-partition limit was reached."))(basic_level),

        sm::make_counter("total_writes_rejected_due_to_out_of_space_prevention", _stats->total_writes_rejected_due_to_out_of_space_prevention,
                       sm::description("Counts write operations which were rejected due to disabled user tables writes."))(basic_level).set_skip_when_empty(),

        sm::make_counter("total_reads_rate_limited", _stats->total_reads_rate_limited,
                       sm::description("Counts read operations which were rejected on the replica side because the per-partition limit was reached.")),

        sm::make_gauge("view_update_backlog", [this] { return get_view_update_backlog().get_current_bytes(); },
                       sm::description("Holds the current size in bytes of the pending view updates for all tables"))(basic_level),

        sm::make_counter("querier_cache_lookups", _querier_cache.get_stats().lookups,
                       sm::description("Counts querier cache lookups (paging queries)")),

        sm::make_counter("querier_cache_misses", _querier_cache.get_stats().misses,
                       sm::description("Counts querier cache lookups that failed to find a cached querier")),

        sm::make_counter("querier_cache_drops", _querier_cache.get_stats().drops,
                       sm::description("Counts querier cache lookups that found a cached querier but had to drop it")),

        sm::make_counter("querier_cache_scheduling_group_mismatches", _querier_cache.get_stats().scheduling_group_mismatches,
                       sm::description("Counts querier cache lookups that found a cached querier but had to drop it due to scheduling group mismatch")),

        sm::make_counter("querier_cache_time_based_evictions", _querier_cache.get_stats().time_based_evictions,
                       sm::description("Counts querier cache entries that timed out and were evicted.")),

        sm::make_counter("querier_cache_resource_based_evictions", _querier_cache.get_stats().resource_based_evictions,
                       sm::description("Counts querier cache entries that were evicted to free up resources "
                                       "(limited by reader concurrency limits) necessary to create new readers.")),

        sm::make_gauge("querier_cache_population", _querier_cache.get_stats().population,
                       sm::description("The number of entries currently in the querier cache.")),

    });

    // Registering all the metrics with a single call causes the stack size to blow up.
    _metrics.add_group("database", {
        sm::make_gauge("total_result_bytes", [this] { return get_result_memory_limiter().total_used_memory(); },
                       sm::description("Holds the current amount of memory used for results.")),

        sm::make_counter("short_data_queries", _stats->short_data_queries,
                       sm::description("The rate of data queries (data or digest reads) that returned less rows than requested due to result size limiting.")),

        sm::make_counter("short_mutation_queries", _stats->short_mutation_queries,
                       sm::description("The rate of mutation queries that returned less rows than requested due to result size limiting.")),

        sm::make_counter("multishard_query_unpopped_fragments", _stats->multishard_query_unpopped_fragments,
                       sm::description("The total number of fragments that were extracted from the shard reader but were unconsumed by the query and moved back into the reader.")),

        sm::make_counter("multishard_query_unpopped_bytes", _stats->multishard_query_unpopped_bytes,
                       sm::description("The total number of bytes that were extracted from the shard reader but were unconsumed by the query and moved back into the reader.")),

        // NOTE: multishard_query_failed_reader_stops appears to have no increment site in the
        // current codebase. Consider removing it entirely if it is confirmed dead.
        sm::make_counter("multishard_query_failed_reader_stops", _stats->multishard_query_failed_reader_stops,
                       sm::description("The number of times the stopping of a shard reader failed.")).set_skip_when_empty(),

        sm::make_counter("multishard_query_failed_reader_saves", _stats->multishard_query_failed_reader_saves,
                       sm::description("The number of times the saving of a shard reader failed.")).set_skip_when_empty(),

        sm::make_counter("counter_cell_lock_acquisition", _cl_stats->lock_acquisitions,
                                 sm::description("The number of acquired counter cell locks.")),

        sm::make_gauge("counter_cell_lock_pending", _cl_stats->operations_waiting_for_lock,
                             sm::description("The number of counter updates waiting for a lock.")),

        sm::make_counter("large_partition_exceeding_threshold", [this] { return _large_data_handler->stats().partitions_bigger_than_threshold; },
            sm::description("Number of large partitions exceeding compaction_large_partition_warning_threshold_mb. "
                "Large partitions have performance impact and should be avoided, check the documentation for details.")),

        sm::make_counter("large_rows_exceeding_threshold", [this] { return _large_data_handler->stats().rows_bigger_than_threshold; },
            sm::description("Number of large rows exceeding compaction_large_row_warning_threshold_mb. "
                "Large rows have performance impact and should be avoided, check the documentation for details.")),

        sm::make_counter("large_cell_exceeding_threshold", [this] { return _large_data_handler->stats().cells_bigger_than_threshold; },
            sm::description("Number of large cells exceeding compaction_large_cell_warning_threshold_mb. "
                "Large cells have performance impact and should be avoided, check the documentation for details.")),

        sm::make_counter("large_collection_exceeding_threshold", [this] { return _large_data_handler->stats().collections_bigger_than_threshold; },
            sm::description("Number of large collections exceeding compaction_collection_elements_count_warning_threshold. "
                "Large collections have performance impact and should be avoided, check the documentation for details.")),

        sm::make_counter("total_view_updates_pushed_local", _cf_stats.total_view_updates_pushed_local,
                sm::description("Total number of view updates generated for tables and applied locally."))(basic_level),

        sm::make_counter("total_view_updates_pushed_remote", _cf_stats.total_view_updates_pushed_remote,
                sm::description("Total number of view updates generated for tables and sent to remote replicas."))(basic_level),

        sm::make_counter("total_view_updates_failed_local", _cf_stats.total_view_updates_failed_local,
                sm::description("Total number of view updates generated for tables and failed to be applied locally.")),

        sm::make_counter("total_view_updates_failed_remote", _cf_stats.total_view_updates_failed_remote,
                sm::description("Total number of view updates generated for tables and failed to be sent to remote replicas.")),

        sm::make_counter("total_view_updates_on_wrong_node", _cf_stats.total_view_updates_on_wrong_node,
                sm::description("Total number of view updates which are computed on the wrong node.")).set_skip_when_empty(),

        sm::make_counter("total_view_updates_failed_pairing", _cf_stats.total_view_updates_failed_pairing,
                sm::description("Total number of view updates for which we failed base/view pairing.")).set_skip_when_empty(),

        sm::make_counter("total_view_updates_due_to_replica_count_mismatch", _cf_stats.total_view_updates_due_to_replica_count_mismatch,
                sm::description("Total number of view updates for which there were more view replicas than base replicas "
                    "and we had to generate an extra view update because the additional view replica wouldn't get paired with any base replica."
                    "Should only increase during RF change. Should stop increasing shortly after finishing the RF change.")).set_skip_when_empty(),

        sm::make_counter("schema_change_commit_waits", [] { return local_schema_registry().commit_gen_waits(); },
                sm::description("The number of requests which waited on this shard for a schema change to be committed here, "
                    "after another shard had committed it.")).set_skip_when_empty(),
    });
    if (this_shard_id() == 0) {
        _metrics.add_group("database", {
                sm::make_counter("schema_changed", _schema_change_count,
                        sm::description("The number of times the schema changed"))(basic_level),
        });
    }
}

database::~database() {
    _user_types->deactivate();
    local_schema_registry().clear();
}

void database::update_version(const table_schema_version& version) {
    if (_version.get() != version) {
        _schema_change_count++;
    }
    _version.set(version);
}

const table_schema_version& database::get_version() const {
    return _version.get();
}

static future<>
do_parse_schema_tables(sharded<service::storage_proxy>& proxy, const sstring cf_name, std::function<future<> (db::schema_tables::schema_result_value_type&)> func) {
    using namespace db::schema_tables;

    auto rs = co_await db::system_keyspace::query(proxy.local().get_db(), db::schema_tables::NAME, cf_name);
    auto names = std::set<sstring>();
    for (auto& r : rs->rows()) {
        auto keyspace_name = r.template get_nonnull<sstring>("keyspace_name");
        names.emplace(keyspace_name);
    }
    co_await coroutine::parallel_for_each(names, [&] (sstring name) mutable -> future<> {
        if (is_system_keyspace(name)) {
            co_return;
        }

        auto v = co_await read_schema_partition_for_keyspace(proxy, cf_name, name);
        try {
            co_await func(v);
        } catch (...) {
            dblog.error("Skipping: {}. Exception occurred when loading system table {}: {:t}", v.first, cf_name, std::current_exception());
        }
    });
}

future<> database::set_in_critical_disk_utilization_mode(sharded<database>& sharded_db, bool enabled) {
    return sharded_db.invoke_on_all([enabled] (replica::database& db) {
        dblog.debug("Asked to set critical disk utilization mode: {}", enabled);
        db._critical_disk_utilization_mode_count += enabled ? 1 : -1;
        if (!enabled && db._critical_disk_utilization_mode_count > 0) {
            dblog.debug("Database is still in critical disk utilization mode, requires {} more call(s) to disable it",
                        db._critical_disk_utilization_mode_count);
        }
        dblog.info("Set critical disk utilization mode: {}", db._critical_disk_utilization_mode_count > 0);
    });
}

bool database::is_in_critical_disk_utilization_mode() const {
    if (_critical_disk_utilization_mode_count) [[unlikely]] {
        return true;
    }

    return false;
}

future<> database::parse_system_tables(sharded<service::storage_proxy>& proxy, sharded<db::system_keyspace>& sys_ks, std::optional<service::storage_mode> storage_mode) {
    using namespace db::schema_tables;
    _boot_storage_mode = storage_mode;
    co_await do_parse_schema_tables(proxy, db::schema_tables::KEYSPACES, coroutine::lambda([&] (schema_result_value_type &v) -> future<> {
        auto scylla_specific_rs = co_await extract_scylla_specific_keyspace_info(proxy, v);
        auto ksm = co_await create_keyspace_metadata(v, scylla_specific_rs);
        auto token_metadata = get_shared_token_metadata().get();
        auto ks = co_await create_keyspace(ksm, proxy.local().get_erm_factory(), token_metadata, system_keyspace::no);
        insert_keyspace(std::move(ks));
        co_return;
    }));
    co_await do_parse_schema_tables(proxy, db::schema_tables::TYPES, coroutine::lambda([&] (schema_result_value_type &v) -> future<> {
        auto& ks = this->find_keyspace(v.first);
        auto&& user_types = co_await create_types_from_schema_partition(*ks.metadata(), v.second, "loading types at startup");
        for (auto&& type : user_types) {
            ks.add_user_type(type);
        }
        co_return;
    }));
    cql3::functions::change_batch batch;
    co_await do_parse_schema_tables(proxy, db::schema_tables::FUNCTIONS, coroutine::lambda([&] (schema_result_value_type& v) -> future<> {
        auto&& user_functions = co_await create_functions_from_schema_partition(*this, v.second);
        for (auto&& func : user_functions) {
            batch.add_function(func);
        }
        co_return;
    }));
    co_await do_parse_schema_tables(proxy, db::schema_tables::AGGREGATES, coroutine::lambda([&] (schema_result_value_type& v) -> future<> {
        auto v2 = co_await read_schema_partition_for_keyspace(proxy, db::schema_tables::SCYLLA_AGGREGATES, v.first);
        auto&& user_aggregates = create_aggregates_from_schema_partition(*this, v.second, v2.second, batch);
        for (auto&& agg : user_aggregates) {
            batch.add_function(agg);
        }
        co_return;
    }));
    batch.commit();
    co_await do_parse_schema_tables(proxy, db::schema_tables::TABLES, coroutine::lambda([&] (schema_result_value_type &v) -> future<> {
        std::map<sstring, schema_ptr> tables = co_await create_tables_from_tables_partition(proxy, v.second);
        co_await coroutine::parallel_for_each(tables, [&] (auto& t) -> future<> {
            co_await this->add_column_family_and_make_directory(t.second, replica::database::is_new_cf::no, storage_mode);
            auto s = t.second;
            // Recreate missing column mapping entries in case
            // we failed to persist them for some reason after a schema change
            bool cm_exists = co_await db::schema_tables::column_mapping_exists(sys_ks.local(), s->id(), s->version());
            if (cm_exists) {
                co_return;
            }
            co_return co_await db::schema_tables::store_column_mapping(proxy, s, false);
        });
    }));
    co_await do_parse_schema_tables(proxy, db::schema_tables::VIEWS, coroutine::lambda([&] (schema_result_value_type &v) -> future<> {
        std::vector<view_ptr> views = co_await create_views_from_schema_partition(proxy, v.second);
        co_await coroutine::parallel_for_each(views, [&] (auto&& v) -> future<> {
            check_no_legacy_secondary_index_mv_schema(*this, v, nullptr);
            co_await this->add_column_family_and_make_directory(v, replica::database::is_new_cf::no, storage_mode);
        });
    }));
}

static auto add_fragmented_listeners(const gms::feature& f, db::commitlog& cl) {
    return f.when_enabled([&cl]() mutable {
        auto cfg = cl.active_config();
        if (!std::exchange(cfg.allow_fragmented_entries, true)) {
            cl.update_configuration(cfg);
        }
    });
}

future<>
database::init_commitlog() {
    if (_commitlog) {
        return make_ready_future<>();
    }

    auto config = db::commitlog::config::from_db_config(_cfg, _dbcfg.commitlog_scheduling_group, _dbcfg.available_memory);
    // todo: it would be much cleaner to allow the test to set the appropriate value:
    // utils::get_local_injector().resolve("decrease_commitlog_base_segment_id")
    if (utils::get_local_injector().enter("decrease_commitlog_base_segment_id")) {
        config.base_segment_id = 0;
    }
    if (features().fragmented_commitlog_entries) {
        config.allow_fragmented_entries = true;
    }
    // TODO: When removing the experimental flag, this must be replaced by a
    // proper cluster feature gate so that the variant format is only used once
    // all nodes in the cluster have been upgraded. Otherwise rolling back to
    // an older version would leave unreadable commitlog segments on disk.
    if (_cfg.check_experimental(db::experimental_features_t::feature::STRONGLY_CONSISTENT_TABLES)) {
        config.descriptor_tag = detail::variant_format_tag;
    }
    return db::commitlog::create_commitlog(config).then([this](db::commitlog&& log) {
        _commitlog = std::make_unique<db::commitlog>(std::move(log));

        auto reg = add_fragmented_listeners(features().fragmented_commitlog_entries, *_commitlog);

        _commitlog->add_flush_handler([this, reg = std::move(reg)](db::cf_id_type id, db::replay_position pos) {
            // A dropped table needs no flush: its memtables are cleared when it is stopped,
            // which releases the segments they hold.
            if (!_tables_metadata.contains(id)) {
                return;
            }
            // Initiate a background flush. Waited upon in `stop()`.
            (void)_tables_metadata.get_table(id).flush_memtables(pos);
        }).release(); // we have longer life time than CL. Ignore reg anchor

        _cfg.commitlog_max_data_lifetime_in_seconds.observe([this](uint32_t max_time) {
            _commitlog->update_max_data_lifetime(max_time == 0 ? std::nullopt : std::make_optional(uint64_t(max_time)));
        });
    });
}

namespace {

// The table catalog of a node: the logstor tables of the database.
class database_logstor_catalog final : public logstor::table_catalog {
    database& _db;

    lw_shared_ptr<table> logstor_table(table_id id) const {
        auto t = _db.get_tables_metadata().get_table_if_exists(id);
        return t && t->uses_logstor() ? t : nullptr;
    }
public:
    explicit database_logstor_catalog(database& db) noexcept : _db(db) {}

    logstor::primary_index* index(table_id id) override {
        auto t = logstor_table(id);
        return t ? &t->logstor_index() : nullptr;
    }

    target find(table_id id, dht::token token) override {
        auto t = logstor_table(id);
        return t ? target{&t->logstor_index(), t->maybe_get_logstor_group(token)} : target{};
    }

    target find(table_id id, dht::token first, dht::token last) override {
        auto t = logstor_table(id);
        return t ? target{&t->logstor_index(), t->maybe_get_logstor_group(first, last)} : target{};
    }

    logstor::write_target find_for_write(table_id id, dht::token token) override {
        auto t = logstor_table(id);
        return t ? t->logstor_write_target(token) : logstor::write_target{};
    }

    sstring table_name(table_id id) override {
        auto t = _db.get_tables_metadata().get_table_if_exists(id);
        return t ? seastar::format("{}.{}", t->schema()->ks_name(), t->schema()->cf_name()) : seastar::format("{}", id);
    }
};

} // anonymous namespace

future<>
database::init_logstor() {
    dblog.info("Initializing logstor");

    auto cfg = logstor::logstor_config{
        .segment_manager_cfg = {
            .base_dir = std::filesystem::path(_cfg.logstor_directory()),
            .file_size = _cfg.logstor_file_size_in_mb() * 1024ull * 1024ull,
            .disk_size = _cfg.logstor_disk_size_in_mb() * 1024ull * 1024ull,
            .format_on_startup = _cfg.logstor_format_on_startup(),
            .sparse_files = _cfg.logstor_sparse_files(),
            .compaction_space_floor = _cfg.logstor_compaction_space_floor,
            .compaction_utilization_threshold = _cfg.logstor_compaction_utilization_threshold,
            .compaction_min_utilization_threshold = _cfg.logstor_compaction_min_utilization_threshold,
            .compaction_sg = _dbcfg.logstor_compaction_scheduling_group,
            .compaction_static_shares = _cfg.compaction_static_shares,
            .compaction_max_shares = _cfg.logstor_compaction_max_shares,
            .separator_sg = _dbcfg.memtable_scheduling_group,
            .split_compaction_sg = _dbcfg.maintenance_scheduling_group,
            .max_record_stream_sinks = _cfg.tablet_streaming_write_concurrency_per_shard,
        },
        .flush_sg = _dbcfg.commitlog_scheduling_group,
        .critical_disk_utilization_level = utils::updateable_value<double>(_logstor_cluster_options->critical_disk_utilization_level),
        .available_memory = _dbcfg.available_memory,
        .critical_memory_utilization_level = utils::updateable_value<double>(_logstor_cluster_options->critical_memory_utilization_level),
    };
    _logstor_catalog = std::make_unique<database_logstor_catalog>(*this);
    _logstor = std::make_unique<logstor::logstor>(std::move(cfg), _row_cache_tracker, *_logstor_catalog);

    dblog.info("logstor initialized");
    co_return;
}

future<>
database::recover_logstor() {
    if (!_logstor) {
        co_return;
    }

    co_await _logstor->do_recovery();
    update_logstor_memory_usage();

    co_await _logstor->start();

    _dirty_memory_threshold_controller.arm_periodic(std::chrono::seconds(5));
}

future<> database::modify_keyspace_on_all_shards(sharded<database>& sharded_db, std::function<future<>(replica::database&)> func) {
    // Run func first on shard 0
    // to allow "seeding" of the effective_replication_map
    // with a new e_r_m instance.
    SCYLLA_ASSERT(this_shard_id() == 0);
    co_await func(sharded_db.local());
    co_await sharded_db.invoke_on_others([&] (replica::database& db) {
        return func(db);
    });
}

future<keyspace_change> database::prepare_update_keyspace(const keyspace& ks, lw_shared_ptr<keyspace_metadata> metadata, const locator::token_metadata_ptr& token_metadata) const {
    auto strategy = keyspace::create_replication_strategy(metadata, get_token_metadata().get_topology());
    locator::static_effective_replication_map_ptr erm = nullptr;
    if (!strategy->is_per_table()) {
        erm = co_await ks.create_static_effective_replication_map(strategy, token_metadata);
    }
    co_return keyspace_change{
        .metadata = metadata,
        .strategy = std::move(strategy),
        .erm = std::move(erm),
    };
}

void database::update_keyspace(std::unique_ptr<keyspace_change> change) {
    auto& ks = find_keyspace(change->metadata->name());
    bool old_durable_writes = ks.metadata()->durable_writes();
    bool new_durable_writes = change->metadata->durable_writes();
    if (old_durable_writes != new_durable_writes) {
        for (auto& [cf_name, cf_schema] : change->metadata->cf_meta_data()) {
            auto& cf = find_column_family(cf_schema);
            cf.set_durable_writes(new_durable_writes);
        }
    }
    ks.apply(*change);
}

future<database::keyspace_change_per_shard> database::prepare_update_keyspace_on_all_shards(sharded<database>& sharded_db, const keyspace_metadata& ksm, const locator::pending_token_metadata& pending_token_metadata) {
    keyspace_change_per_shard changes(this_smp_shard_count());
    co_await modify_keyspace_on_all_shards(sharded_db, [&] (replica::database& db) -> future<> {
        auto& ks = db.find_keyspace(ksm.name());
        auto new_ksm = ::make_lw_shared<keyspace_metadata>(ksm.name(), ksm.strategy_name(), ksm.strategy_options(), ksm.initial_tablets(), ksm.consistency_option(), ksm.durable_writes(),
                ks.metadata()->cf_meta_data() | std::views::values | std::ranges::to<std::vector>(), ks.metadata()->user_types(), ksm.get_storage_options(), ksm.next_strategy_options_opt(), ksm.config_options(), ksm.preferred_rack());

        auto change = co_await db.prepare_update_keyspace(ks, new_ksm, pending_token_metadata.local());
        changes[this_shard_id()] = make_foreign(std::make_unique<keyspace_change>(std::move(change)));
        co_return;
    });
    co_return changes;
}

void database::drop_keyspace(const sstring& name) {
    _keyspaces.erase(name);
}

static bool is_system_table(std::string_view ks_name) {
    return ks_name == db::system_keyspace::NAME ||
        ks_name == db::system_distributed_keyspace::NAME;
}

static bool is_system_table(const schema& s) {
    return is_system_table(s.ks_name());
}

void database::plug_cluster_config_manager(const db::cluster_config_manager& ccm) noexcept {
    _user_sstables_manager->plug_cluster_config_manager(ccm);
    _system_sstables_manager->plug_cluster_config_manager(ccm);
}

void database::unplug_cluster_config_manager() noexcept {
    _user_sstables_manager->unplug_cluster_config_manager();
    _system_sstables_manager->unplug_cluster_config_manager();
}

sstables::sstables_manager& database::get_sstables_manager(const schema& s) const {
    return get_sstables_manager(s.ks_name());
}

sstables::sstables_manager& database::get_sstables_manager(std::string_view ks_name) const {
    return get_sstables_manager(system_keyspace(is_system_table(ks_name)));
}

void database::init_schema_commitlog() {
    SCYLLA_ASSERT(this_shard_id() == 0);

    db::commitlog::config c;
    c.sched_group = _dbcfg.schema_commitlog_scheduling_group;
    c.commit_log_location = _cfg.schema_commitlog_directory();
    c.fname_prefix = db::schema_tables::COMMITLOG_FILENAME_PREFIX;
    c.metrics_category_name = "schema-commitlog";
    c.commitlog_total_space_in_mb = 2 * _cfg.schema_commitlog_segment_size_in_mb();
    c.commitlog_segment_size_in_mb = _cfg.schema_commitlog_segment_size_in_mb();
    c.mode = db::commitlog::sync_mode::BATCH;
    c.extensions = &_cfg.extensions();
    c.use_o_dsync = _cfg.commitlog_use_o_dsync();
    c.allow_going_over_size_limit = true; // for lower latency
    c.wait_for_replay_cleanup = true;
    if (features().fragmented_commitlog_entries) {
        c.allow_fragmented_entries = true;
    }

    _schema_commitlog = std::make_unique<db::commitlog>(db::commitlog::create_commitlog(c).get());

    auto reg = add_fragmented_listeners(features().fragmented_commitlog_entries, *_schema_commitlog);

    _schema_commitlog->add_flush_handler([this, reg = std::move(reg)] (db::cf_id_type id, db::replay_position pos) {
        // A dropped table needs no flush: its memtables are cleared when it is stopped,
        // which releases the segments they hold.
        if (!_tables_metadata.contains(id)) {
            return;
        }
        // Initiate a background flush. Waited upon in `stop()`.
        (void)_tables_metadata.get_table(id).flush_memtables(pos);
    }).release();
}

std::optional<table_id> database::get_base_table_for_tablet_colocation(const schema& s, const std::unordered_map<table_id, schema_ptr>& new_cfms) {
    auto find_schema_from_db_or_new = [this, &new_cfms] (table_id table_id) -> schema_ptr {
        auto it = new_cfms.find(table_id);
        if (it != new_cfms.end()) {
            return it->second;
        }
        return find_schema(table_id);
    };

    auto table_id_by_name = [this, &new_cfms, &s] (std::string_view cf_name) {
        const auto it = std::ranges::find_if(new_cfms, [&s, cf_name] (const auto& p) {
            return p.second->ks_name() == s.ks_name() && p.second->cf_name() == cf_name;
        });
        return it == new_cfms.end() ? find_uuid(s.ks_name(), cf_name) : it->second->id();
    };

    // Co-locate a view table with its base table when it has exactly the same partition key - the same columns
    // in the same order. In this case the tokens of corresponding partitions are equal and we can benefit from
    // locality of view updates.
    bool is_colocated_view = std::invoke([&] {
        if (!s.is_view()) {
            return false;
        }

        auto base_schema_ptr = find_schema_from_db_or_new(s.view_info()->base_id());

        if (s.partition_key_size() != base_schema_ptr->partition_key_size()) {
            return false;
        }

        auto&& view_pk = s.partition_key_columns();
        auto&& base_pk = base_schema_ptr->partition_key_columns();
        for (const auto& [a,b] : std::views::zip(view_pk, base_pk)) {
            if (a.name() != b.name()) {
                return false;
            }
        }
        return true;
    });

    if (is_colocated_view) {
        return s.view_info()->base_id();
    }

    if (const auto t = service::paxos::paxos_store::try_get_base_table(s.cf_name())) {
        return table_id_by_name(*t);
    }

    if (cdc::is_log_schema(s)) {
        return table_id_by_name(cdc::base_name(s.cf_name()));
    }

    return std::nullopt;
}

future<> database::create_local_system_table(
        schema_ptr table, bool write_in_user_memory, locator::effective_replication_map_factory& erm_factory, bool with_storage) {
    auto ks_name = table->ks_name();
    if (!has_keyspace(ks_name)) {
        bool durable = _cfg.data_file_directories().size() > 0;
        auto ksm = make_lw_shared<keyspace_metadata>(ks_name,
                "org.apache.cassandra.locator.LocalStrategy",
                locator::replication_strategy_config_options{},
                std::nullopt,
                std::nullopt,
                durable
                );
        auto token_metadata = get_shared_token_metadata().get();
        auto ks = co_await create_keyspace(ksm, erm_factory, token_metadata, replica::database::system_keyspace::yes);
        insert_keyspace(std::move(ks));
    }
    auto& ks = find_keyspace(ks_name);
    auto cfg = ks.make_column_family_config(*table, *this);
    if (write_in_user_memory) {
        cfg.dirty_memory_manager = &_dirty_memory_manager;
    } else {
        cfg.memtable_scheduling_group = default_scheduling_group();
        cfg.memtable_to_cache_scheduling_group = default_scheduling_group();
    }
    // A table without storage keeps the storage options of its keyspace,
    // which name no directory. So snapshots skip it.
    auto storage_handle = with_storage
            ? co_await open_table_storage(*table, ks.metadata()->get_storage_options())
            : get_sstables_manager(*table).attach_table_storage(*table, ks.metadata()->get_storage_options_ptr());
    auto lock = co_await get_tables_metadata().hold_write_lock();
    std::exception_ptr ex;
    try {
        add_column_family(ks, table, std::move(cfg), std::move(storage_handle), replica::database::is_new_cf::no);
    } catch (...) {
        ex = std::current_exception();
    }
    // cleanup
    if (ex && column_family_exists(table->id())) {
        auto& cf = find_column_family(table);
        co_await cf.stop();
    }
    if (ex) {
        co_await coroutine::return_exception_ptr(std::move(ex));
    }
}

db::commitlog* database::commitlog_for(const schema_ptr& schema) {
    return schema->static_props().use_schema_commitlog
        ? _schema_commitlog.get()
        : _commitlog.get();
}

void database::add_column_family(keyspace& ks, schema_ptr schema, column_family::config cfg, sstables::table_storage_handle_ptr storage_handle, is_new_cf is_new, locator::token_metadata_ptr not_commited_new_metadata, std::optional<service::storage_mode> storage_mode) {
    schema = local_schema_registry().learn(schema);
    auto&& rs = ks.get_replication_strategy();
    locator::effective_replication_map_ptr erm;
    if (auto pt_rs = rs.maybe_as_per_table()) {
        auto metadata_ptr = not_commited_new_metadata;
        if (!metadata_ptr) {
            // use the current one
            metadata_ptr = _shared_token_metadata.get();
        }
        erm = pt_rs->make_replication_map(schema->id(), metadata_ptr);
    } else {
        auto metadata_ptr = not_commited_new_metadata ? not_commited_new_metadata : _shared_token_metadata.get();
        auto table_is_migrating = metadata_ptr->tablets().has_tablet_map(schema->id());
        if (table_is_migrating && storage_mode.has_value() && storage_mode.value() == service::storage_mode::tablets) {
            // Table under vnode-to-tablet migration: the keyspace uses vnode-based
            // replication but this table already has a tablet map persisted in group0.
            // Build a tablet-aware RS with the same replication options so the table
            // gets a tablet ERM (and thus a tablet_storage_group_manager).
            locator::replication_strategy_params params(rs.get_config_options(), 0, std::nullopt);
            auto tablet_rs = locator::abstract_replication_strategy::create_replication_strategy(
                    ks.metadata()->strategy_name(), params, metadata_ptr->get_topology());
            auto pt_rs = tablet_rs->maybe_as_per_table();
            erm = pt_rs->make_replication_map(schema->id(), metadata_ptr);
        } else {
            erm = ks.get_static_effective_replication_map();
        }
    }

    if (schema->logstor_enabled() && !_logstor) {
        throw std::runtime_error(fmt::format("The table {}.{} is using logstor storage but logstor is not initialized", schema->ks_name(), schema->cf_name()));
    }

    // avoid self-reporting
    auto& sst_manager = get_sstables_manager(*schema);
    auto cf = make_lw_shared<column_family>(schema, std::move(cfg), std::move(storage_handle), _compaction_manager,
            schema->logstor_enabled() ? _logstor.get() : nullptr, sst_manager, *_cl_stats, _row_cache_tracker, erm, &ks);
    cf->set_durable_writes(ks.metadata()->durable_writes());

    if (is_new) {
        cf->mark_ready_for_writes(commitlog_for(schema));
        cf->set_truncation_time(db_clock::time_point::min());
    }

    auto uuid = schema->id();
    if (_tables_metadata.contains(uuid)) {
        throw std::invalid_argument("UUID " + uuid.to_sstring() + " already mapped");
    }
    auto kscf = std::make_pair(schema->ks_name(), schema->cf_name());
    if (_tables_metadata.contains(kscf)) {
        throw std::invalid_argument("Column family " + schema->cf_name() + " exists");
    }
    cf->start();
    _tables_metadata.add_table(*this, ks, *cf, schema);
    // Table must be added before entry is marked synced.
    schema->registry_entry()->mark_synced();
}

future<sstables::table_storage_handle_ptr> database::open_table_storage(const schema& s, const data_dictionary::storage_options& keyspace_so) {
    return get_sstables_manager(s).open_table_storage(s, keyspace_so);
}

future<> database::add_column_family_and_make_directory(schema_ptr schema, is_new_cf is_new, std::optional<service::storage_mode> storage_mode) {
    auto storage_handle = co_await open_table_storage(*schema, find_keyspace(schema->ks_name()).metadata()->get_storage_options());
    auto lock = co_await get_tables_metadata().hold_write_lock();
    auto& ks = find_keyspace(schema->ks_name());
    std::exception_ptr ex;
    try {
        add_column_family(ks, schema, ks.make_column_family_config(*schema, *this), std::move(storage_handle), is_new, nullptr, storage_mode);
    } catch (...) {
        ex = std::current_exception();
    }
    // cleanup
    if (ex && column_family_exists(schema->id())) {
        auto& cf = find_column_family(schema);
        co_await cf.stop();
    }
    if (ex) {
        co_await coroutine::return_exception_ptr(std::move(ex));
    }
    find_column_family(schema).get_index_manager().reload();
}

bool database::update_column_family(schema_ptr new_schema) {
    column_family& cfm = find_column_family(new_schema->id());
    bool columns_changed = !cfm.schema()->equal_columns(*new_schema);
    auto s = local_schema_registry().learn(new_schema);
    s->registry_entry()->mark_synced();
    cfm.set_schema(s);
    find_keyspace(s->ks_name()).metadata()->add_or_update_column_family(s);
    if (s->is_view()) {
        // We already tested that the base table exists
        find_column_family(s->view_info()->base_id()).add_or_update_view(view_ptr(s));
    }
    cfm.get_index_manager().reload();
    return columns_changed;
}

void database::remove(table& cf) noexcept {
    cf.deregister_metrics();
    _tables_metadata.remove_table(*this, cf);
    cf.detach_from_keyspace();
}

global_table_ptr::global_table_ptr() {
    _p.resize(this_smp_shard_count());
    _views.resize(this_smp_shard_count());
    _base.resize(this_smp_shard_count());
}

void global_table_ptr::assign(database& db, table_id uuid) {
    auto& t = db.find_column_family(uuid);

    std::vector<lw_shared_ptr<replica::table>> views;
    views.reserve(t.views().size());
    for (const auto& v : t.views()) {
        views.push_back(db.find_column_family(v).shared_from_this());
    }

    if (t.schema()->is_view()) {
        auto& base = db.find_column_family(t.schema()->view_info()->base_id());
        _base[this_shard_id()] = make_foreign(base.shared_from_this());
    }

    _p[this_shard_id()] = make_foreign(t.shared_from_this());
    _views[this_shard_id()] = make_foreign(
            std::make_unique<std::vector<lw_shared_ptr<table>>>(std::move(views)));
}

table* global_table_ptr::operator->() const noexcept { return &*_p[this_shard_id()]; }
table& global_table_ptr::operator*() const noexcept { return *_p[this_shard_id()]; }

void global_table_ptr::clear_views() noexcept {
    _views[this_shard_id()]->clear();
}

std::vector<lw_shared_ptr<table>>& global_table_ptr::views() const noexcept {
    return *_views[this_shard_id()];
}

 table& global_table_ptr::base() const noexcept {
    return *_base[this_shard_id()];
 }

void tables_metadata_lock_on_all_shards::assign_lock(seastar::rwlock::holder&& h) {
    _holders[this_shard_id()] = make_foreign(std::make_unique<seastar::rwlock::holder>(std::move(h)));
}

future<global_table_ptr> get_table_on_all_shards(sharded<database>& sharded_db, sstring ks_name, sstring cf_name) {
    auto uuid = sharded_db.local().find_uuid(ks_name, cf_name);
    return get_table_on_all_shards(sharded_db, std::move(uuid));
}

future<global_table_ptr> get_table_on_all_shards(sharded<database>& sharded_db, table_id uuid) {
    global_table_ptr table_shards;
    co_await sharded_db.invoke_on_all([&] (auto& db) {
        try {
            table_shards.assign(db, uuid);
        } catch (const no_such_column_family& err) {
            on_internal_error(dblog, err.what());
        }
    });
    co_return table_shards;
}

future<tables_metadata_lock_on_all_shards> database::lock_tables_metadata(sharded<database>& sharded_db) {
    tables_metadata_lock_on_all_shards locks;
    // Acquire write lock on shard 0 first, and then on the remaining shards.
    //
    // Parallel acquisition on all shards could deadlock when two
    // fibers call lock_tables_metadata() concurrently: parallel_for_each
    // sends SMP messages to all shards even when the local shard's lock
    // attempt blocks.  If task reordering (SEASTAR_SHUFFLE_TASK_QUEUE in
    // debug/sanitize builds) causes fiber A to win on shard X while
    // fiber B wins on shard Y, neither can make progress — classic
    // cross-shard lock-ordering deadlock.
    //
    // Acquiring the write lock on shard 0 first, and then on the remaining
    // shards, eliminates this: whichever fiber acquires shard 0 first is
    // guaranteed to acquire locks on all other shards before the other fiber
    // can acquire the lock on shard 0.
    co_await sharded_db.invoke_on(0, [&locks, &sharded_db] (auto& db) -> future<> {
        locks.assign_lock(co_await db.get_tables_metadata().hold_write_lock());
        co_await sharded_db.invoke_on_others([&locks] (auto& db) -> future<> {
            locks.assign_lock(co_await db.get_tables_metadata().hold_write_lock());
        });
    });

    co_return locks;
}

future<global_table_ptr> database::prepare_drop_table_on_all_shards(sharded<database>& sharded_db, table_id uuid) {
    co_return co_await get_table_on_all_shards(sharded_db, uuid);;
}

void database::drop_table(sharded<database>& sharded_db,
        sstring ks_name, sstring cf_name, bool with_snapshot, global_table_ptr& table_shards) {
    auto auto_snapshot = sharded_db.local().get_config().auto_snapshot();
    dblog.info("Dropping {}.{} {}snapshot", ks_name, cf_name, with_snapshot && auto_snapshot ? "with auto-" : "without ");
    auto& cf = *table_shards;
    sharded_db.local().remove(cf);
    table_shards.clear_views();
    cf.clear_views();
}

future<> database::cleanup_drop_table_on_all_shards(sharded<database>& sharded_db, sharded<db::system_keyspace>& sys_ks,
        bool with_snapshot, global_table_ptr& table_shards) {
    auto id = table_shards->schema()->id();
    // The table is removed from the metadata, but still running. Lets a test
    // act on it in this state.
    co_await utils::get_local_injector().inject("cleanup_drop_table_wait", utils::wait_for_message(60s));
    // The table has to be stopped, whatever fails below: destroying a table which
    // was not stopped aborts the node.
    auto f = co_await coroutine::as_future(sharded_db.invoke_on_all([&] (database& db) -> future<> {
        auto& cf = *table_shards;
        auto uuid = cf.schema()->id();
        co_await utils::get_local_injector().inject("cleanup_drop_table_fail_early",
                [] { return std::make_exception_ptr(std::runtime_error("injected failure in cleanup_drop_table_on_all_shards")); });
        co_await cf.await_pending_ops();
        co_await db.foreach_reader_concurrency_semaphore([uuid] (reader_concurrency_semaphore& sem) -> future<> {
            co_await sem.evict_inactive_reads_for_table(uuid);
        });
    }));
    // Use a time point in the far future (9999-12-31T00:00:00+0000)
    // to ensure all sstables are truncated,
    // but be careful to stays within the client's datetime limits.
    constexpr db_clock::time_point truncated_at(std::chrono::seconds(253402214400));
    std::optional<sstring> snapshot_name_opt;
    if (with_snapshot) {
        snapshot_name_opt = format("pre-drop-{}", db_clock::now().time_since_epoch().count());
    }
    // Do not persist a truncation record for the dropped table, since the table does
    // not exist when the commitlog is replayed after a restart, and the replayer ignores
    // mutations of tables that do not exist:
    // - A schema drop is committed to the schema tables, which are on the schema
    //   commitlog that is synced on every write, before the table is cleaned up.
    // - legacy_drop_table_on_all_shards() is not backed by a schema change. It drops the
    //   obsolete system.large_* tables on boot, which are recreated and dropped again
    //   on every boot, before the commitlog is replayed.
    const bool persist_truncation_record = false;
    if (!f.failed()) {
        f = co_await coroutine::as_future(truncate_table_on_all_shards(sharded_db, sys_ks, table_shards, truncated_at, with_snapshot, std::move(snapshot_name_opt),
                persist_truncation_record));
    }
    // Discard what is left in the memtables only if the truncate, which takes the
    // pre-drop snapshot, succeeded. Otherwise flush it: the directory of the table is
    // left on disk then, and with it the data.
    co_await stop_dropped_table_on_all_shards(sharded_db, table_shards, !f.failed());
    co_await std::move(f);
    co_await sharded_db.invoke_on_all([&] (database& db) {
        if (table_shards->uses_logstor()) {
            db._logstor->drop_table_state(id);
        }
    });
    utils::get_local_injector().inject("cleanup_drop_table_fail", [] {
        throw std::runtime_error("cleanup_drop_table_fail injection");
    });
    co_await sys_ks.local().remove_truncation_records(id);
    // If a step above fails, the directories of the table are not marked as
    // dropped, so nothing removes them when their last user releases them.
    // A later clear_snapshot() can remove them.
    //
    // Truncate deletes the sstables of the table, but the files of each are
    // removed only when the last reference to it is dropped. References can
    // be held outside of the table, for an unbounded time. So the sstables
    // manager removes the directories of the table only once they have no
    // user on any shard: here if they have none, otherwise when the last user
    // releases them.
    co_await sharded_db.local().get_sstables_manager(*table_shards->schema()).drop_table_directories(id, table_shards->get_storage_options());
}

future<> database::stop_dropped_table_on_all_shards(sharded<database>& sharded_db, global_table_ptr& table_shards, bool discard_memtables) noexcept {
    auto f = co_await coroutine::as_future(sharded_db.invoke_on_all([&, discard_memtables] (database& db) -> future<> {
        const auto& s = *table_shards->schema();
        auto id = s.id();
        // The table is no longer in the tables metadata, so no new read can start.
        // Wait for the running ones: they may still save their querier.
        co_await table_shards->await_pending_reads();
        // Stop the table even if this fails: destroying a table which was not stopped aborts
        // the node. Building the std::function can throw, so futurize_invoke() it.
        auto evict_f = co_await coroutine::as_future(futurize_invoke([&db, id] {
            return db.foreach_reader_concurrency_semaphore([id] (reader_concurrency_semaphore& sem) {
                return sem.evict_inactive_reads_for_table(id);
            });
        }));
        if (evict_f.failed()) {
            dblog.error("Failed to evict the inactive reads of dropped table {}.{} (id: {}) before stopping it: {}",
                    s.ks_name(), s.cf_name(), id, evict_f.get_exception());
        }
        if (discard_memtables) {
            table_shards->mark_dropped();
        }
        // table::stop() fails only if it could not flush or clear the memtables, and the
        // table is stopped even then. Log it here, so the stop on the other shards goes on.
        auto stop_f = co_await coroutine::as_future(table_shards->stop());
        if (stop_f.failed()) {
            dblog.error("Failed to {} the memtables of dropped table {}.{} (id: {}) while stopping it: {}",
                    discard_memtables ? "clear" : "flush", s.ks_name(), s.cf_name(), id, stop_f.get_exception());
        }
    }));
    // Only an allocation failure can get here.
    if (f.failed()) {
        const auto& s = *table_shards->schema();
        dblog.error("Failed to stop dropped table {}.{} (id: {}): {}", s.ks_name(), s.cf_name(), s.id(), f.get_exception());
    }
}

future<> database::await_table_directories_unused(std::string_view ks_name, table_id id) {
    return get_sstables_manager(ks_name).await_table_directories_unused(id);
}

future<> database::legacy_drop_table_on_all_shards(sharded<database>& sharded_db, sharded<db::system_keyspace>& sys_ks,
        sstring ks_name, sstring cf_name, bool with_snapshot) {
    auto locks = co_await lock_tables_metadata(sharded_db);
    auto uuid = sharded_db.local().find_uuid(ks_name, cf_name);
    auto table_shards = co_await prepare_drop_table_on_all_shards(sharded_db, uuid);
    co_await sharded_db.invoke_on_all([&] (database& db) {
        return db.drop_table(sharded_db, ks_name, cf_name, with_snapshot, table_shards);
    });
    co_await cleanup_drop_table_on_all_shards(sharded_db, sys_ks, with_snapshot, table_shards);
}

table_id database::find_uuid(std::string_view ks, std::string_view cf) const {
    auto id = _tables_metadata.get_table_id_if_exists(std::make_pair(ks, cf));
    if (!id) {
        throw no_such_column_family(ks, cf);
    }
    return id;
}

table_id database::find_uuid(const schema_ptr& schema) const {
    return find_uuid(schema->ks_name(), schema->cf_name());
}

keyspace& database::find_keyspace(std::string_view name) {
    try {
        return *_keyspaces.at(name);
    } catch (std::out_of_range&) {
        throw no_such_keyspace(name);
    }
}

const keyspace& database::find_keyspace(std::string_view name) const {
    try {
        return *_keyspaces.at(name);
    } catch (std::out_of_range&) {
        throw no_such_keyspace(name);
    }
}

bool database::has_keyspace(std::string_view name) const {
    return _keyspaces.contains(name);
}

std::vector<sstring>  database::get_non_system_keyspaces() const {
    std::vector<sstring> res;
    for (auto const &i : _keyspaces) {
        if (!is_system_keyspace(i.first)) {
            res.push_back(i.first);
        }
    }
    return res;
}

std::vector<sstring> database::get_user_keyspaces() const {
    std::vector<sstring> res;
    for (auto const& i : _keyspaces) {
        if (!is_internal_keyspace(i.first)) {
            res.push_back(i.first);
        }
    }
    return res;
}

// is_internal_keyspace() misses two keyspaces Scylla also creates itself:
// "audit", which the table-based audit backend creates on demand, and
// "system_distributed_everywhere", present only on an upgraded cluster.
static bool is_always_local_keyspace(std::string_view name, bool audit_table_configured) {
    return is_internal_keyspace(name) || (audit_table_configured && name == "audit") || name == "system_distributed_everywhere";
}

database::user_storage_kind database::get_user_storage_kind() const {
    bool local = false;
    bool object_storage = false;
    // the "audit" keyspace exists only while the table sink is configured;
    // otherwise the name is free for a user to take
    const bool audit_table_configured = audit::table_sink_configured(_cfg);
    for (auto const& i : _keyspaces) {
        if (i.second->metadata()->get_storage_options().is_object_storage_type()) {
            // Nothing but a user request ever asks for object storage, so there
            // is no internal keyspace to filter out here.
            object_storage = true;
        } else if (!is_always_local_keyspace(i.first, audit_table_configured)) {
            local = true;
        }
    }
    if (local && object_storage) {
        return user_storage_kind::mixed;
    }
    if (object_storage) {
        return user_storage_kind::object_storage;
    }
    if (local) {
        return user_storage_kind::local;
    }
    return user_storage_kind::none;
}

std::vector<sstring> database::get_all_keyspaces() const {
    std::vector<sstring> res;
    res.reserve(_keyspaces.size());
    for (auto const& i : _keyspaces) {
        res.push_back(i.first);
    }
    return res;
}

std::vector<sstring> database::get_non_local_strategy_keyspaces() const {
    std::vector<sstring> res;
    res.reserve(_keyspaces.size());
    for (auto const& i : _keyspaces) {
        if (!i.second->get_replication_strategy().is_local()) {
            res.push_back(i.first);
        }
    }
    return res;
}

std::vector<sstring> database::get_non_local_vnode_based_strategy_keyspaces() const {
    std::vector<sstring> res;
    res.reserve(_keyspaces.size());
    for (auto const& [name, ks] : _keyspaces) {
        auto&& rs = ks->get_replication_strategy();
        if (!rs.is_local() && rs.is_vnode_based()) {
            res.push_back(name);
        }
    }
    return res;
}

std::unordered_map<sstring, locator::static_effective_replication_map_ptr> database::get_non_local_strategy_keyspaces_erms() const {
    std::unordered_map<sstring, locator::static_effective_replication_map_ptr> res;
    res.reserve(_keyspaces.size());
    for (auto const& [name, ks] : _keyspaces) {
        auto&& rs = ks->get_replication_strategy();
        if (!rs.is_local() && !rs.is_per_table()) {
            res.emplace(name, ks->get_static_effective_replication_map());
        }
    }
    return res;
}

std::vector<sstring> database::get_tablets_keyspaces() const {
    std::vector<sstring> res;
    res.reserve(_keyspaces.size());
    for (auto const& [name, ks] : _keyspaces) {
        auto&& rs = ks->get_replication_strategy();
        if (rs.is_per_table()) {
            res.emplace_back(name);
        }
    }
    return res;
}

std::vector<lw_shared_ptr<column_family>> database::get_non_system_column_families() const {
    return get_tables_metadata().filter([] (auto uuid_and_cf) {
            return !is_system_keyspace(uuid_and_cf.second->schema()->ks_name());
        }) | std::views::values | std::ranges::to<std::vector>();
}

column_family& database::find_column_family(std::string_view ks_name, std::string_view cf_name) {
    auto uuid = find_uuid(ks_name, cf_name);
    try {
        return find_column_family(uuid);
    } catch (no_such_column_family&) {
        on_internal_error(dblog, fmt::format("find_column_family {}.{}: UUID={} not found", ks_name, cf_name, uuid));
    }
}

const column_family& database::find_column_family(std::string_view ks_name, std::string_view cf_name) const {
    auto uuid = find_uuid(ks_name, cf_name);
    try {
        return find_column_family(uuid);
    } catch (no_such_column_family&) {
        on_internal_error(dblog, fmt::format("find_column_family {}.{}: UUID={} not found", ks_name, cf_name, uuid));
    }
}

column_family& database::find_column_family(const table_id& uuid) {
    try {
        return _tables_metadata.get_table(uuid);
    } catch (...) {
        throw no_such_column_family(uuid);
    }
}

const column_family& database::find_column_family(const table_id& uuid) const {
    try {
        return _tables_metadata.get_table(uuid);
    } catch (...) {
        throw no_such_column_family(uuid);
    }
}

bool database::column_family_exists(const table_id& uuid) const {
    return _tables_metadata.contains(uuid);
}

locator::replication_strategy_ptr
keyspace::create_replication_strategy(lw_shared_ptr<keyspace_metadata> metadata, const locator::topology& topology) {
    using namespace locator;
    replication_strategy_params params(metadata->strategy_options(), metadata->initial_tablets(), metadata->consistency_option());
    rslogger.debug("replication strategy for keyspace {} is {}, opts={}",
            metadata->name(), metadata->strategy_name(), metadata->strategy_options());
    return abstract_replication_strategy::create_replication_strategy(metadata->strategy_name(), params, topology);
}

future<locator::static_effective_replication_map_ptr> keyspace::create_static_effective_replication_map(locator::replication_strategy_ptr strategy, const locator::token_metadata_ptr& tm) const {
    co_return co_await _erm_factory.create_static_effective_replication_map(strategy, tm);
}

void
keyspace::update_static_effective_replication_map(locator::static_effective_replication_map_ptr erm) {
    _effective_replication_map = std::move(erm);
}

const locator::abstract_replication_strategy&
keyspace::get_replication_strategy() const {
    return *_replication_strategy;
}

void keyspace::apply(keyspace_change kc) {
    _metadata = std::move(kc.metadata);
    _replication_strategy = std::move(kc.strategy);
    _effective_replication_map = std::move(kc.erm);
}

column_family::config
keyspace::make_column_family_config(const schema& s, const database& db) const {
    column_family::config cfg;
    const db::config& db_config = db.get_config();

    cfg.enable_disk_reads = _config.enable_disk_reads;
    cfg.enable_disk_writes = _config.enable_disk_writes;
    cfg.enable_commitlog = _config.enable_commitlog;
    cfg.enable_cache = _config.enable_cache;
    cfg.compaction_enforce_min_threshold = _config.compaction_enforce_min_threshold;
    cfg.dirty_memory_manager = _config.dirty_memory_manager;
    cfg.streaming_read_concurrency_semaphore = _config.streaming_read_concurrency_semaphore;
    cfg.compaction_concurrency_semaphore = _config.compaction_concurrency_semaphore;
    cfg.cf_stats = _config.cf_stats;
    cfg.enable_incremental_backups = _config.enable_incremental_backups;
    cfg.memory_compaction_scheduling_group = _config.memory_compaction_scheduling_group;
    cfg.memtable_scheduling_group = _config.memtable_scheduling_group;
    cfg.memtable_to_cache_scheduling_group = _config.memtable_to_cache_scheduling_group;
    cfg.streaming_scheduling_group = _config.streaming_scheduling_group;
    cfg.maintenance_scheduling_group = _config.maintenance_scheduling_group;
    cfg.enable_metrics_reporting = db_config.enable_keyspace_column_family_metrics();
    cfg.enable_node_aggregated_table_metrics = db_config.enable_node_aggregated_table_metrics();
    cfg.tombstone_warn_threshold = db_config.tombstone_warn_threshold();
    cfg.view_update_memory_semaphore_limit = _config.view_update_memory_semaphore_limit;
    cfg.data_listeners = &db.data_listeners();
    cfg.enable_compacting_data_for_streaming_and_repair = db_config.enable_compacting_data_for_streaming_and_repair;
    cfg.enable_tombstone_gc_for_streaming_and_repair = db_config.enable_tombstone_gc_for_streaming_and_repair;
    cfg.guardrail_config = db::guardrail_config{
        .partition_size_fail_threshold_mb = db_config.large_partition_fail_threshold_mb,
        .partition_size_warn_threshold_mb = db_config.compaction_large_partition_warning_threshold_mb,
        .rows_count_fail_threshold = db_config.rows_count_fail_threshold,
        .rows_count_warn_threshold = db_config.compaction_rows_count_warning_threshold,
        .row_size_fail_threshold_mb = db_config.large_row_fail_threshold_mb,
        .row_size_warn_threshold_mb = db_config.compaction_large_row_warning_threshold_mb,
        .collection_elements_fail_threshold = db_config.large_collection_elements_fail_threshold,
        .collection_elements_warn_threshold = db_config.compaction_collection_elements_count_warning_threshold,
        .cell_size_fail_threshold_mb = db_config.large_cell_fail_threshold_mb,
        .cell_size_warn_threshold_mb = db_config.compaction_large_cell_warning_threshold_mb,
        .cql_warnings_enabled = db_config.large_data_cql_warnings,
    };

    return cfg;
}

column_family& database::find_column_family(const schema_ptr& schema) {
    return find_column_family(schema->id());
}

const column_family& database::find_column_family(const schema_ptr& schema) const {
    return find_column_family(schema->id());
}

void database::validate_keyspace_update(keyspace_metadata& ksm) {
    ksm.validate(_feat, get_token_metadata().get_topology());
    if (!has_keyspace(ksm.name())) {
        throw exceptions::configuration_exception(format("Cannot update non existing keyspace '{}'.", ksm.name()));
    }
}

void database::validate_new_keyspace(keyspace_metadata& ksm) {
    ksm.validate(_feat, get_token_metadata().get_topology());
    if (has_keyspace(ksm.name())) {
        throw exceptions::already_exists_exception{ksm.name()};
    }
    _user_sstables_manager->validate_new_keyspace_storage_options(ksm.get_storage_options());
}

schema_ptr database::find_schema(const sstring& ks_name, const sstring& cf_name) const {
    auto uuid = find_uuid(ks_name, cf_name);
    try {
        return find_schema(uuid);
    } catch (no_such_column_family&) {
        on_internal_error(dblog, fmt::format("find_schema {}.{}: UUID={} not found", ks_name, cf_name, uuid));
    }
}

schema_ptr database::find_schema(const table_id& uuid) const {
    return find_column_family(uuid).schema();
}

bool database::has_schema(std::string_view ks_name, std::string_view cf_name) const {
    return _tables_metadata.contains(std::make_pair(ks_name, cf_name));
}

std::vector<view_ptr> database::get_views() const {
    return std::ranges::to<std::vector<view_ptr>>(get_non_system_column_families()
            | std::views::filter([] (auto& cf) { return cf->schema()->is_view(); })
            | std::views::transform([] (auto& cf) { return view_ptr(cf->schema()); }));
}

future<std::unique_ptr<keyspace>> database::create_in_memory_keyspace(const lw_shared_ptr<keyspace_metadata>& ksm, locator::effective_replication_map_factory& erm_factory, const locator::token_metadata_ptr& token_metadata, system_keyspace system) {
    auto kscfg = make_keyspace_config(*ksm, system);
    auto ks(std::make_unique<keyspace>(std::move(kscfg), erm_factory));
    auto change = co_await prepare_update_keyspace(*ks, ksm, token_metadata);
    ks->apply(std::move(change));
    co_return ks;
}

future<std::unique_ptr<keyspace>>
database::create_keyspace(const lw_shared_ptr<keyspace_metadata>& ksm, locator::effective_replication_map_factory& erm_factory, const locator::token_metadata_ptr& token_metadata, system_keyspace system) {
    co_await get_sstables_manager(system).init_keyspace_storage(ksm->get_storage_options(), ksm->name());
    co_return co_await create_in_memory_keyspace(ksm, erm_factory, token_metadata, system);
}

void database::insert_keyspace(std::unique_ptr<keyspace> ks) {
    auto& name = ks->metadata()->name();
    if (_keyspaces.contains(name)) {
        return;
    }
    _keyspaces.emplace(name, std::move(ks));
}

future<database::created_keyspace_per_shard> database::prepare_create_keyspace_on_all_shards(sharded<database>& sharded_db, sharded<service::storage_proxy>& proxy, const keyspace_metadata& ks_metadata, const locator::pending_token_metadata& pending_token_metadata) {
    created_keyspace_per_shard created(this_smp_shard_count());
    co_await modify_keyspace_on_all_shards(sharded_db, [&] (replica::database& db) -> future<> {
        auto ksm = keyspace_metadata::new_keyspace(ks_metadata);
        auto ks = co_await db.create_keyspace(ksm, proxy.local().get_erm_factory(), pending_token_metadata.local(), system_keyspace::no);
        created[this_shard_id()] = make_foreign(std::move(ks));
    });
    co_return created;
}

future<>
database::drop_caches() const {
    std::unordered_map<table_id, lw_shared_ptr<column_family>> tables = get_tables_metadata().get_column_families_copy();
    for (auto&& e : tables) {
        table& t = *e.second;
        co_await t.get_row_cache().invalidate(row_cache::external_updater([] {}));
        auto sstables = t.get_sstables();
        for (sstables::shared_sstable sst : *sstables) {
            co_await sst->drop_caches();
        }
    }
    co_return;
}

std::set<sstring>
database::existing_index_names(const sstring& ks_name, const sstring& cf_to_exclude) const {
    return secondary_index::existing_index_names(find_keyspace(ks_name).metadata()->tables(), cf_to_exclude);
}

namespace {

enum class request_class {
    user,
    system,
    maintenance,
};

request_class classify_request(const database_config& _dbcfg) {
    const auto current_group = current_scheduling_group();

    // Everything running in the statement group is considered a user request
    if (current_group == _dbcfg.statement_scheduling_group) {
        return request_class::user;
    // System requests run in the default (main) scheduling group
    // All requests executed on behalf of internal work also uses the system semaphore
    } else if (current_group == default_scheduling_group()
            || current_group == _dbcfg.compaction_scheduling_group
            || current_group == _dbcfg.gossip_scheduling_group
            || current_group == _dbcfg.memory_compaction_scheduling_group
            || current_group == _dbcfg.memtable_scheduling_group
            || current_group == _dbcfg.memtable_to_cache_scheduling_group) {
        return request_class::system;
    // Requests done on behalf of view update generation run in the streaming group
    } else if (current_group == _dbcfg.streaming_scheduling_group
            || current_group == _dbcfg.backup_scheduling_group
            || current_group == _dbcfg.export_import_scheduling_group
            || current_group == _dbcfg.maintenance_scheduling_group
            || current_group == _dbcfg.maintenance_compaction_scheduling_group) {
        return request_class::maintenance;
    // Everything else is considered a user request
    } else {
        return request_class::user;
    }
}

} // anonymous namespace

static bool can_apply_per_partition_rate_limit(const schema& s, const database_config& dbcfg, db::operation_type op_type) {
    return s.per_partition_rate_limit_options().get_max_ops_per_second(op_type).has_value()
            && classify_request(dbcfg) == request_class::user;
}

bool database::can_apply_per_partition_rate_limit(const schema& s, db::operation_type op_type) const {
    return replica::can_apply_per_partition_rate_limit(s, _dbcfg, op_type);
}

bool database::is_internal_query() const {
    return classify_request(_dbcfg) != request_class::user;
}

std::optional<db::rate_limiter::can_proceed> database::account_coordinator_operation_to_rate_limit(table& tbl, const dht::token& token,
        db::per_partition_rate_limit::account_and_enforce account_and_enforce_info,
        db::operation_type op_type) {

    std::optional<uint32_t> table_limit = tbl.schema()->per_partition_rate_limit_options().get_max_ops_per_second(op_type);
    db::rate_limiter::label& lbl = tbl.get_rate_limiter_label_for_op_type(op_type);
    return _rate_limiter.account_operation(lbl, dht::token::to_int64(token), *table_limit, account_and_enforce_info);
}

static db::rate_limiter::can_proceed account_singular_ranges_to_rate_limit(
        db::rate_limiter& limiter, column_family& cf,
        const dht::partition_range_vector& ranges,
        const database_config& dbcfg,
        db::per_partition_rate_limit::info rate_limit_info) {
    using can_proceed = db::rate_limiter::can_proceed;

    if (std::holds_alternative<std::monostate>(rate_limit_info) || !can_apply_per_partition_rate_limit(*cf.schema(), dbcfg, db::operation_type::read)) {
        // Rate limiting is disabled for this query
        return can_proceed::yes;
    }

    auto table_limit = *cf.schema()->per_partition_rate_limit_options().get_max_reads_per_second();
    can_proceed ret = can_proceed::yes;

    auto& read_label = cf.get_rate_limiter_label_for_reads();
    for (const auto& range : ranges) {
        if (!range.is_singular()) {
            continue;
        }
        auto token = dht::token::to_int64(range.start()->value().token());
        if (limiter.account_operation(read_label, token, table_limit, rate_limit_info) == db::rate_limiter::can_proceed::no) {
            // Don't return immediately - account all ranges first
            ret = can_proceed::no;
        }
    }

    return ret;
}

future<std::tuple<lw_shared_ptr<query::result>, cache_temperature>>
database::query(schema_ptr query_schema, const query::read_command& cmd, query::result_options opts, const dht::partition_range_vector& ranges,
                tracing::trace_state_ptr trace_state, db::timeout_clock::time_point timeout, db::per_partition_rate_limit::info rate_limit_info) {
    column_family& cf = find_column_family(cmd.cf_id);

    if (account_singular_ranges_to_rate_limit(_rate_limiter, cf, ranges, _dbcfg, rate_limit_info) == db::rate_limiter::can_proceed::no) {
        ++_stats->total_reads_rate_limited;
        co_await coroutine::return_exception(replica::rate_limit_exception());
    }

    auto& semaphore = get_reader_concurrency_semaphore();
    auto max_result_size = cmd.max_result_size ? *cmd.max_result_size : get_query_max_result_size();

    std::optional<querier> querier_opt;
    lw_shared_ptr<query::result> result;
    std::exception_ptr ex;

    if (cmd.query_uuid && !cmd.is_first_page) {
        querier_opt = _querier_cache.lookup_data_querier(cmd.query_uuid, *query_schema, ranges.front(), cmd.slice, semaphore, trace_state, timeout);
    }

    auto read_func = [&, this] (reader_permit permit) {
        reader_permit::need_cpu_guard ncpu_guard{permit};
        permit.set_max_result_size(max_result_size);
        return cf.query(std::move(query_schema), std::move(permit), cmd, opts, ranges, trace_state, get_result_memory_limiter(),
                timeout, &querier_opt).then([&result, ncpu_guard = std::move(ncpu_guard)] (lw_shared_ptr<query::result> res) {
            result = std::move(res);
        });
    };

    try {
        auto op = cf.read_in_progress();

        future<> f = make_ready_future<>();
        if (querier_opt) {
            querier_opt->permit().set_trace_state(trace_state);
            f = co_await coroutine::as_future(semaphore.with_ready_permit(querier_opt->permit(), read_func));
        } else {
            reader_permit_opt permit_holder;
            f = co_await coroutine::as_future(semaphore.with_permit(query_schema, "data-query", cf.estimate_read_memory_cost(), timeout,
                        trace_state, permit_holder, read_func));
        }

        if (!f.failed()) {
            if (cmd.query_uuid && querier_opt) {
                _querier_cache.insert_data_querier(cmd.query_uuid, std::move(*querier_opt), std::move(trace_state));
            }
        } else {
            ex = f.get_exception();
        }
    } catch (...) {
        ex = std::current_exception();
    }

    if (querier_opt) {
        co_await querier_opt->close();
    }
    if (ex) {
        ++semaphore.get_stats().total_failed_reads;
        co_return coroutine::exception(std::move(ex));
    }

    auto hit_rate = cf.get_global_cache_hit_rate();
    ++semaphore.get_stats().total_successful_reads;
    _stats->short_data_queries += bool(result->is_short_read());
    co_return std::tuple(std::move(result), hit_rate);
}

future<std::tuple<reconcilable_result, cache_temperature>>
database::query_mutations(schema_ptr query_schema, const query::read_command& cmd, const dht::partition_range& range,
                          tracing::trace_state_ptr trace_state, db::timeout_clock::time_point timeout, bool tombstone_gc_enabled) {
    const auto short_read_allwoed = query::short_read(cmd.slice.options.contains<query::partition_slice::option::allow_short_read>());
    auto& semaphore = get_reader_concurrency_semaphore();
    auto max_result_size = cmd.max_result_size ? *cmd.max_result_size : get_query_max_result_size();
    auto accounter = co_await get_result_memory_limiter().new_mutation_read(max_result_size, short_read_allwoed);
    column_family& cf = find_column_family(cmd.cf_id);

    std::optional<querier> querier_opt;
    reconcilable_result result;
    std::exception_ptr ex;

    if (cmd.query_uuid && !cmd.is_first_page) {
        querier_opt = _querier_cache.lookup_mutation_querier(cmd.query_uuid, *query_schema, range, cmd.slice, semaphore, trace_state, timeout);
    }

    auto read_func = [&] (reader_permit permit) {
        reader_permit::need_cpu_guard ncpu_guard{permit};
        permit.set_max_result_size(max_result_size);
        return cf.mutation_query(std::move(query_schema), std::move(permit), cmd, range,
                std::move(trace_state), std::move(accounter), timeout, tombstone_gc_enabled, &querier_opt)
        .then([&result, ncpu_guard = std::move(ncpu_guard)] (reconcilable_result res) {
            result = std::move(res);
        });
    };

    try {
        auto op = cf.read_in_progress();

        future<> f = make_ready_future<>();
        if (querier_opt) {
            querier_opt->permit().set_trace_state(trace_state);
            f = co_await coroutine::as_future(semaphore.with_ready_permit(querier_opt->permit(), read_func));
        } else {
            reader_permit_opt permit_holder;
            f = co_await coroutine::as_future(semaphore.with_permit(query_schema, "mutation-query", cf.estimate_read_memory_cost(), timeout,
                        trace_state, permit_holder, read_func));
        }

        if (!f.failed()) {
            if (cmd.query_uuid && querier_opt) {
                _querier_cache.insert_mutation_querier(cmd.query_uuid, std::move(*querier_opt), std::move(trace_state));
            }
        } else {
            ex = f.get_exception();
        }

    } catch (...) {
        ex = std::current_exception();
    }

    if (querier_opt) {
        co_await querier_opt->close();
    }
    if (ex) {
        ++semaphore.get_stats().total_failed_reads;
        co_return coroutine::exception(std::move(ex));
    }

    auto hit_rate = cf.get_global_cache_hit_rate();
    ++semaphore.get_stats().total_successful_reads;
    _stats->short_mutation_queries += bool(result.is_short_read());
    co_return std::tuple(std::move(result), hit_rate);
}

query::max_result_size database::get_query_max_result_size() const {
    switch (classify_request(_dbcfg)) {
        case request_class::user:
            return query::max_result_size(_cfg.max_memory_for_unlimited_query_soft_limit(), _cfg.max_memory_for_unlimited_query_hard_limit(),
                    _cfg.query_page_size_in_bytes());
        case request_class::system: [[fallthrough]];
        case request_class::maintenance:
            return query::max_result_size(query::result_memory_limiter::unlimited_result_size, query::result_memory_limiter::unlimited_result_size,
                    query::result_memory_limiter::maximum_result_size);
    }
    std::abort();
}

reader_concurrency_semaphore& database::get_reader_concurrency_semaphore() {
    switch (classify_request(_dbcfg)) {
        case request_class::user: return read_concurrency_sem();
        case request_class::system: return _system_read_concurrency_sem;
        case request_class::maintenance: return _streaming_concurrency_sem;
    }
    std::abort();
}

// With same concerns as read_concurrency_sem().
db::timeout_semaphore& database::get_view_update_concurrency_sem() {
    auto sem_it = _view_update_concurrency_semaphores.find(current_scheduling_group());
    if (sem_it == _view_update_concurrency_semaphores.end()) {
        dblog.error("View update concurrency semaphore for scheduling group '{}' not found, using default", current_scheduling_group().name());
        sem_it = _view_update_concurrency_semaphores.find(_default_read_concurrency_group);
        if (sem_it == _view_update_concurrency_semaphores.end()) {
            seastar::on_internal_error(dblog, "Default view update concurrency semaphore wasn't found, something probably went wrong during database::start");
        }
    }
    return sem_it->second;
}

future<reader_permit> database::obtain_reader_permit(table& tbl, const char* const op_name, db::timeout_clock::time_point timeout, tracing::trace_state_ptr trace_ptr) {
    return get_reader_concurrency_semaphore().obtain_permit(tbl.schema(), op_name, tbl.estimate_read_memory_cost(), timeout, std::move(trace_ptr));
}

future<reader_permit> database::obtain_reader_permit(schema_ptr schema, const char* const op_name, db::timeout_clock::time_point timeout, tracing::trace_state_ptr trace_ptr) {
    return obtain_reader_permit(find_column_family(std::move(schema)), op_name, timeout, std::move(trace_ptr));
}

bool database::is_user_semaphore(const reader_concurrency_semaphore& semaphore) const {
    return &semaphore != &_streaming_concurrency_sem
        && &semaphore != &_compaction_concurrency_sem
        && &semaphore != &_system_read_concurrency_sem;
}

future<> database::clear_inactive_reads_for_tablet(table_id table, dht::token_range tablet_range) {
    const auto partition_range = dht::to_partition_range(tablet_range);
    co_await foreach_reader_concurrency_semaphore([table, &partition_range] (reader_concurrency_semaphore& sem) -> future<> {
        co_await sem.evict_inactive_reads_for_table(table, &partition_range);
    });
}

future<> database::foreach_reader_concurrency_semaphore(std::function<future<>(reader_concurrency_semaphore&)> func) {
    for (auto* sem : {&_streaming_concurrency_sem, &_compaction_concurrency_sem, &_system_read_concurrency_sem}) {
        co_await func(*sem);
    }
    co_await _reader_concurrency_semaphores_group.foreach_semaphore_async([&] (scheduling_group sg, reader_concurrency_semaphore& sem) -> future<> {
        co_await func(sem);
    });
    co_await _view_update_read_concurrency_semaphores_group.foreach_semaphore_async([&] (scheduling_group sg, reader_concurrency_semaphore& sem) -> future<> {
        co_await func(sem);
    });
}

std::ostream& operator<<(std::ostream& out, const column_family& cf) {
    fmt::print(out, "{{column_family: {}/{}}}", cf._schema->ks_name(), cf._schema->cf_name());
    return out;
}

std::ostream& operator<<(std::ostream& out, const database& db) {
    out << "{\n";
    db._tables_metadata.for_each_table([&] (table_id id, const lw_shared_ptr<table> tp) {
        auto&& cf = *tp;
        out << "(" << id.to_sstring() << ", " << cf.schema()->cf_name() << ", " << cf.schema()->ks_name() << "): " << cf << "\n";
    });
    out << "}";
    return out;
}

static query::partition_slice partition_slice_for_counter_update(const mutation& m) {
    query::column_id_vector static_columns;
    static_columns.reserve(m.partition().static_row().size());
    m.partition().static_row().for_each_cell([&] (auto id, auto&&) {
        static_columns.emplace_back(id);
    });

    query::clustering_row_ranges cr_ranges;
    cr_ranges.reserve(8);
    query::column_id_vector regular_columns;
    regular_columns.reserve(32);

    for (auto&& cr : m.partition().clustered_rows()) {
        cr_ranges.emplace_back(query::clustering_range::make_singular(cr.key()));
        cr.row().cells().for_each_cell([&] (auto id, auto&&) {
            regular_columns.emplace_back(id);
        });
    }

    std::ranges::sort(regular_columns);
    regular_columns.erase(std::unique(regular_columns.begin(), regular_columns.end()),
                          regular_columns.end());

    return query::partition_slice(std::move(cr_ranges), std::move(static_columns),
        std::move(regular_columns), { }, { }, query::max_rows);
}

future<mutation> database::read_and_transform_counter_mutation_to_shards(mutation m, column_family& cf, tracing::trace_state_ptr trace_state, db::timeout_clock::time_point timeout) {
    // Before counter update is applied it needs to be transformed from
    // deltas to counter shards. To do that, we need to read the current
    // counter state for each modified cell...

    tracing::trace(trace_state, "Reading counter values from the CF");
    auto permit = get_reader_concurrency_semaphore().make_tracking_only_permit(cf.schema(), "counter-read-before-write", timeout, trace_state);
    auto slice = partition_slice_for_counter_update(m);
    auto mopt = co_await counter_write_query(cf.schema(), cf.as_mutation_source(), std::move(permit), m.decorated_key(), slice, trace_state);

    if (utils::get_local_injector().enter("apply_counter_update_delay_100ms")) {
        co_await seastar::sleep(std::chrono::milliseconds(100));
    }

    counter_id my_counter_id = cf.get_counter_id(m);

    // ...now, that we got existing state of all affected counter
    // cells we can look for our shard in each of them, increment
    // its clock and apply the delta.
    transform_counter_updates_to_shards(m, mopt ? &*mopt : nullptr, cf.failed_counter_applies_to_memtable(), my_counter_id);

    co_return std::move(m);
}

max_purgeable memtable_list::get_max_purgeable(const dht::decorated_key& dk, is_shadowable is, api::timestamp_type max_seen_timestamp) const noexcept {
    const auto get_min_ts = [is] (const memtable& mt) {
        // see get_max_purgeable_timestamp() in compaction.cc for comments on choosing min timestamp
        return is ? mt.get_min_live_row_marker_timestamp() : mt.get_min_live_timestamp();
    };
    const auto get_expiry_treshold = [s = _current_schema(), &dk] (const memtable& mt) -> max_purgeable::expiry_threshold_opt {
        if (auto* snapshot = mt.get_tombstone_gc_state_snapshot(); snapshot) {
            return snapshot->get_gc_before_for_key(s, dk, gc_clock::now());
        }
        return std::nullopt;
    };

    max_purgeable result;

    for (const auto& mt : _memtables) {
        const auto mt_min_live_ts = get_min_ts(*mt);
        if (mt_min_live_ts > max_seen_timestamp) {
            continue;
        }
        // We cannot do lookups on flushing memtables, they might be in the
        // process of merging into cache. Keys already merged will not be seen
        // by the lookup.
        if (!mt->is_merging_to_cache() && !mt->contains_partition(dk)) {
            continue;
        }
        result.combine(max_purgeable(mt_min_live_ts, get_expiry_treshold(*mt), max_purgeable::timestamp_source::memtable_possibly_shadowing_data));
    }

    for (const auto& mt : _flushed_memtables_with_active_reads) {
        // We cannot check if the flushed memtable contains the key as it
        // becomes empty after the merge to cache completes, so we only use the
        // min ts metadata.
        result.combine(max_purgeable(get_min_ts(mt), get_expiry_treshold(mt), max_purgeable::timestamp_source::memtable_possibly_shadowing_data));
    }

    return result;
}

future<> memtable_list::flush() {
    if (!can_flush()) {
        return make_ready_future<>();
    } else if (!_flush_coalescing) {
        promise<> flushed;
        future<> ret = _flush_coalescing.emplace(flushed.get_future());
        _dirty_memory_manager->start_extraneous_flush();
        _dirty_memory_manager->get_flush_permit().then([this] (auto permit) {
            _flush_coalescing.reset();
            return _dirty_memory_manager->flush_one(*this, std::move(permit)).finally([this] {
                _dirty_memory_manager->finish_extraneous_flush();
            });
        }).forward_to(std::move(flushed));
        return ret;
    } else {
        return *_flush_coalescing;
    }
}

lw_shared_ptr<memtable> memtable_list::new_memtable() {
    return make_lw_shared<memtable>(_current_schema(), *_dirty_memory_manager,
            _table_shared_data,
            _table_stats, this, _compaction_scheduling_group, _shared_gc_state);
}

std::vector<replica::shared_memtable> memtable_list::make_replacement() {
    std::vector<replica::shared_memtable> new_memtables;
    new_memtables.emplace_back(new_memtable());
    return new_memtables;
}

// Synchronously swaps the active memtable with a new, empty one,
// returning the old memtables list.
// Exception safe.
std::vector<replica::shared_memtable> memtable_list::clear_and_add() {
    return clear_and_add(make_replacement());
}

future<> database::apply_in_memory(const frozen_mutation& m, schema_ptr m_schema, db::rp_handle&& h,
                                     db::timeout_clock::time_point timeout,
                                     shared_ptr<db::large_data_guardrail_base> guardrails, db::large_data_violation_type* violations_out) {
    auto& cf = find_column_family(m.column_family_id());

    data_listeners().on_write(m_schema, m);

    if (m.representation().size() > 128*1024) {
        // Big mutation: unfreeze_gently (yields), then check guardrails on
        // the already-deserialized mutation before applying.
        auto pk = m.key();
        return unfreeze_gently(m, std::move(m_schema)).then(
                [&cf, h = std::move(h), timeout, guardrails, pk, violations_out] (auto m) mutable {
            guardrails->check(*m.schema(), m.partition(), pk, violations_out);
            return do_with(std::move(m), [&cf, h = std::move(h), timeout] (auto& m) mutable {
                return cf.apply(m, std::move(h), timeout);
            });
        });
    }

    // Small mutation: forward guardrails to memtable::apply which will check
    // after partition_builder deserializes — no redundant unfreeze.
    return cf.apply(m, std::move(m_schema), std::move(h), timeout, std::move(guardrails), violations_out);
}

future<> database::apply_in_memory(const mutation& m, column_family& cf, db::rp_handle&& h, db::timeout_clock::time_point timeout) {
    return cf.apply(m, std::move(h), timeout);
}

future<counter_update_guard> database::acquire_counter_locks(schema_ptr s, const frozen_mutation& fm, db::timeout_clock::time_point timeout, tracing::trace_state_ptr trace_state) {
    auto& cf = find_column_family(fm.column_family_id());

    auto m = fm.unfreeze(s);
    m.upgrade(cf.schema());

    auto op = cf.write_in_progress();

    tracing::trace(trace_state, "Acquiring counter locks");

    return do_with(std::move(m), [this, &cf, op = std::move(op), timeout] (mutation& m) mutable {
        return update_write_metrics_if_failed([&m, &cf, op = std::move(op), timeout] mutable -> future<counter_update_guard> {
            return cf.lock_counter_cells(m, timeout).then([op = std::move(op)] (std::vector<locked_cell> locks) mutable {
                return counter_update_guard{std::move(op), std::move(locks)};
            });
        }());
    });
}

future<mutation> database::prepare_counter_update(schema_ptr s, const frozen_mutation& fm, db::timeout_clock::time_point timeout, tracing::trace_state_ptr trace_state) {
    if (timeout <= db::timeout_clock::now() || utils::get_local_injector().is_enabled("database_apply_counter_update_force_timeout")) {
        update_write_metrics_for_timed_out_write();
        return make_exception_future<mutation>(timed_out_error{});
    }

    auto& cf = find_column_family(fm.column_family_id());
    if (is_in_critical_disk_utilization_mode() && cf.is_eligible_to_write_rejection_on_critical_disk_utilization()) {
        update_write_metrics_for_rejected_writes();
        return make_exception_future<mutation>(replica::critical_disk_utilization_exception{"rejected counter update mutation"});
    }

    auto m = fm.unfreeze(s);
    m.upgrade(cf.schema());

    return update_write_metrics_if_failed(
        read_and_transform_counter_mutation_to_shards(std::move(m), cf, std::move(trace_state), timeout));
}

future<> database::apply_counter_update(schema_ptr s, const frozen_mutation& fm, db::timeout_clock::time_point timeout, tracing::trace_state_ptr trace_state) {
    auto& cf = find_column_family(fm.column_family_id());

    auto m = fm.unfreeze(s);
    m.upgrade(cf.schema());

    if (utils::get_local_injector().inject_parameter<unsigned>("apply_counter_update_wait", "shard") == this_shard_id()) {
        co_await utils::get_local_injector().inject("apply_counter_update_wait", utils::wait_for_message(5min));
    }

    tracing::trace(trace_state, "Applying counter update");
    co_await coroutine::try_future(update_write_metrics(seastar::futurize_invoke([&] {
        if (!s->is_synced()) {
            throw std::runtime_error(format("attempted to mutate using not synced schema of {}.{}, version={}",
                                            s->ks_name(), s->cf_name(), s->version()));
        }
        try {
            // During an intranode migration this shard may be one the counter
            // guard does not cover, so enter the phaser here as do_apply() does.
            auto op = cf.write_in_progress();
            return apply_with_commitlog(cf, m, timeout).finally([op = std::move(op)] {});
        } catch (no_such_column_family&) {
            dblog.error("Attempting to mutate non-existent table {}", m.column_family_id());
            throw;
        }
    })));

    if (utils::get_local_injector().enter("apply_counter_update_delay_5s")) {
        co_await seastar::sleep(std::chrono::seconds(5));
    }
}

// #9919 etc. The initiative to wrap exceptions here
// causes a bunch of problems with (implicit) call sites
// catching timed_out_error (not checking is_timeout_exception).
// Fixing the call sites is a good idea, but it is also hard
// to verify. This workaround should ensure we take the
// correct code paths in all cases, until we can clean things up
// proper.
class wrapped_timed_out_error : public timed_out_error {
private:
    sstring _msg;
public:
    wrapped_timed_out_error(sstring msg)
        : _msg(std::move(msg))
    {}
    const char* what() const noexcept override {
        return _msg.c_str();
    }
};

// see above (#9919)
// Wrap the exception in a nested_exception to add additional error context.
static std::exception_ptr wrap_commitlog_add_error(const schema_ptr& s, const frozen_mutation& m, std::exception_ptr eptr) {
    // it is tempting to do a full pretty print here, but the mutation is likely
    // humungous if we got an error, so just tell us where and pk...
    auto commitlog_error_message = format("Could not write mutation {}:{} ({}) to commitlog", s->ks_name(), s->cf_name(), m.key());
    if (is_timeout_exception(eptr)) {
        return make_nested_exception_ptr(wrapped_timed_out_error(std::move(commitlog_error_message)), std::move(eptr));
    }
    return make_nested_exception_ptr(utils::internal::default_nested_exception_type(std::move(commitlog_error_message)), std::move(eptr));
}

future<> database::apply_with_commitlog(column_family& cf, const mutation& m, db::timeout_clock::time_point timeout) {
    db::rp_handle h;
    if (cf.commitlog() != nullptr && cf.durable_writes() && !cf.uses_logstor()) {
        auto fm = freeze(m);
        std::exception_ptr ex;
        try {
            commitlog_mutation_entry_writer cew(m.schema(), fm, db::commitlog::force_sync::no);
            auto f_h = co_await coroutine::as_future(cf.commitlog()->add_entry(m.schema()->id(), cew, timeout));
            if (!f_h.failed()) {
                h = f_h.get();
            } else {
                ex = f_h.get_exception();
            }
        } catch (...) {
            ex = std::current_exception();
        }
        if (ex) {
            ex = wrap_commitlog_add_error(cf.schema(), fm, std::move(ex));
            co_await coroutine::exception(std::move(ex));
        }
    }
    try {
        co_await apply_in_memory(m, cf, std::move(h), timeout);
    } catch (mutation_reordered_with_truncate_exception&) {
        // This mutation raced with a truncate, so we can just drop it.
        dblog.debug("replay_position reordering detected");
    }
}

future<> database::apply(const utils::chunked_vector<frozen_mutation>& muts, db::timeout_clock::time_point timeout) {
    if (timeout <= db::timeout_clock::now()) {
        update_write_metrics_for_timed_out_write();
        return make_exception_future<>(timed_out_error{});
    }
    return update_write_metrics(do_apply_many(muts, timeout));
}

future<> database::do_apply_many(const utils::chunked_vector<frozen_mutation>& muts, db::timeout_clock::time_point timeout) {
    utils::chunked_vector<commitlog_mutation_entry_writer> writers;
    db::commitlog* cl = nullptr;

    if (muts.empty()) {
        co_return;
    }

    writers.reserve(muts.size());

    for (size_t i = 0; i < muts.size(); ++i) {
        auto s = local_schema_registry().get(muts[i].schema_version());
        auto&& cf = find_column_family(muts[i].column_family_id());

        // Atomicity here comes from writing all the mutations to the commitlog as one batch, which
        // a logstor table cannot take part in, having no commitlog. Skipping it instead would also
        // desynchronize the handles below from the mutations they belong to.
        if (cf.uses_logstor()) [[unlikely]] {
            on_internal_error(dblog, format("Cannot apply atomically to a table using logstor: {}.{}",
                              cf.schema()->ks_name(), cf.schema()->cf_name()));
        }

        if (!cl) {
            cl = cf.commitlog();
        } else if (cl != cf.commitlog()) {
            auto&& first_cf = find_column_family(muts[0].column_family_id());
            on_internal_error(dblog, format("Cannot apply atomically across commitlog domains: {}.{}, {}.{}",
                              cf.schema()->ks_name(), cf.schema()->cf_name(),
                              first_cf.schema()->ks_name(), first_cf.schema()->cf_name()));
        }

        auto m_shards = cf.shard_for_writes(dht::get_token(*s, muts[i].key()));
        if (std::ranges::find(m_shards, this_shard_id()) == std::ranges::end(m_shards)) {
            on_internal_error(dblog, format("Must call apply() on the owning shard ({} not in {})", this_shard_id(), m_shards));
        }

        dblog.trace("apply [{}/{}]: {}", i, muts.size() - 1, muts[i].pretty_printer(s));
        writers.emplace_back(s, muts[i], commitlog_mutation_entry_writer::force_sync::yes);
    }

    if (!cl) {
        on_internal_error(dblog, "Cannot apply atomically without commitlog");
    }

    auto handles = co_await cl->add_entries(std::move(writers), timeout);

    // FIXME: Memtable application is not atomic so reads may observe mutations partially applied until restart.
    auto noop = db::noop_large_data_guardrail::instance();
    for (size_t i = 0; i < muts.size(); ++i) {
        auto s = local_schema_registry().get(muts[i].schema_version());
        co_await apply_in_memory(muts[i], s, std::move(handles[i]), timeout, noop);
    }
}

future<db::large_data_violation_type> database::do_apply(schema_ptr s, const frozen_mutation& m, tracing::trace_state_ptr tr_state, db::timeout_clock::time_point timeout, db::commitlog::force_sync sync, db::per_partition_rate_limit::info rate_limit_info, bool skip_large_data_guardrails) {
    ++_stats->total_writes;
    // assume failure until proven otherwise
    auto update_writes_failed = defer([&] noexcept { ++_stats->total_writes_failed; });

    co_await utils::get_local_injector().inject("database_apply", [&s] (auto& handler) -> future<> {
        if (s->ks_name() != handler.get("ks_name") || s->cf_name() != handler.get("cf_name")) {
            co_return;
        }
        if (handler.get("what") == "throw") {
            throw std::runtime_error(format("injected error for {}.{}", s->ks_name(), s->cf_name()));
        } else if (handler.get("what") == "timeout") {
            throw seastar::timed_out_error();
        } else if (handler.get("what") == "wait") {
            dblog.info("database_apply: wait");
            co_await handler.wait_for_message(std::chrono::steady_clock::now() + std::chrono::minutes{5});
            dblog.info("database_apply: done");
        }
    });

    // I'm doing a nullcheck here since the init code path for db etc
    // is a little in flux and commitlog is created only when db is
    // initied from datadir.
    auto uuid = m.column_family_id();
    auto& cf = find_column_family(uuid);

    if (is_in_critical_disk_utilization_mode() && cf.is_eligible_to_write_rejection_on_critical_disk_utilization()) {
        ++_stats->total_writes_rejected_due_to_out_of_space_prevention;
        co_await coroutine::return_exception(replica::critical_disk_utilization_exception{"rejected write mutation"});
    }

    auto guardrails = skip_large_data_guardrails
        ? db::noop_large_data_guardrail::instance()
        : cf.get_large_data_guardrail();

    if (!std::holds_alternative<std::monostate>(rate_limit_info) && can_apply_per_partition_rate_limit(*s, db::operation_type::write)) {
        auto table_limit = *s->per_partition_rate_limit_options().get_max_writes_per_second();
        auto& write_label = cf.get_rate_limiter_label_for_writes();
        auto token = dht::token::to_int64(dht::get_token(*s, m.key()));
        if (_rate_limiter.account_operation(write_label, token, table_limit, rate_limit_info) == db::rate_limiter::can_proceed::no) {
            ++_stats->total_writes_rate_limited;
            co_await coroutine::return_exception(replica::rate_limit_exception());
        }
    }

    sync = sync || db::commitlog::force_sync(s->wait_for_sync_to_commitlog());

    // Signal to view building code that a write is in progress,
    // so it knows when new writes start being sent to a new view.
    auto op = cf.write_in_progress();

    db::large_data_violation_type violations = db::large_data_violation_type::none;
    row_locker::lock_holder lock;
    if (!cf.views().empty()) {
        if (!_view_update_generator) {
            co_await coroutine::return_exception(std::runtime_error("view update generator not plugged to push updates"));
        }

        auto unfrozen = m.unfreeze(s);
        guardrails->check(*s, unfrozen.partition(), unfrozen.key(), &violations);
        guardrails = db::noop_large_data_guardrail::instance();

        auto lock_f = co_await coroutine::as_future(cf.push_view_replica_updates(_view_update_generator, s, std::move(unfrozen), timeout, std::move(tr_state), view_update_read_concurrency_sem()));
        if (lock_f.failed()) {
            auto ex = lock_f.get_exception();
            if (is_timeout_exception(ex)) {
                ++_stats->total_writes_timedout;
            }
            co_await coroutine::return_exception_ptr(std::move(ex));
        }
        lock = lock_f.get();
    }

    // purposefully manually "inlined" apply_with_commitlog call here to reduce # coroutine
    // frames.
    db::rp_handle h;
    auto cl = cf.commitlog();
    if (cl != nullptr && cf.durable_writes() && !cf.uses_logstor()) {
        std::exception_ptr ex;
        try {
            commitlog_mutation_entry_writer cew(s, m, sync);
            auto f_h = co_await coroutine::as_future(cf.commitlog()->add_entry(uuid, cew, timeout));
            if (!f_h.failed()) {
                h = f_h.get();
            } else {
                ex = f_h.get_exception();
            }
        } catch (...) {
            ex = std::current_exception();
        }
        if (ex) {
            if (is_timeout_exception(ex)) {
                ++_stats->total_writes_timedout;
            }
            ex = wrap_commitlog_add_error(s, m, std::move(ex));
            co_await coroutine::exception(std::move(ex));
        }
    }
    auto f = co_await coroutine::as_future(
        this->apply_in_memory(m, s, std::move(h), timeout, std::move(guardrails), &violations));
    if (f.failed()) {
      auto ex = f.get_exception();
      if (try_catch<mutation_reordered_with_truncate_exception>(ex)) {
        // This mutation raced with a truncate, so we can just drop it.
        dblog.debug("replay_position reordering detected");
        co_return db::large_data_violation_type::none;
      } else if (is_timeout_exception(ex)) {
        ++_stats->total_writes_timedout;
      }
      co_await coroutine::return_exception_ptr(std::move(ex));
    }
    // Success, prevent incrementing failure counter
    update_writes_failed.cancel();
    co_return violations;
}

template<typename Future>
Future database::update_write_metrics(Future&& f) {
    return f.then_wrapped([s = _stats] (auto f) {
        if (f.failed()) {
            ++s->total_writes_failed;
            auto ep = f.get_exception();
            if (is_timeout_exception(ep)) {
                ++s->total_writes_timedout;
            } else if (try_catch<replica::rate_limit_exception>(ep)) {
                ++s->total_writes_rate_limited;
            }
            return futurize<Future>::make_exception_future(std::move(ep));
        }
        ++s->total_writes;
        return f;
    });
}

template<typename Future>
Future database::update_write_metrics_if_failed(Future&& f) {
    return f.then_wrapped([s = _stats] (auto f) {
        if (f.failed()) {
            ++s->total_writes;
            ++s->total_writes_failed;
            auto ep = f.get_exception();
            if (is_timeout_exception(ep)) {
                ++s->total_writes_timedout;
            } else if (try_catch<replica::rate_limit_exception>(ep)) {
                ++s->total_writes_rate_limited;
            }
            return futurize<Future>::make_exception_future(std::move(ep));
        }
        return f;
    });
}

void database::update_write_metrics_for_timed_out_write() {
    ++_stats->total_writes;
    ++_stats->total_writes_failed;
    ++_stats->total_writes_timedout;
}

void database::update_write_metrics_for_rejected_writes() {
    ++_stats->total_writes;
    ++_stats->total_writes_failed;
    ++_stats->total_writes_rejected_due_to_out_of_space_prevention;
}

future<db::large_data_violation_type> database::apply(schema_ptr s, const frozen_mutation& m, tracing::trace_state_ptr tr_state, db::commitlog::force_sync sync, db::timeout_clock::time_point timeout, db::per_partition_rate_limit::info rate_limit_info, bool skip_large_data_guardrails) {
    if (dblog.is_enabled(logging::log_level::trace)) {
        dblog.trace("apply {}", m.pretty_printer(s));
    }
    if (timeout <= db::timeout_clock::now() || utils::get_local_injector().is_enabled("database_apply_force_timeout")) {
        update_write_metrics_for_timed_out_write();
        return make_exception_future<db::large_data_violation_type>(timed_out_error{});
    }
    if (!s->is_synced()) {
        on_internal_error(dblog, format("attempted to apply mutation using not synced schema of {}.{}, version={}", s->ks_name(), s->cf_name(), s->version()));
    }
    return _apply_stage(this, std::move(s), seastar::cref(m), std::move(tr_state), timeout, sync, rate_limit_info, skip_large_data_guardrails);
}

future<> database::apply_hint(schema_ptr s, const frozen_mutation& m, tracing::trace_state_ptr tr_state, db::timeout_clock::time_point timeout) {
    if (dblog.is_enabled(logging::log_level::trace)) {
        dblog.trace("apply hint {}", m.pretty_printer(s));
    }
    if (!s->is_synced()) {
        on_internal_error(dblog, format("attempted to apply hint using not synced schema of {}.{}, version={}", s->ks_name(), s->cf_name(), s->version()));
    }
    return _apply_stage(this, std::move(s), seastar::cref(m), std::move(tr_state), timeout, db::commitlog::force_sync::no, std::monostate{}, false).discard_result();
}

keyspace::config
database::make_keyspace_config(const keyspace_metadata& ksm, system_keyspace is_system) {
    keyspace::config cfg;
    if (is_system == system_keyspace::yes) {
        cfg.enable_disk_reads = cfg.enable_disk_writes = cfg.enable_commitlog = !_cfg.volatile_system_keyspace_for_testing();
        cfg.enable_cache = _cfg.enable_cache();
    } else if (_cfg.data_file_directories().size() > 0) {
        // A strongly consistent keyspace ignores enable_commitlog and enable_in_memory_data_store.
        // The raft log of its tablets is in the commitlog, and a commitlog segment is deleted only
        // after the tables which received its raft entries have flushed them to sstables.
        const auto strongly_consistent = data_dictionary::is_strongly_consistent(ksm.consistency_option());
        cfg.enable_disk_writes = strongly_consistent || !_cfg.enable_in_memory_data_store();
        cfg.enable_disk_reads = true; // we always read from disk
        cfg.enable_commitlog = strongly_consistent || (_cfg.enable_commitlog() && !_cfg.enable_in_memory_data_store());
        cfg.enable_cache = _cfg.enable_cache();
    } else {
        cfg.enable_disk_writes = false;
        cfg.enable_disk_reads = false;
        cfg.enable_commitlog = false;
        cfg.enable_cache = false;
    }
    cfg.compaction_enforce_min_threshold = _cfg.compaction_enforce_min_threshold;
    // don't make system or internal keyspace writes wait for user writes (if under pressure)
    if (is_system || extensions().is_extension_internal_keyspace(ksm.name())) {
        cfg.dirty_memory_manager = &_system_dirty_memory_manager;
    } else {
        cfg.dirty_memory_manager = &_dirty_memory_manager;
    }
    cfg.streaming_read_concurrency_semaphore = &_streaming_concurrency_sem;
    cfg.compaction_concurrency_semaphore = &_compaction_concurrency_sem;
    cfg.cf_stats = &_cf_stats;
    cfg.enable_incremental_backups = _enable_incremental_backups && !ksm.get_storage_options().is_object_storage_type();

    cfg.memory_compaction_scheduling_group = _dbcfg.memory_compaction_scheduling_group;
    cfg.memtable_scheduling_group = _dbcfg.memtable_scheduling_group;
    cfg.memtable_to_cache_scheduling_group = _dbcfg.memtable_to_cache_scheduling_group;
    cfg.streaming_scheduling_group = _dbcfg.streaming_scheduling_group;
    cfg.maintenance_scheduling_group = _dbcfg.maintenance_scheduling_group;
    cfg.enable_metrics_reporting = _cfg.enable_keyspace_column_family_metrics();

    cfg.view_update_memory_semaphore_limit = max_memory_pending_view_updates();
    return cfg;
}

} // namespace replica

auto fmt::formatter<db::write_type>::format(db::write_type t,
                                            fmt::format_context& ctx) const
        -> decltype(ctx.out()) {
    std::string_view name;
    switch (t) {
    using enum db::write_type;
    case SIMPLE:
        name = "SIMPLE";
        break;
    case BATCH:
        name = "BATCH";
        break;
    case UNLOGGED_BATCH:
        name = "UNLOGGED_BATCH";
        break;
    case COUNTER:
        name = "COUNTER";
        break;
    case BATCH_LOG:
        name = "BATCH_LOG";
        break;
    case CAS:
        name = "CAS";
        break;
    case VIEW:
        name = "VIEW";
        break;
    }
    return fmt::format_to(ctx.out(), "{}", name);
}

auto fmt::formatter<db::operation_type>::format(db::operation_type op_type, fmt::format_context& ctx) const -> decltype(ctx.out()) {
    switch (op_type) {
    case operation_type::read: return fmt::format_to(ctx.out(), "read");
    case operation_type::write: return fmt::format_to(ctx.out(), "write");
    }
    abort();
}


static std::string_view consistency_level_to_string(db::consistency_level cl) {
    switch (cl) {
    using enum db::consistency_level;
    case ANY:
        return "ANY";
    case ONE:
        return "ONE";
    case TWO:
        return "TWO";
    case THREE:
        return "THREE";
    case QUORUM:
        return "QUORUM";
    case ALL:
        return "ALL";
    case LOCAL_QUORUM:
        return "LOCAL_QUORUM";
    case EACH_QUORUM:
        return "EACH_QUORUM";
    case SERIAL:
        return "SERIAL";
    case LOCAL_SERIAL:
        return "LOCAL_SERIAL";
    case LOCAL_ONE:
        return "LOCAL_ONE";
    default:
        abort();
    }
}

std::string_view fmt::formatter<db::consistency_level>::to_string(db::consistency_level cl) {
    return consistency_level_to_string(cl);
}

db::consistency_level db::consistency_level_from_string(std::string_view sv) {
    static const auto string_to_cl = [] {
        std::unordered_map<std::string_view, db::consistency_level> ret;
        for (int i = static_cast<int>(db::consistency_level::MIN_VALUE);
                i <= static_cast<int>(db::consistency_level::MAX_VALUE);
                i++) {
            auto cl = static_cast<db::consistency_level>(i);
            ret.emplace(consistency_level_to_string(cl), cl);
        }
        return ret;
    } ();
    if (auto it = string_to_cl.find(sv); it != string_to_cl.end()) {
        return it->second;
    }
    throw std::out_of_range(std::format("Expected a valid consistency level spelled in ALL CAPS, got \"{}\"", sv));
}

namespace replica {

sstring database::get_available_index_name(const sstring &ks_name, const sstring &cf_name,
                                           std::optional<sstring> index_name_root) const
{
    return secondary_index::get_available_index_name(ks_name, cf_name, index_name_root, existing_index_names(ks_name),
            [this] (std::string_view ks, std::string_view cf) { return has_schema(ks, cf); });
}

schema_ptr database::find_indexed_table(const sstring& ks_name, const sstring& index_name) const {
    for (auto& schema : find_keyspace(ks_name).metadata()->tables()) {
        if (schema->has_index(index_name)) {
            return schema;
        }
    }
    return nullptr;
}

future<> database::close_tables(table_kind kind_to_close) {
    auto b = defer([this] noexcept { _stop_barrier.abort(); });
    co_await _tables_metadata.parallel_for_each_table(coroutine::lambda([this, kind_to_close] (table_id, lw_shared_ptr<table> table) -> future<> {
        auto& s = table->schema();
        table_kind k = is_system_table(*s) || _cfg.extensions().is_extension_internal_keyspace(s->ks_name()) ? table_kind::system : table_kind::user;
        if (k == kind_to_close) {
            co_await table->stop();
        }
    }));
    co_await _stop_barrier.arrive_and_wait();
    b.cancel();
}

void database::revert_initial_system_read_concurrency_boost() {
    _system_read_concurrency_sem.set_resources({database::max_count_system_concurrent_reads, max_memory_system_concurrent_reads()});
    dblog.debug("Reverted system read concurrency from initial {} to normal {}", database::max_count_concurrent_reads, database::max_count_system_concurrent_reads);
}

future<> database::start(sharded<qos::service_level_controller>& sl_controller, utils::disk_space_monitor* dsm) {
    sl_controller.local().register_subscriber(this);
    _unsubscribe_qos_configuration_change = [this, &sl_controller] () {
        return sl_controller.local().unregister_subscriber(this);
    };
    qos::service_level default_service_level = sl_controller.local().get_service_level(qos::service_level_controller::default_service_level_name);
    int32_t default_shares = 1000;
    if (int32_t* default_shares_p = std::get_if<int32_t>(&(default_service_level.slo.shares))) {
        default_shares = *default_shares_p;
    } else {
        on_internal_error(dblog, "The default service_level should always contain shares value");
    }

    if (dsm && (this_shard_id() == 0)) {
        _out_of_space_subscription = dsm->subscribe(_cfg.critical_disk_utilization_level, [this] (auto threshold_reached) {
        return set_in_critical_disk_utilization_mode(container(), bool(threshold_reached));
        });
    }

    // The former _dbcfg.statement_scheduling_group and the later can be the same group, so we want
    // the later to be the accurate one.
    _default_read_concurrency_group = default_service_level.sg;
    _reader_concurrency_semaphores_group.add_or_update(default_service_level.sg, default_shares);
    _view_update_read_concurrency_semaphores_group.add_or_update(default_service_level.sg, default_shares);

    // lets insert the statement scheduling group only if we haven't reused it in sl_controller,
    // but it shouldn't happen
    if (!_reader_concurrency_semaphores_group.get_or_null(_dbcfg.statement_scheduling_group)) {
        // This is super ugly, we need to either force the database to use system scheduling group for non-user queries
        // or, if we have user queries running on this scheduling group make it's definition more robust (what runs in it).
        // Another ugly thing here is that we have to have a pre-existing knowledge about the shares amount this group was
        // built with. I think we should have a followup that makes this more robust.
        _reader_concurrency_semaphores_group.add_or_update(_dbcfg.statement_scheduling_group, 1000);
        _view_update_read_concurrency_semaphores_group.add_or_update(_dbcfg.statement_scheduling_group, 1000);
    }
    // In the default scheduling groups, view updates may be generated in the statement and streaming scheduling groups.
    _view_update_concurrency_semaphores.emplace(_dbcfg.statement_scheduling_group, max_concurrent_local_view_updates);
    _view_update_concurrency_semaphores.emplace(_dbcfg.streaming_scheduling_group, max_concurrent_local_view_updates);

    // This will wait for the semaphores to be given some memory.
    // We need this since the below statements (get_distributed_service_levels in particular) will need
    // to run queries and for this they will need to admit some memory.
    co_await _reader_concurrency_semaphores_group.wait_adjust_complete();
    co_await _view_update_read_concurrency_semaphores_group.wait_adjust_complete();

    auto service_levels = co_await sl_controller.local().get_distributed_service_levels(qos::query_context::group0);
    for (auto&& service_level_record : service_levels) {
        auto service_level = sl_controller.local().get_service_level(service_level_record.first);
        if (service_level.slo.shares_name && *service_level.slo.shares_name != qos::service_level_controller::default_service_level_name) {
            // We know slo.shares is valid because we know that slo.shares_name is valid
            _reader_concurrency_semaphores_group.add_or_update(service_level.sg, std::get<int32_t>(service_level.slo.shares));
            _view_update_read_concurrency_semaphores_group.add_or_update(service_level.sg, std::get<int32_t>(service_level.slo.shares));
        }
        _view_update_concurrency_semaphores.emplace(service_level.sg, max_concurrent_local_view_updates);
    }

    co_await _reader_concurrency_semaphores_group.adjust();
    co_await _view_update_read_concurrency_semaphores_group.adjust();
    _large_data_handler->start();
    // We need the compaction manager ready early so we can reshard.
    if (!_compaction_manager.is_running()) {
        // It might be already enabled or even drained by the out of space controller.
        // In this case, we do not want to enable it again or worse accidentally overwrite
        // the drain call.
        _compaction_manager.enable();
    }
    co_await init_commitlog();
    if (_cfg.check_experimental(db::experimental_features_t::feature::LOGSTOR)) {
        co_await init_logstor();
    }
}

future<> database::shutdown() {
    _shutdown = true;
    _dirty_memory_threshold_controller.cancel();
    auto b = defer([this] noexcept { _stop_barrier.abort(); });
    co_await _stop_barrier.arrive_and_wait();
    b.cancel();

    // stop compaction across all shards before closing tables
    co_await _compaction_manager.drain();
    co_await _stop_barrier.arrive_and_wait();

    // Closing a table can cause us to find a large partition. Since we want to record that, we have to close
    // system.large_partitions after the regular tables.
    co_await close_tables(database::table_kind::user);
    co_await close_tables(database::table_kind::system);
    co_await _large_data_handler->stop();
    // Don't shutdown the keyspaces just yet,
    // since they are needed during shutdown.
    // FIXME: restore when https://github.com/scylladb/scylla/issues/8995
    // is fixed and no queries are issued after the database shuts down.
    // (see also https://github.com/scylladb/scylla/issues/9684)
    // for (auto& [ks_name, ks] : _keyspaces) {
    //     co_await ks.shutdown();
    // }
}

future<> database::stop() {
    if (_unsubscribe_qos_configuration_change) {
        co_await std::exchange(_unsubscribe_qos_configuration_change, {})();
    }
    if (!_shutdown) {
        co_await shutdown();
    }
    // try to ensure that CL has done disk flushing
    if (_commitlog) {
        dblog.info("Shutting down commitlog");
        co_await _commitlog->shutdown();
        dblog.info("Shutting down commitlog complete");
    }
    if (_logstor) {
        dblog.info("Shutting down logstor");
        co_await _logstor->stop();
        dblog.info("Shutting down logstor complete");
    }
    if (_schema_commitlog) {
        dblog.info("Shutting down schema commitlog");
        co_await _schema_commitlog->shutdown();
        dblog.info("Shutting down schema commitlog complete");
    }
    for (auto& [sg, sem] : _view_update_concurrency_semaphores) {
        co_await sem.wait(max_concurrent_local_view_updates);
    }
    if (_view_update_memory_sem.current() != max_memory_pending_view_updates()) {
        dblog.error("View update memory semaphore is not fully replenished while shutting down database. "
                    "The shutdown may fail when the view updates try accessing objects that have already been destroyed");
    }
    if (_commitlog) {
        co_await _commitlog->release();
    }
    if (_schema_commitlog) {
        co_await _schema_commitlog->release();
    }
    dblog.info("Shutting down system dirty memory manager");
    co_await _system_dirty_memory_manager.shutdown();
    dblog.info("Shutting down dirty memory manager");
    co_await _dirty_memory_manager.shutdown();
    dblog.info("Shutting down memtable controller");
    co_await _memtable_controller.shutdown();
    dblog.info("Stopping querier cache");
    co_await _querier_cache.stop();
    dblog.info("Closing user sstables manager");
    co_await _user_sstables_manager->close();
    dblog.info("Closing system sstables manager");
    co_await _system_sstables_manager->close();
    dblog.info("Stopping concurrency semaphores");
    co_await _reader_concurrency_semaphores_group.stop();
    co_await _view_update_read_concurrency_semaphores_group.stop();
    co_await _streaming_concurrency_sem.stop();
    co_await _compaction_concurrency_sem.stop();
    co_await _system_read_concurrency_sem.stop();
    dblog.info("Joining memtable update action");
    co_await _update_memtable_flush_static_shares_action.join();
}

future<> database::flush_all_memtables() {
    return _tables_metadata.parallel_for_each_table([] (table_id, lw_shared_ptr<table> table) {
        return table->flush_memtables();
    });
}

future<> database::flush(const sstring& ksname, const sstring& cfname) {
    auto& cf = find_column_family(ksname, cfname);
    return cf.flush();
}

future<> database::flush_table_on_all_shards(sharded<database>& sharded_db, table_id id) {
    return sharded_db.invoke_on_all([id] (replica::database& db) {
        if (db.column_family_exists(id)) {
            return db.find_column_family(id).flush();
        }
        return make_ready_future();
    });
}

future<> database::drop_cache_for_table_on_all_shards(sharded<database>& sharded_db, table_id id) {
    return sharded_db.invoke_on_all([id] (replica::database& db) {
        return db.find_column_family(id).get_row_cache().invalidate(row_cache::external_updater([] {}));
    });
}

future<> database::flush_table_on_all_shards(sharded<database>& sharded_db, std::string_view ks_name, std::string_view table_name) {
    return flush_table_on_all_shards(sharded_db, sharded_db.local().find_uuid(ks_name, table_name));
}

static future<> force_new_commitlog_segments(std::unique_ptr<db::commitlog>& cl1, std::unique_ptr<db::commitlog>& cl2) {
    co_await cl1->force_new_active_segment();
    if (cl2) {
        co_await cl2->force_new_active_segment();
    }
}

future<> database::flush_tables_on_all_shards(sharded<database>& sharded_db, std::vector<table_info> tables) {
    /**
     * #14870 
     * To ensure tests which use nodetool flush to force data
     * to sstables and do things post this get what they expect,
     * we do an extra call here and below, asking commitlog
     * to discard the currently active segment, This ensures we get 
     * as sstable-ish a universe as we can, as soon as we can.
    */
    if (utils::get_local_injector().enter("flush_tables_on_all_shards_table_drop")) {
        tables.push_back(table_info{});
    }
    return sharded_db.invoke_on_all([] (replica::database& db) {
        return force_new_commitlog_segments(db._commitlog, db._schema_commitlog);
    }).then([&, tables = std::move(tables)] {
        return parallel_for_each(tables, [&] (const auto& ti) {
            return flush_table_on_all_shards(sharded_db, ti.id);
        });
    });
}

future<> database::flush_keyspace_on_all_shards(sharded<database>& sharded_db, std::string_view ks_name) {
    // see above
    return sharded_db.invoke_on_all([] (replica::database& db) {
        return force_new_commitlog_segments(db._commitlog, db._schema_commitlog);
    }).then([&, ks_name] {
        auto& ks = sharded_db.local().find_keyspace(ks_name);
        return parallel_for_each(ks.metadata()->cf_meta_data(), [&] (auto& pair) {
            return flush_table_on_all_shards(sharded_db, pair.second->id());
        });
    });
}

future<> database::do_flush_all_tables(std::function<future<>(table&)> flush_table) {
    // see above
    dblog.info("Forcing new commitlog segment and flushing all tables");
    co_await _commitlog->force_new_active_segment();
    co_await get_tables_metadata().parallel_for_each_table([&flush_table] (table_id, lw_shared_ptr<table> t) {
        return flush_table(*t);
    });
    _all_tables_flushed_at = db_clock::now();
    co_await _commitlog->wait_for_pending_deletes();
    dblog.info("Forcing new commitlog segment and flushing all tables complete");
}

future<> database::flush_all_tables() {
    return do_flush_all_tables([] (table& t) {
        return t.flush();
    });
}

future<> database::flush_commitlog() {
    return do_flush_all_tables([] (table& t) {
        return t.flush_memtables();
    });
}

future<db_clock::time_point> database::get_all_tables_flushed_at(sharded<database>& sharded_db) {
    return sharded_db.map_reduce0([&] (const database& db) {
        return db._all_tables_flushed_at;
    }, db_clock::now(), [] (db_clock::time_point l, db_clock::time_point r) {
        return std::min(l, r);
    });
}

future<> database::drop_cache_for_keyspace_on_all_shards(sharded<database>& sharded_db, std::string_view ks_name) {
    auto& ks = sharded_db.local().find_keyspace(ks_name);
    return parallel_for_each(ks.metadata()->cf_meta_data(), [&] (auto& pair) {
        return drop_cache_for_table_on_all_shards(sharded_db, pair.second->id());
    });
}

future<> database::trigger_logstor_compaction_on_all_shards(sharded<database>& sharded_db, bool major) {
    return sharded_db.invoke_on_all([major] (replica::database& db) {
        return db.trigger_logstor_compaction(major);
    });
}

void database::trigger_logstor_compaction(bool major) {
    _tables_metadata.for_each_table([&] (table_id id, const lw_shared_ptr<table> tp) {
        if (tp->uses_logstor()) {
            tp->trigger_logstor_compaction();
        }
    });
}

// Memory reserved elsewhere on the shard is taken off the memtables' share of it. The threshold
// goes down, which makes the dirty memory manager flush, and goes back up when the memory is
// released.
//
// The threshold stops at a floor, because flushing cannot free reserved memory. Logstor is what
// reserves it today, and logstor tables do not write through the dirty memory manager, so the
// tables being squeezed are not the ones holding the memory. A threshold of zero is the worst
// case: the region group only clears at exactly zero dirty memory, which costs one full flush per
// write for as long as the reservation lasts.
void database::update_dirty_memory_threshold(size_t reserved_memory) {
    size_t available_memory = _dbcfg.available_memory > reserved_memory ? _dbcfg.available_memory - reserved_memory : 0;
    size_t threshold = available_memory * dirty_memory_threshold_fraction;
    const size_t floor = _dbcfg.available_memory * min_dirty_memory_threshold_fraction;

    const bool at_floor = threshold < floor;
    if (at_floor) {
        threshold = floor;
    }
    if (at_floor != _dirty_memory_threshold_at_floor) {
        _dirty_memory_threshold_at_floor = at_floor;
        if (at_floor) {
            dblog.warn("Memory reserved outside the memtables ({}) leaves them less than their minimum of {}; "
                       "holding their threshold there. Flushing cannot recover this memory.",
                       utils::to_hr_size(reserved_memory), utils::to_hr_size(floor));
        } else {
            dblog.info("Memory reserved outside the memtables ({}) no longer holds their threshold at its minimum.",
                       utils::to_hr_size(reserved_memory));
        }
    }

    _dirty_memory_manager.update_threshold(threshold);
}

void database::update_logstor_memory_usage() {
    if (!_logstor) {
        return;
    }
    const size_t logstor_memory = get_logstor_memory_usage();
    update_dirty_memory_threshold(logstor_memory);
    _logstor->update_total_memory_usage(logstor_memory);
}

size_t database::get_logstor_memory_usage() const {
    if (!_logstor) {
        return 0;
    }
    size_t m = 0;

    m += _logstor->get_memory_usage();

    get_tables_metadata().for_each_table([&m] (table_id, lw_shared_ptr<replica::table> table) {
        if (table->uses_logstor()) {
            m += table->get_logstor_memory_usage();
        }
    });

    return m;
}

size_t database::get_logstor_index_entries_memory_usage() const {
    if (!_logstor) {
        return 0;
    }
    size_t m = 0;

    get_tables_metadata().for_each_table([&m] (table_id, lw_shared_ptr<replica::table> table) {
        if (table->uses_logstor()) {
            m += table->get_logstor_index_entries_memory_usage();
        }
    });

    return m;
}

uint64_t database::get_logstor_disk_space_used() const {
    return _logstor ? _logstor->get_segment_manager().get_usage().segment_bytes_in_use : 0;
}

uint64_t database::logstor_space_on_disk() const {
    return _logstor ? _logstor->get_segment_manager().get_usage().space_on_disk : 0;
}

uint64_t database::disk_space_used() const {
    // The logstor part is the segments holding data, not every file logstor has allocated for them:
    // space that holds nothing is nobody's load, the same as for sstables, where the room left on
    // the filesystem is not counted either, and it lets the load follow the data down as compaction
    // gives segments back. The space of the files is reported on its own, by the disk usage metric
    // of the segment manager. The tables contribute only their sstables here, and their disk space
    // sums to a little less than this, by the segments holding records no group has taken yet.
    uint64_t sstable_bytes = 0;

    get_tables_metadata().for_each_table([&sstable_bytes] (table_id, lw_shared_ptr<replica::table> table) {
        // Clamped per table, the same as table::live_disk_space_used() does: the sums the sstable
        // sets keep are maintained incrementally, and a table whose counter has drifted below zero
        // must not subtract from the load of the node.
        sstable_bytes += uint64_t(table->get_stats().sstables_live_disk_space_used.clamped_to_zero().on_disk);
    });

    return get_logstor_disk_space_used() + sstable_bytes;
}

future<> database::snapshot_table_on_all_shards(sharded<database>& sharded_db, table_id uuid, sstring tag, db::snapshot_options opts, snapshot_callback ssc) {
    if (!opts.skip_flush) {
        co_await flush_table_on_all_shards(sharded_db, uuid);
    }
    auto table_shards = co_await get_table_on_all_shards(sharded_db, uuid);
    co_await snapshot_table_on_all_shards(sharded_db, table_shards, tag, opts, ssc);
}

future<> database::snapshot_tables_on_all_shards(sharded<database>& sharded_db, std::string_view ks_name, std::vector<sstring> table_names, sstring tag, db::snapshot_options opts, snapshot_callback ssc) {
    return parallel_for_each(table_names, [&sharded_db, ks_name, tag = std::move(tag), opts, &ssc] (auto& table_name) {
        auto uuid = sharded_db.local().find_uuid(ks_name, table_name);
        return snapshot_table_on_all_shards(sharded_db, uuid, tag, opts, ssc);
    });
}

future<> database::snapshot_keyspace_on_all_shards(sharded<database>& sharded_db, std::string_view ks_name, sstring tag, db::snapshot_options opts, snapshot_callback ssc) {
    auto& ks = sharded_db.local().find_keyspace(ks_name);
    co_await coroutine::parallel_for_each(ks.metadata()->cf_meta_data(), [&, tag = std::move(tag), opts] (const auto& pair) -> future<> {
        auto uuid = pair.second->id();
        co_await snapshot_table_on_all_shards(sharded_db, uuid, tag, opts, ssc);
    });
}

future<> database::truncate_table_on_all_shards(sharded<database>& sharded_db, sharded<db::system_keyspace>& sys_ks,
        sstring ks_name, sstring cf_name, std::optional<db_clock::time_point> truncated_at_opt, bool with_snapshot, std::optional<sstring> snapshot_name_opt) {
    auto uuid = sharded_db.local().find_uuid(ks_name, cf_name);
    auto table_shards = co_await get_table_on_all_shards(sharded_db, uuid);
    const bool persist_truncation_record = true;
    co_return co_await truncate_table_on_all_shards(sharded_db, sys_ks, table_shards, truncated_at_opt, with_snapshot, std::move(snapshot_name_opt), persist_truncation_record);
}

struct database::table_truncate_state {
    gate::holder holder;
    // This RP mark accounts for all data (includes memtable) generated until truncated_at.
    db::replay_position low_mark;
    db_clock::time_point truncated_at;
    bool persist_truncation_record;
    std::vector<compaction::compaction_reenabler> cres;
    std::vector<replica::logstor::compaction_reenabler> logstor_cres;
    bool did_flush;
};

future<> database::truncate_table_on_all_shards(sharded<database>& sharded_db, sharded<db::system_keyspace>& sys_ks,
        const global_table_ptr& table_shards, std::optional<db_clock::time_point> truncated_at_opt, bool with_snapshot, std::optional<sstring> snapshot_name_opt,
        bool persist_truncation_record) {
    auto& cf = *table_shards;
    auto s = cf.schema();

    // Schema tables changed commitlog domain at some point and this node will refuse to boot with
    // truncation record present for schema tables to protect against misinterpreting of replay positions.
    // Also, the replay_position returned by discard_sstables() may refer to old commit log domain.
    if (s->ks_name() == db::schema_tables::NAME) {
        throw std::runtime_error(format("Truncating of {}.{} is not allowed.", s->ks_name(), s->cf_name()));
    }

    if (!sharded_db.local().get_config().auto_snapshot()) {
        with_snapshot = false;
    }
    if (with_snapshot && !table_shards->get_storage_options().is_local_type()) {
        dblog.warn("Not snapshotting dropped/truncated table {}.{} despite auto_snapshot=true - table is not using local disk", s->ks_name(), s->cf_name());
        with_snapshot = false;
    }

    dblog.info("Truncating {}.{} {}snapshot", s->ks_name(), s->cf_name(), with_snapshot ? "with auto-" : "without ");

    std::vector<foreign_ptr<std::unique_ptr<table_truncate_state>>> table_states;
    table_states.resize(this_smp_shard_count());

    co_await coroutine::parallel_for_each(std::views::iota(0u, this_smp_shard_count()), [&] (unsigned shard) -> future<> {
        table_states[shard] = co_await smp::submit_to(shard, [&] () -> future<foreign_ptr<std::unique_ptr<table_truncate_state>>> {
            auto& cf = *table_shards;
            auto& views = table_shards.views();
            auto st = std::make_unique<table_truncate_state>();

            st->holder = cf.async_gate().hold();

            st->cres.reserve(1 + views.size());
            auto& db = sharded_db.local();
            auto& cm = db.get_compaction_manager();
            co_await cf.parallel_foreach_compaction_group_view([&cm, &st] (compaction::compaction_group_view& ts) -> future<> {
                st->cres.emplace_back(co_await cm.stop_and_disable_compaction("truncate", ts));
            });
            co_await coroutine::parallel_for_each(views, [&] (lw_shared_ptr<replica::table> v) -> future<> {
                co_await v->parallel_foreach_compaction_group_view([&cm, &st] (compaction::compaction_group_view& ts) -> future<> {
                    st->cres.emplace_back(co_await cm.stop_and_disable_compaction("truncate", ts));
                });
            });
            // for logstor tables, we disable compaction only after the flush. see below.

            co_return make_foreign(std::move(st));
        });
    });

    co_await utils::get_local_injector().inject("truncate_compaction_disabled_wait", utils::wait_for_message{std::chrono::minutes{5}}, false);

    const auto should_flush = with_snapshot;
    dblog.trace("{} {}.{} and views on all shards", should_flush ? "Flushing" : "Clearing", s->ks_name(), s->cf_name());
    auto flush_or_clear = [should_flush] (replica::table& cf) {
            if (should_flush && cf.can_flush()) {
                return cf.flush_memtables();
            } else {
                return cf.clear();
            }
        };
    co_await sharded_db.invoke_on_all([&] (replica::database& db) -> future<> {
        unsigned shard = this_shard_id();
        auto& cf = *table_shards;
        auto& views = table_shards.views();
        auto& st = *table_states[shard];

        // Force mutations coming in to re-acquire higher rp:s
        // This creates a "soft" ordering, in that we will guarantee that
        // any sstable written _after_ we issue the flush below will
        // only have higher rp:s than we will get from the discard_sstables
        // call.
        st.low_mark = cf.set_low_replay_position_mark();

        co_await flush_or_clear(cf);
        co_await coroutine::parallel_for_each(views, [&] (lw_shared_ptr<replica::table> v) -> future<> {
            co_await flush_or_clear(*v);
        });
        if (cf.uses_logstor()) {
            // flush and only then disable the compaction. flush writes to new segments, and the compaction
            // is what generates free segments for new writes.
            co_await cf.flush_separator();
            auto& logstor_cm = cf.get_logstor_compaction_manager();
            co_await cf.parallel_foreach_logstor_compaction_group([&logstor_cm, &st] (replica::compaction_group& cg) -> future<> {
                st.logstor_cres.emplace_back(co_await logstor_cm.disable_compaction(cg.as_logstor_group()));
            });
        }
        // Since writes could be appended to active memtable between getting low_mark above
        // and flush, the low_mark has to be adjusted to account for those writes, where
        // memtable was flushed with a higher replay position than the one obtained above.
        st.low_mark = std::max(st.low_mark, cf.highest_flushed_replay_position());
        // truncated_at is a time point that describes both the truncation time, and also
        // serves as a filter, where a sstable is only filtered in if it was created before
        // the truncated_at. The reason for saving it right after flush, is to prevent a
        // sstable created after we're done here in this shard from being included, since
        // different shards might have different pace.
        st.truncated_at = truncated_at_opt.value_or(db_clock::now());
        st.did_flush = should_flush;
        st.persist_truncation_record = persist_truncation_record;
    });
    co_await utils::get_local_injector().inject("database_truncate_wait", utils::wait_for_message(1min));

    if (with_snapshot) {
        auto truncated_at = truncated_at_opt.value_or(db_clock::now());
        auto name = snapshot_name_opt.value_or(
            format("{:d}-{}", truncated_at.time_since_epoch().count(), cf.schema()->cf_name()));
        auto ttl = sharded_db.local().get_config().auto_snapshot_ttl();
        db::snapshot_options opts;
        if (ttl) {
            // Add one second to compensate for created_at being truncated
            // to second resolution, ensuring the snapshot lives for at least
            // auto_snapshot_ttl seconds.
            opts.expires_at = opts.created_at + (ttl + 1) * 1s;
        }
        co_await snapshot_table_on_all_shards(sharded_db, table_shards, name, opts);
    }

    co_await sharded_db.invoke_on_all([&] (database& db) {
        auto shard = this_shard_id();
        auto& cf = *table_shards;
        auto& views = table_shards.views();
        auto& st = *table_states[shard];

        return db.truncate(sys_ks.local(), cf, views, st);
    });
    dblog.info("Truncated {}.{}", s->ks_name(), s->cf_name());
}

future<> database::truncate(db::system_keyspace& sys_ks, column_family& cf, std::vector<lw_shared_ptr<replica::table>>& views, const table_truncate_state& st) {
    dblog.trace("Truncating {}.{} on shard", cf.schema()->ks_name(), cf.schema()->cf_name());

    const auto uuid = cf.schema()->id();
    const auto truncated_at = st.truncated_at;

    dblog.debug("Discarding sstable data for truncated CF + indexes");
    // TODO: notify truncation

    if (cf.uses_logstor()) {
        co_await cf.discard_logstor_segments();
        update_logstor_memory_usage();
    }

    db::replay_position rp = co_await cf.discard_sstables(truncated_at);
    // TODO: indexes.
    // Note: since discard_sstables was changed to only count tables owned by this shard,
    // we can get zero rp back. Changed SCYLLA_ASSERT, and ensure we save at least low_mark.
    // #6995 - the SCYLLA_ASSERT below was broken in c2c6c71 and remained so for many years. 
    // We nowadays do not flush tables with sstables but autosnapshot=false. This means
    // the low_mark assertion does not hold, because we maybe/probably never got around to 
    // creating the sstables that would create them.
    //
    // What we want to assert is that only data generated until truncation time was included,
    // since we don't want to leave behind data on disk with RP lower than the one we set
    // in the truncation table.
    if (st.did_flush && rp != db::replay_position() && st.low_mark < rp) {
        dblog.warn("Data in table {}.{} is written after truncation time and was incorrectly truncated. truncated_at: {} low_mark: {} rp: {}",
                    cf.schema()->ks_name(), cf.schema()->cf_name(), truncated_at, st.low_mark, rp);
    }
    if (rp == db::replay_position()) {
        // If this shard had no mutations, st.low_mark will be an empty, default constructed
        // replay_position. This is a problem because an empty replay_position has the shard_id
        // part of segment_id set to 0, even though we may be running on a shard other than
        // shard 0. In that case, we will save the empty low_mark as a replay position into
        // system.truncated with an incorrect shard number, which could overwrite the replay
        // position of the actual shard 0. So, we fix the problem by creating a replay position
        // with the correct shard_id and 0 for base_id and position
        if (st.low_mark == db::replay_position()) {
            rp = db::replay_position(this_shard_id(), 0, 0);
        } else {
            rp = st.low_mark;
        }
    }
    co_await coroutine::parallel_for_each(views, [&sys_ks, &st, truncated_at] (lw_shared_ptr<replica::table> v) -> future<> {
            db::replay_position rp = co_await v->discard_sstables(truncated_at);
            if (st.persist_truncation_record) {
                co_await sys_ks.save_truncation_record(*v, truncated_at, rp);
            }
    });
    // save_truncation_record() may actually fail after we cached the truncation time
    // but this is not be worse that if failing without caching: at least the correct time
    // will be available until next reboot and a client will have to retry truncation anyway.
    cf.set_truncation_time(truncated_at);
    if (st.persist_truncation_record) {
        co_await sys_ks.save_truncation_record(cf, truncated_at, rp);
    }

    auto& gc_state = get_compaction_manager().get_shared_tombstone_gc_state();
    gc_state.drop_repair_history_for_table(uuid);
}

const sstring& database::get_snitch_name() const {
    return _cfg.endpoint_snitch();
}

future<dht::token_range_vector> database::get_keyspace_local_ranges(locator::static_effective_replication_map_ptr erm) {
    co_return co_await erm->get_ranges(erm->get_topology().my_host_id());
}

/*!
 * \brief a helper function that gets a table name and returns a prefix
 * of the directory name of the table.
 */
static sstring get_snapshot_table_dir_prefix(const sstring& table_name) {
    return table_name + "-";
}

std::pair<sstring, table_id> parse_table_directory_name(const sstring& directory_name) {
    // cf directory is of the form: 'cf_name-uuid'
    // uuid is assumed to be exactly 32 hex characters wide.
    constexpr size_t uuid_size = 32;
    utils::signed_size_t pos = directory_name.size() - uuid_size - 1;
    if (pos <= 0 || directory_name[pos] != '-') {
        on_internal_error(dblog, format("table directory entry name '{}' is invalid: no '-' separator found at pos {}", directory_name, pos));
    }
    return std::make_pair(directory_name.substr(0, pos), table_id(utils::UUID(directory_name.substr(pos + 1))));
}

future<std::unordered_map<sstring, database::snapshot_details>> database::get_snapshot_details(db::with_snapshot_times wst) {
    std::vector<sstring> data_dirs = _cfg.data_file_directories();
    std::unordered_map<sstring, snapshot_details> details;

    for (auto& datadir : data_dirs) {
        co_await lister::scan_dir(fs::path{datadir}, lister::dir_entry_types::of<directory_entry_type::directory>(), [&details, wst] (fs::path parent_dir, directory_entry de) -> future<> {
            // KS directory
            sstring ks_name = de.name;

            co_return co_await lister::scan_dir(parent_dir / de.name, lister::dir_entry_types::of<directory_entry_type::directory>(), [&details, wst, ks_name = std::move(ks_name)] (fs::path parent_dir, directory_entry de) -> future<> {
                // CF directory
                auto cf_dir = parent_dir / de.name;

                // Skip tables with no snapshots.
                // Also, skips non-keyspace parent_dir (e.g. commitlog or view_hints directories)
                // that may also be present under the data directory alongside keyspaces
                if (!co_await file_exists((cf_dir / sstables::snapshots_dir).native())) {
                    co_return;
                }

                auto cf_name_and_uuid = parse_table_directory_name(de.name);
                co_return co_await lister::scan_dir(cf_dir / sstables::snapshots_dir, lister::dir_entry_types::of<directory_entry_type::directory>(), [&details, wst, &ks_name, &cf_name = cf_name_and_uuid.first, &cf_dir] (fs::path parent_dir, directory_entry de) -> future<> {
                    auto snapshot_name = de.name;
                    auto cf_details = co_await table::get_snapshot_details(parent_dir / snapshot_name, cf_dir, wst);
                    details[snapshot_name].emplace_back(ks_name, cf_name, std::move(cf_details));
                });
            });
        });
    }

    co_return details;
}

future<std::optional<std::filesystem::path>> database::find_snapshot_dir(sstring ks_name, sstring table_name, sstring tag) {
    // The table may have been dropped (and possibly recreated) after the
    // snapshot was taken. Its data directory '<keyspace>/<table>-<uuid>' is kept
    // on disk as long as it holds snapshots, so scan for a '<table>-<uuid>'
    // directory that contains 'snapshots/<tag>' and return the first match.
    auto table_dir_prefix = get_snapshot_table_dir_prefix(table_name);
    for (const auto& datadir : _cfg.data_file_directories()) {
        auto ks_dir = fs::path(datadir) / ks_name;
        if (!co_await file_exists(ks_dir.native())) {
            continue;
        }
        auto table_dir_lister = directory_lister(ks_dir, lister::dir_entry_types::of<directory_entry_type::directory>(),
                lister::filter_type([&table_dir_prefix] (const fs::path&, const directory_entry& de) {
                    return de.name.starts_with(table_dir_prefix);
                }));
        auto snapshot_dir = co_await with_closeable(std::move(table_dir_lister), [&] (directory_lister& lister) -> future<std::optional<fs::path>> {
            while (auto table_ent = co_await lister.get()) {
                auto candidate = ks_dir / table_ent->name / sstables::snapshots_dir / tag;
                auto file_type_opt = co_await engine().file_type(candidate.native(), follow_symlink::no);
                if (file_type_opt && *file_type_opt == directory_entry_type::directory) {
                    co_return candidate;
                }
            }
            co_return std::nullopt;
        });
        if (snapshot_dir) {
            co_return snapshot_dir;
        }
    }
    co_return std::nullopt;
}

// For the filesystem operations, this code will assume that all keyspaces are visible in all shards
// (as we have been doing for a lot of the other operations, like the snapshot itself).
future<> database::clear_snapshot(sstring tag, std::vector<sstring> keyspace_names, const sstring& table_name) {
    std::vector<sstring> data_dirs = _cfg.data_file_directories();
    std::unordered_set<sstring> ks_names_set(keyspace_names.begin(), keyspace_names.end());
    auto table_name_param = table_name;

    // if specific keyspaces names were given - filter only these keyspaces directories
    auto filter = ks_names_set.empty()
            ? lister::filter_type([] (const fs::path&, const directory_entry&) { return true; })
            : lister::filter_type([&] (const fs::path&, const directory_entry& dir_entry) {
                return ks_names_set.contains(dir_entry.name);
            });

    // if specific table name was given - filter only these table directories
    auto table_filter = table_name.empty()
            ? lister::filter_type([] (const fs::path&, const directory_entry& dir_entry) { return true; })
            : lister::filter_type([table_name = get_snapshot_table_dir_prefix(table_name)] (const fs::path&, const directory_entry& dir_entry) {
                return dir_entry.name.find(table_name) == 0;
            });

    co_await coroutine::parallel_for_each(data_dirs, [&, this] (const sstring& parent_dir) {
        return async([&] {
            //
            // The keyspace data directories and their snapshots are arranged as follows:
            //
            //  <data dir>
            //  |- <keyspace name1>
            //  |  |- <column family name1>
            //  |     |- snapshots
            //  |        |- <snapshot name1>
            //  |          |- <snapshot file1>
            //  |          |- <snapshot file2>
            //  |          |- ...
            //  |        |- <snapshot name2>
            //  |        |- ...
            //  |  |- <column family name2>
            //  |  |- ...
            //  |- <keyspace name2>
            //  |- ...
            //
            auto data_dir = fs::path(parent_dir);
            auto data_dir_lister = directory_lister(data_dir, lister::dir_entry_types::of<directory_entry_type::directory>(), filter);
            auto close_data_dir_lister = deferred_close(data_dir_lister);
            dblog.debug("clear_snapshot: listing data dir {} with filter={}", data_dir, ks_names_set.empty() ? "none" : fmt::format("{}", ks_names_set));
            while (auto ks_ent = data_dir_lister.get().get()) {
                auto ks_name = ks_ent->name;
                auto ks_dir = data_dir / ks_name;
                auto ks_dir_lister = directory_lister(ks_dir, lister::dir_entry_types::of<directory_entry_type::directory>(), table_filter);
                auto close_ks_dir_lister = deferred_close(ks_dir_lister);
                dblog.debug("clear_snapshot: listing keyspace dir {} with filter={}", ks_dir, table_name_param.empty() ? "none" : fmt::format("{}", table_name_param));
                while (auto table_ent = ks_dir_lister.get().get()) {
                    auto table_dir = ks_dir / table_ent->name;
                    auto snapshots_dir = table_dir / sstables::snapshots_dir;
                    auto has_snapshots = file_exists(snapshots_dir.native()).get();
                    if (has_snapshots) {
                        if (tag.empty()) {
                            dblog.info("Removing {}", snapshots_dir);
                            recursive_remove_directory(std::move(snapshots_dir)).get();
                            has_snapshots = false;
                        } else {
                            // if specific snapshots tags were given - filter only these snapshot directories
                            auto snapshots_dir_lister = directory_lister(snapshots_dir, lister::dir_entry_types::of<directory_entry_type::directory>());
                            auto close_snapshots_dir_lister = deferred_close(snapshots_dir_lister);
                            dblog.debug("clear_snapshot: listing snapshots dir {} with filter={}", snapshots_dir, tag);
                            has_snapshots = false;  // unless other snapshots are found
                            while (auto snapshot_ent = snapshots_dir_lister.get().get()) {
                                if (snapshot_ent->name == tag) {
                                    auto snapshot_dir = snapshots_dir / snapshot_ent->name;
                                    dblog.info("Removing {}", snapshot_dir);
                                    recursive_remove_directory(std::move(snapshot_dir)).get();
                                } else {
                                    has_snapshots = true;
                                }
                            }
                        }
                    } else {
                        dblog.debug("clear_snapshot: {} not found", snapshots_dir);
                    }
                    // zap the table directory if the table is dropped
                    // and has no remaining snapshots
                    if (!has_snapshots) {
                        auto [cf_name, cf_uuid] = parse_table_directory_name(table_ent->name);
                        auto id_opt = _tables_metadata.get_table_id_if_exists(std::make_pair(ks_name, cf_name));
                        auto dropped = !id_opt || (cf_uuid != id_opt);
                        if (dropped) {
                            remove_dropped_table_dir(ks_name, cf_uuid, table_dir).get();
                        }
                    }
                }
            }
        });
    });
}

future<> database::remove_dropped_table_dir(sstring ks_name, table_id id, fs::path table_dir) {
    // The sstables manager is chosen by the name of the keyspace, as it is
    // when the table is created and dropped. The choice doesn't change the
    // result: the users of the directories of every table are tracked in one
    // place, which every sstables manager asks.
    auto unused = co_await get_sstables_manager(ks_name).remove_table_directory_if_unused(id, table_dir);
    if (!unused) {
        // The table may still be running: drop table removes it from the
        // metadata before it truncates and stops it. Or callers may still
        // hold sstables of the table, and need their files. Drop table marks
        // the directories as dropped once the table is stopped, and the last
        // user removes the directory then. No other clear_snapshot() is
        // needed for that. Only if drop table failed, the directory stays
        // until a later clear_snapshot().
        dblog.info("Leaving dropped table dir {} behind, because it is in use", table_dir);
    }
}

future<> database::flush_non_system_column_families() {
    auto non_system_cfs = get_tables_metadata().filter([this] (auto uuid_and_cf) {
        auto cf = uuid_and_cf.second;
        auto& ks = cf->schema()->ks_name();
        return !is_system_keyspace(ks) && !_cfg.extensions().is_extension_internal_keyspace(ks);
    });
    // count CFs first
    auto total_cfs = std::ranges::distance(non_system_cfs);
    _drain_progress.total_cfs = total_cfs;
    _drain_progress.remaining_cfs = total_cfs;
    // flush
    dblog.info("Flushing non-system tables");
    return parallel_for_each(non_system_cfs, [this] (auto&& uuid_and_cf) {
        auto cf = uuid_and_cf.second;
        if (auto n = cf->streams_in_progress()) {
            dblog.info("Waiting for {} in-flight streams to {}.{} before flushing it", n, cf->schema()->ks_name(), cf->schema()->cf_name());
        }
        // A write landing after the flush would be flushed again when the table
        // closes, and a stream still running would seal its sstable then. On
        // object storage both need the sstables registry that system_keyspace
        // shutdown unplugs.
        return when_all_succeed(cf->close_writes(), cf->close_streams()).discard_result().then([cf] {
            return cf->flush();
        }).then([this] {
            _drain_progress.remaining_cfs--;
        });
    }).finally([] {
        dblog.info("Flushed non-system tables");
    });
}

future<> database::flush_system_column_families() {
    auto system_cfs = get_tables_metadata().filter([this] (auto uuid_and_cf) {
        auto cf = uuid_and_cf.second;
        auto& ks = cf->schema()->ks_name();
        return is_system_keyspace(ks) || _cfg.extensions().is_extension_internal_keyspace(ks);
    });
    dblog.info("Flushing system tables");
    return parallel_for_each(system_cfs, [] (auto&& uuid_and_cf) {
        auto cf = uuid_and_cf.second;
        return cf->flush();
    }).finally([] {
        dblog.info("Flushed system tables");
    });
}

future<> database::drain() {
    auto b = defer([this] noexcept { _stop_barrier.abort(); });
    // Interrupt on going compaction and shutdown to prevent further compaction
    co_await _compaction_manager.drain();

    // flush the system ones after all the rest are done, just in case flushing modifies any system state
    // like CASSANDRA-5151. don't bother with progress tracking since system data is tiny.
    co_await _stop_barrier.arrive_and_wait();
    co_await flush_non_system_column_families();
    co_await _stop_barrier.arrive_and_wait();
    co_await utils::get_local_injector().inject("database_drain_after_user_flush", utils::wait_for_message(5min));
    co_await flush_system_column_families();
    co_await _stop_barrier.arrive_and_wait();
    co_await _commitlog->shutdown();
    if (_schema_commitlog) {
        co_await _schema_commitlog->shutdown();
    }
    b.cancel();
}

void database::tables_metadata::add_table_helper(database& db, keyspace& ks, table& cf, schema_ptr s) {
    // A table needs to be added atomically.
    auto id = s->id();
    ks.add_or_update_column_family(s);
    auto remove_cf1 = defer([&] () noexcept { ks.metadata()->remove_column_family(s); });
    // A table will be removed via weak pointer and destructors.
    s->registry_entry()->set_table(cf.weak_from_this());

    _column_families.emplace(id, s->table().shared_from_this());
    auto remove_cf2 = defer([&] () noexcept {
        _column_families.erase(s->id());
    });
    _ks_cf_to_uuid.emplace(std::make_pair(s->ks_name(), s->cf_name()), id);
    auto remove_cf3 = defer([&] () noexcept {
        _ks_cf_to_uuid.erase(std::make_pair(s->ks_name(), s->cf_name()));
    });

    // MVs/SIs, CDC Log table - are located in the same keyspace as the associated user table
    // audit - is not an internal keyspace in the sens of data_dictionary::keyspace::is_internal
    // cql tracing - is part of system_traces that is an internal keyspace but we want to reject
    const bool eligible = !ks.as_data_dictionary().is_internal()
                          || ks.metadata()->name() == tracing::trace_keyspace_helper::KEYSPACE_NAME;
    cf.set_eligible_to_write_rejection_on_critical_disk_utilization(eligible);

    if (s->is_view()) {
        db.find_column_family(s->view_info()->base_id()).add_or_update_view(view_ptr(s));
    }
    auto remove_view = defer([&] () noexcept {
        if (s->is_view()) {
            try {
                db.find_column_family(s->view_info()->base_id()).remove_view(view_ptr(s));
            } catch (no_such_column_family&) {
                // Drop view mutations received after base table drop.
            }
        }
    });

    remove_cf1.cancel();
    remove_cf2.cancel();
    remove_cf3.cancel();
    remove_view.cancel();
}

void database::tables_metadata::remove_table_helper(database& db, keyspace& ks, table& cf, schema_ptr s) {
    // A table needs to be removed atomically.
    _column_families.erase(s->id());
    _ks_cf_to_uuid.erase(std::make_pair(s->ks_name(), s->cf_name()));
    ks.metadata()->remove_column_family(s);
    if (s->is_view()) {
        try {
            db.find_column_family(s->view_info()->base_id()).remove_view(view_ptr(s));
        } catch (no_such_column_family&) {
            // Drop view mutations received after base table drop.
        }
    }
}

size_t database::tables_metadata::size() const noexcept {
    return _column_families.size();
}

future<rwlock::holder> database::tables_metadata::hold_write_lock() {
    co_return co_await _cf_lock.hold_write_lock();
}

void database::tables_metadata::add_table(database& db, keyspace& ks, table& cf, schema_ptr s) {
    SCYLLA_ASSERT(!_cf_lock.try_write_lock()); // lock should be acquired before the call
    add_table_helper(db, ks, cf, s);
}

void database::tables_metadata::remove_table(database& db, table& cf) noexcept {
    SCYLLA_ASSERT(!_cf_lock.try_write_lock()); // lock should be acquired before the call
    try {
        auto s = cf.schema();
        auto& ks = db.find_keyspace(s->ks_name());
        remove_table_helper(db, ks, cf, s);
    } catch (...) {
        on_fatal_internal_error(dblog, format("tables_metadata::remove_cf: {:t}", std::current_exception()));
    }
}

table& database::tables_metadata::get_table(table_id id) const {
    return *_column_families.at(id);
}

lw_shared_ptr<table> database::tables_metadata::get_table_if_exists(table_id id) const {
    if (auto it = _column_families.find(id); it != _column_families.end()) {
        return it->second;
    }
    return nullptr;
}

table_id database::tables_metadata::get_table_id_if_exists(const std::pair<std::string_view, std::string_view>& kscf) const {
    if (auto it = _ks_cf_to_uuid.find(kscf); it != _ks_cf_to_uuid.end()) {
        return it->second;
    }
    return table_id::create_null_id();
}

bool database::tables_metadata::contains(table_id id) const {
    return _column_families.contains(id);
}

bool database::tables_metadata::contains(std::pair<std::string_view, std::string_view> kscf) const {
    return _ks_cf_to_uuid.contains(kscf);
}

void database::tables_metadata::for_each_table(std::function<void(table_id, lw_shared_ptr<table>)> f) const {
    for (auto& [id, table]: _column_families) {
        f(id, table);
    }
}

void database::tables_metadata::for_each_table_id(std::function<void(const ks_cf_t&, table_id)> f) const {
    for (auto& [kscf, id]: _ks_cf_to_uuid) {
        f(kscf, id);
    }
}

future<> database::tables_metadata::for_each_table_gently(std::function<future<>(table_id, lw_shared_ptr<table>)> f) {
    auto holder = co_await _cf_lock.hold_read_lock();
    for (auto& [id, table]: _column_families) {
        co_await f(id, table);
    }
}

future<> database::tables_metadata::parallel_for_each_table(std::function<future<>(table_id, lw_shared_ptr<table>)> f) {
    auto holder = co_await _cf_lock.hold_read_lock();
    co_await coroutine::parallel_for_each(_column_families, [f = std::move(f)] (auto& table) {
        return f(table.first, table.second);
    });
}

const std::unordered_map<table_id, lw_shared_ptr<table>> database::tables_metadata::get_column_families_copy() const {
    return _column_families;
}

data_dictionary::database
database::as_data_dictionary() const {
    static constinit data_dictionary_impl _impl;
    return _impl.wrap(*this);
}

void database::plug_system_keyspace(db::system_keyspace& sys_ks) noexcept {
    _compaction_manager.plug_system_keyspace(sys_ks);
    _large_data_handler->plug_system_keyspace(sys_ks);
    _corrupt_data_handler->plug_system_keyspace(sys_ks);
    _user_sstables_manager->plug_sstables_registry(std::make_unique<db::system_keyspace_sstables_registry>(sys_ks));
}

future<> database::unplug_system_keyspace() noexcept {
    _user_sstables_manager->unplug_sstables_registry();
    co_await _compaction_manager.unplug_system_keyspace();
    co_await _large_data_handler->unplug_system_keyspace();
    co_await _corrupt_data_handler->unplug_system_keyspace();
}

void database::plug_view_update_generator(db::view::view_update_generator& generator) noexcept {
    _view_update_generator = generator.shared_from_this();
}

void database::unplug_view_update_generator() noexcept {
    _view_update_generator = nullptr;
}

void database::plug_snapshot_ctl(db::snapshot_ctl& snapshot_ctl) noexcept {
    _snapshot_ctl = &snapshot_ctl;
}

void database::unplug_snapshot_ctl() noexcept {
    _snapshot_ctl = nullptr;
}

} // namespace replica

streaming_reader_lifecycle_policy::streaming_reader_lifecycle_policy(sharded<replica::database>& db, table_id table_id, gc_clock::time_point compaction_time)
    : _db(db)
    , _table_id(table_id)
    , _compaction_time(compaction_time)
    , _contexts(this_smp_shard_count()) {
}

mutation_reader streaming_reader_lifecycle_policy::create_reader(
    schema_ptr schema,
    reader_permit permit,
    const dht::partition_range& range,
    const query::partition_slice& slice,
    tracing::trace_state_ptr,
    mutation_reader::forwarding fwd_mr) {
    const auto shard = this_shard_id();
    auto& cf = _db.local().find_column_family(schema);

    _contexts[shard].range = make_foreign(make_lw_shared<const dht::partition_range>(range));
    _contexts[shard].read_operation = make_foreign(std::make_unique<utils::phased_barrier::operation>(cf.read_in_progress()));
    _contexts[shard].semaphore = &cf.streaming_read_concurrency_semaphore();

    return cf.make_streaming_reader(std::move(schema), std::move(permit), *_contexts[shard].range, slice, fwd_mr, _compaction_time);
}

const dht::partition_range* streaming_reader_lifecycle_policy::get_read_range() const {
    const auto shard = this_shard_id();
    return _contexts[shard].range.get();
}

void streaming_reader_lifecycle_policy::update_read_range(lw_shared_ptr<const dht::partition_range> range) {
    const auto shard = this_shard_id();
    _contexts[shard].range = make_foreign(std::move(range));
}

future<> streaming_reader_lifecycle_policy::destroy_reader(stopped_reader reader) noexcept {
    auto ctx = std::move(_contexts[this_shard_id()]);
    auto reader_opt = ctx.semaphore->unregister_inactive_read(std::move(reader.handle));
    if  (!reader_opt) {
        return make_ready_future<>();
    }
    return reader_opt->close().finally([ctx = std::move(ctx)] {});
}

reader_concurrency_semaphore& streaming_reader_lifecycle_policy::semaphore() {
    const auto shard = this_shard_id();
    if (!_contexts[shard].semaphore) {
        auto& cf = _db.local().find_column_family(_table_id);
        _contexts[shard].semaphore = &cf.streaming_read_concurrency_semaphore();
    }
    return *_contexts[shard].semaphore;
}

future<reader_permit> streaming_reader_lifecycle_policy::obtain_reader_permit(schema_ptr schema, const char* const description, db::timeout_clock::time_point timeout, tracing::trace_state_ptr trace_ptr) {
    auto& cf = _db.local().find_column_family(_table_id);
    return semaphore().obtain_permit(schema, description, cf.estimate_read_memory_cost(), timeout, std::move(trace_ptr));
}

mutation_reader make_multishard_streaming_reader(sharded<replica::database>& db,
        schema_ptr schema, reader_permit permit,
        std::function<std::optional<dht::partition_range>()> range_generator,
        gc_clock::time_point compaction_time,
        std::optional<size_t> multishard_reader_buffer_size,
        read_ahead read_ahead) {

    auto& table = db.local().find_column_family(schema);
    auto erm = table.get_effective_replication_map();
    auto ms = mutation_source([&db, erm, compaction_time, multishard_reader_buffer_size, read_ahead] (schema_ptr s,
            reader_permit permit,
            const dht::partition_range& pr,
            const query::partition_slice& ps,
            tracing::trace_state_ptr trace_state,
            streamed_mutation::forwarding,
            mutation_reader::forwarding fwd_mr) {
        auto table_id = s->id();
        const auto buffer_hint = multishard_reader_buffer_hint(multishard_reader_buffer_size.has_value());
        auto rd = make_multishard_combining_reader(seastar::make_shared<streaming_reader_lifecycle_policy>(db, table_id, compaction_time),
                std::move(s), erm, std::move(permit), pr, ps, std::move(trace_state), fwd_mr, buffer_hint, read_ahead);
        if (multishard_reader_buffer_size) {
            rd.set_max_buffer_size(*multishard_reader_buffer_size);
        }
        return rd;
    });
    auto&& full_slice = schema->full_slice();
    return make_multi_range_reader(schema, std::move(permit), std::move(ms),
            std::move(range_generator), std::move(full_slice), {}, mutation_reader::forwarding::no);
}

mutation_reader make_multishard_streaming_reader(sharded<replica::database>& db,
        schema_ptr schema,
        reader_permit permit,
        const dht::partition_range& range,
        gc_clock::time_point compaction_time,
        std::optional<size_t> multishard_reader_buffer_size,
        read_ahead read_ahead)
{
    const auto table_id = schema->id();
    const auto& full_slice = schema->full_slice();
    auto erm = db.local().find_column_family(schema).get_effective_replication_map();
    auto rd = make_multishard_combining_reader(
        seastar::make_shared<streaming_reader_lifecycle_policy>(db, table_id, compaction_time),
        std::move(schema),
        std::move(erm),
        std::move(permit),
        range,
        full_slice,
        {},
        mutation_reader::forwarding::no,
        multishard_reader_buffer_hint(multishard_reader_buffer_size.has_value()),
        read_ahead);
    if (multishard_reader_buffer_size) {
        rd.set_max_buffer_size(*multishard_reader_buffer_size);
    }
    return rd;
}

namespace {

// Delegates to a reader and keeps `T` alive for as long as the reader.
template <typename T>
class holding_reader : public delegating_reader {
    T _held;
public:
    holding_reader(mutation_reader underlying, T held)
        : delegating_reader(std::move(underlying))
        , _held(std::move(held)) {
    }
};

template <typename T>
mutation_reader make_holding_reader(mutation_reader underlying, T held) {
    return make_mutation_reader<holding_reader<T>>(std::move(underlying), std::move(held));
}

// The parts of `ranges` within `range`.
dht::partition_range_vector intersect_ranges(const dht::partition_range_vector& ranges,
        const dht::partition_range& range,
        const dht::ring_position_comparator& cmp) {
    dht::partition_range_vector ret;
    for (const auto& r : ranges) {
        if (auto i = r.intersection(range, cmp)) {
            ret.push_back(std::move(*i));
        }
    }
    return ret;
}

// What a tablet's reader on its shard must keep alive.
struct tablet_read_state {
    dht::partition_range_vector ranges;
    // Spans all of `ranges`: the range of the evictable reader.
    dht::partition_range span;
    utils::phased_barrier::operation read_op;
};

// The requested ranges within one tablet, and the shard that reads it.
struct tablet_read {
    shard_id shard;
    dht::partition_range_vector ranges;
};

// Reads a tablet-based table's ranges from all shards, one tablet at a time.
class tablet_streaming_reader : public mutation_reader::impl {
    sharded<replica::database>& _db;
    // Keeps the tablet-to-shard assignment the reads rely on valid, and
    // makes topology changes wait for the reader.
    locator::effective_replication_map_ptr _keep_alive_erm;
    gc_clock::time_point _compaction_time;
    std::optional<size_t> _buffer_size;
    std::vector<tablet_read> _tablets;
    size_t _next_tablet = 0;
    mutation_reader_opt _current;

    future<mutation_reader> open(const tablet_read& t) {
        auto remote = co_await _db.invoke_on(t.shard,
                [gs = global_schema_ptr(_schema), &remote_ranges = t.ranges, compaction_time = _compaction_time, buffer_size = _buffer_size] (replica::database& db)
                        -> future<foreign_ptr<std::unique_ptr<mutation_reader>>> {
            auto s = co_await gs.get(db::no_timeout);
            // Copy here, so that the copy is allocated on this shard.
            auto ranges = remote_ranges;
            auto& cf = db.find_column_family(s);
            auto permit = co_await cf.streaming_read_concurrency_semaphore().obtain_permit(s, "tablet-streaming-reader",
                    cf.estimate_read_memory_cost(), db::no_timeout, {});
            auto span = dht::partition_range(ranges.front().start(), ranges.back().end());
            auto state = make_lw_shared<tablet_read_state>(std::move(ranges), std::move(span), cf.read_in_progress());
            // Called with the span, or after eviction with the rest of it.
            // Owned by the evictable reader, the factory also keeps `state`
            // alive for as long as that reader, which refers to its span.
            // After an eviction in the middle of a partition, the slice skips the
            // rows of that partition which were already read.
            auto ms = mutation_source([&cf, state, compaction_time, buffer_size] (schema_ptr s, reader_permit permit, const dht::partition_range& range,
                    const query::partition_slice& slice, tracing::trace_state_ptr, streamed_mutation::forwarding, mutation_reader::forwarding) {
                // The multi-range reader refers to its ranges, so keep them with it.
                auto ranges = make_lw_shared<const dht::partition_range_vector>(
                        intersect_ranges(state->ranges, range, dht::ring_position_comparator(*s)));
                auto rd = cf.make_streaming_reader(s, std::move(permit), *ranges, compaction_time, &slice);
                if (buffer_size) {
                    rd.set_max_buffer_size(*buffer_size);
                }
                return make_holding_reader(std::move(rd), std::move(ranges));
            });
            auto rd = make_auto_paused_evictable_reader(std::move(ms), s, std::move(permit), state->span, s->full_slice(), {},
                    mutation_reader::forwarding::no);
            co_return make_foreign(std::make_unique<mutation_reader>(std::move(rd)));
        });
        co_return make_foreign_reader(_schema, _permit, std::move(remote));
    }
public:
    tablet_streaming_reader(sharded<replica::database>& db, schema_ptr schema, reader_permit permit,
            locator::effective_replication_map_ptr erm, std::vector<tablet_read> tablets, gc_clock::time_point compaction_time,
            std::optional<size_t> buffer_size)
        : impl(std::move(schema), std::move(permit))
        , _db(db)
        , _keep_alive_erm(std::move(erm))
        , _compaction_time(compaction_time)
        , _buffer_size(buffer_size)
        , _tablets(std::move(tablets)) {
    }

    virtual future<> fill_buffer() override {
        while (!is_buffer_full() && !is_end_of_stream()) {
            if (!_current) {
                if (_next_tablet == _tablets.size()) {
                    _end_of_stream = true;
                    break;
                }
                _current = co_await open(_tablets[_next_tablet++]);
            }
            co_await _current->fill_buffer();
            _current->move_buffer_content_to(*this);
            if (_current->is_end_of_stream()) {
                co_await _current->close();
                _current = {};
            }
        }
    }

    virtual future<> next_partition() override {
        clear_buffer_to_next_partition();
        if (is_buffer_empty() && _current) {
            co_await _current->next_partition();
        }
    }

    virtual future<> fast_forward_to(const dht::partition_range&) override {
        return make_exception_future<>(make_backtraced_exception_ptr<std::bad_function_call>());
    }

    virtual future<> fast_forward_to(position_range) override {
        return make_exception_future<>(make_backtraced_exception_ptr<std::bad_function_call>());
    }

    virtual future<> close() noexcept override {
        if (_current) {
            return _current->close();
        }
        return make_ready_future<>();
    }
};

} // anonymous namespace

mutation_reader make_tablet_streaming_reader(sharded<replica::database>& db, schema_ptr schema, reader_permit permit,
        const dht::partition_range_vector& ranges, gc_clock::time_point compaction_time, std::optional<size_t> buffer_size) {
    auto erm = db.local().find_column_family(schema).get_effective_replication_map();
    const auto& tm = erm->get_token_metadata();
    const auto& tablets = erm->get_tablet_map();

    // Group the pieces of `ranges` by tablet. The splitter yields them in
    // token order, one per (range, tablet) pair, and skips tablets that have
    // no replica here.
    std::vector<tablet_read> reads;
    std::optional<locator::tablet_id> last_tablet;
    locator::tablet_range_splitter_for_reads splitter{schema, tablets, tm.get_topology().this_node()->host_id(), ranges};
    while (auto piece = splitter()) {
        const auto tablet = tablets.get_tablet_id(piece->range.end()->value().token());
        if (tablet != last_tablet) {
            reads.push_back(tablet_read{piece->shard, {}});
            last_tablet = tablet;
        }
        reads.back().ranges.push_back(std::move(piece->range));
    }

    return make_mutation_reader<tablet_streaming_reader>(db, std::move(schema), std::move(permit), std::move(erm), std::move(reads), compaction_time, buffer_size);
}

auto fmt::formatter<gc_clock::time_point>::format(gc_clock::time_point tp, fmt::format_context& ctx) const
    -> decltype(ctx.out()) {
    auto sec = std::chrono::duration_cast<std::chrono::seconds>(tp.time_since_epoch()).count();
    return fmt::format_to(ctx.out(), "{:>12}", sec);
}

const timeout_config infinite_timeout_config = {
        // not really infinite, but long enough
        1h, 1h, 1h, 1h, 1h, 1h, 1h,
};

namespace replica {

future<foreign_ptr<lw_shared_ptr<reconcilable_result>>> query_mutations(
        sharded<database>& db,
        schema_ptr s,
        const dht::partition_range& pr,
        const query::partition_slice& ps,
        db::timeout_clock::time_point timeout,
        bool tombstone_gc_enabled) {
    auto max_res_size = db.local().get_query_max_result_size();
    auto cmd = query::read_command(s->id(), s->version(), ps, max_res_size, query::tombstone_limit::max);
    auto erm = s->table().get_effective_replication_map();
    if (auto shard_opt = dht::is_single_shard(erm->get_sharder(*s), *s, pr)) {
        auto shard = *shard_opt;
        co_return co_await db.invoke_on(shard, [gs = global_schema_ptr(s), &cmd, &pr, timeout, tombstone_gc_enabled] (replica::database& db) mutable
                -> future<foreign_ptr<lw_shared_ptr<reconcilable_result>>> {
            auto schema = co_await coroutine::try_future(gs.get(timeout));
            auto res = co_await coroutine::try_future(db.query_mutations(std::move(schema), cmd, pr, {}, timeout, tombstone_gc_enabled));
            co_return make_foreign(make_lw_shared<reconcilable_result>(std::move(std::get<0>(res))));
        });
    } else {
        auto prs = dht::partition_range_vector{pr};
        auto&& [res, _] = co_await query_mutations_on_all_shards(db, std::move(s), cmd, prs, {}, timeout);
        co_return std::move(res);
    }
}

future<foreign_ptr<lw_shared_ptr<query::result>>> query_data(
        sharded<database>& db,
        schema_ptr s,
        const dht::partition_range& pr,
        const query::partition_slice& ps,
        db::timeout_clock::time_point timeout) {
    auto max_res_size = db.local().get_query_max_result_size();
    auto cmd = query::read_command(s->id(), s->version(), ps, max_res_size, query::tombstone_limit::max);
    auto prs = dht::partition_range_vector{pr};
    auto opts = query::result_options::only_result();
    auto erm = s->table().get_effective_replication_map();
    if (auto shard_opt = dht::is_single_shard(erm->get_sharder(*s), *s, pr)) {
        auto shard = *shard_opt;
        co_return co_await db.invoke_on(shard, [gs = global_schema_ptr(s), &cmd, opts, &prs, timeout] (replica::database& db) mutable
                -> future<foreign_ptr<lw_shared_ptr<query::result>>> {
            auto schema = co_await coroutine::try_future(gs.get(timeout));
            auto res = co_await coroutine::try_future(db.query(std::move(schema), cmd, opts, prs, {}, timeout));
            co_return make_foreign(std::move(std::get<0>(res)));
        });
    } else {
        auto&& [res, _] = co_await query_data_on_all_shards(db, std::move(s), cmd, prs, opts, {}, timeout);
        co_return std::move(res);
    }
}

} // namespace replica

namespace replica {

/** This callback is going to be called just before the service level is available **/
future<> database::on_before_service_level_add(qos::service_level_options slo, qos::service_level_info sl_info) {
    if (auto shares_p = std::get_if<int32_t>(&slo.shares)) {
        _reader_concurrency_semaphores_group.add_or_update(sl_info.sg, *shares_p);
        _view_update_read_concurrency_semaphores_group.add_or_update(sl_info.sg, *shares_p);
        // the call to add_or_update_read_concurrency_sem will take the semaphore until the adjustment
        // is completed, we need to wait for the operation to complete.
        co_await _reader_concurrency_semaphores_group.wait_adjust_complete();
        co_await _view_update_read_concurrency_semaphores_group.wait_adjust_complete();
        _view_update_concurrency_semaphores.emplace(sl_info.sg, max_concurrent_local_view_updates);
    }
}
/** This callback is going to be called just after the service level is removed **/
future<> database::on_after_service_level_remove(qos::service_level_info sl_info) {
    co_await _reader_concurrency_semaphores_group.remove(sl_info.sg);
    co_await _view_update_read_concurrency_semaphores_group.remove(sl_info.sg);
    if (_view_update_concurrency_semaphores.contains(sl_info.sg)) {
        co_await _view_update_concurrency_semaphores.at(sl_info.sg).wait(max_concurrent_local_view_updates);
        _view_update_concurrency_semaphores.erase(sl_info.sg);
    }
}
/** This callback is going to be called just before the service level is changed **/
future<> database::on_before_service_level_change(qos::service_level_options slo_before, qos::service_level_options slo_after,
        qos::service_level_info sl_info) {
    if (auto shares_p = std::get_if<int32_t>(&slo_after.shares)) {
        _reader_concurrency_semaphores_group.add_or_update(sl_info.sg, *shares_p);
        _view_update_read_concurrency_semaphores_group.add_or_update(sl_info.sg, *shares_p);
        // the call to add_or_update_read_concurrency_sem will take the semaphore until the adjustment
        // is completed, we need to wait for the operation to complete.
        co_await _reader_concurrency_semaphores_group.wait_adjust_complete();
        co_await _view_update_read_concurrency_semaphores_group.wait_adjust_complete();
    }
}

future<>
database::on_effective_service_levels_cache_reloaded() {
    co_return;
}

bool database::enforce_rf_rack_validity_for_keyspace(const db::config& cfg, const keyspace_metadata& ksm) {
    return cfg.rf_rack_valid_keyspaces() || ksm.views().size() > 0 || data_dictionary::is_strongly_consistent(ksm.consistency_option()) || locator::uses_rack_list_exclusively(ksm.strategy_options());
}

void database::check_rf_rack_validity(const locator::token_metadata_ptr tmptr) const {
    const auto& keyspaces = get_keyspaces();
    std::vector<std::string_view> invalid_keyspaces{};

    for (const auto& [name, info] : keyspaces) {
        try {
            locator::assert_rf_rack_valid_keyspace(name, tmptr, info->get_replication_strategy());
        } catch (const std::invalid_argument&) {
            if (enforce_rf_rack_validity_for_keyspace(*info)) {
                throw;
            }

            invalid_keyspaces.push_back(std::string_view(name));
        }
    }

    if (invalid_keyspaces.size() == 0) {
        dblog.info("All keyspaces are RF-rack-valid");
    } else {
        const auto ks_list = invalid_keyspaces
                | std::views::join_with(std::string_view(", "))
                | std::ranges::to<std::string>();

        dblog.warn("Some existing keyspaces are not RF-rack-valid, i.e. the replication factor "
                "does not match the number of racks in one of the datacenters. That may reduce "
                "availability in case of a failure (cf. "
                "https://docs.scylladb.com/manual/stable/reference/glossary.html#term-RF-rack-valid-keyspace). "
                "Those keyspaces are: {}", ks_list);
    }
}

bool database::check_rf_rack_validity_with_topology_change(locator::token_metadata_ptr tmptr, locator::rf_rack_topology_operation change) const {
    // if it's already invalid before the topology change, it's allowed to remain invalid
    try {
        check_rf_rack_validity(tmptr);
    } catch (const std::invalid_argument&) {
        return true;
    }

    const auto& keyspaces = get_keyspaces();
    std::vector<std::string_view> invalid_keyspaces{};
    bool valid = true;

    for (const auto& [name, info] : keyspaces) {
        try {
            locator::assert_rf_rack_valid_keyspace(name, tmptr, info->get_replication_strategy(), change);
        } catch (const std::invalid_argument&) {
            if (enforce_rf_rack_validity_for_keyspace(*info)) {
                valid = false;
            }

            invalid_keyspaces.push_back(std::string_view(name));
        }
    }

    if (invalid_keyspaces.size() != 0) {
        const auto ks_list = invalid_keyspaces
                | std::views::join_with(std::string_view(", "))
                | std::ranges::to<std::string>();

        auto op_str = [&] {
            switch (change.tag) {
                case locator::rf_rack_topology_operation::type::add: return "joining";
                case locator::rf_rack_topology_operation::type::remove: return "removed";
            }
        }();

        dblog.warn("The {} node with DC='{}' and rack='{}' makes some existing keyspaces RF-rack-invalid, i.e. the replication factor "
                "does not match the number of racks in one of the datacenters. That may reduce "
                "availability in case of a failure (cf. "
                "https://docs.scylladb.com/manual/stable/reference/glossary.html#term-RF-rack-valid-keyspace). "
                "Those keyspaces are: {}",
                op_str, change.dc, change.rack, ks_list);
    }

    return valid;
}

void database::check_rack_list_everywhere(const bool enforce_rack_list) const {
    const auto& keyspaces = get_keyspaces();
    std::vector<std::string_view> invalid_keyspaces{};

    for (const auto& [name, info] : keyspaces) {
        if (info->uses_tablets() && !locator::uses_rack_list_exclusively(info->get_replication_strategy().get_config_options())) {
            if (enforce_rack_list) {
                throw std::invalid_argument(std::format(
                    "The option `enforce_rack_list` is enabled. It requires that all tablet keyspaces use rack lists exclusively. "
                    "That condition is violated for keyspace '{}'", name.c_str()));
            }

            invalid_keyspaces.push_back(std::string_view(name));
        }
    }

    if (invalid_keyspaces.empty()) {
        dblog.info("All tablet keyspaces use rack lists exclusively");
    } else {
        const auto ks_list = invalid_keyspaces
                | std::views::join_with(std::string_view(", "))
                | std::ranges::to<std::string>();

        dblog.warn("Some existing tablet keyspaces ({}) use numeric replication factors.", ks_list);
    }
}

utils::chunked_vector<uint64_t> compute_random_sorted_ints(uint64_t max_value, uint64_t n_values) {
    static thread_local std::minstd_rand rng{std::random_device{}()};
    std::uniform_int_distribution<uint64_t> dist(0, max_value);
    utils::chunked_vector<uint64_t> chosen;
    chosen.reserve(n_values);
    for (size_t i = 0; i < n_values; ++i) {
        chosen.push_back(dist(rng));
    }
    std::ranges::sort(chosen);
    return chosen;
}

// The stream options for reading a sample from the physically indexed `sst`.
// A sample needs one chunk, or a few if it is larger than a chunk. The buffer
// size is the smallest that lets the first I/O hold any one chunk. Each later
// chunk takes at most one more I/O. There is no read-ahead, so the stream
// issues only the I/Os that the sample needs.
static file_input_stream_options sample_read_options(const sstables::sstable& sst) {
    const auto codec = sst.get_chunk_codec();
    const uint64_t max_extent = codec.extent(sstables::compressed_chunk_length_limit(codec.uncompressed_chunk_length()));
    // The stream starts the I/O at the start of the chunk, aligned down to the
    // DMA alignment. So the chunk can start up to `alignment - 1` bytes after
    // the start of the I/O.
    const uint64_t alignment = sst.get_data_file().disk_read_dma_alignment();
    file_input_stream_options options;
    options.buffer_size = alignment - 1 + max_extent;
    options.read_ahead = 0;
    return options;
}

// The number of `chunk_size`-sized units of data of an sstable. It is the weight
// of the sstable in the draw of sample_data_files().
static uint64_t sample_units(const sstables::sstable& sst, uint64_t chunk_size) {
    // A Parquet Data file is not sampled. Its bytes are encoded and
    // compressed pages, and there are no trained dictionaries for it.
    if (!sst.can_sample_data_for_dictionary()) {
        return 0;
    }
    if (!sst.uses_physical_positions()) {
        return sst.data_size() / chunk_size;
    }
    // CompressionInfo.db of `mu` stores a sample of the chunk offsets, and the
    // sampler reads only from the sampled chunks. The writer keeps each chunk in
    // the sample with probability 1/D, so each sampled offset stands for
    // D * chunk_len bytes of data. Weighting by the sample, not by the data size,
    // keeps the draw uniform over chunks also for sstables with few or no
    // sampled offsets.
    //
    // Saturate, so that a corrupt D can't make the sum of the units of all
    // sstables overflow. A valid sstable has far fewer units.
    const auto& c = sst.get_compression();
    const auto units = static_cast<unsigned __int128>(c.sample_size()) * c.sampling_denominator() * c.uncompressed_chunk_length() / chunk_size;
    return std::min<unsigned __int128>(units, uint64_t(1) << 48);
}

// In this function, we imagine a global list of all Data.db file units
// (see sample_units()), sorted by <shard id; sstable index; unit index within sstable>,
// and we "address" each unit by its offset in this list.
// Then, we randomly select `n_chunks` of those units, with replacement,
// and we let each shard fulfill the choices which belong to its files.
//
// For an sstable with logical positions, a unit is a `chunk_size`-aligned range
// of the data. An sstable with physical positions has fewer samples than units:
// its samples can start only at `chunk_size`-aligned places in the sampled
// chunks (see sample_units()). If `k` units of such an sstable are chosen, `k`
// samples of the sstable are chosen at random, again with replacement.
future<utils::chunked_vector<temporary_buffer<char>>> database::sample_data_files(
    table_id id,
    uint64_t chunk_size,
    uint64_t n_chunks
) {
    // If the volume of samples is bigger than the semaphore allows,
    // we still want to let the request in, so we clip the number of units to the semaphore's capacity.
    auto memory_consumption = std::min(chunk_size * n_chunks, _memory_for_data_file_samples);
    auto memory_units = co_await get_units(_sample_data_files_memory_limiter, memory_consumption);

    // Note: this shard owns the result's `temporary_buffer`s. Other shards only write to them.
    //
    // The returned buffers will hold the semaphore units until they are freed.
    auto result = utils::chunked_vector<temporary_buffer<char>>{};
    // Whether the sample in the buffer of the same index runs past the end of
    // the data, so that the buffer can't be filled.
    // Other shards write to it. They write distinct elements, so they don't race.
    auto past_end = utils::chunked_vector<bool>{};

    struct state_by_shard {
        // For sanity, we hold onto a stable snapshot of the sstable set throughout this function.
        utils::chunked_vector<sstables::shared_sstable> snapshot;
        // We need the schema for a semaphore permit, which is needed to perform a SSTable read.
        schema_ptr schema;
    };

    sharded<state_by_shard> state;
    co_await state.start();

    // We *must* call `state.stop()` before returning,
    // and we can't call it in a `defer`.
    // so we surround everything between `start()` and `stop()`
    // with a try..catch.
    std::exception_ptr ep;
    try {
        // After the `exclusive_scan` later, this will say which range of chunks
        // (in the global "list" of chunks) belongs to which shard.
        // (Shard X owns range `global_offset[X] .. global_offset[X + 1]`).
        std::vector<uint64_t> global_offset(this_smp_shard_count() + 1);

        // Initialize `state` and `global_offset`.
        co_await container().invoke_on_all(coroutine::lambda([&global_offset, id, chunk_size] (
            replica::database& local_db,
            state_by_shard& local_state
        ) -> future<> {
            auto t = local_db.get_tables_metadata().get_table_if_exists(id);
            if (!t) {
                throw std::runtime_error(fmt::format("sample_data_files: table {} does not exist", id));
            }

            local_state.schema = t->schema();
            local_state.snapshot = co_await t->take_sstable_set_snapshot();

            uint64_t my_total_chunks = 0;
            for (const auto& sst : local_state.snapshot) {
                my_total_chunks += sample_units(*sst, chunk_size);
            }
            global_offset[this_shard_id()] = my_total_chunks;
        }), std::ref(state));

        // [1, 2, 3, 0] --> [0, 1, 3, 6]
        std::exclusive_scan(global_offset.begin(), global_offset.end(), global_offset.begin(), uint64_t(0), std::plus());

        // We can't generate random non-negative integers smaller than 0,
        // so let's just deal with the `total_chunks == 0` case with an early return.
        const uint64_t total_chunks = global_offset.back();
        if (total_chunks == 0) {
            co_await state.stop();
            co_return utils::chunked_vector<temporary_buffer<char>>{};
        }

        // Generate `n_chunks` integers in the (inclusive) range [0, total_chunks - 1], with replacement.
        const auto chosen_chunks = compute_random_sorted_ints(total_chunks - 1, n_chunks);

        // Allocate `n_chunks` output buffers of size `chunk_size`,
        // and tie semaphore units (the ones we obtained at the top of the function) to their memory.
        result.reserve(chosen_chunks.size());
        for (uint64_t i = 0; i < chosen_chunks.size(); ++i) {
            // Attach semaphore units to each sample.
            auto buf = temporary_buffer<char>(chunk_size);
            buf = temporary_buffer<char>(buf.get_write(), buf.size(),
                                         make_object_deleter(buf.release(), memory_units.split(chunk_size)));
            result.push_back(std::move(buf));
        }
        past_end = utils::chunked_vector<bool>(chosen_chunks.size(), false);

        auto sample_one_shard = [
            &chosen_chunks = std::as_const(chosen_chunks),
            &global_offset = std::as_const(global_offset),
            &result,
            &past_end,
            chunk_size
        ] (database& local_db, state_by_shard& local_state) -> future<> {
            auto ticket = co_await get_units(local_db._sample_data_files_local_concurrency_limiter, 1);

            // In `chosen_chunks`, the sorted array of chosen chunk offsets (in the "global chunk list"),
            // find the range of offsets which belongs to us.
            const uint64_t my_offset = global_offset[this_shard_id()];
            const uint64_t neighbour_offset = global_offset[this_shard_id() + 1];
            auto choices_it = std::ranges::lower_bound(chosen_chunks, my_offset);
            const auto choices_end = std::ranges::lower_bound(chosen_chunks, neighbour_offset);

            struct choice {
                // Index of the sstable in `local_state.snapshot`.
                size_t sst_index;
                // The index of the unit within the sstable.
                uint64_t unit;
                // The index of the sample in `result`.
                size_t slot;
                // For an sstable with physical positions: where the sample
                // starts. The offset of a sampled chunk, and the offset in the
                // decompressed chunk.
                uint64_t chunk_start = 0;
                uint64_t offset_in_chunk = 0;
            };
            // Our choices, ordered by sstable and unit.
            utils::chunked_vector<choice> choices;
            choices.reserve(choices_end - choices_it);
            if (choices_it != choices_end) {
                // The range of "global unit offsets" belonging to the sstable
                // under `sst_index`.
                size_t sst_index = 0;
                uint64_t current_sst_beg = my_offset;
                uint64_t current_sst_end = current_sst_beg + sample_units(*local_state.snapshot[0], chunk_size);
                for (; choices_it != choices_end; ++choices_it) {
                    while (*choices_it >= current_sst_end) {
                        ++sst_index;
                        SCYLLA_ASSERT(sst_index < local_state.snapshot.size());
                        current_sst_beg = current_sst_end;
                        current_sst_end = current_sst_beg + sample_units(*local_state.snapshot[sst_index], chunk_size);
                    }
                    choices.push_back({
                        .sst_index = sst_index,
                        .unit = *choices_it - current_sst_beg,
                        .slot = size_t(choices_it - chosen_chunks.begin()),
                    });
                }
            }

            // The choices of each sstable with physical positions, as ranges of indices in `choices`.
            std::vector<std::pair<size_t, size_t>> physical_groups;
            for (size_t begin = 0; begin < choices.size();) {
                size_t end = begin;
                while (end < choices.size() && choices[end].sst_index == choices[begin].sst_index) {
                    ++end;
                }
                if (local_state.snapshot[choices[begin].sst_index]->uses_physical_positions()) {
                    physical_groups.emplace_back(begin, end);
                }
                begin = end;
            }

            // An arbitrary limit.
            int concurrency_limit = 10;

            // For each sstable with physical positions, choose a sample for
            // each of its choices, and store where they start in `chunk_start`
            // and `offset_in_chunk`.
            co_await max_concurrent_for_each(physical_groups, concurrency_limit,
                coroutine::lambda([&] (std::pair<size_t, size_t> group) -> future<>
            {
                const auto& sst = local_state.snapshot[choices[group.first].sst_index];
                const auto& c = sst->get_compression();
                // A sample starts at a `chunk_size`-aligned place in a sampled
                // chunk, and ends in the same chunk if it is smaller than one.
                // Sample `i` starts at place `i % places` of the sampled chunk
                // with index `i / places`.
                const uint64_t chunk_len = c.uncompressed_chunk_length();
                const uint64_t places = chunk_size < chunk_len ? (chunk_len - chunk_size) / chunk_size + 1 : 1;
                const uint64_t n_samples = c.sample_size() * places;
                // The sstable has units only if its sample isn't empty.
                SCYLLA_ASSERT(n_samples > 0);
                // The units decide only how many samples this sstable gives.
                // Several units can stand for the same sample, so choose the
                // samples again. The draw is with replacement, so the sstable
                // can give more samples than it has sampled offsets.
                const auto samples = compute_random_sorted_ints(n_samples - 1, group.second - group.first);
                std::vector<uint64_t> indices;
                indices.reserve(samples.size());
                for (const uint64_t sample : samples) {
                    indices.push_back(sample / places);
                }
                // Reads only the parts of the sample that hold these indices.
                const auto offsets = co_await sst->read_sampled_offsets(std::move(indices));
                for (size_t i = 0; i < samples.size(); ++i) {
                    auto& ch = choices[group.first + i];
                    ch.chunk_start = offsets[i];
                    ch.offset_in_chunk = samples[i] % places * chunk_size;
                }
            }));

            co_await max_concurrent_for_each(std::views::iota(size_t(0), choices.size()), concurrency_limit,
                coroutine::lambda([&] (size_t i) -> future<>
            {
                const auto& ch = choices[i];
                const auto& sst = local_state.snapshot[ch.sst_index];
                auto permit = co_await local_db._system_read_concurrency_sem.obtain_permit(
                    local_state.schema, "sample_data_files", chunk_size, no_timeout, nullptr);
                temporary_buffer<char> sample;
                if (sst->uses_physical_positions()) {
                    // A sample larger than a chunk continues into the next
                    // chunks. A smaller one ends in its chunk. The writer
                    // samples only chunks that have at least
                    // max(16 KiB, chunk length) bytes of data from their
                    // start (see sstables::sampled_chunk_min_data). A
                    // larger sample can run past the end of the data.
                    //
                    // An extent hint of 0 means "unknown": the reader gets the
                    // length of the chunk from its header.
                    auto range = sstables::disk_read_range{
                        sstables::sstable_position::from_physical(ch.chunk_start, 0, ch.offset_in_chunk),
                        sst->end_position(),
                    };
                    sample = co_await sst->data_read(range, chunk_size, permit, sample_read_options(*sst));
                } else {
                    sample = co_await sst->data_read(ch.unit * chunk_size, chunk_size, permit);
                }
                if (sample.size() < chunk_size) {
                    // The rest of the buffer would be uninitialized.
                    past_end[ch.slot] = true;
                } else {
                    std::ranges::copy(sample, result[ch.slot].get_write());
                }
            }));
        };

        co_await container().invoke_on_all(sample_one_shard, std::ref(state));
    } catch (...) {
        ep = std::current_exception();
    }
    co_await state.stop();
    if (ep) {
        co_return coroutine::exception(std::move(ep));
    }

    // Drop the samples that run past the end of the data. The callers accept
    // a short result. Dropping a buffer returns its semaphore units.
    auto ret = utils::chunked_vector<temporary_buffer<char>>{};
    ret.reserve(result.size());
    uint64_t n_past_end = 0;
    for (size_t i = 0; i < result.size(); ++i) {
        if (past_end[i]) {
            ++n_past_end;
        } else {
            ret.push_back(std::move(result[i]));
        }
    }
    if (n_past_end) {
        dblog.debug("sample_data_files: skipped {} samples of table {} that run past the end of the data", n_past_end, id);
    }
    co_return ret;
}

} // namespace replica
